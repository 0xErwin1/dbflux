//! Replacing a stored secret of a connection on a machine (12): which secret,
//! the new value typed once, and what the machine says about the request.
//!
//! The value is checked for its shape on this computer before anything is
//! sent, moves into a zeroizing request, and is cleared from the inputs the
//! moment it is sent; a refused replacement keeps nothing of it.

use std::sync::Arc;

use dbflux_app::machine_links::MachinesHost;
use dbflux_components::controls::{InputEvent, InputState};
use dbflux_components::modals::ModalFocus;
use dbflux_ipc::daemon_socket::{ProfileImpact, SecretKind};
use dbflux_machine_link::{
    AdminRefusal, ReplacementResult, ShapeProblem, check_replacement_shape, impact_op, read_impact,
    read_replacement, replace_op,
};
use dbflux_ui_base::toast::Toast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::*;
use gpui::{Context, Entity, EventEmitter, FocusHandle, Subscription, Task, Window};
use gpui_component::input::TextareaState;

use super::shared::{AdminTarget, RemoteAdminEvent, request};
use crate::machines::panel::{MachinesPanel, RemoteBusy};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Phase {
    Loading,
    /// Picking the secret and typing its value.
    Pick,
    /// Sent; the machine has not answered. `masked` is how many dots stand
    /// for the value the dialog no longer holds.
    InProgress {
        masked: usize,
    },
    Refused(AdminRefusal),
}

pub struct ReplaceRemoteSecretDialog {
    pub(super) panel: Entity<MachinesPanel>,
    pub(super) visible: bool,
    pub(super) focus: ModalFocus,
    pub(super) target: Option<AdminTarget>,
    pub(super) impact: Option<ProfileImpact>,
    pub(super) selected: Option<SecretKind>,
    /// A password, for the kinds that are one line.
    pub(super) line: Entity<InputState>,
    /// A key's text, or a certificate's.
    pub(super) block: Entity<TextareaState>,
    /// The key that goes with a certificate.
    pub(super) second_block: Entity<TextareaState>,
    /// The passphrase of a tunnel key, when it has one.
    pub(super) passphrase: Entity<InputState>,
    /// What this computer found wrong with the value, before sending it.
    pub(super) shape: Option<ShapeProblem>,
    pub(super) phase: Phase,
    /// Whether the typed value is shown instead of dots.
    pub(super) revealed: bool,
    /// One tab stop per kind a connection can carry.
    kind_focus: Vec<(SecretKind, FocusHandle)>,
    generation: u64,
    task: Option<Task<()>>,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<RemoteAdminEvent> for ReplaceRemoteSecretDialog {}

impl ReplaceRemoteSecretDialog {
    pub fn new(panel: Entity<MachinesPanel>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let line = cx.new(|cx| {
            InputState::new(window, cx)
                .masked(true)
                .placeholder(dbflux_i18n::t!(
                    "machines.admin.replace.new_password_placeholder"
                ))
        });
        let passphrase = cx.new(|cx| {
            InputState::new(window, cx)
                .masked(true)
                .placeholder(dbflux_i18n::t!(
                    "machines.admin.replace.new_passphrase_placeholder"
                ))
        });
        let block = cx.new(|cx| TextareaState::new(window, cx).auto_grow(4, 8));
        let second_block = cx.new(|cx| TextareaState::new(window, cx).auto_grow(4, 8));
        let mut subscriptions = Vec::new();
        for input in [&line, &passphrase] {
            subscriptions.push(cx.observe(input, |this, _, cx| {
                this.shape = None;
                cx.notify();
            }));
        }
        for input in [&block, &second_block] {
            subscriptions.push(cx.observe(input, |this, _, cx| {
                this.shape = None;
                cx.notify();
            }));
        }
        subscriptions.push(cx.subscribe_in(
            &line,
            window,
            |this, _, event: &InputEvent, window, cx| {
                if matches!(event, InputEvent::PressEnter { .. }) {
                    this.submit(window, cx);
                }
            },
        ));
        Self {
            panel,
            visible: false,
            focus: ModalFocus::new(cx),
            target: None,
            impact: None,
            selected: None,
            line,
            block,
            second_block,
            passphrase,
            shape: None,
            phase: Phase::Loading,
            revealed: false,
            kind_focus: SecretKind::ALL
                .into_iter()
                .map(|kind| (kind, cx.focus_handle()))
                .collect(),
            generation: 0,
            task: None,
            _subscriptions: subscriptions,
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    pub fn open(&mut self, target: AdminTarget, window: &mut Window, cx: &mut Context<Self>) {
        self.clear_inputs_in(window, cx);
        self.target = Some(target);
        self.impact = None;
        self.selected = None;
        self.shape = None;
        self.visible = true;
        self.focus.focus_on_next_render();
        self.load_impact(cx);
    }

    #[cfg(test)]
    pub(crate) fn phase(&self) -> &Phase {
        &self.phase
    }

    fn host(&self, cx: &gpui::App) -> Option<Arc<MachinesHost>> {
        self.panel.read(cx).host()
    }

    /// The tab stop of a kind's row, for the kinds the connection carries.
    pub(super) fn kind_focus(&self, kind: SecretKind) -> Option<&FocusHandle> {
        let carried = self
            .impact
            .as_ref()
            .is_some_and(|impact| impact.secrets.iter().any(|slot| slot.kind == kind));
        self.kind_focus
            .iter()
            .find(|(candidate, _)| *candidate == kind)
            .map(|(_, handle)| handle)
            .filter(|_| carried)
    }

    /// Shows the typed value, or hides it again.
    pub(crate) fn toggle_reveal(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.revealed = !self.revealed;
        self.apply_mask(window, cx);
        cx.notify();
    }

    fn apply_mask(&self, window: &mut Window, cx: &mut Context<Self>) {
        let masked = !self.revealed;
        for input in [&self.line, &self.passphrase] {
            input.update(cx, |input, cx| input.set_masked(masked, window, cx));
        }
    }

    fn clear_inputs_in(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.revealed = false;
        self.apply_mask(window, cx);
        for input in [&self.line, &self.passphrase] {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
        for input in [&self.block, &self.second_block] {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
    }

    pub(crate) fn load_impact(&mut self, cx: &mut Context<Self>) {
        let (Some(target), Some(host)) = (self.target.clone(), self.host(cx)) else {
            return;
        };
        self.phase = Phase::Loading;
        self.generation += 1;
        let generation = self.generation;
        let answer = request(&host, &target, impact_op(&target.remote_id));
        cx.notify();
        self.task = Some(cx.spawn(async move |this, cx| {
            let answer = cx.background_executor().spawn(answer).await;
            this.update(cx, |this, cx| {
                if this.generation != generation {
                    return;
                }
                match answer.and_then(|reply| read_impact(&reply)) {
                    Ok(impact) => {
                        this.selected = impact.secrets.first().map(|slot| slot.kind);
                        this.impact = Some(impact);
                        this.phase = Phase::Pick;
                    }
                    Err(refusal) => this.phase = Phase::Refused(refusal),
                }
                cx.notify();
            })
            .ok();
        }));
    }

    /// Picks the secret to replace, discarding what was typed for another.
    pub(crate) fn select(&mut self, kind: SecretKind, window: &mut Window, cx: &mut Context<Self>) {
        if self.selected == Some(kind) || self.phase != Phase::Pick {
            return;
        }
        let carried = self
            .impact
            .as_ref()
            .is_some_and(|impact| impact.secrets.iter().any(|slot| slot.kind == kind));
        if !carried {
            return;
        }
        self.clear_inputs_in(window, cx);
        self.selected = Some(kind);
        self.shape = None;
        cx.notify();
    }

    /// What was typed: the main value and its companion, when the kind has one.
    fn values(&self, cx: &gpui::App) -> Option<(SecretKind, String, Option<String>)> {
        let kind = self.selected?;
        let text = |input: &Entity<InputState>| input.read(cx).value().to_string();
        let block_text = |input: &Entity<TextareaState>| input.read(cx).value().to_string();
        Some(match kind {
            SecretKind::DatabasePassword
            | SecretKind::TunnelPassword
            | SecretKind::ProxyPassword => (kind, text(&self.line), None),
            SecretKind::TunnelPrivateKey => {
                let passphrase = text(&self.passphrase);
                (
                    kind,
                    block_text(&self.block),
                    (!passphrase.is_empty()).then_some(passphrase),
                )
            }
            SecretKind::TlsClientCertificate => (
                kind,
                block_text(&self.block),
                Some(block_text(&self.second_block)),
            ),
        })
    }

    /// Whether Replace secret does anything now: a secret is picked and
    /// something is typed.
    pub(crate) fn can_submit(&self, cx: &gpui::App) -> bool {
        self.phase == Phase::Pick
            && self
                .values(cx)
                .is_some_and(|(_, value, _)| !value.is_empty())
    }

    pub(crate) fn submit(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.can_submit(cx) {
            return;
        }
        let (Some(target), Some(host), Some((kind, value, second))) =
            (self.target.clone(), self.host(cx), self.values(cx))
        else {
            return;
        };
        if let Err(problem) = check_replacement_shape(kind, &value, second.as_deref()) {
            self.shape = Some(problem);
            cx.notify();
            return;
        }
        let masked = value.chars().count().min(24);
        let operation = replace_op(&target.remote_id, kind, &value, second.as_deref());
        drop((value, second));
        // Nothing of the value stays in the dialog once it is in the request.
        self.clear_inputs_in(window, cx);
        self.phase = Phase::InProgress { masked };
        self.generation += 1;
        let generation = self.generation;
        self.panel.update(cx, |panel, cx| {
            panel.set_remote_busy(target.local_id, Some(RemoteBusy::Replacing), cx)
        });
        let answer = request(&host, &target, operation);
        cx.notify();

        // Not kept in a field: the replacement runs on when the dialog closes.
        cx.spawn(async move |this, cx| {
            let answer = cx.background_executor().spawn(answer).await;
            let result = match answer {
                Ok(reply) => read_replacement(&reply),
                Err(refusal) => ReplacementResult::Refused(refusal),
            };
            this.update(cx, |this, cx| {
                this.finish(&target, kind, generation, result, cx)
            })
            .ok();
        })
        .detach();
    }

    pub(crate) fn finish(
        &mut self,
        target: &AdminTarget,
        kind: SecretKind,
        generation: u64,
        result: ReplacementResult,
        cx: &mut Context<Self>,
    ) {
        self.panel.update(cx, |panel, cx| {
            panel.set_remote_busy(target.local_id, None, cx)
        });
        let current = self.generation == generation;
        match result {
            ReplacementResult::Replaced { warning, .. } => {
                match warning {
                    Some(_) => {
                        Toast::warning(dbflux_i18n::t!("machines.admin.replace.durability_title"))
                            .body(dbflux_i18n::t!(
                                "machines.admin.replace.durability_body",
                                machine = target.machine_name.clone()
                            ))
                            .push(cx)
                    }
                    None => Toast::success(dbflux_i18n::t!(
                        "machines.admin.replace.done_title",
                        kind = dbflux_i18n::t!(super::replace_view::kind_short_key(kind)),
                        name = target.name.clone()
                    ))
                    .body(dbflux_i18n::t!(
                        "machines.admin.replace.done_body",
                        machine = target.machine_name.clone()
                    ))
                    .push(cx),
                }
                if current {
                    self.close_without_window(cx);
                }
            }
            ReplacementResult::Refused(refusal) => {
                // A dialog that is open shows the refusal itself. Only one that
                // arrives after the dialog closed has nowhere else to appear.
                if current {
                    self.phase = Phase::Refused(refusal);
                    cx.notify();
                } else {
                    self.report_refusal(target, kind, &refusal, cx);
                }
            }
        }
    }

    fn report_refusal(
        &self,
        target: &AdminTarget,
        kind: SecretKind,
        refusal: &AdminRefusal,
        cx: &mut Context<Self>,
    ) {
        let (error_kind, cause) = match refusal {
            AdminRefusal::Unreachable { detail } => (ErrorKind::Network, detail.clone()),
            AdminRefusal::AuditUnavailable { message } => (ErrorKind::Storage, message.clone()),
            AdminRefusal::StoreLocked | AdminRefusal::StoreNotInitialized => (
                ErrorKind::Auth,
                dbflux_i18n::t!("machines.admin.refused.store_locked_cause"),
            ),
            AdminRefusal::InvalidValue { message } => (ErrorKind::User, message.clone()),
            AdminRefusal::Other { code, message } => {
                (ErrorKind::Driver, format!("{code}: {message}"))
            }
            _ => (ErrorKind::User, String::new()),
        };
        report_error(
            UserFacingError::new(
                error_kind,
                dbflux_i18n::t!(
                    "machines.admin.replace.failed_title",
                    kind = dbflux_i18n::t!(super::replace_view::kind_short_key(kind)),
                    name = target.name.clone()
                ),
            )
            .with_cause(cause),
            cx,
        );
    }

    /// The refused dialog's main button: unlock the store, or ask for the
    /// value again (nothing of it was kept).
    pub(crate) fn retry_or_follow_up(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(target) = self.target.clone() else {
            return;
        };
        match &self.phase {
            Phase::Refused(AdminRefusal::StoreLocked) => {
                self.close(window, cx);
                cx.emit(RemoteAdminEvent::OpenUnlock {
                    machine_id: target.machine_id,
                });
            }
            Phase::Refused(AdminRefusal::Unreachable { .. }) => self.load_impact(cx),
            Phase::Refused(_) => {
                self.clear_inputs_in(window, cx);
                self.phase = Phase::Pick;
                cx.notify();
            }
            _ => {}
        }
    }

    pub(crate) fn cancel(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.close(window, cx);
    }

    fn close(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.clear_inputs_in(window, cx);
        self.close_without_window(cx);
    }

    /// Closes the dialog after an answer, when the typed value was already
    /// cleared at the moment it was sent.
    fn close_without_window(&mut self, cx: &mut Context<Self>) {
        self.generation += 1;
        self.task = None;
        self.visible = false;
        self.target = None;
        self.impact = None;
        self.selected = None;
        self.shape = None;
        self.phase = Phase::Loading;
        self.focus.restore(cx);
        cx.emit(RemoteAdminEvent::Closed);
        cx.notify();
    }
}
