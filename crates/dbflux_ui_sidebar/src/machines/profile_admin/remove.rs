//! Removing a connection from a machine (11): the confirmation, the request,
//! and every refusal the machine can answer with.
//!
//! The dialog first asks the machine what the removal touches. A production
//! connection needs its name typed; the machine issued the challenge and checks
//! the answer again, so the button only mirrors a rule the machine enforces.

use dbflux_app::machine_links::MachinesHost;
use dbflux_components::controls::{InputEvent, InputState};
use dbflux_components::modals::ModalFocus;
use dbflux_ipc::daemon_socket::{ConfirmationChallenge, ProfileImpact, StatementConfirmation};
use dbflux_machine_link::{
    AdminRefusal, RemovalResult, impact_op, read_impact, read_removal, remove_op,
    typed_name_matches,
};
use dbflux_ui_base::toast::Toast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::*;
use gpui::{Context, Entity, EventEmitter, Subscription, Task, Window};
use std::sync::Arc;

use super::shared::{AdminTarget, RemoteAdminEvent, request};
use crate::machines::panel::{MachinesPanel, RemoteBusy};

/// Where the dialog is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Phase {
    /// The machine is being asked what the removal touches.
    Loading,
    /// The confirmation is up.
    Confirm,
    /// The removal was sent and the machine has not answered.
    InProgress,
    /// The machine refused, or could not be asked.
    Refused(AdminRefusal),
}

/// The sentence under a removal's title: what was deleted, how many agents
/// still bound by policy will be refused (none: nothing is said of agents),
/// and where it is recorded.
pub(crate) fn removed_body(agents_bound: u32) -> String {
    match agents_bound {
        0 => dbflux_i18n::t!("machines.admin.remove.done_body_none"),
        1 => dbflux_i18n::t!("machines.admin.remove.done_body_one"),
        count => dbflux_i18n::t!("machines.admin.remove.done_body", count = count),
    }
}

pub struct RemoveRemoteProfileDialog {
    pub(super) panel: Entity<MachinesPanel>,
    pub(super) visible: bool,
    pub(super) focus: ModalFocus,
    pub(super) target: Option<AdminTarget>,
    pub(super) impact: Option<ProfileImpact>,
    /// The challenge a production removal answers; spent by every attempt.
    pub(super) challenge: Option<ConfirmationChallenge>,
    /// The machine turned the last typed name away.
    pub(super) name_refused: bool,
    pub(super) typed: Entity<InputState>,
    pub(super) phase: Phase,
    /// Bumped by every request, so an answer to a dialog that was closed and
    /// opened again cannot change the new one.
    generation: u64,
    task: Option<Task<()>>,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<RemoteAdminEvent> for RemoveRemoteProfileDialog {}

impl RemoveRemoteProfileDialog {
    pub fn new(panel: Entity<MachinesPanel>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let typed = cx.new(|cx| InputState::new(window, cx));
        let subscriptions = vec![
            cx.observe(&typed, |this, _, cx| {
                this.name_refused = false;
                cx.notify();
            }),
            cx.subscribe(&typed, |this, _, event: &InputEvent, cx| {
                if matches!(event, InputEvent::PressEnter { .. }) {
                    this.confirm(cx);
                }
            }),
        ];
        Self {
            panel,
            visible: false,
            focus: ModalFocus::new(cx),
            target: None,
            impact: None,
            challenge: None,
            name_refused: false,
            typed,
            phase: Phase::Loading,
            generation: 0,
            task: None,
            _subscriptions: subscriptions,
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    pub fn open(&mut self, target: AdminTarget, window: &mut Window, cx: &mut Context<Self>) {
        let placeholder = dbflux_i18n::t!(
            "machines.admin.remove.type_name_placeholder",
            name = target.name.clone()
        );
        self.typed.update(cx, |input, cx| {
            input.set_value("", window, cx);
            input.set_placeholder(placeholder, window, cx);
        });
        self.target = Some(target);
        self.impact = None;
        self.challenge = None;
        self.name_refused = false;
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

    /// Asks the machine what removing the connection touches.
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
                        this.challenge = impact.confirmation.clone();
                        this.impact = Some(impact);
                        this.phase = Phase::Confirm;
                    }
                    Err(refusal) => this.phase = Phase::Refused(refusal),
                }
                cx.notify();
            })
            .ok();
        }));
    }

    /// Whether the connection needs its name typed before it is removed.
    pub(crate) fn needs_typed_name(&self) -> bool {
        self.impact
            .as_ref()
            .is_some_and(|impact| impact.requires_typed_confirmation)
    }

    /// What the operator typed.
    pub(crate) fn typed_text(&self, cx: &gpui::App) -> String {
        self.typed.read(cx).value().to_string()
    }

    /// Whether Remove connection does anything now: the machine was asked, and
    /// a production connection's name was typed as the machine's challenge
    /// says.
    pub(crate) fn can_confirm(&self, cx: &gpui::App) -> bool {
        if self.phase != Phase::Confirm || self.impact.is_none() {
            return false;
        }
        if !self.needs_typed_name() {
            return true;
        }
        self.challenge
            .as_ref()
            .is_some_and(|challenge| typed_name_matches(&challenge.phrase, &self.typed_text(cx)))
    }

    pub(crate) fn confirm(&mut self, cx: &mut Context<Self>) {
        if !self.can_confirm(cx) {
            return;
        }
        let (Some(target), Some(host)) = (self.target.clone(), self.host(cx)) else {
            return;
        };
        let confirmation = self
            .challenge
            .take()
            .map(|challenge| StatementConfirmation {
                token: challenge.token,
                phrase: self.typed_text(cx),
            });
        let agents_bound = self
            .impact
            .as_ref()
            .map_or(0, |impact| impact.bound_agents.len());
        self.phase = Phase::InProgress;
        self.generation += 1;
        let generation = self.generation;
        self.panel.update(cx, |panel, cx| {
            panel.set_remote_busy(target.local_id, Some(RemoteBusy::Removing), cx)
        });
        let answer = request(&host, &target, remove_op(&target.remote_id, confirmation));
        cx.notify();

        // Not kept in a field: the removal runs on when the dialog closes.
        cx.spawn(async move |this, cx| {
            let answer = cx.background_executor().spawn(answer).await;
            let result = match answer {
                Ok(reply) => read_removal(&reply),
                Err(refusal) => RemovalResult::Refused(refusal),
            };
            this.update(cx, |this, cx| {
                this.finish(&target, agents_bound, generation, result, cx)
            })
            .ok();
        })
        .detach();
    }

    /// The machine answered. The notification is raised whether or not the
    /// dialog is still open; the dialog changes only when it is the one that
    /// asked.
    pub(crate) fn finish(
        &mut self,
        target: &AdminTarget,
        agents_bound: usize,
        generation: u64,
        result: RemovalResult,
        cx: &mut Context<Self>,
    ) {
        self.panel.update(cx, |panel, cx| {
            panel.set_remote_busy(target.local_id, None, cx)
        });
        let current = self.generation == generation;
        match result {
            RemovalResult::Removed {
                agents_bound: reported,
                warning,
            } => {
                self.announce_removed(
                    target,
                    reported.max(u32::try_from(agents_bound).unwrap_or(0)),
                    warning,
                    cx,
                );
                self.panel
                    .update(cx, |panel, cx| panel.reload_listing(&target.machine_id, cx));
                if current {
                    self.close(cx);
                }
            }
            RemovalResult::Refused(refusal) => {
                if current {
                    self.refused(refusal, cx);
                } else {
                    self.report_refusal(target, &refusal, cx);
                }
            }
        }
    }

    fn announce_removed(
        &self,
        target: &AdminTarget,
        agents_bound: u32,
        warning: Option<String>,
        cx: &mut Context<Self>,
    ) {
        match warning {
            Some(_) => Toast::warning(dbflux_i18n::t!("machines.admin.remove.durability_title"))
                .body(dbflux_i18n::t!(
                    "machines.admin.remove.durability_body",
                    machine = target.machine_name.clone()
                ))
                .push(cx),
            None => Toast::success(dbflux_i18n::t!(
                "machines.admin.remove.done_title",
                name = target.name.clone(),
                machine = target.machine_name.clone()
            ))
            .body(removed_body(agents_bound))
            .push(cx),
        }
    }

    /// Shows a refusal in the dialog, which is its only surface. A turned-away name keeps the dialog on
    /// its confirmation, with the machine's fresh challenge, instead of
    /// replacing it with an error.
    fn refused(&mut self, refusal: AdminRefusal, cx: &mut Context<Self>) {
        match refusal {
            AdminRefusal::ConfirmationRefused { challenge } => {
                self.challenge = challenge;
                self.name_refused = true;
                self.phase = Phase::Confirm;
            }
            AdminRefusal::ConfirmationRequired { challenge } => {
                self.challenge = challenge;
                self.phase = Phase::Confirm;
            }
            other => self.phase = Phase::Refused(other),
        }
        cx.notify();
    }

    fn report_refusal(&self, target: &AdminTarget, refusal: &AdminRefusal, cx: &mut Context<Self>) {
        let (kind, cause) = match refusal {
            AdminRefusal::Unreachable { detail } => (ErrorKind::Network, detail.clone()),
            AdminRefusal::AuditUnavailable { message } => (ErrorKind::Storage, message.clone()),
            AdminRefusal::StoreNotInitialized => (
                ErrorKind::Auth,
                dbflux_i18n::t!("machines.unlock.no_store_banner"),
            ),
            AdminRefusal::StoreLocked => (
                ErrorKind::Auth,
                dbflux_i18n::t!("machines.admin.refused.store_locked_cause"),
            ),
            AdminRefusal::ApprovalsPending { pending } => (
                ErrorKind::User,
                dbflux_i18n::t!("machines.admin.remove.pending_cause", count = pending.len()),
            ),
            AdminRefusal::Other { code, message } => {
                (ErrorKind::Driver, format!("{code}: {message}"))
            }
            _ => (ErrorKind::User, String::new()),
        };
        report_error(
            UserFacingError::new(
                kind,
                dbflux_i18n::t!(
                    "machines.admin.remove.failed_title",
                    name = target.name.clone()
                ),
            )
            .with_cause(cause),
            cx,
        );
    }

    /// The refused dialog's main button: the step that lets the removal go
    /// through, or the same request again.
    pub(crate) fn retry_or_follow_up(&mut self, cx: &mut Context<Self>) {
        let Some(target) = self.target.clone() else {
            return;
        };
        match &self.phase {
            Phase::Refused(AdminRefusal::ApprovalsPending { .. }) => {
                self.close(cx);
                cx.emit(RemoteAdminEvent::OpenApprovals {
                    machine_id: target.machine_id,
                });
            }
            Phase::Refused(AdminRefusal::StoreLocked) => {
                self.close(cx);
                cx.emit(RemoteAdminEvent::OpenUnlock {
                    machine_id: target.machine_id,
                });
            }
            Phase::Refused(_) => self.load_impact(cx),
            _ => {}
        }
    }

    /// Closing does not stop a removal in flight: its answer still arrives as
    /// a notification and the row leaves when the machine confirms.
    pub(crate) fn cancel(&mut self, cx: &mut Context<Self>) {
        self.close(cx);
    }

    fn close(&mut self, cx: &mut Context<Self>) {
        self.generation += 1;
        self.task = None;
        self.visible = false;
        self.target = None;
        self.impact = None;
        self.challenge = None;
        self.name_refused = false;
        self.phase = Phase::Loading;
        self.focus.restore(cx);
        cx.emit(RemoteAdminEvent::Closed);
        cx.notify();
    }
}
