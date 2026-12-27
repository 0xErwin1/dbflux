//! Copying a local connection to a linked machine (03): the destination
//! list with each machine's state, the preview of what travels and what
//! stays, and the copy itself.
//!
//! The preview is computed on this computer from the profile and what it
//! references ([`dbflux_machine_link::CopySource`]); the machine checks the
//! copy again when it arrives, and what only it can know (its driver set, its
//! store, its audit) comes back as the answer. Nothing here names a driver.

mod destination;
mod egress;
mod file_rows;
mod files;
mod refusal_text;
mod result;
mod source;
mod summary;
mod view;

use std::collections::HashMap;

use dbflux_components::controls::{InputEvent, InputState};
use dbflux_components::modals::ModalFocus;
use dbflux_ipc::daemon_socket::{CarriedAuthProfile, error_code};
use dbflux_machine_link::{
    CopyBuildError, CopyOutcome, CopyPreview, CopySecrets, CopySource, LINK_FAILURE, LinkState,
    build_copy_op, build_copy_op_with_auth_profile, interpret_copy_failure, interpret_copy_reply,
};
use dbflux_ui_base::app_state_entity::AppStateEntity;
use dbflux_ui_base::toast::Toast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::prelude::*;
use gpui::{Context, Entity, EventEmitter, FocusHandle, Subscription, Task, Window};
use uuid::Uuid;

use self::destination::{Destination, DestinationAction};
use self::files::{MachineFiles, ScrollTarget};
use self::result::Travelled;
use super::panel::MachinesPanel;

#[cfg(test)]
mod tests;

/// What the dialog tells the workspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyMachineEvent {
    /// The dialog closed, whatever the way.
    Closed,
    /// The connection's settings should open: a refusal is fixed there.
    OpenSettings { profile_id: Uuid },
}

/// The connection and what was read for it.
struct Loaded {
    source: CopySource,
    preview: CopyPreview,
    secrets: CopySecrets,
    /// The auth profile that travels with the copy, when the connection's can.
    auth: Option<CarriedAuthProfile>,
}

fn copied_toast(source_name: &str, machine: &str, name: &str, body: Option<String>) -> Toast {
    let toast = Toast::success(dbflux_i18n::t!(
        "machines.copy.result.copied_title",
        profile = source_name,
        machine = machine,
        name = name
    ));
    match body {
        Some(body) => toast.body(body),
        None => toast,
    }
}

/// A copy the machine answered did leave, so only the link's own failure says
/// it did not.
fn refused_title(code: &str) -> String {
    if code == LINK_FAILURE {
        dbflux_i18n::t!("machines.copy.result.not_sent")
    } else {
        dbflux_i18n::t!("machines.copy.result.audit_title")
    }
}

fn preview_of(source: &CopySource, auth: Option<&CarriedAuthProfile>) -> CopyPreview {
    match auth {
        Some(auth) => source.preview_with_auth_profile(auth),
        None => source.preview(),
    }
}

enum Load {
    /// The keyring and the recorded host keys are being read.
    Loading,
    Ready(Box<Loaded>),
    /// The connection is no longer a profile of this computer.
    Missing,
}

/// What a machine answered that keeps the dialog open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The destination's store is locked.
    SecretsLocked,
    /// The destination's server does not take a proxy CA; nothing was sent.
    ProxyCaUnsupported,
    /// The destination cannot serve this connection's driver; the machine's
    /// own words say which drivers it serves.
    DriverUnavailable { message: String },
    /// The machine cannot use a file it was told to read, or one the copy
    /// names.
    File {
        kind: Option<dbflux_core::CarriedFileKind>,
        code: String,
        message: String,
    },
}

pub struct CopyConnectionDialog {
    panel: Entity<MachinesPanel>,
    app_state: Entity<AppStateEntity>,
    visible: bool,
    focus: ModalFocus,
    profile_id: Option<Uuid>,
    load: Load,
    selected: Option<String>,
    /// A tab stop for each destination row.
    row_focus: HashMap<String, FocusHandle>,
    name: Entity<InputState>,
    files: MachineFiles,
    sending: bool,
    /// Captured when the copy is sent; credited only if the machine confirms it.
    usage: dbflux_app::machine_links::MachineUsage,
    refusal: Option<(String, Refusal)>,
    task: Option<Task<()>>,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<CopyMachineEvent> for CopyConnectionDialog {}

impl CopyConnectionDialog {
    pub fn new(
        panel: Entity<MachinesPanel>,
        app_state: Entity<AppStateEntity>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let name = cx.new(|cx| InputState::new(window, cx));
        let mut subscriptions = vec![
            cx.observe(&panel, |_, _, cx| cx.notify()),
            cx.subscribe(&name, |this, _, event: &InputEvent, cx| match event {
                InputEvent::PressEnter { .. } => this.copy(cx),
                // Only an edit drops the machine's answer: a focused input
                // also notifies on every cursor blink.
                InputEvent::Change => {
                    this.refusal = None;
                    cx.notify();
                }
                _ => {}
            }),
        ];
        let (files, file_subscriptions) = MachineFiles::new(window, cx);
        subscriptions.extend(file_subscriptions);
        Self {
            panel,
            app_state,
            visible: false,
            focus: ModalFocus::new(cx),
            profile_id: None,
            load: Load::Loading,
            selected: None,
            row_focus: HashMap::new(),
            name,
            files,
            sending: false,
            usage: dbflux_app::machine_links::MachineUsage::none(),
            refusal: None,
            task: None,
            _subscriptions: subscriptions,
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    /// Opens the dialog for a connection of this computer. The keyring and
    /// the recorded host keys are read off the foreground.
    pub fn open(&mut self, profile_id: Uuid, window: &mut Window, cx: &mut Context<Self>) {
        let gathered = source::gather(self.app_state.read(cx), profile_id);
        self.profile_id = Some(profile_id);
        self.selected = None;
        self.refusal = None;
        self.sending = false;
        self.visible = true;
        self.files.reset(window, cx);
        self.focus.focus_on_next_render();

        let Some(gathered) = gathered else {
            self.load = Load::Missing;
            cx.notify();
            return;
        };
        let displayed = gathered.profile_name().to_string();
        self.name
            .update(cx, |input, cx| input.set_value(&displayed, window, cx));
        self.load = Load::Loading;
        cx.notify();

        self.task = Some(cx.spawn(async move |this, cx| {
            let (source, auth, secrets) = cx
                .background_executor()
                .spawn(async move { gathered.resolve() })
                .await;
            this.update(cx, |this, cx| this.finish_load(source, auth, secrets, cx))
                .ok();
        }));
    }

    pub(crate) fn finish_load(
        &mut self,
        source: CopySource,
        auth: Option<CarriedAuthProfile>,
        secrets: CopySecrets,
        cx: &mut Context<Self>,
    ) {
        let preview = preview_of(&source, auth.as_ref());
        self.load = Load::Ready(Box::new(Loaded {
            source,
            preview,
            secrets,
            auth,
        }));
        if self.selected.is_none() {
            self.selected = self
                .destinations(cx)
                .into_iter()
                .find(|destination| destination.ready)
                .map(|destination| destination.id);
        }
        self.scroll_to_first_problem(cx);
        cx.notify();
    }

    pub(crate) fn destinations(&self, cx: &gpui::App) -> Vec<Destination> {
        self.panel
            .read(cx)
            .rows()
            .iter()
            .map(Destination::from_row)
            .collect()
    }

    pub(crate) fn selected_destination(&self, cx: &gpui::App) -> Option<Destination> {
        let selected = self.selected.as_deref()?;
        self.destinations(cx)
            .into_iter()
            .find(|destination| destination.id == selected)
    }

    pub(crate) fn select(&mut self, machine_id: &str, cx: &mut Context<Self>) {
        let pickable = self
            .destinations(cx)
            .into_iter()
            .any(|destination| destination.id == machine_id && destination.selectable);
        if !pickable || self.sending {
            return;
        }
        self.selected = Some(machine_id.to_string());
        self.refusal = None;
        cx.notify();
    }

    /// Runs what a destination offers: its own machine action. Opening the
    /// enrollment or the unlock prompt leaves this dialog, which the user
    /// reopens once the machine is ready.
    pub(crate) fn run_destination_action(
        &mut self,
        machine_id: &str,
        action: DestinationAction,
        cx: &mut Context<Self>,
    ) {
        let leaves = matches!(
            action,
            DestinationAction::Unlock | DestinationAction::Enroll
        );
        let machine_id = machine_id.to_string();
        if leaves {
            self.close(cx);
        }
        self.panel.update(cx, |panel, cx| {
            panel.run_action(&machine_id, action.machine_action(), cx);
        });
    }

    pub(crate) fn open_settings(&mut self, cx: &mut Context<Self>) {
        if let Some(profile_id) = self.profile_id {
            self.close(cx);
            cx.emit(CopyMachineEvent::OpenSettings { profile_id });
        }
    }

    fn name_on_machine(&self, cx: &gpui::App) -> String {
        self.name.read(cx).value().trim().to_string()
    }

    /// Whether Copy connection does anything now.
    pub(crate) fn can_copy(&self, cx: &gpui::App) -> bool {
        let Load::Ready(loaded) = &self.load else {
            return false;
        };
        loaded.preview.can_copy()
            && !self.sending
            && matches!(self.refusal, None | Some((_, Refusal::File { .. })))
            && !self.name_on_machine(cx).is_empty()
            && self.selected_destination(cx).is_some_and(|destination| {
                destination.ready
                    && !self.managed_access_unsupported(&destination)
                    && !self.auth_profile_unsupported(&destination)
                    && self.egress_refusal(&destination, cx).is_none()
            })
    }

    /// Whether the auth profile would travel to a machine that cannot take it.
    fn auth_profile_unsupported(&self, destination: &Destination) -> bool {
        matches!(&self.load, Load::Ready(loaded) if loaded.auth.is_some())
            && !destination.takes_auth_profile
    }

    /// Whether an SSM connection would travel to a server that refuses it.
    fn managed_access_unsupported(&self, destination: &Destination) -> bool {
        matches!(&self.load, Load::Ready(loaded) if loaded.preview.ssm)
            && !destination.takes_managed_access
    }

    /// Sends the copy. The machine's answer decides what the dialog shows.
    pub(crate) fn copy(&mut self, cx: &mut Context<Self>) {
        if !self.can_copy(cx) {
            return;
        }
        let (Some(destination), Load::Ready(loaded), Some(host)) = (
            self.selected_destination(cx),
            &self.load,
            self.panel.read(cx).host(),
        ) else {
            return;
        };
        let name = self.name_on_machine(cx);
        let secrets = loaded.secrets.clone();
        let built = match &loaded.auth {
            Some(auth) => {
                build_copy_op_with_auth_profile(&loaded.source, &name, secrets, auth.clone())
            }
            None => build_copy_op(&loaded.source, &name, secrets),
        };
        let operation = match built {
            Ok(operation) => operation,
            Err(error) => {
                self.report_build_failure(&error, cx);
                return;
            }
        };
        let source_name = loaded.source.profile.name.clone();
        let travelled = Travelled::of(&loaded.preview, loaded.auth.as_ref());
        let request = host.request(&destination.id, operation);
        self.usage = self.app_state.update(cx, |state, _| {
            state.machine_usage(dbflux_core::chrono::Utc::now())
        });
        self.sending = true;
        self.refusal = None;
        cx.notify();

        self.task = Some(cx.spawn(async move |this, cx| {
            let answer = cx.background_executor().spawn(request).await;
            let outcome = match answer {
                Ok(Ok(reply)) => interpret_copy_reply(&reply),
                Ok(Err(error)) => interpret_copy_failure(&error),
                Err(error) => CopyOutcome::Refused {
                    code: LINK_FAILURE.to_string(),
                    message: error.to_string(),
                    file_kind: None,
                },
            };
            this.update(cx, |this, cx| {
                this.finish_copy(&destination, &source_name, &name, travelled, outcome, cx);
            })
            .ok();
        }));
    }

    fn report_build_failure(&mut self, error: &CopyBuildError, cx: &mut Context<Self>) {
        report_error(
            UserFacingError::new(
                ErrorKind::User,
                dbflux_i18n::t!("machines.copy.result.not_sent"),
            )
            .with_cause(error.to_string()),
            cx,
        );
    }

    /// What the machine answered to the copy.
    pub(crate) fn finish_copy(
        &mut self,
        destination: &Destination,
        source_name: &str,
        name: &str,
        travelled: Travelled,
        outcome: CopyOutcome,
        cx: &mut Context<Self>,
    ) {
        self.sending = false;
        let usage = std::mem::replace(
            &mut self.usage,
            dbflux_app::machine_links::MachineUsage::none(),
        );
        match outcome {
            CopyOutcome::Copied {
                warning,
                auth_profile,
                ..
            } => {
                usage.record(dbflux_app::machine_links::MachineFeature::CopyToMachine);
                let toast = if warning.is_some() {
                    Toast::warning(dbflux_i18n::t!("machines.copy.result.durability_title"))
                        .body(travelled.durability_body(&destination.name, auth_profile.as_ref()))
                } else {
                    let body = travelled.body(&destination.name, auth_profile.as_ref());
                    copied_toast(source_name, &destination.name, name, body)
                };
                toast.push(cx);
                self.panel
                    .update(cx, |panel, cx| panel.reload_listing(&destination.id, cx));
                self.close(cx);
                return;
            }
            CopyOutcome::SecretsLocked => {
                self.refusal = Some((destination.id.clone(), Refusal::SecretsLocked));
            }
            CopyOutcome::StoreNotInitialized => {
                self.refusal = Some((destination.id.clone(), Refusal::SecretsLocked));
                report_error(
                    UserFacingError::new(
                        ErrorKind::Config,
                        dbflux_i18n::t!("machines.copy.state.no_store"),
                    )
                    .with_cause(dbflux_i18n::t!("machines.copy.reason.no_store")),
                    cx,
                );
            }
            CopyOutcome::ProxyCaUnsupported => {
                self.refusal = Some((destination.id.clone(), Refusal::ProxyCaUnsupported));
                self.files.pending_scroll = Some(ScrollTarget::RefusedBox);
            }
            CopyOutcome::DriverUnavailable { message } => {
                self.refusal = Some((
                    destination.id.clone(),
                    Refusal::DriverUnavailable { message },
                ));
            }
            CopyOutcome::AuditUnavailable { message } => {
                report_error(
                    UserFacingError::new(
                        ErrorKind::Storage,
                        dbflux_i18n::t!("machines.copy.result.audit_title"),
                    )
                    .with_cause(format!(
                        "{} {message}",
                        dbflux_i18n::t!(
                            "machines.copy.result.audit_body",
                            machine = destination.name.clone()
                        )
                    )),
                    cx,
                );
            }
            CopyOutcome::Unanswered { message } => {
                self.report_no_reply(destination, message, cx);
            }
            CopyOutcome::Refused {
                code,
                message,
                file_kind,
            } if file_kind.is_some()
                || (code == error_code::INVALID_PROFILE && !self.files.chosen.is_empty()) =>
            {
                self.refusal = Some((
                    destination.id.clone(),
                    Refusal::File {
                        kind: file_kind,
                        code,
                        message,
                    },
                ));
                self.files.pending_scroll = Some(ScrollTarget::RefusedBox);
            }
            CopyOutcome::Refused { code, message, .. } => {
                report_error(
                    UserFacingError::new(ErrorKind::Network, refused_title(&code))
                        .with_cause(format!("{code}: {message}")),
                    cx,
                );
            }
        }
        cx.notify();
    }

    /// The machine may have the copy, so its list is read again. A link that
    /// is down reads it when it connects.
    fn report_no_reply(
        &mut self,
        destination: &Destination,
        cause: String,
        cx: &mut Context<Self>,
    ) {
        report_error(
            UserFacingError::new(
                ErrorKind::Network,
                dbflux_i18n::t!(
                    "machines.copy.result.no_reply",
                    machine = destination.name.clone()
                ),
            )
            .with_cause(cause),
            cx,
        );
        self.panel.update(cx, |panel, cx| {
            let connected = panel.host().is_some_and(|host| {
                matches!(
                    host.link_state(&destination.id),
                    Some(LinkState::Connected { .. })
                )
            });
            if connected {
                panel.reload_listing(&destination.id, cx);
            }
        });
    }

    pub(crate) fn cancel(&mut self, cx: &mut Context<Self>) {
        if self.sending {
            return;
        }
        self.close(cx);
    }

    fn close(&mut self, cx: &mut Context<Self>) {
        self.visible = false;
        self.load = Load::Loading;
        self.profile_id = None;
        self.selected = None;
        self.refusal = None;
        self.sending = false;
        self.task = None;
        self.focus.restore(cx);
        cx.emit(CopyMachineEvent::Closed);
        cx.notify();
    }

    /// Whether the answer the dialog is showing belongs to the destination
    /// the user has picked.
    pub(crate) fn refusal_for_selection(&self) -> Option<&Refusal> {
        let (machine_id, refusal) = self.refusal.as_ref()?;
        (self.selected.as_ref() == Some(machine_id)).then_some(refusal)
    }
}
