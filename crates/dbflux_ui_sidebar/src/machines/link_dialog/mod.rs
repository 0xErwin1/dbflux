//! The "Link a machine" wizard (02, 07): the machine form, then the host key
//! step where the user types the fingerprint they read on the server's
//! console back. Nothing is pinned until it matches.
//!
//! The record has to exist before the key can be fetched (the core's
//! enrollment starts from a stored machine), so the wizard saves it when the
//! host key is requested and removes it again when the dialog ends without a
//! pin: Back, Cancel, Esc and a failed scan all leave nothing behind.

mod view;

use std::collections::HashMap;

use dbflux_app::machine_links::MachinesHost;
use dbflux_components::controls::{InputEvent, InputState};
use dbflux_components::modals::ModalFocus;
use dbflux_machine_link::{
    DEFAULT_REMOTE_SOCKET, EnrollmentError, InvalidRecord, LinksError, MachineRecord, NewMachine,
    PendingEnrollment, StoreError,
};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use gpui::prelude::*;
use gpui::{Context, Entity, EventEmitter, Focusable, Subscription, Task, Window};

use super::failure::{
    Failure, FormField, enrollment_failure, field_of, links_failure, record_failure,
};
use super::panel::MachinesPanel;

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    Machine,
    /// Waiting for `ssh-keyscan`.
    Fetching,
    HostKey,
    /// Enrolling an existing machine whose scan failed: there is no form to
    /// go back to, only a retry.
    ScanFailed,
}

/// What the dialog is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// A new machine: the form comes first and the record is the dialog's.
    New,
    /// A machine that is already listed but has no pin.
    Enroll,
}

/// What a finished scan brings back to the dialog.
pub(crate) enum ScanOutcome {
    Ready(Box<PendingEnrollment>),
    Refused(LinksError),
    Failed(EnrollmentError),
}

/// Emitted when the dialog closes, whatever the way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinkMachineClosed;

pub struct LinkMachineDialog {
    panel: Entity<MachinesPanel>,
    visible: bool,
    focus: ModalFocus,
    mode: Mode,
    step: Step,
    name: Entity<InputState>,
    host: Entity<InputState>,
    port: Entity<InputState>,
    user: Entity<InputState>,
    identity: Entity<InputState>,
    socket: Entity<InputState>,
    typed: Entity<InputState>,
    field_errors: HashMap<FormField, String>,
    banner: Option<Failure>,
    /// The machine being enrolled: the stored one, or the unsaved one whose
    /// key was fetched.
    machine: Option<MachineRecord>,
    /// The fields of a new machine, kept to ask for its key again.
    new_fields: Option<NewMachine>,
    pending: Option<PendingEnrollment>,
    /// The fingerprint the server presented.
    presented: String,
    typed_error: Option<String>,
    busy: bool,
    /// The typed fingerprint is being committed. Dismissing now would drop
    /// the task that refreshes the panel after the pin is written.
    committing: bool,
    task: Option<Task<()>>,
    _subscriptions: Vec<Subscription>,
}

impl EventEmitter<LinkMachineClosed> for LinkMachineDialog {}

impl LinkMachineDialog {
    pub fn new(panel: Entity<MachinesPanel>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let input = |placeholder: String, window: &mut Window, cx: &mut Context<Self>| {
            cx.new(|cx| InputState::new(window, cx).placeholder(placeholder))
        };
        let name = input("vps-agents".to_string(), window, cx);
        let host = input("203.0.113.42".to_string(), window, cx);
        let port = input("22".to_string(), window, cx);
        let user = input("dbflux-operator".to_string(), window, cx);
        let identity = input("/home/you/id_ed25519".to_string(), window, cx);
        let socket = input(DEFAULT_REMOTE_SOCKET.to_string(), window, cx);
        let typed = input(
            dbflux_i18n::t!("machines.host_key.typed_placeholder"),
            window,
            cx,
        );

        let mut subscriptions = Vec::new();
        for state in [&name, &host, &port, &user, &identity, &socket, &typed] {
            subscriptions.push(cx.observe(state, |_, _, cx| cx.notify()));
        }
        subscriptions.push(cx.subscribe(&typed, |this, _, event: &InputEvent, cx| {
            if matches!(event, InputEvent::PressEnter { .. }) {
                this.confirm(cx);
            }
        }));

        Self {
            panel,
            visible: false,
            focus: ModalFocus::new(cx),
            mode: Mode::New,
            step: Step::Machine,
            name,
            host,
            port,
            user,
            identity,
            socket,
            typed,
            field_errors: HashMap::new(),
            banner: None,
            machine: None,
            new_fields: None,
            pending: None,
            presented: String::new(),
            typed_error: None,
            busy: false,
            committing: false,
            task: None,
            _subscriptions: subscriptions,
        }
    }

    pub fn is_visible(&self) -> bool {
        self.visible
    }

    #[cfg(test)]
    pub(crate) fn step(&self) -> Step {
        self.step
    }

    /// Opens the wizard on an empty machine form.
    pub fn open_new(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.reset(Mode::New);
        for state in [
            &self.name,
            &self.host,
            &self.user,
            &self.identity,
            &self.typed,
        ] {
            state.update(cx, |state, cx| state.set_value("", window, cx));
        }
        self.port
            .update(cx, |state, cx| state.set_value("22", window, cx));
        self.socket.update(cx, |state, cx| {
            state.set_value(DEFAULT_REMOTE_SOCKET, window, cx)
        });
        let first = self.name.read(cx).focus_handle(cx);
        self.focus.focus(Some(&first), window, cx);
        cx.notify();
    }

    /// Opens the host key step for a listed machine that has no pin.
    pub fn open_enroll(&mut self, machine_id: &str, window: &mut Window, cx: &mut Context<Self>) {
        let Some(record) = self.panel.read(cx).record(machine_id).cloned() else {
            return;
        };
        self.reset(Mode::Enroll);
        self.typed
            .update(cx, |state, cx| state.set_value("", window, cx));
        self.machine = Some(record);
        self.focus.focus_on_next_render();
        self.scan_existing(cx);
        cx.notify();
    }

    fn reset(&mut self, mode: Mode) {
        self.task = None;
        self.mode = mode;
        self.step = Step::Machine;
        self.visible = true;
        self.field_errors.clear();
        self.banner = None;
        self.machine = None;
        self.new_fields = None;
        self.pending = None;
        self.presented.clear();
        self.typed_error = None;
        self.busy = false;
        self.committing = false;
    }

    /// Reads the form. A refused field is marked and nothing else happens.
    fn collect_fields(&mut self, cx: &mut Context<Self>) -> Option<NewMachine> {
        self.field_errors.clear();
        let text = |state: &Entity<InputState>, cx: &Context<Self>| {
            state.read(cx).value().trim().to_string()
        };
        let port_text = text(&self.port, cx);
        let identity = text(&self.identity, cx);

        let Ok(port) = port_text.parse::<u16>() else {
            let refused = InvalidRecord {
                field: "port",
                reason: "must be a number from 1 to 65535",
            };
            self.field_errors
                .insert(FormField::Port, refused.to_string());
            cx.notify();
            return None;
        };

        Some(NewMachine {
            display_name: text(&self.name, cx),
            host: text(&self.host, cx),
            port,
            user: text(&self.user, cx),
            identity_file: (!identity.is_empty()).then(|| identity.into()),
            remote_socket_path: text(&self.socket, cx),
        })
    }

    /// Step 1 → 2: saves the machine and asks the server for its host key.
    pub(crate) fn read_host_key(&mut self, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        if self.mode == Mode::Enroll {
            self.scan_existing(cx);
            return;
        }
        let Some(fields) = self.collect_fields(cx) else {
            return;
        };
        let Some(host) = self.panel.read(cx).host() else {
            self.show_unavailable(cx);
            return;
        };
        self.begin_fetching(cx);
        self.new_fields = Some(fields.clone());

        self.task = Some(cx.spawn(async move |this, cx| {
            let outcome = match scan_new(&host, fields).await {
                Ok(pending) => ScanOutcome::Ready(Box::new(pending)),
                Err(NewScanError::Refused(error)) => ScanOutcome::Refused(error),
                Err(NewScanError::Failed(error)) => ScanOutcome::Failed(error),
            };
            this.update(cx, |this, cx| this.finish_scan(outcome, cx))
                .ok();
        }));
    }

    /// Linked machines cannot run here (for instance the pin directory is not
    /// safe for `ssh`): say why instead of doing nothing.
    fn show_unavailable(&mut self, cx: &mut Context<Self>) {
        let reason = self
            .panel
            .read(cx)
            .unavailable_reason()
            .unwrap_or_default()
            .to_string();
        let failure = Failure::new("machines.failure.unavailable.title", None, reason);
        record_failure(&failure, ErrorKind::Config, cx);
        self.banner = Some(failure);
        cx.notify();
    }

    fn scan_existing(&mut self, cx: &mut Context<Self>) {
        let (Some(host), Some(record)) = (self.panel.read(cx).host(), self.machine.clone()) else {
            self.show_unavailable(cx);
            return;
        };
        self.begin_fetching(cx);
        self.task = Some(cx.spawn(async move |this, cx| {
            let outcome = match scan(&host, record.id()).await {
                Ok(pending) => ScanOutcome::Ready(Box::new(pending)),
                Err(error) => ScanOutcome::Failed(error),
            };
            this.update(cx, |this, cx| this.finish_scan(outcome, cx))
                .ok();
        }));
    }

    fn begin_fetching(&mut self, cx: &mut Context<Self>) {
        self.step = Step::Fetching;
        self.busy = true;
        self.banner = None;
        self.typed_error = None;
        cx.notify();
    }

    pub(crate) fn finish_scan(&mut self, outcome: ScanOutcome, cx: &mut Context<Self>) {
        self.busy = false;
        match outcome {
            ScanOutcome::Ready(pending) => {
                self.presented = pending.fingerprint().to_string();
                self.machine = Some(pending.machine().clone());
                self.pending = Some(*pending);
                self.step = Step::HostKey;
            }
            ScanOutcome::Refused(error) => {
                self.step = Step::Machine;
                match field_of(&error) {
                    Some(field) => {
                        self.field_errors.insert(field, error.to_string());
                    }
                    None => {
                        let failure = links_failure(&error);
                        record_failure(&failure, ErrorKind::Storage, cx);
                        self.banner = Some(failure);
                    }
                }
            }
            ScanOutcome::Failed(error) => {
                let failure = enrollment_failure(&error);
                record_failure(&failure, ErrorKind::Network, cx);
                self.banner = Some(failure);
                self.step = match self.mode {
                    Mode::New => Step::Machine,
                    Mode::Enroll => Step::ScanFailed,
                };
            }
        }
        cx.notify();
    }

    /// Step 2 → pinned: the typed fingerprint goes to the core, which writes
    /// the pin only when it equals the presented one. A failure consumes the
    /// enrollment, so the key is asked for again and shown again.
    pub(crate) fn confirm(&mut self, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        match self.step {
            Step::Machine | Step::ScanFailed => return self.read_host_key(cx),
            Step::Fetching => return,
            Step::HostKey => {}
        }
        let (Some(host), Some(pending)) = (self.panel.read(cx).host(), self.pending.take()) else {
            return;
        };
        let typed = self.typed.read(cx).value().to_string();
        let machine_id = pending.machine().id().to_string();
        let new_fields = self.new_fields.clone();
        self.busy = true;
        self.committing = true;
        self.banner = None;
        self.typed_error = None;
        cx.notify();

        self.task = Some(cx.spawn(async move |this, cx| {
            let confirmed = match host.confirm_enrollment(pending, typed).await {
                Ok(result) => result,
                Err(error) => {
                    report_error_async(
                        UserFacingError::new(ErrorKind::Storage, error.to_string()),
                        cx,
                    );
                    this.update(cx, |this, cx| this.close(cx)).ok();
                    return;
                }
            };
            match confirmed {
                Ok(_) => {
                    this.update(cx, |this, cx| {
                        this.panel.update(cx, |panel, cx| panel.refresh(cx));
                        this.finish(cx);
                    })
                    .ok();
                }
                Err(error) => {
                    let rescan = match new_fields {
                        Some(fields) => {
                            scan_new(&host, fields).await.map_err(|error| match error {
                                NewScanError::Refused(error) => {
                                    EnrollmentError::Store(StoreError(error.to_string()))
                                }
                                NewScanError::Failed(error) => error,
                            })
                        }
                        None => scan(&host, &machine_id).await,
                    };
                    this.update(cx, |this, cx| this.confirm_failed(error, rescan, cx))
                        .ok();
                }
            }
        }));
    }

    pub(crate) fn confirm_failed(
        &mut self,
        error: EnrollmentError,
        rescan: Result<PendingEnrollment, EnrollmentError>,
        cx: &mut Context<Self>,
    ) {
        self.busy = false;
        self.committing = false;
        let mut failure = enrollment_failure(&error);
        // A wrong fingerprint is the user's to fix; anything else broke.
        if !matches!(error, EnrollmentError::NotConfirmed(_)) {
            record_failure(&failure, ErrorKind::Storage, cx);
        }
        self.typed_error = failure.field_error.clone();
        match rescan {
            Ok(pending) => {
                self.presented = pending.fingerprint().to_string();
                self.pending = Some(pending);
            }
            Err(error) => {
                let rescan_failure = enrollment_failure(&error);
                record_failure(&rescan_failure, ErrorKind::Network, cx);
                // The confirmation failure keeps its guidance; the rescan's
                // message follows it, so both reasons stay on screen.
                failure.detail = format!("{}\n{}", failure.detail, rescan_failure.detail);
                self.step = Step::ScanFailed;
            }
        }
        self.banner = Some(failure);
        cx.notify();
    }

    /// Back from the host key step: the form is as the user left it and
    /// nothing was stored.
    pub(crate) fn back(&mut self, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        self.pending = None;
        self.banner = None;
        self.typed_error = None;
        if self.mode == Mode::Enroll {
            return self.cancel(cx);
        }
        self.machine = None;
        self.step = Step::Machine;
        cx.notify();
    }

    /// Esc, Cancel and the close button. Nothing was stored, so nothing is
    /// undone.
    pub(crate) fn cancel(&mut self, cx: &mut Context<Self>) {
        if self.committing {
            return;
        }
        self.pending = None;
        self.close(cx);
    }

    /// Closes after a pin was written; nothing to discard.
    fn finish(&mut self, cx: &mut Context<Self>) {
        self.machine = None;
        self.close(cx);
    }

    fn close(&mut self, cx: &mut Context<Self>) {
        self.visible = false;
        self.busy = false;
        self.committing = false;
        self.task = None;
        self.focus.restore(cx);
        cx.emit(LinkMachineClosed);
        cx.notify();
    }

    #[cfg(test)]
    pub(crate) fn show_host_key_for_test(&mut self, presented: &str, cx: &mut Context<Self>) {
        self.presented = presented.to_string();
        self.step = Step::HostKey;
        self.visible = true;
        cx.notify();
    }
}

/// Fetches the machine's host key on the host's runtime.
async fn scan(host: &MachinesHost, machine_id: &str) -> Result<PendingEnrollment, EnrollmentError> {
    let unexpected = |reason: String| EnrollmentError::Store(StoreError(reason));
    match host.begin_enrollment(machine_id).await {
        Ok(Ok(pending)) => Ok(pending),
        Ok(Err(LinksError::Enrollment(error))) => Err(error),
        Ok(Err(LinksError::UnknownMachine)) => Err(EnrollmentError::UnknownMachine),
        Ok(Err(other)) => Err(unexpected(other.to_string())),
        Err(error) => Err(unexpected(error.to_string())),
    }
}

/// Why the key of a new machine could not be fetched.
enum NewScanError {
    /// A field was refused before anything was scanned.
    Refused(LinksError),
    Failed(EnrollmentError),
}

/// Fetches the key of a machine that is not stored, on the host's runtime.
async fn scan_new(
    host: &MachinesHost,
    fields: NewMachine,
) -> Result<PendingEnrollment, NewScanError> {
    let unexpected =
        |reason: String| NewScanError::Failed(EnrollmentError::Store(StoreError(reason)));
    match host.begin_new_enrollment(fields).await {
        Ok(Ok(pending)) => Ok(pending),
        Ok(Err(LinksError::Enrollment(error))) => Err(NewScanError::Failed(error)),
        Ok(Err(error @ LinksError::Invalid(_))) => Err(NewScanError::Refused(error)),
        Ok(Err(other)) => Err(unexpected(other.to_string())),
        Err(error) => Err(unexpected(error.to_string())),
    }
}
