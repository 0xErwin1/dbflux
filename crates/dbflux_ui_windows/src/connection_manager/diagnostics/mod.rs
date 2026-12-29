//! The Diagnostics tab of the connection manager: runs the staged, read-only
//! diagnostic of the profile being edited and shows the report beside the form.
//!
//! The run itself lives in `dbflux_app::diagnostics`. This module prepares its
//! input on the foreground, runs it on the background executor, follows its
//! progress through a channel so rows update live, and keeps the last report
//! for the tab badge and for Copy as Markdown.

mod text;
mod view;

#[cfg(test)]
mod tests;

use std::rc::Rc;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender, TryRecvError};
use std::time::{Duration, Instant};

use dbflux_app::diagnostics::{DiagnosticProgress, cancelled_result, run_diagnostics};
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    CancelToken, CheckResult, ConnectionProfile, DbDriver, DiagnosticReport, DiagnosticStep,
    DiagnosticVerdict, LogErr,
};
use dbflux_ui_base::toast::Toast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::{ClipboardItem, Context, Task, Window};

pub(crate) use text::UiReportText;
pub(super) use view::group_scroll_index;

use super::{ActiveTab, ConnectionManagerWindow, DeferredAction, FormFocus, StoredPassword};

/// How often the foreground drains the progress channel while a run is live.
const PROGRESS_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// What the worker sends to the foreground.
pub(super) enum RunMessage {
    Progress(DiagnosticProgress),
    Finished(DiagnosticReport),
}

/// A run in flight: the steps finished so far and the one being worked on.
pub(super) struct RunningDiagnostics {
    profile_name: String,
    driver_name: String,
    cancel: CancelToken,
    finished: Vec<CheckResult>,
    current: Option<DiagnosticStep>,
    started: Instant,
    /// What the worker has sent and the foreground has not applied yet. Stop
    /// drains it so results that were already sent are not lost.
    inbox: Rc<Receiver<RunMessage>>,
}

impl RunningDiagnostics {
    /// What Stop shows without waiting for the worker: the steps that
    /// finished, and every other step skipped.
    fn stopped_report(&self) -> DiagnosticReport {
        let checks = DiagnosticStep::ALL
            .iter()
            .map(|step| {
                self.finished
                    .iter()
                    .find(|result| result.step == *step)
                    .cloned()
                    .unwrap_or_else(|| cancelled_result(*step))
            })
            .collect();

        DiagnosticReport {
            profile_name: self.profile_name.clone(),
            driver_name: self.driver_name.clone(),
            checks,
            total_duration: self.started.elapsed(),
        }
    }

    /// The step the header counts: the one running, else the next to start.
    fn step_number(&self) -> u8 {
        self.current
            .map(DiagnosticStep::number)
            .unwrap_or_else(|| (self.finished.len() + 1).min(DiagnosticStep::ALL.len()) as u8)
    }
}

#[derive(Default)]
enum DiagnosticsPhase {
    #[default]
    Idle,
    Running(RunningDiagnostics),
    /// A run that ended. A stopped run is recognised by its report
    /// ([`DiagnosticVerdict::Stopped`]).
    Finished(DiagnosticReport),
}

/// What the tab trigger shows beside its label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TabBadge {
    /// The last report failed.
    Failed,
    /// The last report is degraded: warnings plus limited checks.
    Attention(usize),
}

#[derive(Default)]
pub(super) struct DiagnosticsState {
    phase: DiagnosticsPhase,
    /// Follows the worker's progress; dropping it with the window ends the
    /// foreground loop, which then cancels the run.
    task: Option<Task<()>>,
}

impl Drop for DiagnosticsState {
    /// A run must not outlive the window that shows it: the worker checks the
    /// token between steps, and nobody is left to read what it finds.
    fn drop(&mut self) {
        if let DiagnosticsPhase::Running(running) = &self.phase {
            running.cancel.cancel();
        }
    }
}

impl DiagnosticsState {
    pub(super) fn is_running(&self) -> bool {
        matches!(self.phase, DiagnosticsPhase::Running(_))
    }

    pub(super) fn report(&self) -> Option<&DiagnosticReport> {
        match &self.phase {
            DiagnosticsPhase::Finished(report) => Some(report),
            _ => None,
        }
    }

    pub(super) fn tab_badge(&self) -> Option<TabBadge> {
        let report = self.report()?;

        match report.verdict() {
            DiagnosticVerdict::Failed => Some(TabBadge::Failed),
            DiagnosticVerdict::Degraded => {
                let counts = report.counts();
                Some(TabBadge::Attention(counts.warning + counts.limited))
            }
            DiagnosticVerdict::Passed | DiagnosticVerdict::Stopped => None,
        }
    }

    /// Whether the Authentication step of the shown report failed, which is
    /// when the report offers a way to the credentials.
    fn authentication_failed(&self) -> bool {
        self.report().is_some_and(|report| {
            report.checks.iter().any(|check| {
                check.step == DiagnosticStep::Authentication
                    && check.outcome == dbflux_core::CheckOutcome::Failed
            })
        })
    }

    #[cfg(test)]
    pub(super) fn show_report(&mut self, report: DiagnosticReport) {
        self.phase = DiagnosticsPhase::Finished(report);
    }

    #[cfg(test)]
    pub(super) fn show_running(&mut self, profile_name: &str) -> CancelToken {
        self.show_running_with_inbox(profile_name).0
    }

    /// Like [`Self::show_running`], and hands back the sending end of the
    /// run's inbox, so a test can play the worker.
    #[cfg(test)]
    pub(super) fn show_running_with_inbox(
        &mut self,
        profile_name: &str,
    ) -> (CancelToken, Sender<RunMessage>) {
        let cancel = CancelToken::new();
        let (sender, receiver) = mpsc::channel();
        self.phase = DiagnosticsPhase::Running(RunningDiagnostics {
            profile_name: profile_name.to_string(),
            driver_name: String::new(),
            cancel: cancel.clone(),
            finished: Vec::new(),
            current: None,
            started: Instant::now(),
            inbox: Rc::new(receiver),
        });
        (cancel, sender)
    }
}

impl ConnectionManagerWindow {
    /// Opens the Diagnostics tab and starts a run for the profile this window
    /// edits, as the failed-connection entry points do right after creating
    /// the window with [`ConnectionManagerWindow::new_for_edit`].
    ///
    /// The run waits for the keyring read of an edited profile, so it is safe
    /// to call straight after construction. A run already in flight is left
    /// alone, and a form that fails validation stays on its errors.
    pub fn open_diagnostics(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.active_tab = ActiveTab::Diagnostics;
        self.form_focus = FormFocus::Name;
        self.start_diagnostics(window, cx);
    }

    /// Validates and builds the profile like Test connection does, switches to
    /// the Diagnostics tab and runs the diagnostic. Ignored while one runs.
    pub(super) fn start_diagnostics(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.on_machine() {
            return;
        }
        if self.diagnostics.is_running() {
            return;
        }

        if self.defer_until_secrets_read(DeferredAction::Diagnose) {
            return;
        }

        if self.reread_unreadable_password(window, cx) {
            return;
        }

        let Some(prepared) = self.prepare_diagnostics(window, cx) else {
            return;
        };

        let cancel = CancelToken::new();
        let profile_name = prepared.profile.name.clone();
        let driver_name = prepared.driver.metadata().display_name.to_string();
        let input = self.app_state.read(cx).prepare_diagnostics_input(
            prepared.profile,
            prepared.driver,
            prepared.password,
            prepared.ssh_secret,
            cancel.clone(),
        );

        let (sender, receiver) = mpsc::channel::<RunMessage>();
        let inbox = Rc::new(receiver);

        self.validation_errors.clear();
        self.active_tab = ActiveTab::Diagnostics;
        self.form_focus = FormFocus::DiagStop;
        self.diagnostics.phase = DiagnosticsPhase::Running(RunningDiagnostics {
            profile_name,
            driver_name,
            cancel: cancel.clone(),
            finished: Vec::new(),
            current: None,
            started: Instant::now(),
            inbox: inbox.clone(),
        });

        let worker = spawn_diagnostics_worker(input, cancel.clone(), sender, cx);
        self.diagnostics.task = Some(self.follow_diagnostics(worker, inbox, cancel, cx));

        cx.notify();
    }

    /// The keyring may have been unlocked since the form first failed to read
    /// the saved password, so a run reads it again before using the
    /// `Unreadable` state. Returns true while that read is pending: the run
    /// is deferred behind it and starts once it is applied. A read that fails
    /// again leaves the state `Unreadable`, and the run reports it.
    fn reread_unreadable_password(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        if self.diagnostics_reread_keyring
            || self.form.stored_password != StoredPassword::Unreadable
            || !self.form.input_password.read(cx).value().is_empty()
        {
            return false;
        }

        let Some(profile_id) = self.editing_profile_id.or(self.saved_new_profile_id) else {
            return false;
        };
        let Some(profile) = self
            .app_state
            .read(cx)
            .profiles()
            .iter()
            .find(|profile| profile.id == profile_id)
            .cloned()
        else {
            return false;
        };

        self.diagnostics_reread_keyring = true;
        self.start_secrets_read(&profile, None, true, window, cx);
        self.defer_until_secrets_read(DeferredAction::Diagnose)
    }

    /// Applies what the form needs before a run (pending profile pickers,
    /// validation) and collects the profile, the driver and the credentials
    /// the form already holds in memory. Nothing here reads the keyring: the
    /// tunnel and proxy credentials are read by the run itself, on its own
    /// thread.
    fn prepare_diagnostics(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<PreparedDiagnostics> {
        self.apply_pending_auth_profile(window, cx);
        self.apply_pending_ssm_auth_profile();

        if !self.validate_form(false, cx) {
            cx.notify();
            return None;
        }

        let Some(profile) = self.build_profile(cx) else {
            self.validation_errors = vec![dbflux_i18n::t!("form.error.build_profile_failed")];
            cx.notify();
            return None;
        };

        let Some(driver) = self.form.selected_driver.clone() else {
            self.validation_errors = vec![dbflux_i18n::t!("form.validation.no_driver_selected")];
            cx.notify();
            return None;
        };

        let password = self.diagnostics_password(&profile, &driver, cx);
        let ssh_secret = self.get_ssh_secret(cx).map(SecretString::from);

        Some(PreparedDiagnostics {
            profile,
            driver,
            password,
            ssh_secret,
        })
    }

    /// The password the run signs in with: what the field holds, else none.
    /// A saved password the keyring refused to give back is not "no
    /// password": it reaches the run as an error, so Configuration fails on
    /// the real cause instead of Authentication failing without it. A
    /// password typed into the field replaces the unreadable one.
    fn diagnostics_password(
        &self,
        profile: &ConnectionProfile,
        driver: &Arc<dyn DbDriver>,
        cx: &Context<Self>,
    ) -> Result<Option<SecretString>, String> {
        let entered = self.form.input_password.read(cx).value().to_string();

        if !entered.is_empty() {
            return Ok(Some(SecretString::from(entered)));
        }

        if self.form.stored_password == StoredPassword::Unreadable
            && driver.requires_password()
            && dbflux_core::password_lives_in_keyring(profile)
        {
            return Err(dbflux_i18n::t!(
                "connection_diagnostics.error.password_unreadable"
            ));
        }

        Ok(None)
    }

    /// Follows the worker's progress on the foreground: rows update live, and
    /// the run is cancelled if the window goes away first.
    fn follow_diagnostics(
        &self,
        worker: Task<()>,
        inbox: Rc<Receiver<RunMessage>>,
        cancel: CancelToken,
        cx: &mut Context<Self>,
    ) -> Task<()> {
        cx.spawn(async move |this, cx| {
            let _worker = worker;

            loop {
                let Ok(disconnected) =
                    this.update(cx, |this, cx| this.pump_diagnostics(&inbox, cx))
                else {
                    cancel.cancel();
                    return;
                };

                if disconnected {
                    return;
                }

                cx.background_executor().timer(PROGRESS_POLL_INTERVAL).await;
            }
        })
    }

    /// Applies everything the worker has sent. True when the worker is gone.
    fn pump_diagnostics(&mut self, inbox: &Receiver<RunMessage>, cx: &mut Context<Self>) -> bool {
        let disconnected = self.apply_pending_run_messages(inbox, cx);

        if disconnected {
            self.fail_interrupted_diagnostics(cx);
        }

        disconnected
    }

    fn apply_pending_run_messages(
        &mut self,
        inbox: &Receiver<RunMessage>,
        cx: &mut Context<Self>,
    ) -> bool {
        let (messages, disconnected) = drain_run_messages(inbox);

        for message in messages {
            match message {
                RunMessage::Progress(progress) => self.apply_diagnostic_progress(progress, cx),
                RunMessage::Finished(report) => self.finish_diagnostics(report, cx),
            }
        }

        disconnected
    }

    fn apply_diagnostic_progress(&mut self, progress: DiagnosticProgress, cx: &mut Context<Self>) {
        let DiagnosticsPhase::Running(running) = &mut self.diagnostics.phase else {
            return;
        };

        match progress {
            DiagnosticProgress::StepStarted(step) => running.current = Some(step),
            DiagnosticProgress::StepFinished(result) => {
                running.current = None;
                running.finished.push(result);
            }
        }

        cx.notify();
    }

    fn finish_diagnostics(&mut self, report: DiagnosticReport, cx: &mut Context<Self>) {
        if !self.diagnostics.is_running() {
            return;
        }

        self.diagnostics.phase = DiagnosticsPhase::Finished(report);
        self.keep_diagnostics_focus_valid();
        cx.notify();
    }

    /// The worker ended without a report (it panicked): the run is over, so
    /// the tab goes back to idle and the user is told.
    fn fail_interrupted_diagnostics(&mut self, cx: &mut Context<Self>) {
        if !self.diagnostics.is_running() {
            return;
        }

        self.diagnostics.phase = DiagnosticsPhase::Idle;
        self.keep_diagnostics_focus_valid();
        report_error(
            UserFacingError::new(
                ErrorKind::Driver,
                dbflux_i18n::t!("connection_diagnostics.error.interrupted"),
            ),
            cx,
        );
        cx.notify();
    }

    /// Stops a live run: what the worker had already sent is kept, the step in
    /// flight and the ones not yet started are reported as stopped, and the
    /// report shows at once. The worker is not waited for: a step blocked on
    /// the network ends on its own and closes what it opened, and what it
    /// reports after this is ignored.
    pub(super) fn stop_diagnostics(&mut self, cx: &mut Context<Self>) {
        let DiagnosticsPhase::Running(running) = &self.diagnostics.phase else {
            return;
        };

        let inbox = running.inbox.clone();
        self.apply_pending_run_messages(&inbox, cx);

        // The worker may have delivered its report while the inbox drained.
        let DiagnosticsPhase::Running(running) = &self.diagnostics.phase else {
            return;
        };

        running.cancel.cancel();
        let report = running.stopped_report();
        self.diagnostics.phase = DiagnosticsPhase::Finished(report);
        self.keep_diagnostics_focus_valid();
        cx.notify();
    }

    /// Clears the report for a form that starts over; dropping the old state
    /// cancels a live run.
    pub(super) fn reset_diagnostics(&mut self) {
        self.diagnostics = DiagnosticsState::default();
    }

    /// Copies the shown report as redacted Markdown and says so.
    pub(super) fn copy_diagnostics_markdown(&mut self, cx: &mut Context<Self>) {
        let Some(report) = self.diagnostics.report() else {
            return;
        };

        let markdown = report.to_markdown(&UiReportText);
        cx.write_to_clipboard(ClipboardItem::new_string(markdown));
        Toast::success(dbflux_i18n::t!("connection_diagnostics.copied")).push(cx);
    }

    /// Takes the user to the fields that hold the credentials.
    ///
    /// In URI mode the User field is disabled and the credentials live in the
    /// URI, so the cursor lands on the URI field instead.
    pub(super) fn go_to_authentication(&mut self, cx: &mut Context<Self>) {
        self.active_tab = ActiveTab::Main;
        self.form_focus = if self.main_nav_state(cx).uri_mode_active {
            FormFocus::Host
        } else {
            FormFocus::User
        };
        self.normalize_focus_for_state(cx);
        self.scroll_to_focused();
        cx.notify();
    }

    /// The buttons of the tab the keyboard ring reaches, in visual order.
    pub(super) fn diagnostics_stops(&self) -> Vec<FormFocus> {
        let mut stops = vec![FormFocus::Name];

        match &self.diagnostics.phase {
            DiagnosticsPhase::Idle => {}
            DiagnosticsPhase::Running(_) => stops.push(FormFocus::DiagStop),
            DiagnosticsPhase::Finished(_) => {
                stops.extend([FormFocus::DiagCopy, FormFocus::DiagRunAgain]);
                if self.diagnostics.authentication_failed() {
                    stops.push(FormFocus::DiagGoToAuth);
                }
            }
        }

        stops.extend([
            FormFocus::TestConnection,
            FormFocus::Diagnose,
            FormFocus::Save,
        ]);
        stops
    }

    /// The Diagnostics stop after (or before) the cursor, wrapping.
    pub(super) fn step_diagnostics_stop(&self, forward: bool) -> FormFocus {
        let stops = self.diagnostics_stops();
        let count = stops.len();

        let next = match stops.iter().position(|stop| *stop == self.form_focus) {
            Some(index) if forward => (index + 1) % count,
            Some(index) => (index + count - 1) % count,
            None => 0,
        };

        stops.get(next).copied().unwrap_or(FormFocus::Name)
    }

    /// A button focused while the run changed can vanish (Stop once the
    /// report is in); the cursor falls back to the field it came from.
    pub(super) fn keep_diagnostics_focus_valid(&mut self) {
        if self.active_tab != ActiveTab::Diagnostics {
            return;
        }

        let is_diagnostics_stop = matches!(
            self.form_focus,
            FormFocus::DiagStop
                | FormFocus::DiagCopy
                | FormFocus::DiagRunAgain
                | FormFocus::DiagGoToAuth
        );

        if is_diagnostics_stop && !self.diagnostics_stops().contains(&self.form_focus) {
            self.form_focus = FormFocus::Name;
        }
    }

    /// Enter on a focused Diagnostics stop.
    pub(super) fn activate_diagnostics_stop(
        &mut self,
        focus: FormFocus,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        match focus {
            FormFocus::Diagnose | FormFocus::DiagRunAgain => self.start_diagnostics(window, cx),
            FormFocus::DiagStop => self.stop_diagnostics(cx),
            FormFocus::DiagCopy => self.copy_diagnostics_markdown(cx),
            FormFocus::DiagGoToAuth => self.go_to_authentication(cx),
            _ => {}
        }
    }
}

/// What a run needs from the form, before the app prepares its input.
struct PreparedDiagnostics {
    profile: ConnectionProfile,
    driver: Arc<dyn DbDriver>,
    password: Result<Option<SecretString>, String>,
    ssh_secret: Option<SecretString>,
}

/// Runs the diagnostic on the background executor, sending its progress and
/// then its report through `sender`.
fn spawn_diagnostics_worker(
    input: dbflux_app::diagnostics::DiagnosticsInput,
    cancel: CancelToken,
    sender: Sender<RunMessage>,
    cx: &mut Context<ConnectionManagerWindow>,
) -> Task<()> {
    cx.background_executor().spawn(async move {
        let progress_sender = sender.clone();
        let report = run_diagnostics(input, &cancel, move |progress| {
            progress_sender
                .send(RunMessage::Progress(progress))
                .log_err();
        });
        sender.send(RunMessage::Finished(report)).log_err();
    })
}

/// Everything waiting in the inbox, and whether the worker has hung up.
fn drain_run_messages(inbox: &Receiver<RunMessage>) -> (Vec<RunMessage>, bool) {
    let mut messages = Vec::new();

    loop {
        match inbox.try_recv() {
            Ok(message) => messages.push(message),
            Err(TryRecvError::Empty) => return (messages, false),
            Err(TryRecvError::Disconnected) => return (messages, true),
        }
    }
}
