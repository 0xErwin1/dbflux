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

use std::sync::mpsc::{self, TryRecvError};
use std::time::{Duration, Instant};

use dbflux_app::diagnostics::{DiagnosticProgress, cancelled_result, run_diagnostics};
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    CancelToken, CheckResult, DiagnosticReport, DiagnosticStep, DiagnosticVerdict, LogErr,
};
use dbflux_ui_base::toast::Toast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::{ClipboardItem, Context, Task, Window};

pub(crate) use text::UiReportText;

use super::{ActiveTab, ConnectionManagerWindow, DeferredAction, FormFocus};

/// How often the foreground drains the progress channel while a run is live.
const PROGRESS_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// What the worker sends to the foreground.
enum RunMessage {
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

/// A run that ended, completely or stopped by the user.
pub(super) struct FinishedDiagnostics {
    report: DiagnosticReport,
    stopped: bool,
}

#[derive(Default)]
enum DiagnosticsPhase {
    #[default]
    Idle,
    Running(RunningDiagnostics),
    Finished(FinishedDiagnostics),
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

impl DiagnosticsState {
    pub(super) fn is_running(&self) -> bool {
        matches!(self.phase, DiagnosticsPhase::Running(_))
    }

    pub(super) fn report(&self) -> Option<&DiagnosticReport> {
        match &self.phase {
            DiagnosticsPhase::Finished(finished) => Some(&finished.report),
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
            DiagnosticVerdict::Passed => None,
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
    pub(super) fn show_report(&mut self, report: DiagnosticReport, stopped: bool) {
        self.phase = DiagnosticsPhase::Finished(FinishedDiagnostics { report, stopped });
    }

    #[cfg(test)]
    pub(super) fn show_running(&mut self, profile_name: &str) -> CancelToken {
        let cancel = CancelToken::new();
        self.phase = DiagnosticsPhase::Running(RunningDiagnostics {
            profile_name: profile_name.to_string(),
            driver_name: String::new(),
            cancel: cancel.clone(),
            finished: Vec::new(),
            current: None,
            started: Instant::now(),
        });
        cancel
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
        if self.diagnostics.is_running() {
            return;
        }

        if self.defer_until_secrets_read(DeferredAction::Diagnose) {
            return;
        }

        self.apply_pending_auth_profile(window, cx);
        self.apply_pending_ssm_auth_profile();

        if !self.validate_form(false, cx) {
            cx.notify();
            return;
        }

        let Some(profile) = self.build_profile(cx) else {
            self.validation_errors = vec![dbflux_i18n::t!("form.error.build_profile_failed")];
            cx.notify();
            return;
        };

        let Some(driver) = self.form.selected_driver.clone() else {
            self.validation_errors = vec![dbflux_i18n::t!("form.validation.no_driver_selected")];
            cx.notify();
            return;
        };

        let password = self.form.input_password.read(cx).value().to_string();
        let password = (!password.is_empty()).then(|| SecretString::from(password));
        let ssh_secret = self.get_ssh_secret(cx).map(SecretString::from);

        let cancel = CancelToken::new();
        let profile_name = profile.name.clone();
        let driver_name = driver.metadata().display_name.to_string();
        let input = self.app_state.read(cx).prepare_diagnostics_input(
            profile,
            driver,
            Ok(password),
            ssh_secret,
            cancel.clone(),
        );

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
        });

        let (sender, receiver) = mpsc::channel::<RunMessage>();
        let worker = cx.background_executor().spawn({
            let cancel = cancel.clone();
            async move {
                let progress_sender = sender.clone();
                let report = run_diagnostics(input, &cancel, move |progress| {
                    progress_sender
                        .send(RunMessage::Progress(progress))
                        .log_err();
                });
                sender.send(RunMessage::Finished(report)).log_err();
            }
        });

        self.diagnostics.task = Some(cx.spawn(async move |this, cx| {
            let _worker = worker;

            loop {
                let mut messages = Vec::new();
                let mut disconnected = false;

                loop {
                    match receiver.try_recv() {
                        Ok(message) => messages.push(message),
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            disconnected = true;
                            break;
                        }
                    }
                }

                let window_open = this
                    .update(cx, |this, cx| {
                        for message in messages {
                            match message {
                                RunMessage::Progress(progress) => {
                                    this.apply_diagnostic_progress(progress, cx)
                                }
                                RunMessage::Finished(report) => this.finish_diagnostics(report, cx),
                            }
                        }

                        if disconnected {
                            this.fail_interrupted_diagnostics(cx);
                        }
                    })
                    .is_ok();

                if !window_open {
                    cancel.cancel();
                    return;
                }

                if disconnected {
                    return;
                }

                cx.background_executor().timer(PROGRESS_POLL_INTERVAL).await;
            }
        }));

        cx.notify();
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
        let DiagnosticsPhase::Running(running) = &self.diagnostics.phase else {
            return;
        };

        let stopped = running.cancel.is_cancelled();
        self.diagnostics.phase =
            DiagnosticsPhase::Finished(FinishedDiagnostics { report, stopped });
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

    /// Stops a live run: the finished steps are kept, the step in flight and
    /// the ones not yet started are reported as skipped, and the report shows
    /// at once. The worker is not waited for: a step blocked on the network
    /// ends on its own and closes what it opened, and what it reports after
    /// this is ignored.
    pub(super) fn stop_diagnostics(&mut self, cx: &mut Context<Self>) {
        let DiagnosticsPhase::Running(running) = &self.diagnostics.phase else {
            return;
        };

        running.cancel.cancel();
        let report = running.stopped_report();
        self.diagnostics.phase = DiagnosticsPhase::Finished(FinishedDiagnostics {
            report,
            stopped: true,
        });
        self.keep_diagnostics_focus_valid();
        cx.notify();
    }

    /// Cancels a live run and clears the report, for a form that starts over.
    pub(super) fn reset_diagnostics(&mut self) {
        if let DiagnosticsPhase::Running(running) = &self.diagnostics.phase {
            running.cancel.cancel();
        }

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
    pub(super) fn go_to_authentication(&mut self, cx: &mut Context<Self>) {
        self.active_tab = ActiveTab::Main;
        self.form_focus = FormFocus::User;
        self.normalize_focus_for_state(cx);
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
