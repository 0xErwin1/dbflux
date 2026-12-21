//! Starting, interrupting and finishing a script run. The engine blocks in
//! `Connection::execute`, so it runs on the background executor; the wizard
//! follows it through the shared progress counter, like every other run.

use std::sync::{Arc, PoisonError};

use dbflux_core::{
    CancelToken, Connection, DbError, ExecutionSessionScope, TaskId, TaskKind, TaskTarget,
    observability::EventRecord,
};
use dbflux_transfer::sql_script::{
    RunOptions, ScriptError, ScriptProgress, ScriptReport, SqlScript, run_script,
};
use dbflux_ui_base::app_state_entity::{AppStateChanged, AppStateEntity};
use dbflux_ui_base::toast::Toast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::*;

use super::super::{ImportWizard, RunTaskAction, WizardStep};
use super::audit::{AuditTarget, RunFacts, record_events, run_events, session_open_failure_events};
use super::interrupt::{InterruptSlot, ScopedConnection, current};
use super::messages::{
    DoneView, ScriptResolution, resolve_script_outcome_at, resolve_session_open_failure,
};
use super::options::ConnectionRules;
use crate::progress_forwarding::spawn_task_progress_forwarder;

/// Everything the worker and the finishing step need, captured when the run
/// starts so they do not read the wizard again.
struct RunPlan {
    /// The profile's connection. The run uses an isolated session of it when
    /// the driver offers one.
    connection: Arc<dyn Connection>,
    interrupt: InterruptSlot,
    script: Arc<dbflux_transfer::sql_script::SqlScript>,
    options: dbflux_transfer::sql_script::RunOptions,
    transaction_offered: bool,
    snippet: Arc<std::sync::Mutex<String>>,
    audit: AuditTarget,
    facts: RunFacts,
    /// The classes of the script's statements, which the environment rule
    /// decides on.
    script_classes: Vec<(dbflux_core::ExecutionClassification, usize)>,
}

impl ImportWizard {
    /// "Run script" on Confirm. The wizard enters `Running` only once the
    /// run's task and cancel token exist, so Cancel Run always has a token to
    /// trip; when the run cannot start it returns to Configure.
    pub(in crate::import_wizard) fn run_script_confirmed(&mut self, cx: &mut Context<Self>) {
        if self.step != WizardStep::Confirm {
            return;
        }
        let Some(plan) = self.script_run_plan(cx) else {
            report_error(
                UserFacingError::new(
                    ErrorKind::Storage,
                    dbflux_i18n::t!("document.import_wizard.error.no_connection"),
                ),
                cx,
            );
            self.return_to_configure();
            cx.notify();
            return;
        };

        let classes: Vec<_> = plan
            .script_classes
            .iter()
            .map(|(class, _)| *class)
            .collect();
        let allowed = self.profile_id.is_none_or(|profile_id| {
            crate::data_grid_panel::environment_write::environment_allows_classes(
                &self.app_state,
                profile_id,
                &classes,
                &plan.facts.file_name,
                cx,
            )
        });
        if !allowed {
            self.return_to_configure();
            cx.notify();
            return;
        }

        let (task_id, cancel_token) = self.begin_script_task(cx);
        self.step = WizardStep::Running;
        self.spawn_script_run(plan, task_id, cancel_token, cx);
        cx.notify();
    }

    fn script_run_plan(&self, cx: &App) -> Option<RunPlan> {
        let connection = self.resolve_connection(cx)?;
        let flow = self.script.as_ref()?;
        // The profile can change while the wizard is open, so the rules are
        // read again from the connection the run will use.
        let rules = ConnectionRules::of(
            connection.as_ref(),
            self.profile_is_read_only(cx),
            flow.summary.transaction_control.as_ref(),
        );
        let options = flow.options.run_options(&rules);
        let audit = self.audit_target(&connection, cx);

        Some(RunPlan {
            facts: RunFacts {
                file_name: flow.file_name(),
                options,
                statements: flow.summary.statement_count,
                destructive_statements: flow.summary.destructive_count,
            },
            script_classes: flow.summary.by_classification.clone(),
            script: Arc::clone(&flow.script),
            transaction_offered: rules.transactions_supported && rules.self_managed.is_none(),
            snippet: Arc::clone(&flow.snippet),
            options,
            audit,
            connection,
            interrupt: Arc::clone(&flow.interrupt),
        })
    }

    fn audit_target(&self, connection: &Arc<dyn Connection>, cx: &App) -> AuditTarget {
        let driver_id = self
            .profile_id
            .and_then(|profile_id| self.app_state.read(cx).connections().get(&profile_id))
            .map(|connected| connected.profile.driver_id())
            .unwrap_or_default();

        AuditTarget {
            connection_id: self
                .profile_id
                .map(|profile_id| profile_id.to_string())
                .unwrap_or_default(),
            database: self.target_database(connection),
            driver_id,
        }
    }

    /// Registers the run in the Tasks panel and resets the progress the
    /// Running step reads.
    fn begin_script_task(&mut self, cx: &mut Context<Self>) -> (TaskId, CancelToken) {
        let profile_id = self.profile_id;
        let database = self.database.clone();

        self.running = true;
        self.result_summary = None;
        self.result_rows.clear();
        self.result_notes.clear();
        if let Some(flow) = self.script.as_mut() {
            flow.done = None;
            if let Ok(mut snippet) = flow.snippet.lock() {
                snippet.clear();
            }
        }
        *self
            .progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = (0, None);

        let (task_id, cancel_token) = self.app_state.update(cx, |state, cx| {
            let pair = state.start_task_for_target(
                TaskKind::Import,
                dbflux_i18n::t!("document.import_wizard.script.task"),
                profile_id.map(|profile_id| TaskTarget {
                    profile_id,
                    database: database.clone(),
                }),
            );
            cx.emit(AppStateChanged);
            pair
        });
        self.active_task_id = Some(task_id);
        self.cancel_token = Some(cancel_token.clone());

        let ticker_progress = Arc::clone(&self.progress);
        spawn_task_progress_forwarder(
            self.app_state.clone(),
            task_id,
            move || {
                *ticker_progress
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
            },
            cx,
        );

        (task_id, cancel_token)
    }

    fn spawn_script_run(
        &mut self,
        plan: RunPlan,
        task_id: TaskId,
        cancel_token: CancelToken,
        cx: &mut Context<Self>,
    ) {
        let app_state = self.app_state.clone();
        let progress = Arc::clone(&self.progress);

        cx.spawn(async move |this, cx| {
            let RunPlan {
                connection,
                interrupt,
                script,
                options,
                transaction_offered,
                snippet,
                audit,
                script_classes: _,
                facts,
            } = plan;

            let lines = Arc::clone(&script);
            let session_run = cx
                .background_executor()
                .spawn(async move {
                    run_in_session(
                        connection,
                        &script,
                        &options,
                        &cancel_token,
                        &interrupt,
                        |step: &ScriptProgress| publish_progress(&progress, &snippet, step),
                    )
                })
                .await;

            let (result, cleanup_error, gaps) = match session_run {
                SessionRun::Ran {
                    result,
                    cleanup_error,
                    gaps,
                } => (result, cleanup_error, gaps),
                SessionRun::OpenFailed(error) => {
                    let resolution = resolve_session_open_failure(&error);
                    let events = session_open_failure_events(&audit, &facts, &error, now_millis());
                    finalize_task(&app_state, task_id, &resolution, events, cx);
                    this.update(cx, |this, cx| {
                        this.finish_script_run(task_id, resolution.view, cx);
                    })
                    .ok();
                    return;
                }
            };
            if let Some(error) = cleanup_error {
                cx.update(|cx| report_session_cleanup_failure(&error, cx));
            }
            crate::result_warnings::report_audit_gaps_async(&gaps, cx);

            let events = run_events(&audit, &facts, &result, now_millis());
            let implicit_commit_line = result
                .as_ref()
                .ok()
                .and_then(|report| report.first_implicit_commit)
                .and_then(|index| lines.statements().get(index.saturating_sub(1)))
                .map(|statement| statement.line);
            let resolution =
                resolve_script_outcome_at(result, transaction_offered, implicit_commit_line);
            finalize_task(&app_state, task_id, &resolution, events, cx);

            this.update(cx, |this, cx| {
                this.finish_script_run(task_id, resolution.view, cx);
            })
            .ok();
        })
        .detach();
    }

    /// Shows the end of the run of `task_id`. A run that is no longer the
    /// wizard's active one (the wizard was closed and reopened since it
    /// started) changes nothing.
    pub(in crate::import_wizard) fn finish_script_run(
        &mut self,
        task_id: TaskId,
        view: DoneView,
        cx: &mut Context<Self>,
    ) {
        if self.active_task_id != Some(task_id) {
            return;
        }
        self.running = false;
        self.cancel_token = None;
        self.step = WizardStep::Done;
        if let Some(flow) = self.script.as_mut() {
            flow.done = Some(view);
        }
        cx.notify();
    }

    /// Asks the driver to stop the statement in progress, off the UI thread.
    /// The token alone only stops the run between statements. A driver that
    /// cannot interrupt a statement is reported, and the statement then
    /// finishes before the run stops. An interrupt that arrives when no
    /// statement of the script is running is dropped: see
    /// [`ScopedConnection`].
    pub(in crate::import_wizard) fn interrupt_script_statement(&mut self, cx: &mut Context<Self>) {
        if !self.running {
            return;
        }
        let Some(scope) = self
            .script
            .as_ref()
            .and_then(|flow| current(&flow.interrupt))
        else {
            return;
        };

        let interrupt = cx
            .background_executor()
            .spawn(async move { scope.interrupt() });

        cx.spawn(async move |_this, cx| {
            if let Err(error) = interrupt.await {
                cx.update(|cx| {
                    report_error(
                        UserFacingError::new(
                            ErrorKind::Driver,
                            dbflux_i18n::t!(
                                "document.import_wizard.script.error.interrupt_failed",
                                error = error
                            ),
                        ),
                        cx,
                    );
                });
            }
        })
        .detach();
    }
}

/// How a run on an isolated session ended.
pub(in crate::import_wizard) enum SessionRun {
    Ran {
        result: Result<ScriptReport, ScriptError>,
        /// The session could not be released cleanly after the run.
        cleanup_error: Option<Box<DbError>>,
        /// What the machine ran the script's statements without an audit row
        /// for: each distinct gap once.
        gaps: Vec<dbflux_core::AuditGap>,
    },
    /// No session could be opened, so nothing ran.
    OpenFailed(Box<DbError>),
}

/// Runs the script on an isolated session of `root` when its driver offers
/// one (`Connection::execution_session_factory`), else on `root` itself.
/// Blocking: call it from the background executor.
///
/// On a session, other work on the profile's connection cannot interleave
/// with the script's statements or its transaction, and `slot` holds the
/// session's connection only while the script runs, so Cancel Run reaches
/// nothing but the script. The session is released once the run ends.
pub(in crate::import_wizard) fn run_in_session(
    root: Arc<dyn Connection>,
    script: &SqlScript,
    options: &RunOptions,
    cancel: &CancelToken,
    slot: &InterruptSlot,
    on_progress: impl FnMut(&ScriptProgress),
) -> SessionRun {
    let mut scope = match ExecutionSessionScope::new(root) {
        Ok(scope) => scope,
        Err(error) => return SessionRun::OpenFailed(Box::new(error)),
    };
    let scoped = Arc::new(ScopedConnection::new(scope.connection()));
    *slot.lock().unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&scoped));

    let result = run_script(scoped.as_ref(), script, options, on_progress, cancel);

    *slot.lock().unwrap_or_else(PoisonError::into_inner) = None;
    let gaps = scoped.take_gaps();
    let cleanup_error = scope.finish(Ok(())).err().map(Box::new);

    SessionRun::Ran {
        result,
        cleanup_error,
        gaps,
    }
}

fn report_session_cleanup_failure(error: &DbError, cx: &mut App) {
    report_error(
        UserFacingError::new(
            ErrorKind::Driver,
            dbflux_i18n::t!(
                "document.import_wizard.script.error.session_cleanup_failed",
                error = error
            ),
        ),
        cx,
    );
}

fn publish_progress(
    progress: &std::sync::Mutex<(u64, Option<u64>)>,
    snippet: &std::sync::Mutex<String>,
    step: &ScriptProgress,
) {
    if let Ok(mut guard) = progress.lock() {
        *guard = (step.index as u64, Some(step.total as u64));
    }
    if let Ok(mut guard) = snippet.lock() {
        guard.clone_from(&step.snippet);
    }
}

fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as i64)
        .unwrap_or(0)
}

/// Ends the run's task, records its audit events and reports a failure once,
/// through the app, so none of it depends on the wizard still existing.
fn finalize_task(
    app_state: &Entity<AppStateEntity>,
    task_id: TaskId,
    resolution: &ScriptResolution,
    events: Vec<EventRecord>,
    cx: &mut AsyncApp,
) {
    cx.update(|cx| {
        let audit_service = app_state.read(cx).audit_service().clone();
        record_events(&audit_service, events);

        app_state.update(cx, |state, cx| {
            match &resolution.task_action {
                RunTaskAction::Complete => state.complete_task(task_id),
                RunTaskAction::Cancel => {
                    state.tasks_mut().cancel(task_id);
                }
                RunTaskAction::Fail(message) => state.fail_task(task_id, message.clone()),
            }
            cx.emit(AppStateChanged);
        });

        if let Some(message) = &resolution.report {
            report_error(UserFacingError::new(ErrorKind::Driver, message.clone()), cx);
        }
        if resolution.toast_success {
            Toast::success(dbflux_i18n::t!(
                "document.import_wizard.script.toast.completed"
            ))
            .push(cx);
        }
    });
}
