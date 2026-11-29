//! MCP tool executions the running window shows in the background tasks panel.
//!
//! The standalone `dbflux mcp` process reports each running tool call over app
//! control ([`IpcMessage::RegisterMcpExecution`] and its poll and finish
//! messages). [`McpExecutions`] is the record shared by the socket thread and
//! the UI loop: the socket thread answers a registration as soon as it holds the
//! id, so the process keeps reporting, and the UI loop turns every record into
//! one `TaskManager` task whose cancel control asks the same process to stop.
//!
//! The registration's execution classification crosses the wire but is not
//! shown: the tasks panel has no column for it, and the row's kind already
//! names the tool the agent called.
//!
//! Two rules keep the row honest:
//!
//! - A task reads `Cancelled` only once the process reported that the call
//!   stopped ([`McpExecutionStatus::CancelledBeforeSend`]). A cancel the process
//!   refused, or could not deliver, leaves the task `Running` with the process's
//!   own reason.
//! - An execution whose polls stop arriving is failed with that reason instead
//!   of being left in the panel forever: a crashed or killed process never
//!   sends its finish.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use dbflux_core::{
    CancelOutcome, CancelPolicy, TaskId, TaskKind, TaskManager, TaskRequest, TaskTarget,
};
use dbflux_ipc::protocol::{McpCancelOutcome, McpExecutionState, McpExecutionStatus};
use uuid::Uuid;

/// How long an execution may go without a poll before the GUI stops believing
/// it: several 500 ms poll intervals, so one slow round trip is not a death.
pub(crate) const EXECUTION_POLL_TIMEOUT: Duration = Duration::from_secs(5);

/// Executions tracked at once. A process that registered more than this is
/// answered `accepted: false` and keeps its old behaviour (no row, no cancel)
/// rather than growing the panel without bound.
pub(crate) const MAX_TRACKED_EXECUTIONS: usize = 64;

/// What a registration tells the GUI about one running call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct McpExecutionRegistration {
    pub execution_id: Uuid,
    pub client_id: String,
    pub tool: String,
    pub connection_id: Option<String>,
    pub profile_name: Option<String>,
}

/// One execution the socket thread is tracking.
struct TrackedExecution {
    registration: McpExecutionRegistration,
    /// The MCP process reported that the call already sent what it cannot take
    /// back, so a cancel is refused from now on.
    past_point_of_no_return: bool,
    /// The point-of-no-return reason is already on the task.
    point_of_no_return_applied: bool,
    /// The user asked the panel to cancel this execution and the process has
    /// not picked the request up in a finish yet.
    cancel_requested: bool,
    /// A cancel was requested at some point, so an error at the end may be the
    /// cancel's doing and the row says so.
    cancel_ever_requested: bool,
    /// The last cancel outcome the process reported.
    reported_outcome: Option<McpCancelOutcome>,
    /// The outcome already applied to the task.
    applied_outcome: Option<McpCancelOutcome>,
    /// The status the process reported at the end, until the UI loop settles it.
    final_status: Option<McpExecutionStatus>,
    /// The task the UI loop started for this execution.
    task: Option<TaskId>,
    /// When the last poll arrived: the liveness signal.
    last_poll: Instant,
}

impl TrackedExecution {
    fn new(registration: McpExecutionRegistration, now: Instant) -> Self {
        Self {
            registration,
            past_point_of_no_return: false,
            point_of_no_return_applied: false,
            cancel_requested: false,
            cancel_ever_requested: false,
            reported_outcome: None,
            applied_outcome: None,
            final_status: None,
            task: None,
            last_poll: now,
        }
    }

    /// The profile the call runs on, when its connection id names one this
    /// window knows: the same id the text form of the profile has.
    fn target(&self) -> Option<TaskTarget> {
        self.registration
            .connection_id
            .as_deref()
            .and_then(|connection_id| Uuid::parse_str(connection_id).ok())
            .map(TaskTarget::connection)
    }
}

/// How the UI loop's last pass changed the panel.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SyncSummary {
    /// Rows started for executions the panel did not list yet.
    pub started: usize,
    /// Rows whose cancel state changed.
    pub updated: usize,
    /// Rows that reached their final status or expired.
    pub settled: usize,
}

impl SyncSummary {
    /// Whether anything the panel shows changed, so its subscribers are told.
    pub(crate) fn changed(&self) -> bool {
        self.started + self.updated + self.settled > 0
    }
}

/// The executions the running window tracks, shared between the app-control
/// socket thread and the UI loop.
#[derive(Default)]
pub(crate) struct McpExecutions {
    inner: Mutex<Tracked>,
}

#[derive(Default)]
struct Tracked {
    executions: HashMap<Uuid, TrackedExecution>,
}

impl McpExecutions {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, Tracked> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Tracks a running execution and answers whether the panel will show it.
    ///
    /// Registering an id the GUI already holds refreshes that execution instead
    /// of adding a second row, so a same-call retry keeps one row per call.
    pub(crate) fn register(&self, registration: McpExecutionRegistration, now: Instant) -> bool {
        let mut tracked = self.lock();

        if let Some(execution) = tracked.executions.get_mut(&registration.execution_id) {
            execution.registration = registration;
            execution.last_poll = now;
            return true;
        }

        if tracked.executions.len() >= MAX_TRACKED_EXECUTIONS {
            log::debug!(
                "MCP execution {} is not shown: this window already tracks {} executions",
                registration.execution_id,
                MAX_TRACKED_EXECUTIONS
            );
            return false;
        }

        let execution_id = registration.execution_id;
        tracked
            .executions
            .insert(execution_id, TrackedExecution::new(registration, now));
        true
    }

    /// Records a poll and answers whether the user asked to cancel this
    /// execution. An execution this window no longer tracks answers `false`:
    /// there is nothing to cancel, and a poll never brings a row back.
    pub(crate) fn poll(
        &self,
        execution_id: Uuid,
        state: McpExecutionState,
        cancel_outcome: Option<McpCancelOutcome>,
        now: Instant,
    ) -> bool {
        let mut tracked = self.lock();
        let Some(execution) = tracked.executions.get_mut(&execution_id) else {
            return false;
        };

        execution.last_poll = now;
        if state == McpExecutionState::PastPointOfNoReturn {
            execution.past_point_of_no_return = true;
        }
        if cancel_outcome.is_some() {
            execution.reported_outcome = cancel_outcome;
        }

        execution.cancel_requested
    }

    /// Records the final status of an execution, which the UI loop settles.
    ///
    /// Returns `false` for an execution this window does not track, and for a
    /// second finish of one whose end was already recorded: a status is
    /// consumed once. A finished call no longer answers a poll with a cancel.
    pub(crate) fn finish(
        &self,
        execution_id: Uuid,
        status: McpExecutionStatus,
        cancel_outcome: Option<McpCancelOutcome>,
    ) -> bool {
        let mut tracked = self.lock();
        let Some(execution) = tracked.executions.get_mut(&execution_id) else {
            return false;
        };

        if execution.final_status.is_some() {
            return false;
        }

        execution.final_status = Some(status);
        execution.cancel_requested = false;
        if cancel_outcome.is_some() {
            execution.reported_outcome = cancel_outcome;
        }
        true
    }

    /// Asks the process to stop this execution, as the cancel hook of its task.
    ///
    /// It only records the request: the process picks it up on its next poll and
    /// the honest outcome of its own cancel decides how the row settles.
    pub(crate) fn request_cancel(&self, execution_id: Uuid) -> CancelOutcome {
        let mut tracked = self.lock();
        let Some(execution) = tracked.executions.get_mut(&execution_id) else {
            return CancelOutcome::NotSupported {
                reason: dbflux_i18n::t!("tasks_panel.mcp_cancel_not_tracked"),
            };
        };

        if execution.final_status.is_some() {
            // The call already ended; the row settles on the next tick, so a
            // cancel now would claim a stop that will never be delivered.
            return CancelOutcome::NotSupported {
                reason: dbflux_i18n::t!("tasks_panel.mcp_cancel_already_finished"),
            };
        }

        if let Some(outcome) = &execution.reported_outcome
            && let McpCancelOutcome::NotSupported { reason }
            | McpCancelOutcome::DeliveryFailed { reason } = outcome
        {
            // The process already told the window that no cancel can be
            // delivered for this call, and it does not retry one, so a second
            // request would only claim a stop that will never happen.
            return CancelOutcome::NotSupported {
                reason: reason.clone(),
            };
        }

        if execution.past_point_of_no_return {
            return CancelOutcome::NotSupported {
                reason: dbflux_i18n::t!("tasks_panel.mcp_point_of_no_return"),
            };
        }

        execution.cancel_requested = true;
        execution.cancel_ever_requested = true;
        CancelOutcome::Requested
    }

    /// Follows every tracked execution in `tasks`: starts the row of a new one,
    /// marks the ones that can no longer be stopped, and settles the ones that
    /// ended or stopped reporting.
    ///
    /// The cancel hook it installs locks the same record, so this must not call
    /// `TaskManager::request_cancel` while it holds it.
    pub(crate) fn sync(self: &Arc<Self>, tasks: &mut TaskManager, now: Instant) -> SyncSummary {
        let mut tracked = self.lock();
        let mut summary = SyncSummary::default();
        let mut settled: Vec<Uuid> = Vec::new();

        for (&execution_id, execution) in tracked.executions.iter_mut() {
            let task_id = match execution.task {
                Some(task_id) => task_id,
                None => {
                    let task_id = self.start_task(execution, tasks);
                    execution.task = Some(task_id);
                    summary.started += 1;
                    task_id
                }
            };

            if let Some(status) = execution.final_status {
                settle(tasks, task_id, status, execution.cancel_ever_requested);
                settled.push(execution_id);
                summary.settled += 1;
                continue;
            }

            if now.saturating_duration_since(execution.last_poll) > EXECUTION_POLL_TIMEOUT {
                tasks.fail(task_id, dbflux_i18n::t!("tasks_panel.mcp_execution_lost"));
                settled.push(execution_id);
                summary.settled += 1;
                continue;
            }

            if execution.past_point_of_no_return && !execution.point_of_no_return_applied {
                tasks.mark_point_of_no_return(
                    task_id,
                    dbflux_i18n::t!("tasks_panel.mcp_point_of_no_return"),
                );
                execution.point_of_no_return_applied = true;
                summary.updated += 1;
            }

            if execution.reported_outcome != execution.applied_outcome {
                if let Some(McpCancelOutcome::NotSupported { reason })
                | Some(McpCancelOutcome::DeliveryFailed { reason }) = &execution.reported_outcome
                {
                    // The work kept running, so the row goes back to running
                    // with the process's own reason instead of claiming a
                    // cancel the database never received.
                    tasks.mark_point_of_no_return(task_id, reason.clone());
                    summary.updated += 1;
                }
                execution.applied_outcome = execution.reported_outcome.clone();
            }
        }

        for execution_id in settled {
            tracked.executions.remove(&execution_id);
        }

        summary
    }

    /// Starts the panel row of one execution and records what the row shows
    /// about the call. The target is the profile the agent named, which the
    /// panel resolves to its current name.
    fn start_task(
        self: &Arc<Self>,
        execution: &TrackedExecution,
        tasks: &mut TaskManager,
    ) -> TaskId {
        let registration = &execution.registration;
        let mut request = TaskRequest::new(
            TaskKind::McpTool,
            dbflux_i18n::t!("tasks_panel.kind_mcp_tool", tool = registration.tool),
        )
        .policy(CancelPolicy::WorkerAcknowledged)
        .cancel_hook(cancel_hook(Arc::clone(self), registration.execution_id));

        if let Some(target) = execution.target() {
            request = request.target(target);
        }
        if let Some(profile_name) = &registration.profile_name {
            request = request.target_label(profile_name);
        }

        let task_id = tasks.start_handle(request).id();
        tasks.append_details(
            task_id,
            dbflux_i18n::t!(
                "tasks_panel.mcp_client_details",
                client = registration.client_id
            ),
        );
        task_id
    }
}

/// The cancel hook of an MCP task: it asks the process that runs the call to
/// stop it, and reports what can honestly be promised about that.
fn cancel_hook(executions: Arc<McpExecutions>, execution_id: Uuid) -> dbflux_core::CancelHook {
    Arc::new(move || executions.request_cancel(execution_id))
}

/// Applies the status the process reported for one execution.
fn settle(
    tasks: &mut TaskManager,
    task_id: TaskId,
    status: McpExecutionStatus,
    cancel_requested: bool,
) {
    match status {
        McpExecutionStatus::Completed => tasks.complete(task_id),
        // The wire carries no error text. After a cancel request the error may
        // be the driver stopping the statement, but nothing proves it, so the
        // row says what is known instead of claiming `Cancelled`.
        McpExecutionStatus::Failed if cancel_requested => tasks.fail(
            task_id,
            dbflux_i18n::t!("tasks_panel.mcp_execution_failed_after_cancel"),
        ),
        McpExecutionStatus::Failed => {
            tasks.fail(task_id, dbflux_i18n::t!("tasks_panel.mcp_execution_failed"));
        }
        // The process stopped the call before it sent anything: this is the one
        // honest way a row reads `Cancelled`.
        McpExecutionStatus::CancelledBeforeSend => {
            tasks.settle_cancelled(task_id);
        }
    }
}

#[cfg(test)]
mod tests;
