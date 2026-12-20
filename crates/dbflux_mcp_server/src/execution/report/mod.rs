//! Shows a running MCP tool execution in the running GUI, and takes its cancel.
//!
//! The GUI is an observer: registering, polling and finishing are best-effort
//! app-control messages sent from a background task, so no GUI, an older GUI or
//! a dropped reply never delays, fails or changes the tool. Registering a call
//! is not a promise that it appears: the row shows only while the open window
//! accepts the registration. When the GUI does track the execution, its answers
//! can ask for a cancel, which fires the same token the MCP client's own
//! cancellation fires.
//!
//! The cancel token is one-shot. A poll that reports `DeliveryFailed` tells the
//! GUI that the request could not be delivered; the reporter does not retry it,
//! because a second `cancel()` on a spent token cannot deliver anything either.
//!
//! A poll that gets no usable answer is retried while the call runs, because a
//! GUI that missed one poll still tracks the execution and its cancel path must
//! survive a transient failure. Polling stops only when the GUI stops tracking
//! the call, or after [`MAX_POLL_FAILURES`] consecutive failures; the call still
//! ends on its own terms and its final status is sent either way.

use std::sync::Arc;
use std::time::Duration;

use dbflux_core::{CancelOutcome, ProfileManager};
use dbflux_ipc::{
    APP_CONTROL_MCP_EXECUTION_MINOR,
    protocol::{IpcMessage, IpcResponse, McpCancelOutcome, McpExecutionState, McpExecutionStatus},
};
use dbflux_policy::ExecutionClassification;
use tokio::sync::{RwLock, watch};
use uuid::Uuid;

use super::ToolExecution;
use crate::app_control::AppControlClient;
use crate::state::ServerState;

/// How often a running call asks the GUI whether the user cancelled it.
const POLL_INTERVAL: Duration = Duration::from_millis(500);

/// How many polls in a row may fail before the reporter stops asking. The GUI
/// expires an execution after ten missed intervals, so a GUI that answers again
/// within that window keeps its cancel path.
const MAX_POLL_FAILURES: u32 = 10;

/// What the GUI is told about a call before it starts.
struct ExecutionRegistration {
    execution_id: Uuid,
    client_id: String,
    tool: String,
    connection_id: Option<String>,
    profile_name: Option<String>,
    classification: ExecutionClassification,
}

impl ExecutionRegistration {
    /// Describes one call without looking anything up, so registering never
    /// waits on state the tool call also needs.
    fn new(
        execution: &ToolExecution,
        client_id: String,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
    ) -> Self {
        Self {
            execution_id: execution.execution_id(),
            client_id,
            tool: tool_id.to_string(),
            connection_id: connection_id.map(str::to_owned),
            profile_name: None,
            classification,
        }
    }

    /// Resolves the profile name, when the connection id names a profile this
    /// process knows. Runs on the reporter task, so a busy profile store never
    /// delays the tool call.
    async fn describe(mut self, profile_manager: &RwLock<ProfileManager>) -> Self {
        let profile_id = self
            .connection_id
            .as_deref()
            .and_then(|id| Uuid::parse_str(id).ok());
        if let Some(id) = profile_id {
            self.profile_name = profile_manager
                .read()
                .await
                .find_by_id(id)
                .map(|profile| profile.name.clone());
        }
        self
    }

    fn message(&self) -> IpcMessage {
        IpcMessage::RegisterMcpExecution {
            execution_id: self.execution_id,
            client_id: self.client_id.clone(),
            tool: self.tool.clone(),
            connection_id: self.connection_id.clone(),
            profile_name: self.profile_name.clone(),
            classification: self.classification,
        }
    }
}

/// One execution the GUI was told about.
pub(crate) struct ExecutionTracking {
    execution: Arc<ToolExecution>,
    status: watch::Sender<Option<McpExecutionStatus>>,
}

impl ExecutionTracking {
    /// Reports how the call ended. `failed` is whether the call answered an
    /// error, including an audit write that failed after the handler succeeded;
    /// a cancel that stopped the call before anything was sent outranks that
    /// answer.
    pub(crate) fn finish(self, failed: bool) {
        let execution_id = self.execution.execution_id();
        let status = match self.execution.cancel_outcome() {
            Some(CancelOutcome::Stopped) => McpExecutionStatus::CancelledBeforeSend,
            _ if failed => McpExecutionStatus::Failed,
            _ => McpExecutionStatus::Completed,
        };
        if self.status.send(Some(status)).is_err() {
            log::debug!("MCP execution {execution_id} ended before the GUI showed it");
        }
    }
}

/// Reports MCP tool executions to the running GUI.
pub(crate) struct McpExecutionReporter {
    client: Arc<AppControlClient>,
}

impl McpExecutionReporter {
    pub(crate) fn with_client(client: Arc<AppControlClient>) -> Self {
        Self { client }
    }

    /// In a test build nothing leaves the process unless a test installs a
    /// fixture, so the crate's own tests stay hermetic and fast.
    #[cfg(test)]
    pub(crate) fn for_build(_state: &ServerState) -> Self {
        Self::with_client(Arc::new(AppControlClient::unavailable()))
    }

    #[cfg(not(test))]
    pub(crate) fn for_build(state: &ServerState) -> Self {
        Self::with_client(Arc::new(AppControlClient::for_state(state)))
    }

    /// Whether this reporter can reach a GUI.
    #[cfg(test)]
    pub(crate) fn can_reach_gui(&self) -> bool {
        self.client.can_reach_gui()
    }

    /// Starts showing `execution` in the GUI. Nothing is awaited here: the
    /// registration, the profile lookup it carries and every poll run on a
    /// background task, so a slow or missing GUI cannot delay the call.
    pub(crate) async fn track(
        &self,
        state: &ServerState,
        execution: Arc<ToolExecution>,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
    ) -> ExecutionTracking {
        let registration = ExecutionRegistration::new(
            &execution,
            state.client_id.clone(),
            tool_id,
            connection_id,
            classification,
        );
        let profile_manager = state.profile_manager.clone();
        let (status, status_rx) = watch::channel(None);
        let client = self.client.clone();
        let watched = execution.clone();
        tokio::spawn(async move {
            let registration = registration.describe(&profile_manager).await;
            watch(client.as_ref(), registration, watched, status_rx).await;
        });
        ExecutionTracking { execution, status }
    }
}

/// Registers the execution, polls while it runs, and reports its final status.
async fn watch(
    client: &AppControlClient,
    registration: ExecutionRegistration,
    execution: Arc<ToolExecution>,
    mut status: watch::Receiver<Option<McpExecutionStatus>>,
) {
    if !register(client, &registration).await {
        return;
    }
    let mut failures = 0;
    // Polling can end before the call does — the GUI stops tracking it, or it
    // misses too many polls — but the call's own end is still reported.
    let mut polling = true;
    loop {
        tokio::select! {
            biased;
            changed = status.changed() => {
                if changed.is_err() {
                    return;
                }
                break;
            }
            _ = tokio::time::sleep(POLL_INTERVAL), if polling => {}
        }
        match poll(client, &execution).await {
            Poll::Continue => failures = 0,
            Poll::Rejected => {
                log::debug!(
                    "MCP execution {} is no longer tracked by the GUI",
                    registration.execution_id
                );
                polling = false;
            }
            Poll::Transient => {
                failures += 1;
                polling = failures < MAX_POLL_FAILURES;
                if !polling {
                    log::debug!(
                        "MCP execution {} stopped being polled after {failures} failed polls",
                        registration.execution_id
                    );
                }
            }
        }
    }
    let Some(final_status) = *status.borrow() else {
        return;
    };
    finish(client, &registration.execution_id, &execution, final_status).await;
}

/// Whether the GUI accepted the registration and will show this execution.
async fn register(client: &AppControlClient, registration: &ExecutionRegistration) -> bool {
    let reply = client
        .request(registration.message(), APP_CONTROL_MCP_EXECUTION_MINOR)
        .await;
    match reply {
        Some(IpcResponse::McpExecutionRegistered { accepted: true }) => true,
        _ => {
            log::debug!(
                "MCP execution {} is not shown: no GUI tracking executions answered",
                registration.execution_id
            );
            false
        }
    }
}

/// How one poll went.
enum Poll {
    /// The GUI still tracks the execution; keep asking.
    Continue,

    /// The GUI no longer tracks it, so nothing can be cancelled through it.
    Rejected,

    /// No usable answer. Retried while the call runs.
    Transient,
}

/// Asks whether the user cancelled this execution.
async fn poll(client: &AppControlClient, execution: &ToolExecution) -> Poll {
    let state = if execution.is_past_point_of_no_return() {
        McpExecutionState::PastPointOfNoReturn
    } else {
        McpExecutionState::Running
    };
    let reply = client
        .request(
            IpcMessage::PollMcpExecution {
                execution_id: execution.execution_id(),
                state,
                cancel_outcome: execution.cancel_outcome().map(McpCancelOutcome::from),
            },
            APP_CONTROL_MCP_EXECUTION_MINOR,
        )
        .await;
    match reply {
        Some(IpcResponse::McpExecutionCancelRequested { cancel }) => {
            if cancel {
                execution.cancel();
            }
            Poll::Continue
        }
        // A peer that answers this execution's poll with something else is not
        // tracking it, so there is nothing left to ask.
        Some(_) => Poll::Rejected,
        // No answer at all: the GUI may be busy, restarting or briefly gone.
        None => Poll::Transient,
    }
}

async fn finish(
    client: &AppControlClient,
    execution_id: &Uuid,
    execution: &ToolExecution,
    status: McpExecutionStatus,
) {
    let reply = client
        .request(
            IpcMessage::FinishMcpExecution {
                execution_id: *execution_id,
                status,
                cancel_outcome: execution.cancel_outcome().map(McpCancelOutcome::from),
            },
            APP_CONTROL_MCP_EXECUTION_MINOR,
        )
        .await;
    if !matches!(
        reply,
        Some(IpcResponse::McpExecutionFinished { accepted: true })
    ) {
        log::debug!("MCP execution {execution_id} finish was not acknowledged");
    }
}

#[cfg(test)]
mod tests;
