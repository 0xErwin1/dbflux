//! Shows a running MCP tool execution in the running GUI, and takes its cancel.
//!
//! The GUI is an observer: registering, polling and finishing are best-effort
//! app-control messages sent from a background task, so no GUI, an older GUI or
//! a dropped reply never delays, fails or changes the tool. When the GUI does
//! track the execution, its answers can ask for a cancel, which fires the same
//! token the MCP client's own cancellation fires.
//!
//! The cancel token is one-shot. A poll that reports `DeliveryFailed` tells the
//! GUI that the request could not be delivered; the reporter does not retry it,
//! because a second `cancel()` on a spent token cannot deliver anything either.

use std::sync::Arc;
use std::time::Duration;

use dbflux_core::CancelOutcome;
use dbflux_ipc::{
    APP_CONTROL_MCP_EXECUTION_MINOR,
    protocol::{IpcMessage, IpcResponse, McpCancelOutcome, McpExecutionState, McpExecutionStatus},
};
use dbflux_policy::ExecutionClassification;
use tokio::sync::watch;
use uuid::Uuid;

use super::ToolExecution;
use crate::app_control::AppControlClient;
use crate::state::ServerState;

/// How often a running call asks the GUI whether the user cancelled it.
const POLL_INTERVAL: Duration = Duration::from_millis(500);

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
    /// Describes one call. The profile name is looked up only when the
    /// connection id names a profile this process knows.
    async fn describe(
        state: &ServerState,
        execution: &ToolExecution,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
    ) -> Self {
        let profile_id = connection_id.and_then(|id| Uuid::parse_str(id).ok());
        let profile_name = match profile_id {
            Some(id) => state
                .profile_manager
                .read()
                .await
                .find_by_id(id)
                .map(|profile| profile.name.clone()),
            None => None,
        };
        Self {
            execution_id: execution.execution_id(),
            client_id: state.client_id.clone(),
            tool: tool_id.to_string(),
            connection_id: connection_id.map(str::to_owned),
            profile_name,
            classification,
        }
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
    /// Reports how the call ended. `failed` is whether the tool answered an
    /// error; a cancel that stopped the call before anything was sent outranks
    /// that answer.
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
    pub(crate) fn for_build() -> Self {
        Self::with_client(Arc::new(AppControlClient::unavailable()))
    }

    #[cfg(not(test))]
    pub(crate) fn for_build() -> Self {
        Self::with_client(Arc::new(AppControlClient::default()))
    }

    /// Starts showing `execution` in the GUI. Nothing is awaited here: the
    /// registration and every poll run on a background task, so a slow or
    /// missing GUI cannot delay the call.
    pub(crate) async fn track(
        &self,
        state: &ServerState,
        execution: Arc<ToolExecution>,
        tool_id: &str,
        connection_id: Option<&str>,
        classification: ExecutionClassification,
    ) -> ExecutionTracking {
        let registration = ExecutionRegistration::describe(
            state,
            &execution,
            tool_id,
            connection_id,
            classification,
        )
        .await;
        let (status, status_rx) = watch::channel(None);
        let client = self.client.clone();
        let watched = execution.clone();
        tokio::spawn(async move {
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
    loop {
        tokio::select! {
            biased;
            changed = status.changed() => {
                if changed.is_err() {
                    return;
                }
                break;
            }
            _ = tokio::time::sleep(POLL_INTERVAL) => {}
        }
        if !poll(client, &execution).await {
            return;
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

/// Asks whether the user cancelled this execution. Returns `false` when the GUI
/// stopped tracking it, so the reporter stops asking.
async fn poll(client: &AppControlClient, execution: &ToolExecution) -> bool {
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
            true
        }
        _ => false,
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
