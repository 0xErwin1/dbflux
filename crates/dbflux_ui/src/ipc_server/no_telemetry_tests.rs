//! App-control answers of a build without the `telemetry` feature.
//!
//! Every build declares the telemetry messages so their wire positions stay
//! fixed, and a build without the feature answers them with the unavailable
//! form instead of pretending to count usage. MCP executions are not telemetry:
//! a GUI shows them whether or not usage counting is compiled in, which these
//! tests pin from the build that has the least (A11).

use super::{
    handle_connection,
    mcp_executions::{McpExecutionRegistration, McpExecutions},
};
use dbflux_core::{CancelOutcome, ExecutionClassification};
use dbflux_ipc::{
    framing,
    protocol::{
        AppControlRequest, AppControlResponse, IpcMessage, IpcResponse, McpExecutionState,
        McpExecutionStatus,
    },
};
use std::{
    io,
    os::unix::net::UnixStream,
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};
use uuid::Uuid;

/// Serves one request on a private socket pair and returns the reply body.
fn exchange(executions: &Arc<McpExecutions>, body: IpcMessage) -> io::Result<IpcResponse> {
    let (mut client, server) = UnixStream::pair()?;
    client.set_read_timeout(Some(Duration::from_secs(10)))?;
    let (commands, _receive) = mpsc::channel();
    let handler = thread::spawn({
        let executions = executions.clone();
        move || handle_connection(server, &commands, "fixture-token", &executions)
    });
    framing::send_msg(
        &mut client,
        &AppControlRequest::new(1, Some("fixture-token".into()), body),
    )?;
    let response: AppControlResponse = framing::recv_msg(&mut client)?;
    handler
        .join()
        .map_err(|_| io::Error::other("connection handler panicked"))??;
    Ok(response.body)
}

fn registration(execution_id: Uuid) -> McpExecutionRegistration {
    McpExecutionRegistration {
        execution_id,
        client_id: "claude-code".into(),
        tool: "select_data".into(),
        connection_id: None,
        profile_name: None,
    }
}

#[test]
fn a_build_without_telemetry_answers_the_usage_messages_as_unavailable() -> io::Result<()> {
    let executions = Arc::new(McpExecutions::new());

    assert_eq!(
        exchange(
            &executions,
            IpcMessage::BeginMcpToolUsage {
                session_nonce: Uuid::new_v4(),
            }
        )?,
        IpcResponse::McpToolUsageCapability { capability: None }
    );
    assert_eq!(
        exchange(
            &executions,
            IpcMessage::FinishMcpToolUsage {
                session_nonce: Uuid::new_v4(),
                capability: Uuid::new_v4(),
                success: true,
            }
        )?,
        IpcResponse::McpToolUsageFinished { accepted: false }
    );
    Ok(())
}

#[test]
fn a_build_without_telemetry_still_shows_and_cancels_mcp_executions() -> io::Result<()> {
    let executions = Arc::new(McpExecutions::new());
    let execution_id = Uuid::now_v7();
    let poll = || IpcMessage::PollMcpExecution {
        execution_id,
        state: McpExecutionState::Running,
        cancel_outcome: None,
    };

    assert_eq!(
        exchange(
            &executions,
            IpcMessage::RegisterMcpExecution {
                execution_id,
                client_id: "claude-code".into(),
                tool: "select_data".into(),
                connection_id: None,
                profile_name: None,
                classification: ExecutionClassification::Read,
            }
        )?,
        IpcResponse::McpExecutionRegistered { accepted: true }
    );
    assert_eq!(
        exchange(&executions, poll())?,
        IpcResponse::McpExecutionCancelRequested { cancel: false },
        "nobody asked for a cancel yet"
    );

    assert!(executions.register(registration(execution_id), std::time::Instant::now()));
    assert_eq!(
        executions.request_cancel(execution_id),
        CancelOutcome::Requested
    );
    assert_eq!(
        exchange(&executions, poll())?,
        IpcResponse::McpExecutionCancelRequested { cancel: true }
    );
    assert_eq!(
        exchange(
            &executions,
            IpcMessage::FinishMcpExecution {
                execution_id,
                status: McpExecutionStatus::Completed,
                cancel_outcome: None,
            }
        )?,
        IpcResponse::McpExecutionFinished { accepted: true }
    );
    assert_eq!(
        exchange(&executions, poll())?,
        IpcResponse::McpExecutionCancelRequested { cancel: false },
        "a settled execution offers no cancel"
    );
    assert_eq!(
        exchange(
            &executions,
            IpcMessage::FinishMcpExecution {
                execution_id,
                status: McpExecutionStatus::Completed,
                cancel_outcome: None,
            }
        )?,
        IpcResponse::McpExecutionFinished { accepted: false },
        "the finish is only accepted once"
    );

    Ok(())
}
