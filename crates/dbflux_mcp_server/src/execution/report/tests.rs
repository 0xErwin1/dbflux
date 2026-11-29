use std::sync::Arc;

use dbflux_ipc::protocol::McpCancelOutcome;
use dbflux_ipc::{
    AppControlRequest, AppControlResponse,
    framing::{recv_app_control_msg, send_app_control_msg},
};
use tokio::io::DuplexStream;
use tokio_util::sync::CancellationToken;

use super::{McpExecutionReporter, POLL_INTERVAL};
use crate::app_control::AppControlClient;
use crate::execution::ToolExecution;
use crate::governance::tests::create_test_state;

async fn next_body(peer: &mut DuplexStream) -> (AppControlRequest, dbflux_ipc::IpcMessage) {
    let request: AppControlRequest = recv_app_control_msg(peer)
        .await
        .expect("the reporter sends a request");
    let body = request.body.clone();
    (request, body)
}

async fn answer(
    peer: &mut DuplexStream,
    request: AppControlRequest,
    body: dbflux_ipc::IpcResponse,
) {
    send_app_control_msg(peer, &AppControlResponse::ok(request.request_id, body))
        .await
        .expect("the reporter reads its reply");
}

fn reporter_with(streams: Vec<DuplexStream>) -> (McpExecutionReporter, Arc<AppControlClient>) {
    let client = Arc::new(AppControlClient::fixture(streams));
    (McpExecutionReporter::with_client(client.clone()), client)
}

#[tokio::test(start_paused = true)]
async fn a_gui_cancel_request_fires_the_execution_token() {
    let (register, mut register_peer) = tokio::io::duplex(4096);
    let (poll, mut poll_peer) = tokio::io::duplex(4096);
    let (finish, mut finish_peer) = tokio::io::duplex(4096);
    let (reporter, _client) = reporter_with(vec![register, poll, finish]);
    let state = create_test_state();
    let execution = ToolExecution::new(CancellationToken::new());

    let gui = tokio::spawn(async move {
        let (request, body) = next_body(&mut register_peer).await;
        assert!(
            matches!(body, dbflux_ipc::IpcMessage::RegisterMcpExecution { .. }),
            "the first message registers the execution"
        );
        answer(
            &mut register_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionRegistered { accepted: true },
        )
        .await;

        let (request, body) = next_body(&mut poll_peer).await;
        assert!(
            matches!(
                body,
                dbflux_ipc::IpcMessage::PollMcpExecution {
                    state: dbflux_ipc::McpExecutionState::Running,
                    ..
                }
            ),
            "the running call is polled before any point of no return"
        );
        answer(
            &mut poll_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionCancelRequested { cancel: true },
        )
        .await;

        let (request, body) = next_body(&mut finish_peer).await;
        let dbflux_ipc::IpcMessage::FinishMcpExecution {
            status,
            cancel_outcome,
            ..
        } = body
        else {
            panic!("the call ends with a finish message");
        };
        answer(
            &mut finish_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionFinished { accepted: true },
        )
        .await;
        (status, cancel_outcome)
    });

    let tracking = reporter
        .track(
            &state,
            execution.clone(),
            "select_data",
            None,
            dbflux_policy::ExecutionClassification::Read,
        )
        .await;
    // The call runs until the GUI asks for the cancel.
    execution.token.clone().cancelled().await;
    execution.record(dbflux_core::CancelOutcome::Stopped);
    tracking.finish(false);

    let (status, cancel_outcome) = gui.await.expect("the fake GUI finishes");
    assert_eq!(
        status,
        dbflux_ipc::McpExecutionStatus::CancelledBeforeSend,
        "a stopped call never reached the database"
    );
    assert_eq!(cancel_outcome, Some(McpCancelOutcome::Stopped));
}

#[tokio::test(start_paused = true)]
async fn an_unreachable_gui_leaves_the_call_untouched() {
    let (register, register_peer) = tokio::io::duplex(4096);
    drop(register_peer);
    let (unused, _held_open) = tokio::io::duplex(4096);
    let (reporter, client) = reporter_with(vec![register, unused]);
    let state = create_test_state();
    let execution = ToolExecution::new(CancellationToken::new());

    let tracking = reporter
        .track(
            &state,
            execution.clone(),
            "list_tables",
            None,
            dbflux_policy::ExecutionClassification::Metadata,
        )
        .await;

    assert!(
        !execution.is_cancelled(),
        "a call nobody can see keeps running as it does today"
    );
    tracking.finish(false);
    tokio::time::sleep(POLL_INTERVAL * 3).await;
    assert_eq!(
        client.remaining_fixture_streams(),
        1,
        "no poll and no finish after a registration no GUI accepted"
    );
}

#[tokio::test(start_paused = true)]
async fn a_call_that_ends_before_the_first_poll_reports_its_final_status() {
    for (cancel_outcome, failed, expected) in [
        (None, false, dbflux_ipc::McpExecutionStatus::Completed),
        (None, true, dbflux_ipc::McpExecutionStatus::Failed),
        (
            Some(dbflux_core::CancelOutcome::Stopped),
            false,
            dbflux_ipc::McpExecutionStatus::CancelledBeforeSend,
        ),
    ] {
        let (register, mut register_peer) = tokio::io::duplex(4096);
        let (finish, mut finish_peer) = tokio::io::duplex(4096);
        let (reporter, _client) = reporter_with(vec![register, finish]);
        let state = create_test_state();
        let execution = ToolExecution::new(CancellationToken::new());

        let gui = tokio::spawn(async move {
            let (request, _body) = next_body(&mut register_peer).await;
            answer(
                &mut register_peer,
                request,
                dbflux_ipc::IpcResponse::McpExecutionRegistered { accepted: true },
            )
            .await;
            let (request, body) = next_body(&mut finish_peer).await;
            let dbflux_ipc::IpcMessage::FinishMcpExecution { status, .. } = body else {
                panic!("a call shorter than the poll interval is finished, never polled");
            };
            answer(
                &mut finish_peer,
                request,
                dbflux_ipc::IpcResponse::McpExecutionFinished { accepted: true },
            )
            .await;
            status
        });

        let tracking = reporter
            .track(
                &state,
                execution.clone(),
                "drop_table",
                None,
                dbflux_policy::ExecutionClassification::AdminDestructive,
            )
            .await;
        if let Some(outcome) = cancel_outcome {
            execution.record(outcome);
        }
        tracking.finish(failed);
        assert_eq!(gui.await.expect("the fake GUI finishes"), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn a_poll_carries_the_state_and_the_last_cancel_outcome() {
    let (register, mut register_peer) = tokio::io::duplex(4096);
    let (poll, mut poll_peer) = tokio::io::duplex(4096);
    let (finish, mut finish_peer) = tokio::io::duplex(4096);
    let (reporter, _client) = reporter_with(vec![register, poll, finish]);
    let state = create_test_state();
    let execution = ToolExecution::new(CancellationToken::new());
    // What a write does before it sends its statement, and what an undeliverable
    // cancel of a read records.
    assert!(execution.enter_point_of_no_return());
    execution.record(dbflux_core::CancelOutcome::DeliveryFailed {
        reason: "the cancel request failed".into(),
    });

    let gui = tokio::spawn(async move {
        let (request, _body) = next_body(&mut register_peer).await;
        answer(
            &mut register_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionRegistered { accepted: true },
        )
        .await;
        let (request, body) = next_body(&mut poll_peer).await;
        answer(
            &mut poll_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionCancelRequested { cancel: false },
        )
        .await;
        let dbflux_ipc::IpcMessage::PollMcpExecution {
            state,
            cancel_outcome,
            ..
        } = body
        else {
            panic!("the second message is a poll");
        };
        let (request, body) = next_body(&mut finish_peer).await;
        assert!(matches!(
            body,
            dbflux_ipc::IpcMessage::FinishMcpExecution { .. }
        ));
        answer(
            &mut finish_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionFinished { accepted: true },
        )
        .await;
        (state, cancel_outcome)
    });

    let tracking = reporter
        .track(
            &state,
            execution.clone(),
            "truncate_table",
            None,
            dbflux_policy::ExecutionClassification::Destructive,
        )
        .await;
    // The first poll happens one interval after the registration was accepted.
    tokio::time::sleep(POLL_INTERVAL * 2).await;
    tracking.finish(false);

    let (state, cancel_outcome) = gui.await.expect("the fake GUI finishes");
    assert_eq!(state, dbflux_ipc::McpExecutionState::PastPointOfNoReturn);
    assert_eq!(
        cancel_outcome,
        Some(McpCancelOutcome::DeliveryFailed {
            reason: "the cancel request failed".into()
        }),
        "the GUI is told what the last cancel achieved instead of being asked again"
    );
}

#[tokio::test(start_paused = true)]
async fn a_registration_carries_the_tool_the_connection_and_its_profile_name() {
    use dbflux_core::{ConnectionProfile, DbConfig};

    let state = create_test_state();
    let profile = ConnectionProfile::new("Local Postgres", DbConfig::default_postgres());
    let profile_id = profile.id;
    state.profile_manager.write().await.add(profile);

    let (register, mut register_peer) = tokio::io::duplex(4096);
    let (finish, mut finish_peer) = tokio::io::duplex(4096);
    let (reporter, _client) = reporter_with(vec![register, finish]);
    let execution = ToolExecution::new(CancellationToken::new());

    let gui = tokio::spawn(async move {
        let (request, body) = next_body(&mut register_peer).await;
        let connected = profile_id.to_string();
        assert!(
            matches!(
                body,
                dbflux_ipc::IpcMessage::RegisterMcpExecution {
                    client_id,
                    tool,
                    connection_id: Some(ref connection),
                    profile_name: Some(ref name),
                    classification: dbflux_core::ExecutionClassification::Read,
                    ..
                } if client_id == "test-client"
                    && tool == "select_data"
                    && connection == &connected
                    && name == "Local Postgres"
            ),
            "the panel needs the tool, its connection and the profile name the user chose"
        );
        answer(
            &mut register_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionRegistered { accepted: true },
        )
        .await;
        let (request, body) = next_body(&mut finish_peer).await;
        assert!(matches!(
            body,
            dbflux_ipc::IpcMessage::FinishMcpExecution { .. }
        ));
        answer(
            &mut finish_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionFinished { accepted: true },
        )
        .await;
    });

    let tracking = reporter
        .track(
            &state,
            execution.clone(),
            "select_data",
            Some(&profile_id.to_string()),
            dbflux_policy::ExecutionClassification::Read,
        )
        .await;
    tracking.finish(false);
    gui.await.expect("the fake GUI reads the registration");
}
