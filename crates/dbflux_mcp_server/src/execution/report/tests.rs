use std::sync::Arc;

use dbflux_ipc::protocol::McpCancelOutcome;
use dbflux_ipc::{
    AppControlRequest, AppControlResponse,
    framing::{recv_app_control_msg, send_app_control_msg},
};
use std::time::Duration;
use tokio::io::DuplexStream;

use tokio_util::sync::CancellationToken;

use super::{MAX_POLL_FAILURES, McpExecutionReporter, POLL_INTERVAL};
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

/// The profile name is looked up on the reporter task: a tool call must not wait
/// for the profile store before it runs.
#[tokio::test(start_paused = true)]
async fn tracking_a_call_does_not_wait_for_the_profile_store() {
    use dbflux_core::{ConnectionProfile, DbConfig};

    let state = create_test_state();
    let profile = ConnectionProfile::new("Local Postgres", DbConfig::default_postgres());
    let profile_id = profile.id;
    let mut profiles = state.profile_manager.write().await;
    profiles.add(profile);

    let (register, mut register_peer) = tokio::io::duplex(4096);
    let (finish, _finish_peer) = tokio::io::duplex(4096);
    let (reporter, _client) = reporter_with(vec![register, finish]);
    let execution = ToolExecution::new(CancellationToken::new());

    let tracking = tokio::time::timeout(
        Duration::from_millis(1),
        reporter.track(
            &state,
            execution.clone(),
            "select_data",
            Some(&profile_id.to_string()),
            dbflux_policy::ExecutionClassification::Read,
        ),
    )
    .await
    .expect("tracking a call must not wait for the profile store");

    // The lookup moved to the reporter task, which is still waiting for the
    // store to be readable.
    drop(profiles);
    let (request, body) = next_body(&mut register_peer).await;
    assert!(
        matches!(
            body,
            dbflux_ipc::IpcMessage::RegisterMcpExecution {
                profile_name: Some(ref name),
                ..
            } if name == "Local Postgres"
        ),
        "the registration still carries the profile name"
    );
    answer(
        &mut register_peer,
        request,
        dbflux_ipc::IpcResponse::McpExecutionRegistered { accepted: true },
    )
    .await;
    tracking.finish(false);
}

/// One missed poll does not end the reporting: the GUI still tracks the call, so
/// the next poll is answered and the call's end is still sent.
#[tokio::test(start_paused = true)]
async fn a_failed_poll_is_retried_and_the_finish_is_still_sent() {
    let (register, mut register_peer) = tokio::io::duplex(4096);
    let (dropped_poll, dropped_peer) = tokio::io::duplex(4096);
    drop(dropped_peer);
    let (poll, mut poll_peer) = tokio::io::duplex(4096);
    let (finish, mut finish_peer) = tokio::io::duplex(4096);
    let (reporter, client) = reporter_with(vec![register, dropped_poll, poll, finish]);
    let state = create_test_state();
    let execution = ToolExecution::new(CancellationToken::new());
    let (answered_poll, poll_was_answered) = tokio::sync::oneshot::channel();

    let gui = tokio::spawn(async move {
        let (request, _body) = next_body(&mut register_peer).await;
        answer(
            &mut register_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionRegistered { accepted: true },
        )
        .await;

        let (request, body) = next_body(&mut poll_peer).await;
        assert!(
            matches!(body, dbflux_ipc::IpcMessage::PollMcpExecution { .. }),
            "the poll after the failed one still asks about the call"
        );
        answer(
            &mut poll_peer,
            request,
            dbflux_ipc::IpcResponse::McpExecutionCancelRequested { cancel: false },
        )
        .await;
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = answered_poll.send(());

        let (request, body) = next_body(&mut finish_peer).await;
        let dbflux_ipc::IpcMessage::FinishMcpExecution { status, .. } = body else {
            panic!("the call ends with a finish message");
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
            "select_data",
            None,
            dbflux_policy::ExecutionClassification::Read,
        )
        .await;
    poll_was_answered
        .await
        .expect("the retried poll is answered");
    tracking.finish(false);

    assert_eq!(
        gui.await.expect("the fake GUI finishes"),
        dbflux_ipc::McpExecutionStatus::Completed
    );
    assert_eq!(
        client.remaining_fixture_streams(),
        0,
        "the reporter used the retried poll and then the finish"
    );
}

/// Polling gives up after the failure limit, and the call's end is still sent so
/// a GUI that recovers learns how it went.
#[tokio::test(start_paused = true)]
async fn polling_gives_up_after_the_failure_limit_and_still_finishes() {
    let (register, mut register_peer) = tokio::io::duplex(4096);
    let mut streams = vec![register];
    for _ in 0..MAX_POLL_FAILURES {
        let (unanswered, peer) = tokio::io::duplex(4096);
        drop(peer);
        streams.push(unanswered);
    }
    let (finish, mut finish_peer) = tokio::io::duplex(4096);
    streams.push(finish);
    let (reporter, client) = reporter_with(streams);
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
            panic!("the call ends with a finish message even after giving up on polls");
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
            "select_data",
            None,
            dbflux_policy::ExecutionClassification::Read,
        )
        .await;
    tokio::time::sleep(POLL_INTERVAL * (MAX_POLL_FAILURES + 2)).await;
    tracking.finish(false);

    assert_eq!(
        gui.await.expect("the fake GUI finishes"),
        dbflux_ipc::McpExecutionStatus::Completed
    );
    assert_eq!(
        client.remaining_fixture_streams(),
        0,
        "every failed poll and the finish were sent"
    );
}
