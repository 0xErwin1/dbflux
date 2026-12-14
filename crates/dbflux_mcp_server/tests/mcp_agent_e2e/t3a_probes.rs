//! Agent-socket identity, isolation and limits (C2', C3, C11).
//!
//! Independent probes over the daemon path: a client cannot name itself, the
//! shared placeholder id is denied, agents do not see each other's approvals,
//! slots are released and silent peers end, and one idle deadline covers both
//! halves of a connection.
#![expect(clippy::expect_used, reason = "probe harness")]

use std::time::Duration;

use dbflux_mcp_server::daemon::{
    ConnectionBudget, DaemonLimits, DaemonServer, IdleDeadline, IdleTimeout,
};
use dbflux_mcp_server::state::SHARED_DAEMON_CLIENT_ID;
use rmcp::model::ClientInfo;

use super::*;

const AGENT_B: &str = "e2e-agent-b";

fn info(name: &str) -> ClientInfo {
    let mut client_info = ClientInfo::default();
    client_info.client_info.name = name.into();
    client_info
}

async fn serve_as(
    server: &DaemonServer,
    id: &str,
    announced: &str,
) -> RunningService<RoleClient, ClientInfo> {
    let (server_side, client_side) = tokio::net::UnixStream::pair().expect("pair");
    let (server, id) = (server.clone(), id.to_string());
    tokio::spawn(async move {
        if let Err(error) = server
            .serve_peer(server_side, dbflux_ipc::daemon_socket::current_uid(), &id)
            .await
        {
            eprintln!("{error}");
        }
    });
    let (read, write) = tokio::io::split(client_side);
    rmcp::serve_client(info(announced), (read, write))
        .await
        .expect("handshake")
}

fn spoofed(tool: &str, arguments: Value) -> CallToolRequestParams {
    serde_json::from_value(json!({"name": tool, "arguments": arguments,
        "_meta": {"client_id": AGENT, "actor_id": AGENT}}))
    .expect("params")
}

fn denied(result: &Result<CallToolResult, rmcp::ServiceError>) -> bool {
    result
        .as_ref()
        .map_or(true, |result| result.is_error == Some(true))
}

#[tokio::test]
async fn a_client_supplied_id_never_becomes_the_actor() {
    let state = build_state(ALLOW_ALL_ROLE, None);
    let runtime = state.runtime.clone();
    let server = DaemonServer::new(state, DaemonLimits::new(4, Duration::from_secs(30)));
    let client = serve_as(&server, "intruder", AGENT).await;
    let outcome = client
        .peer()
        .call_tool(spoofed("list_connections", json!({"client_id": AGENT})))
        .await;
    assert!(denied(&outcome), "{outcome:?}");
    let events = runtime
        .read()
        .await
        .audit_service()
        .query_extended(&dbflux_audit::query::AuditQueryFilter::default())
        .expect("audit");
    assert!(
        events.iter().all(|event| event.actor_id != AGENT)
            && events.iter().any(|event| event.actor_id == "intruder")
    );
    client.cancel().await.ok();
}

#[tokio::test]
async fn the_shared_placeholder_id_is_denied() {
    let server = DaemonServer::new(
        build_state(ALLOW_ALL_ROLE, None),
        DaemonLimits::new(4, Duration::from_secs(30)),
    );
    let client = serve_as(&server, SHARED_DAEMON_CLIENT_ID, "x").await;
    let outcome = client
        .peer()
        .call_tool(
            CallToolRequestParams::new("list_connections").with_arguments(serde_json::Map::new()),
        )
        .await;
    assert!(denied(&outcome), "{outcome:?}");
    client.cancel().await.ok();
}

#[tokio::test]
async fn agents_on_one_daemon_do_not_see_each_others_approvals() {
    let state = build_state(ADMIN_ROLE, None);
    {
        let mut runtime = state.runtime.write().await;
        runtime
            .upsert_trusted_client_mut(TrustedClientDto {
                id: AGENT_B.into(),
                name: "b".into(),
                issuer: None,
                active: true,
            })
            .expect("trust");
        runtime
            .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
                connection_id: String::new(),
                assignments: [AGENT, AGENT_B]
                    .iter()
                    .map(|actor| ConnectionPolicyAssignment {
                        actor_id: actor.to_string(),
                        scope: PolicyBindingScope {
                            connection_id: String::new(),
                        },
                        role_ids: vec![ADMIN_ROLE.into()],
                        policy_ids: vec![],
                    })
                    .collect(),
            })
            .expect("assign");
    }
    let runtime = state.runtime.clone();
    let server = DaemonServer::new(state, DaemonLimits::new(4, Duration::from_secs(30)));
    let first = serve_as(&server, AGENT, "a").await;
    let second = serve_as(&server, AGENT_B, AGENT).await;
    let pending_id = runtime
        .write()
        .await
        .approval_service_mut()
        .request_execution(&dbflux_approval::ExecutionPlan {
            connection_id: "conn".into(),
            actor_id: AGENT.into(),
            tool_id: "delete_records".into(),
            classification: dbflux_policy::ExecutionClassification::Destructive,
            payload: json!({}),
        })
        .expect("queue")
        .id
        .to_string();
    let seen_b = second
        .peer()
        .call_tool(spoofed("list_pending_executions", json!({})))
        .await
        .expect("list b");
    assert!(!format!("{seen_b:?}").contains(&pending_id));
    let seen_a = first
        .peer()
        .call_tool(
            CallToolRequestParams::new("list_pending_executions")
                .with_arguments(serde_json::Map::new()),
        )
        .await
        .expect("list a");
    assert!(format!("{seen_a:?}").contains(&pending_id));
    first.cancel().await.ok();
    second.cancel().await.ok();
}

#[tokio::test]
async fn slots_are_released_and_silent_peers_end() {
    let budget = ConnectionBudget::new(1);
    let first = budget.acquire(7).expect("first");
    assert!(budget.acquire(7).is_none() && budget.acquire(8).is_some());
    drop(first);
    assert!(budget.acquire(7).is_some());

    let server = DaemonServer::new(
        build_state(ALLOW_ALL_ROLE, None),
        DaemonLimits::new(1, Duration::from_millis(200)),
    );
    let (server_side, _client_side) = tokio::net::UnixStream::pair().expect("pair");
    assert!(
        tokio::time::timeout(
            Duration::from_secs(3),
            server.serve_peer(server_side, dbflux_ipc::daemon_socket::current_uid(), AGENT)
        )
        .await
        .is_ok()
    );

    let (server_side, client_side) = tokio::net::UnixStream::pair().expect("pair");
    drop(client_side);
    assert!(
        tokio::time::timeout(
            Duration::from_secs(3),
            server.serve_peer(server_side, dbflux_ipc::daemon_socket::current_uid(), AGENT)
        )
        .await
        .is_ok()
    );
}

/// Runs on paused time over an in-memory stream: the writes are spaced 40ms
/// apart against a 100ms deadline, which a paused clock advances exactly instead
/// of sleeping through, so the test cannot be made flaky by a loaded machine.
#[tokio::test(start_paused = true)]
async fn one_deadline_is_shared_by_reads_and_writes() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (server_side, mut client_side) = tokio::io::duplex(64);
    let (read_half, write_half) = tokio::io::split(server_side);
    let deadline = IdleDeadline::new(Duration::from_millis(100));
    let mut reader = IdleTimeout::shared(read_half, deadline.clone());
    let mut writer = IdleTimeout::shared(write_half, deadline);

    // The reads keep the connection busy well past one idle window, while the
    // write half stays quiet.
    let reads = tokio::spawn(async move {
        let mut byte = [0u8; 1];
        for _ in 0..5 {
            reader
                .read_exact(&mut byte)
                .await
                .expect("a read inside the deadline");
        }
    });
    for _ in 0..5 {
        client_side.write_all(b"x").await.expect("write");
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    reads.await.expect("the reads finish");

    // The write comes after the timeout that started with the connection, and it
    // is not cut: the deadline is the connection's, not the write half's.
    writer
        .write_all(b"y")
        .await
        .expect("a late write is not cut while the connection is active");
}
