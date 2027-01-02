//! `agent_session`: the operator link becomes an MCP stream served by the
//! machine's agent engine (T1, L7).

use std::sync::{Mutex, Once};
use std::time::Duration;

use dbflux_core::{ColumnKind, ColumnMeta, QueryResult, Value};
use dbflux_mcp::{
    CANONICAL_V1_TOOLS, ConnectionPolicyAssignmentDto, PolicyRoleDto, ToolPolicyDto,
    TrustedClientDto,
};
use dbflux_policy::{ConnectionPolicyAssignment, PolicyBindingScope};
use serde_json::{Value as Json, json};

use super::harness::{FakeDatabase, Harness, ProfileSetup};

const CLIENT: &str = "claude";
const ACTOR: &str = "operator-uid-4242\u{1f}claude";
const AGENT_CAPABILITIES: &[&str] = &["sessions", "agent_session"];

static LOG_LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());
static LOGGER_INSTALL: Once = Once::new();

struct CapturingLogger;

impl log::Log for CapturingLogger {
    fn enabled(&self, _metadata: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        if let Ok(mut lines) = LOG_LINES.lock() {
            lines.push(format!("{} {}", record.target(), record.args()));
        }
    }

    fn flush(&self) {}
}

static CAPTURING_LOGGER: CapturingLogger = CapturingLogger;

fn capture_logs() {
    LOGGER_INSTALL.call_once(|| {
        log::set_logger(&CAPTURING_LOGGER).expect("no other test installs a logger");
        log::set_max_level(log::LevelFilter::Trace);
    });
}

fn column(name: &str) -> ColumnMeta {
    ColumnMeta {
        name: name.to_string(),
        type_name: "text".to_string(),
        kind: ColumnKind::Text,
        nullable: true,
        is_primary_key: false,
    }
}

fn database_with_orders() -> FakeDatabase {
    FakeDatabase::new().with_executor(|_| {
        Ok(QueryResult::table(
            vec![column("id")],
            vec![vec![Value::Int(1)]],
            None,
            Duration::ZERO,
        ))
    })
}

fn engine_setup() -> ProfileSetup {
    ProfileSetup {
        agent_engine: true,
        ..ProfileSetup::default()
    }
}

async fn seed_agent_governance(harness: &Harness) {
    let mut runtime = harness.server.state.runtime.write().await;
    runtime
        .upsert_trusted_client_mut(TrustedClientDto {
            id: CLIENT.to_string(),
            name: "Claude on the link".to_string(),
            issuer: None,
            active: true,
        })
        .expect("trusted client");
    runtime
        .upsert_trusted_client_mut(TrustedClientDto {
            id: "dormant".to_string(),
            name: "Dormant".to_string(),
            issuer: None,
            active: false,
        })
        .expect("inactive client");
    runtime
        .upsert_policy_mut(ToolPolicyDto {
            id: "test/allow-all".to_string(),
            allowed_tools: CANONICAL_V1_TOOLS
                .iter()
                .map(|tool| (*tool).to_string())
                .collect(),
            allowed_classes: [
                "metadata",
                "read",
                "write",
                "destructive",
                "admin_safe",
                "admin",
                "admin_destructive",
            ]
            .iter()
            .map(|class| (*class).to_string())
            .collect(),
            approval_classes: Vec::new(),
        })
        .expect("allow-all policy");
    runtime
        .upsert_role_mut(PolicyRoleDto {
            id: "test/allow-all".to_string(),
            policy_ids: vec!["test/allow-all".to_string()],
        })
        .expect("allow-all role");
    for scope in [String::new(), harness.profile_id.clone()] {
        runtime
            .save_connection_policy_assignment_mut(ConnectionPolicyAssignmentDto {
                connection_id: scope.clone(),
                assignments: vec![ConnectionPolicyAssignment {
                    actor_id: CLIENT.to_string(),
                    scope: PolicyBindingScope {
                        connection_id: scope,
                    },
                    role_ids: vec!["test/allow-all".to_string()],
                    policy_ids: vec![],
                }],
            })
            .expect("assignment");
    }
    runtime.drain_events();
}

async fn start_agent(harness: &Harness) -> super::harness::Peer {
    let mut peer = harness.peer(AGENT_CAPABILITIES).await;
    assert!(
        peer.hello["capabilities"]
            .as_array()
            .expect("capabilities")
            .contains(&json!("agent_session")),
        "the engine advertises agent_session: {}",
        peer.hello
    );
    let answer = peer
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(answer["type"], "agent_session_started", "{answer}");
    assert_eq!(answer["client"], CLIENT, "{answer}");
    peer
}

async fn mcp_request(peer: &mut super::harness::Peer, id: u64, method: &str, params: Json) -> Json {
    let line = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
    peer.write_raw(&format!("{line}\n")).await;
    loop {
        let frame = peer.read_line().await.expect("the MCP server answers");
        assert!(
            frame.get("type").is_none(),
            "no operator reply after the switch: {frame}"
        );
        if frame["id"] == json!(id) {
            return frame;
        }
    }
}

async fn initialize(peer: &mut super::harness::Peer) {
    let answer = mcp_request(
        peer,
        1,
        "initialize",
        json!({
            "protocolVersion": "2024-11-05",
            "capabilities": {},
            "clientInfo": {"name": "test-link", "version": "0"},
        }),
    )
    .await;
    assert!(answer.get("result").is_some(), "{answer}");
    peer.write_raw("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
        .await;
}

async fn call_tool(peer: &mut super::harness::Peer, id: u64, name: &str, arguments: Json) -> Json {
    mcp_request(
        peer,
        id,
        "tools/call",
        json!({"name": name, "arguments": arguments}),
    )
    .await
}

#[tokio::test]
async fn a_switched_link_serves_mcp_lists_no_approval_tools_and_refuses_them() {
    let harness = Harness::start_with(database_with_orders(), engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = start_agent(&harness).await;
    initialize(&mut peer).await;

    let listed = mcp_request(&mut peer, 2, "tools/list", json!({})).await;
    let names: Vec<&str> = listed["result"]["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    assert!(!names.is_empty());
    assert!(!names.contains(&"approve_execution"), "{names:?}");
    assert!(!names.contains(&"reject_execution"), "{names:?}");
    assert!(names.contains(&"list_connections"), "{names:?}");
    assert!(
        !names.iter().any(|name| name.contains("saved_chart")),
        "a headless server has no interface for charts: {names:?}"
    );

    let refused = call_tool(
        &mut peer,
        3,
        "approve_execution",
        json!({"pending_id": "11111111-1111-1111-1111-111111111111"}),
    )
    .await;
    assert_eq!(
        refused["error"]["data"]["code"], "self_approval_forbidden",
        "{refused}"
    );
    let rejected = call_tool(
        &mut peer,
        31,
        "reject_execution",
        json!({
            "pending_id": "11111111-1111-1111-1111-111111111111",
            "reason": "no",
        }),
    )
    .await;
    assert_eq!(
        rejected["error"]["data"]["code"], "self_approval_forbidden",
        "{rejected}"
    );

    // A later operator frame is not read as an operator request.
    peer.write_raw(
        "{\"id\":99,\"sequence\":99,\"session_nonce\":\"whatever\",\"op\":\"unlock_store\",\
         \"passphrase\":\"not-a-passphrase\"}\n",
    )
    .await;
    if let Some(frame) = peer.read_line_within(Duration::from_millis(200)).await {
        assert!(
            frame.get("type").is_none(),
            "not an operator reply: {frame}"
        );
    }
    let listed = mcp_request(&mut peer, 4, "tools/list", json!({})).await;
    assert!(listed.get("result").is_some(), "{listed}");
}

#[tokio::test]
async fn frames_sent_together_with_the_switch_are_not_operator_requests() {
    let harness = Harness::start_with(database_with_orders(), engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = harness.peer(AGENT_CAPABILITIES).await;
    let nonce = peer.nonce();
    let switch = json!({
        "id": 2, "sequence": 1, "session_nonce": nonce,
        "op": "agent_session", "client": CLIENT,
    });
    let operator = json!({
        "id": 3, "sequence": 2, "session_nonce": nonce,
        "op": "unlock_store", "passphrase": "not-a-passphrase",
    });
    peer.write_raw(&format!("{switch}\n{operator}\n")).await;
    let reply = peer.read_line().await.expect("the switch is answered");
    assert_eq!(reply["type"], "agent_session_started", "{reply}");
    if let Some(frame) = peer.read_line_within(Duration::from_millis(200)).await {
        assert!(frame.get("type").is_none(), "no operator reply: {frame}");
    }
    initialize(&mut peer).await;
    let listed = mcp_request(&mut peer, 2, "tools/list", json!({})).await;
    assert!(listed.get("result").is_some(), "{listed}");
}

#[tokio::test]
async fn an_untrusted_unknown_invalid_or_overlong_client_is_refused_and_closed() {
    let mut setup = engine_setup();
    setup.agent_stream_cap = Some(1);
    let harness = Harness::start_with(database_with_orders(), setup).await;
    seed_agent_governance(&harness).await;
    let long = "x".repeat(200);
    for (client, code) in [
        ("ghost", "untrusted_client"),
        ("dormant", "untrusted_client"),
        ("", "invalid_request"),
        ("bad name", "invalid_request"),
        (long.as_str(), "invalid_request"),
    ] {
        let mut peer = harness.peer(AGENT_CAPABILITIES).await;
        let answer = peer
            .call(json!({"op": "agent_session", "client": client}))
            .await;
        assert_eq!(answer["type"], "error", "{client:?}: {answer}");
        assert_eq!(answer["code"], code, "{client:?}: {answer}");
        assert!(
            peer.read_line().await.is_none(),
            "a refused client closes: {client:?}"
        );
    }
    // None of the refusals took the one agent stream slot.
    let _valid = start_agent(&harness).await;
}

#[tokio::test]
async fn a_connection_with_an_open_session_cannot_switch() {
    let harness = Harness::start_with(database_with_orders(), engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = harness.peer(AGENT_CAPABILITIES).await;
    let session_id = peer.open_session(&harness.profile_id).await;
    let refused = peer
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(refused["type"], "error", "{refused}");
    assert_eq!(refused["code"], "invalid_request", "{refused}");
    let still = peer
        .call(json!({"op": "close_session", "session_id": session_id}))
        .await;
    assert_eq!(still["type"], "session_closed", "{still}");
    let switched = peer
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(switched["type"], "agent_session_started", "{switched}");
    initialize(&mut peer).await;
}

#[tokio::test]
async fn trust_ending_while_connected_refuses_calls_like_the_agent_socket() {
    let harness = Harness::start_with(database_with_orders(), engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = start_agent(&harness).await;
    initialize(&mut peer).await;
    let allowed = call_tool(&mut peer, 2, "list_connections", json!({})).await;
    assert!(allowed.get("result").is_some(), "{allowed}");

    {
        let mut runtime = harness.server.state.runtime.write().await;
        runtime
            .upsert_trusted_client_mut(TrustedClientDto {
                id: CLIENT.to_string(),
                name: "Claude on the link".to_string(),
                issuer: None,
                active: false,
            })
            .expect("deactivate the client");
    }
    let denied = call_tool(&mut peer, 3, "list_connections", json!({})).await;
    assert_eq!(
        denied["error"]["data"]["code"], "untrusted_client",
        "{denied}"
    );
    let again = mcp_request(&mut peer, 4, "tools/list", json!({})).await;
    assert!(
        again.get("result").is_some(),
        "the link stays open: {again}"
    );
}

#[tokio::test]
async fn audit_rows_of_the_agents_query_name_the_operator_client_and_link() {
    let harness = Harness::start_with(database_with_orders(), engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = start_agent(&harness).await;
    initialize(&mut peer).await;
    let counted = call_tool(
        &mut peer,
        2,
        "count_records",
        json!({"connection_id": harness.profile_id, "table": "orders"}),
    )
    .await;
    assert!(counted.get("result").is_some(), "{counted}");
    assert_eq!(counted["result"]["isError"], json!(false), "{counted}");

    let rows = harness.audit_rows().await;
    let query_rows: Vec<_> = rows
        .iter()
        .filter(|row| matches!(row.action.as_deref(), Some("query_execute")))
        .collect();
    assert!(!query_rows.is_empty(), "the query left a row: {rows:?}");
    for row in query_rows {
        assert_eq!(row.actor_id, ACTOR, "{row:?}");
        let details = row.details_json.as_deref().expect("details");
        assert!(details.contains("\"via\":\"operator_link\""), "{details}");
        assert!(details.contains("\"operator_uid\":4242"), "{details}");
        assert!(details.contains("\"client\":\"claude\""), "{details}");
    }
    let listed = call_tool(&mut peer, 3, "list_connections", json!({})).await;
    assert!(
        !listed.to_string().contains("do-not-leak"),
        "no stored credential in a result: {listed}"
    );
}

#[tokio::test]
async fn the_agent_stream_cap_is_separate_and_given_back_on_close() {
    let mut setup = engine_setup();
    setup.agent_stream_cap = Some(1);
    setup.operator_connection_cap = Some(1);
    let harness = Harness::start_with(database_with_orders(), setup).await;
    seed_agent_governance(&harness).await;
    let mut first = start_agent(&harness).await;
    initialize(&mut first).await;
    let counted = call_tool(
        &mut first,
        2,
        "count_records",
        json!({"connection_id": harness.profile_id, "table": "orders"}),
    )
    .await;
    assert!(counted.get("result").is_some(), "{counted}");
    assert_eq!(harness.database.dropped_connections(), 0);

    // The operator's own connection cap is free while an agent stream runs.
    let mut operator = harness.peer(&[]).await;
    let answer = operator.call(json!({"op": "list_profiles"})).await;
    assert_eq!(answer["type"], "profiles", "{answer}");
    drop(operator);

    // The second agent stream is refused at its own cap.
    let mut second = harness.peer(AGENT_CAPABILITIES).await;
    let refused = second
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(refused["type"], "error", "{refused}");
    assert_eq!(refused["code"], "too_many_sessions", "{refused}");
    drop(second);

    // Closing the link ends its sessions and returns the slot.
    let serving = first.serving.take().expect("the connection task");
    let (read, write) = first.into_halves();
    drop((read, write));
    tokio::time::timeout(Duration::from_secs(10), serving)
        .await
        .expect("closing the link ends its connection task")
        .expect("the connection task joins");
    let mut probe = harness.peer(AGENT_CAPABILITIES).await;
    let answer = probe
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(
        answer["type"], "agent_session_started",
        "the slot was returned: {answer}"
    );
    assert!(
        harness.database.dropped_connections() >= 1,
        "closing the link ended the agent's session"
    );
}

#[tokio::test]
async fn stopping_the_connection_closes_the_stream_ends_its_work_and_returns_the_slot() {
    let mut setup = engine_setup();
    setup.agent_stream_cap = Some(1);
    let (dropped_sender, mut dropped_receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut database = database_with_orders();
    database.dropped_notify = Some(dropped_sender);
    let harness = Harness::start_with(database, setup).await;
    seed_agent_governance(&harness).await;
    let mut first = start_agent(&harness).await;
    initialize(&mut first).await;
    let counted = call_tool(
        &mut first,
        2,
        "count_records",
        json!({"connection_id": harness.profile_id, "table": "orders"}),
    )
    .await;
    assert!(counted.get("result").is_some(), "{counted}");
    assert_eq!(harness.database.dropped_connections(), 0);

    let serving = first.serving.take().expect("the connection task");
    serving.abort();
    if let Err(error) = serving.await
        && !error.is_cancelled()
    {
        panic!("the connection task failed while being stopped: {error}");
    }
    let closed = tokio::time::timeout(Duration::from_secs(5), first.read_line())
        .await
        .expect("the aborted connection closes its MCP stream");
    assert!(closed.is_none(), "the stream is closed: {closed:?}");
    tokio::time::timeout(Duration::from_secs(5), dropped_receiver.recv())
        .await
        .expect("stopping the connection tears down its session work")
        .expect("the teardown notification");

    let mut probe = harness.peer(AGENT_CAPABILITIES).await;
    let answer = probe
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(
        answer["type"], "agent_session_started",
        "the slot was returned: {answer}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stopping_the_connection_cancels_a_running_mcp_query() {
    let mut setup = engine_setup();
    setup.agent_stream_cap = Some(1);
    let (started_sender, mut started_receiver) = tokio::sync::mpsc::unbounded_channel();
    let (cancel_sender, mut cancel_receiver) = tokio::sync::mpsc::unbounded_channel();
    let (release_sender, release_receiver) = std::sync::mpsc::channel();
    let mut database = database_with_orders();
    database.execution_sessions = true;
    database.describe_started = Some(started_sender);
    database.describe_gate = Some(Mutex::new(release_receiver));
    database.cancel_notify = Some(cancel_sender);
    let harness = Harness::start_with(database, setup).await;
    seed_agent_governance(&harness).await;
    let mut peer = start_agent(&harness).await;
    initialize(&mut peer).await;

    let request = json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": {
            "name": "insert_record",
            "arguments": {
                "connection_id": harness.profile_id,
                "table": "orders",
                "records": [{"id": 1}],
            },
        },
    });
    peer.write_raw(&format!("{request}\n")).await;
    tokio::time::timeout(Duration::from_secs(5), started_receiver.recv())
        .await
        .expect("the query reaches the driver")
        .expect("the started notification");

    let serving = peer.serving.take().expect("the connection task");
    serving.abort();
    if let Err(error) = serving.await
        && !error.is_cancelled()
    {
        panic!("the connection task failed while being stopped: {error}");
    }
    tokio::time::timeout(Duration::from_secs(5), cancel_receiver.recv())
        .await
        .expect("stopping the connection cancels its running query")
        .expect("the cancel notification");
    let closed = tokio::time::timeout(Duration::from_secs(5), peer.read_line())
        .await
        .expect("the aborted connection closes its MCP stream");
    assert!(closed.is_none(), "the stream is closed: {closed:?}");
    drop(release_sender);
}

#[tokio::test]
async fn agent_session_success_and_refusals_are_audited_with_bounded_identity() {
    capture_logs();
    let mut setup = engine_setup();
    setup.agent_stream_cap = Some(1);
    let harness = Harness::start_with(database_with_orders(), setup).await;
    seed_agent_governance(&harness).await;
    let long = format!("long-client-{}", "z".repeat(200));

    let mut first = start_agent(&harness).await;
    initialize(&mut first).await;

    let mut busy = harness.peer(AGENT_CAPABILITIES).await;
    let session = busy.open_session(&harness.profile_id).await;
    let refused = busy
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(refused["code"], "invalid_request", "{refused}");
    drop(busy);
    let _session = session;

    let mut capped = harness.peer(AGENT_CAPABILITIES).await;
    let refused = capped
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(refused["code"], "too_many_sessions", "{refused}");

    let mut untrusted = harness.peer(AGENT_CAPABILITIES).await;
    let refused = untrusted
        .call(json!({"op": "agent_session", "client": "ghost"}))
        .await;
    assert_eq!(refused["code"], "untrusted_client", "{refused}");

    let mut invalid = harness.peer(AGENT_CAPABILITIES).await;
    let refused = invalid
        .call(json!({"op": "agent_session", "client": long.as_str()}))
        .await;
    assert_eq!(refused["code"], "invalid_request", "{refused}");

    let rows = harness.audit_rows().await;
    let session_rows: Vec<_> = rows
        .iter()
        .filter(|row| row.action.as_deref() == Some("operator_agent_session"))
        .collect();
    let with_reason = |reason: &str| -> &dbflux_audit::AuditEventDto {
        session_rows
            .iter()
            .copied()
            .find(|row| {
                row.details_json
                    .as_deref()
                    .is_some_and(|details| details.contains(&format!("\"reason\":\"{reason}\"")))
            })
            .unwrap_or_else(|| panic!("an agent_session row for {reason}: {session_rows:?}"))
    };
    let success = with_reason("started");
    assert_eq!(success.outcome.as_deref(), Some("success"), "{success:?}");
    assert!(
        success.actor_id.contains("operator-uid-4242"),
        "{success:?}"
    );
    let details: Json =
        serde_json::from_str(success.details_json.as_deref().expect("details")).expect("json");
    assert_eq!(details["operator_uid"], json!(4242));
    assert_eq!(details["client"], json!(CLIENT));
    assert_eq!(details["via"], json!("operator_link"));

    for (reason, code) in [
        ("busy", "invalid_request"),
        ("capped", "too_many_sessions"),
        ("untrusted_client", "untrusted_client"),
    ] {
        let row = with_reason(reason);
        assert_eq!(row.error_code.as_deref(), Some(code), "{row:?}");
        assert!(row.actor_id.contains("operator-uid-4242"), "{row:?}");
        let details: Json =
            serde_json::from_str(row.details_json.as_deref().expect("details")).expect("json");
        assert_eq!(details["operator_uid"], json!(4242), "{details}");
        assert_eq!(details["via"], json!("operator_link"), "{details}");
    }
    let invalid_row = with_reason("invalid_client");
    assert_eq!(invalid_row.error_code.as_deref(), Some("invalid_request"));
    // The actor of an unusable client stays the plain operator: the linked
    // actor embeds the client id, and an invalid name never reaches it. The
    // bounded client the row names lives in its details instead.
    assert_eq!(invalid_row.actor_id, "operator-uid-4242");
    let invalid_details: Json =
        serde_json::from_str(invalid_row.details_json.as_deref().expect("details")).expect("json");
    let bounded = invalid_details["client"]
        .as_str()
        .expect("the bounded identity");
    assert!(bounded.chars().count() <= 65, "{bounded:?}");
    assert!(
        !invalid_row
            .details_json
            .as_deref()
            .unwrap_or_default()
            .contains("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"),
        "{invalid_row:?}"
    );
    let logs = LOG_LINES.lock().expect("captured logs").join("\n");
    assert!(!logs.contains(&long), "long client name reached the log");
}

#[tokio::test]
async fn the_idle_limit_applies_after_the_switch_to_an_mcp_stream() {
    let mut setup = engine_setup();
    setup.idle_timeout = Some(Duration::from_millis(500));
    let harness = Harness::start_with(database_with_orders(), setup).await;
    seed_agent_governance(&harness).await;
    let mut peer = start_agent(&harness).await;
    initialize(&mut peer).await;

    let next = tokio::time::timeout(Duration::from_secs(5), peer.read_line())
        .await
        .expect("the idle limit closes the switched MCP stream");
    assert!(
        next.is_none(),
        "the idle timeout closed the stream: {next:?}"
    );
}

#[tokio::test]
async fn a_rate_limited_agent_stream_row_names_the_operator_client_and_origin() {
    let mut setup = engine_setup();
    setup.agent_request_rate = Some((2, 0));
    let harness = Harness::start_with(database_with_orders(), setup).await;
    seed_agent_governance(&harness).await;
    let mut peer = start_agent(&harness).await;
    initialize(&mut peer).await;
    peer.write_raw("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
        .await;
    peer.write_raw("{\"jsonrpc\":\"2.0\",\"id\":7,\"method\":\"tools/list\",\"params\":{}}\n")
        .await;
    let refused = loop {
        let frame = peer
            .read_line()
            .await
            .expect("the rate refusal is answered");
        if frame["id"] == json!(7) {
            break frame;
        }
    };
    assert_eq!(
        refused["error"]["data"]["code"], "rate_limited",
        "{refused}"
    );
    let rows = harness.audit_rows().await;
    let row = rows
        .iter()
        .find(|row| row.error_code.as_deref() == Some("request_rate_limited"))
        .unwrap_or_else(|| panic!("a rate refusal row: {rows:?}"));
    assert_eq!(row.actor_id, ACTOR, "{row:?}");
    assert_eq!(row.source_id.as_deref(), Some("local"), "{row:?}");
    let details: Json =
        serde_json::from_str(row.details_json.as_deref().expect("details")).expect("json");
    assert_eq!(details["operator_uid"], json!(4242), "{details}");
    assert_eq!(details["client"], json!(CLIENT), "{details}");
    assert_eq!(details["via"], json!("operator_link"), "{details}");
}

#[tokio::test]
async fn an_invalid_first_mcp_message_does_not_log_its_payload() {
    capture_logs();
    let planted: &'static str = "planted-first-frame-sentinel-84b1";
    let harness = Harness::start_with(database_with_orders(), engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = start_agent(&harness).await;
    let bad = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "tools/call",
        "params": {"name": "nope", "arguments": {"sentinel": planted}},
    });
    peer.write_raw(&format!("{bad}\n")).await;
    let closed = tokio::time::timeout(Duration::from_secs(5), peer.read_line())
        .await
        .expect("an invalid first message closes the stream");
    assert!(closed.is_none(), "the stream is closed: {closed:?}");
    let logs = LOG_LINES.lock().expect("captured logs").join("\n");
    assert!(
        !logs.contains(planted),
        "the first-frame payload reached the log: {logs}"
    );
}

#[tokio::test]
async fn close_sessions_of_and_shutdown_clients_invalidate_linked_sessions_without_collisions() {
    let mut setup = engine_setup();
    setup.agent_stream_cap = Some(2);
    let (dropped_sender, mut dropped_receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut database = database_with_orders();
    database.dropped_notify = Some(dropped_sender);
    let harness = Harness::start_with(database, setup).await;
    seed_agent_governance(&harness).await;
    let mut first = start_agent(&harness).await;
    let mut second = start_agent(&harness).await;
    initialize(&mut first).await;
    initialize(&mut second).await;
    for peer in [&mut first, &mut second] {
        let counted = call_tool(
            peer,
            2,
            "count_records",
            json!({"connection_id": harness.profile_id, "table": "orders"}),
        )
        .await;
        assert!(counted.get("result").is_some(), "{counted}");
    }
    assert_eq!(harness.database.dropped_connections(), 0);

    let engine = harness
        .agent_engine
        .as_ref()
        .expect("the agent engine is wired");
    let (closed, failures) = engine.close_sessions_of(&harness.profile_id).await;
    assert_eq!(closed, 2, "each link keeps its own session");
    assert!(failures.is_empty(), "{failures:?}");
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(5), dropped_receiver.recv())
            .await
            .expect("the linked session was closed")
            .expect("the drop notification");
    }
    let errors = engine.shutdown_clients(Duration::from_secs(5)).await;
    assert!(errors.is_empty(), "{errors:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_profile_test_in_flight_blocks_the_switch_until_its_reply() {
    let (started_sender, mut started_receiver) = tokio::sync::mpsc::unbounded_channel();
    let (release_sender, release_receiver) = std::sync::mpsc::channel();
    let mut database = database_with_orders();
    database.own_connect_started = Some(started_sender);
    database.own_connect_gate = Some(Mutex::new(release_receiver));
    let harness = Harness::start_with(database, engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = harness.peer(&["connection_form", "agent_session"]).await;
    let settings = json!({
        "profile": serde_json::to_value(dbflux_core::ConnectionProfile::new(
            "switch-test",
            dbflux_core::DbConfig::default_postgres(),
        ))
        .expect("serialize the test profile"),
    });
    let test_id = peer
        .send(json!({
            "op": "test_profile",
            "test_id": "switch-test",
            "stored": false,
            "settings": settings,
        }))
        .await;
    tokio::time::timeout(Duration::from_secs(5), started_receiver.recv())
        .await
        .expect("the profile test reaches the driver")
        .expect("the started notification");
    let refused = peer
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(refused["code"], "invalid_request", "{refused}");
    let cancelled = peer
        .call(json!({"op": "cancel_profile_test", "test_id": "switch-test"}))
        .await;
    assert_eq!(cancelled["type"], "profile_test_cancelled", "{cancelled}");
    let answer = peer.answer(test_id).await;
    assert_eq!(answer["type"], "error", "{answer}");
    drop(release_sender);
    let switched = peer
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(
        switched["type"], "agent_session_started",
        "the switch is accepted after the test reply: {switched}"
    );
}

#[tokio::test]
async fn no_mcp_frame_argument_or_result_reaches_the_log() {
    capture_logs();
    let planted_argument: &'static str = "planted-argument-table-9f3a";
    let planted_result: &'static str = "planted-result-value-7c2e";
    let database = FakeDatabase::new().with_executor(move |_| {
        Ok(QueryResult::table(
            vec![column("secret")],
            vec![vec![Value::Text(planted_result.to_string())]],
            None,
            Duration::ZERO,
        ))
    });
    let harness = Harness::start_with(database, engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = start_agent(&harness).await;
    initialize(&mut peer).await;
    let selected = call_tool(
        &mut peer,
        2,
        "select_data",
        json!({
            "connection_id": harness.profile_id,
            "table": planted_argument,
            "limit": 1,
        }),
    )
    .await;
    assert!(selected.get("result").is_some(), "{selected}");
    let lines = LOG_LINES.lock().expect("captured logs").join("\n");
    assert!(
        !lines.contains(planted_argument),
        "argument reached log: {lines}"
    );
    assert!(
        !lines.contains(planted_result),
        "result reached log: {lines}"
    );
}

#[tokio::test]
async fn a_client_that_did_not_declare_the_capability_is_refused() {
    let harness = Harness::start_with(database_with_orders(), engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = harness.peer(&["sessions"]).await;
    let refused = peer
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(refused["type"], "error", "{refused}");
    assert_eq!(refused["code"], "not_supported", "{refused}");
    let still = peer.call(json!({"op": "list_profiles"})).await;
    assert_eq!(still["type"], "profiles", "{still}");
}

#[tokio::test]
async fn without_an_agent_engine_the_capability_is_absent_and_the_op_refused() {
    let harness = Harness::start(database_with_orders()).await;
    let mut peer = harness.peer(AGENT_CAPABILITIES).await;
    let capabilities = peer.hello["capabilities"].as_array().expect("capabilities");
    assert!(
        !capabilities.contains(&json!("agent_session")),
        "no engine, no capability: {}",
        peer.hello
    );
    let refused = peer
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(refused["type"], "error", "{refused}");
    assert_eq!(refused["code"], "not_supported", "{refused}");
    let still = peer.call(json!({"op": "list_profiles"})).await;
    assert_eq!(still["type"], "profiles", "{still}");
}

/// An agent engine whose serving half panics: the seam between the operator
/// connection and whatever serves it must let the connection task unwind —
/// giving the agent-stream slot back and closing the stream — the same way a
/// clean exit does.
struct PanickingEngine;

#[async_trait::async_trait]
impl crate::operator::AgentSessions for PanickingEngine {
    async fn close_sessions_of(&self, _profile_id: &str) -> u32 {
        0
    }

    async fn serve_agent_stream(
        &self,
        _read: Box<dyn tokio::io::AsyncRead + Unpin + Send>,
        _write: Box<dyn tokio::io::AsyncWrite + Unpin + Send>,
        _client: &str,
        _operator_uid: u32,
        _already_read: Vec<u8>,
    ) -> Result<(), String> {
        panic!("the agent engine panicked while serving the link");
    }
}

#[tokio::test]
async fn a_panicking_agent_engine_still_releases_the_slot_and_ends_the_connection() {
    let mut setup = engine_setup();
    setup.agent_stream_cap = Some(1);
    setup.agent_sessions = Some(std::sync::Arc::new(PanickingEngine));
    let harness = Harness::start_with(database_with_orders(), setup).await;
    seed_agent_governance(&harness).await;
    let mut peer = start_agent(&harness).await;

    let serving = peer.serving.take().expect("the connection task");
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(|_| {}));
    let panicked = tokio::time::timeout(Duration::from_secs(5), serving)
        .await
        .expect("the panicking connection task ends")
        .expect_err("the connection task ends by a panic");
    assert!(panicked.is_panic(), "the task ended by a panic: {panicked}");
    let message = panicked
        .into_panic()
        .downcast_ref::<&str>()
        .copied()
        .expect("the panic message");
    assert_eq!(
        message, "the agent engine panicked while serving the link",
        "the panic is the engine's"
    );
    let closed = tokio::time::timeout(Duration::from_secs(5), peer.read_line())
        .await
        .expect("the panicked connection closes its stream");
    assert!(closed.is_none(), "the stream is closed: {closed:?}");

    // The slot the panic unwound through was given back: a later switch has one.
    let mut probe = harness.peer(AGENT_CAPABILITIES).await;
    let answer = probe
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(
        answer["type"], "agent_session_started",
        "the slot was released: {answer}"
    );
    let probe_serving = probe.serving.take().expect("the probe's connection task");
    // Wait for the probe's own panic before restoring the hook, so its message
    // stays silenced; anything but the panic fails the test.
    if let Ok(ended) = tokio::time::timeout(Duration::from_secs(5), probe_serving).await
        && let Err(error) = ended
        && !error.is_panic()
    {
        panic!("the probe's connection task failed: {error}");
    }
    std::panic::set_hook(previous_hook);
}

#[tokio::test]
async fn two_silent_links_each_meet_their_own_idle_limit() {
    let mut setup = engine_setup();
    setup.idle_timeout = Some(Duration::from_millis(400));
    let harness = Harness::start_with(database_with_orders(), setup).await;
    seed_agent_governance(&harness).await;
    let mut first = start_agent(&harness).await;
    let mut second = start_agent(&harness).await;

    for peer in [&mut first, &mut second] {
        let closed = tokio::time::timeout(Duration::from_secs(5), peer.read_line())
            .await
            .expect("the idle limit closes the silent link");
        assert!(closed.is_none(), "the silent link is closed: {closed:?}");
    }

    // Both links gave their slots back: two more switches are served while
    // both replacement links stay open, so neither can borrow the other's slot.
    let mut first_again = harness.peer(AGENT_CAPABILITIES).await;
    let mut second_again = harness.peer(AGENT_CAPABILITIES).await;
    for another in [&mut first_again, &mut second_again] {
        let answer = another
            .call(json!({"op": "agent_session", "client": CLIENT}))
            .await;
        assert_eq!(
            answer["type"], "agent_session_started",
            "the idle-closed links released both slots: {answer}"
        );
    }
}

#[tokio::test]
async fn initialize_bytes_buffered_with_the_switch_are_served_after_it() {
    let harness = Harness::start_with(database_with_orders(), engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut peer = harness.peer(AGENT_CAPABILITIES).await;
    let nonce = peer.nonce();
    let switch = json!({
        "id": 2, "sequence": 1, "session_nonce": nonce,
        "op": "agent_session", "client": CLIENT,
    });
    let initialize = json!({
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {"protocolVersion": "2024-11-05", "capabilities": {},
                   "clientInfo": {"name": "test-link", "version": "0"}},
    });
    // One write: the switch and the valid MCP initialize it already carries.
    peer.write_raw(&format!("{switch}\n{initialize}\n")).await;
    let reply = peer.read_line().await.expect("the switch is answered");
    assert_eq!(reply["type"], "agent_session_started", "{reply}");
    let answer = peer
        .read_line()
        .await
        .expect("the buffered initialize is served after the switch");
    assert_eq!(answer["id"], json!(1), "{answer}");
    assert!(answer.get("result").is_some(), "{answer}");
    peer.write_raw("{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n")
        .await;
    let listed = mcp_request(&mut peer, 2, "tools/list", json!({})).await;
    assert!(listed.get("result").is_some(), "{listed}");
}

/// One `count_records` through the switched link, the agent's next call after
/// a credential change reconnects.
async fn count_through_link(peer: &mut super::harness::Peer, id: u64, profile_id: &str) {
    let counted = call_tool(
        peer,
        id,
        "count_records",
        json!({"connection_id": profile_id, "table": "orders"}),
    )
    .await;
    assert!(counted.get("result").is_some(), "{counted}");
}

/// The password the link's latest connect handed the driver.
fn last_login_password(harness: &Harness) -> Option<String> {
    harness
        .database
        .own_logins
        .lock()
        .expect("the driver's logins")
        .last()
        .and_then(|(_, password)| password.clone())
}

/// Saves the harness profile in its database and stores its password.
async fn prepare_stored_profile(harness: &Harness) {
    {
        let manager = harness.server.state.profile_manager.read().await;
        let profile = manager
            .profiles
            .first()
            .expect("the harness profile")
            .clone();
        let path = harness
            .server
            .state
            .profile_store_path
            .clone()
            .expect("a profile database");
        dbflux_app::config_loader::save_profile_at(&path, &profile).expect("persist the profile");
    }
    harness
        .server
        .store
        .set(
            &harness.profile_id,
            "password",
            &secrecy::SecretString::from("first-password"),
        )
        .expect("keep the password");
}

#[tokio::test]
async fn replacing_updating_or_removing_a_credential_invalidates_the_linked_session() {
    let mut setup = engine_setup();
    setup.with_profile_store = true;
    setup.unlocked_store = true;
    setup.via_store = true;
    setup.store_provider = true;
    let harness = Harness::start_with(database_with_orders(), setup).await;
    seed_agent_governance(&harness).await;
    prepare_stored_profile(&harness).await;
    let mut agent = start_agent(&harness).await;
    initialize(&mut agent).await;
    let mut admin = harness.peer(&["profile_admin", "profile_edit"]).await;

    // The link holds the profile's one cached session.
    let counted = call_tool(
        &mut agent,
        2,
        "count_records",
        json!({"connection_id": harness.profile_id, "table": "orders"}),
    )
    .await;
    assert!(counted.get("result").is_some(), "{counted}");
    assert_eq!(harness.database.dropped_connections(), 0);
    assert_eq!(
        last_login_password(&harness).as_deref(),
        Some("first-password")
    );

    let replaced = admin
        .call(json!({
            "op": "replace_secret", "profile_id": harness.profile_id,
            "kind": "database_password", "value": "next-password",
        }))
        .await;
    assert_eq!(replaced["type"], "secret_replaced", "{replaced}");
    assert_eq!(replaced["sessions_closed"], json!(1), "{replaced}");
    assert_eq!(
        harness.database.dropped_connections(),
        1,
        "the replaced credential ended the linked cached session"
    );

    // The link stays an MCP stream and its next call reconnects with the new value.
    let counted = call_tool(
        &mut agent,
        3,
        "count_records",
        json!({"connection_id": harness.profile_id, "table": "orders"}),
    )
    .await;
    assert!(counted.get("result").is_some(), "{counted}");
    assert_eq!(harness.database.dropped_connections(), 1);
    assert_eq!(
        last_login_password(&harness).as_deref(),
        Some("next-password"),
        "the next call reads the replaced credential"
    );

    let read = admin
        .call(json!({"op": "read_profile", "profile_id": harness.profile_id}))
        .await;
    assert_eq!(read["type"], "profile_settings", "{read}");
    let unchanged = json!({
        "profile": read["settings"]["profile"],
        "proxy_profile": read["settings"]["proxy_profile"],
    });
    let updated = admin
        .call(json!({"op": "update_profile", "update": unchanged}))
        .await;
    assert_eq!(updated["type"], "profile_updated", "{updated}");
    assert_eq!(updated["sessions_closed"], json!(1), "{updated}");
    assert_eq!(
        harness.database.dropped_connections(),
        2,
        "the updated settings ended the linked cached session"
    );

    count_through_link(&mut agent, 4, &harness.profile_id).await;

    let removed = admin
        .call(json!({"op": "remove_profile", "profile_id": harness.profile_id}))
        .await;
    assert_eq!(removed["type"], "profile_removed", "{removed}");
    assert_eq!(
        harness.database.dropped_connections(),
        3,
        "the removal ended the linked cached session"
    );
}

#[tokio::test]
async fn capability_and_no_engine_refusals_are_audited_with_the_link_identity() {
    let harness = Harness::start_with(database_with_orders(), engine_setup()).await;
    seed_agent_governance(&harness).await;
    let mut limited = harness.peer(&["sessions"]).await;
    let refused = limited
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(refused["code"], "not_supported", "{refused}");

    let bare = Harness::start(database_with_orders()).await;
    let mut peer = bare.peer(AGENT_CAPABILITIES).await;
    let refused = peer
        .call(json!({"op": "agent_session", "client": CLIENT}))
        .await;
    assert_eq!(refused["code"], "not_supported", "{refused}");

    for (harness, reason) in [(&harness, "capability_missing"), (&bare, "no_agent_engine")] {
        let rows = harness.audit_rows().await;
        let row = rows
            .iter()
            .find(|row| {
                row.action.as_deref() == Some("operator_agent_session")
                    && row
                        .details_json
                        .as_deref()
                        .unwrap_or_default()
                        .contains(&format!("\"reason\":\"{reason}\""))
            })
            .unwrap_or_else(|| panic!("an agent_session row for {reason}: {rows:?}"));
        assert_eq!(row.outcome.as_deref(), Some("failure"), "{row:?}");
        assert_eq!(row.error_code.as_deref(), Some("not_supported"), "{row:?}");
        assert_eq!(row.actor_id, ACTOR, "{row:?}");
        let details: Json =
            serde_json::from_str(row.details_json.as_deref().expect("details")).expect("json");
        assert_eq!(details["operator_uid"], json!(4242), "{details}");
        assert_eq!(details["client"], json!(CLIENT), "{details}");
        assert_eq!(details["via"], json!("operator_link"), "{details}");
    }
}
