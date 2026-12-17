//! The driver tunnel through the wire protocol: what a request of the driver
//! protocol meets on its way to the session's connection.

use std::time::Duration;

use dbflux_core::{
    ColumnKind, ColumnMeta, QueryResult, TableBrowseRequest, TableCountRequest, TableRef, Value,
};
use dbflux_ipc::driver_protocol::{DriverRequestBody, QueryRequestDto};
use serde_json::{Value as Json, json};

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup, tunnel_op};

fn numbered_rows(count: usize) -> QueryResult {
    QueryResult::table(
        vec![ColumnMeta {
            name: "id".to_string(),
            type_name: "int8".to_string(),
            kind: ColumnKind::Integer,
            nullable: false,
            is_primary_key: true,
        }],
        (0..count)
            .map(|index| vec![Value::Int(index as i64)])
            .collect(),
        None,
        Duration::ZERO,
    )
}

pub(super) fn request(sql: &str) -> QueryRequestDto {
    QueryRequestDto {
        sql: sql.to_string(),
        params: Vec::new(),
        limit: None,
        offset: None,
        statement_timeout_ms: None,
        database: None,
        execution_context: None,
    }
}

pub(super) async fn tunnel(peer: &mut Peer, session: &str, body: DriverRequestBody) -> Json {
    peer.call(tunnel_op(session, &body)).await
}

/// The variant a `driver_response` carries, e.g. `CountResult`.
pub(super) fn response_kind(answer: &Json) -> String {
    assert_eq!(answer["type"], "driver_response", "{answer}");
    answer["body"]
        .as_object()
        .and_then(|body| body.keys().next().cloned())
        .or_else(|| answer["body"].as_str().map(str::to_string))
        .unwrap_or_else(|| panic!("a response body: {answer}"))
}

pub(super) async fn tunnel_audit(harness: &Harness) -> Vec<Json> {
    harness
        .audit_rows()
        .await
        .into_iter()
        .filter(|row| row.action.as_deref() == Some("operator_driver_request"))
        .map(|row| {
            serde_json::from_str::<Json>(&row.details_json.unwrap_or_default())
                .unwrap_or(Json::Null)
        })
        .collect()
}

#[tokio::test]
async fn a_profile_listing_carries_the_metadata_of_its_driver_and_no_secret() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;

    let answer = peer.call(json!({"op": "list_profiles"})).await;

    assert_eq!(answer["type"], "profiles", "{answer}");
    let profile = &answer["profiles"][0];
    let metadata = &profile["driver_metadata"];
    assert_eq!(metadata["id"], "postgres", "{answer}");
    assert_eq!(metadata["category"], "Relational", "{answer}");
    assert_eq!(metadata["query_language"], "Sql", "{answer}");
    assert!(metadata["capabilities"].is_string() || metadata["capabilities"].is_number());
    let frame = answer.to_string();
    assert!(!frame.contains("db.internal"), "no profile detail: {frame}");
    assert!(!frame.contains("\"app\""), "no profile detail: {frame}");
}

#[tokio::test]
async fn the_hello_advertises_the_driver_tunnel() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let peer = harness.full_peer().await;

    let capabilities = peer.hello["capabilities"].as_array().expect("capabilities");

    assert!(
        capabilities.contains(&json!("driver_tunnel")),
        "{capabilities:?}"
    );
}

#[tokio::test]
async fn a_client_that_did_not_declare_the_tunnel_gets_no_tunnel_and_nothing_runs() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut legacy = harness.peer(&["sessions", "result_paging"]).await;
    let session = legacy.open_session(&harness.profile_id).await;

    let answer = tunnel(
        &mut legacy,
        &session,
        DriverRequestBody::CountTable {
            request: TableCountRequest::new(TableRef::new("orders")),
        },
    )
    .await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "not_supported", "{answer}");
    assert!(
        harness.database.calls().is_empty(),
        "nothing reached the driver"
    );
    let statements = legacy.execute(&session, "SELECT 1").await;
    assert_eq!(
        statements["type"], "statement_executed",
        "the operations a legacy client uses are unchanged: {statements}"
    );
}

#[tokio::test]
async fn read_and_metadata_requests_of_several_kinds_reach_the_connection() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let cases: Vec<(DriverRequestBody, &str, &str)> = vec![
        (
            DriverRequestBody::CountTable {
                request: TableCountRequest::new(TableRef::new("orders")),
            },
            "CountResult",
            "count_table",
        ),
        (
            DriverRequestBody::SchemaTypes {
                database: "orders".to_string(),
                schema: None,
            },
            "SchemaTypes",
            "schema_types",
        ),
        (
            DriverRequestBody::ActiveDatabase,
            "ActiveDatabaseResult",
            "active_database",
        ),
        (
            DriverRequestBody::KvKeyCount { keyspace: None },
            "KvKeyCountResult",
            "kv_key_count",
        ),
        (
            DriverRequestBody::RootSections,
            "RootSections",
            "root_sections",
        ),
        (
            DriverRequestBody::RootSectionItems {
                section_id: "buckets".to_string(),
                page_token: None,
            },
            "RootSectionPage",
            "root_section_items",
        ),
    ];

    for (body, expected_kind, expected_call) in cases {
        let answer = tunnel(&mut peer, &session, body.clone()).await;

        assert_eq!(response_kind(&answer), expected_kind, "{body:?}: {answer}");
        assert!(
            harness
                .database
                .calls()
                .contains(&expected_call.to_string()),
            "{body:?} reached {expected_call}: {:?}",
            harness.database.calls()
        );
    }
    let count = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::CountTable {
            request: TableCountRequest::new(TableRef::new("orders")),
        },
    )
    .await;
    assert_eq!(count["body"]["CountResult"]["count"], 42, "{count}");
    assert_eq!(count["classification"], "Read", "{count}");
    assert_eq!(count["environment"], "allow", "{count}");
}

#[tokio::test]
async fn a_browse_comes_back_as_result_sets_with_the_first_page_and_a_cursor() {
    let harness =
        Harness::start(FakeDatabase::new().with_executor(|_| Ok(numbered_rows(700)))).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::BrowseTable {
            request: TableBrowseRequest::new(TableRef::new("orders")),
        },
    )
    .await;

    assert_eq!(response_kind(&answer), "BrowseResultSets", "{answer}");
    let rows = &answer["body"]["BrowseResultSets"]["results"]["primary"]["result"]["rows"];
    assert_eq!(
        rows.as_array().expect("rows").len(),
        500,
        "one page of the 700"
    );
    let cursor = answer["page"]["next_cursor"]
        .as_str()
        .expect("a cursor for the rest");
    let next = peer
        .call(json!({"op": "fetch_page", "session_id": session, "cursor": cursor}))
        .await;
    assert_eq!(next["type"], "page_fetched", "{next}");
    assert_eq!(next["rows"].as_array().expect("rows").len(), 200);
}

#[tokio::test]
async fn a_tunnelled_request_the_gate_refuses_leaves_the_sessions_cursor_alive() {
    let harness = Harness::start_with(
        FakeDatabase::new().with_executor(|_| Ok(numbered_rows(700))),
        ProfileSetup {
            environment_rule: Some(dbflux_core::EnvironmentRule::TypedConfirmation),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let first = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::BrowseTable {
            request: TableBrowseRequest::new(TableRef::new("orders")),
        },
    )
    .await;
    let cursor = first["page"]["next_cursor"]
        .as_str()
        .expect("a cursor for the rest")
        .to_string();

    let mut refused = TableBrowseRequest::new(TableRef::new("orders"));
    refused.filter = Some("1=1; DELETE FROM orders; SELECT 1".to_string());
    let refusal = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::BrowseTable { request: refused },
    )
    .await;

    assert_eq!(refusal["code"], "confirmation_required", "{refusal}");
    let next = peer
        .call(json!({"op": "fetch_page", "session_id": session, "cursor": cursor}))
        .await;
    assert_eq!(next["type"], "page_fetched", "{next}");
}

#[tokio::test]
async fn a_tunnelled_browse_that_runs_ends_the_sessions_previous_cursor() {
    let harness =
        Harness::start(FakeDatabase::new().with_executor(|_| Ok(numbered_rows(700)))).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let browse = || DriverRequestBody::BrowseTable {
        request: TableBrowseRequest::new(TableRef::new("orders")),
    };
    let first = tunnel(&mut peer, &session, browse()).await;
    let cursor = first["page"]["next_cursor"]
        .as_str()
        .expect("a cursor for the rest")
        .to_string();

    tunnel(&mut peer, &session, browse()).await;

    let stale = peer
        .call(json!({"op": "fetch_page", "session_id": session, "cursor": cursor}))
        .await;
    assert_eq!(stale["code"], "cursor_not_found", "{stale}");
}

#[tokio::test]
async fn an_execute_through_the_tunnel_runs_as_a_statement_and_is_audited_as_one() {
    let harness = Harness::start(FakeDatabase::new().with_executor(|_| Ok(numbered_rows(3)))).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::Execute {
            request: request("SELECT id FROM orders"),
        },
    )
    .await;

    assert_eq!(response_kind(&answer), "ExecuteResultSets", "{answer}");
    assert_eq!(answer["classification"], "Read", "{answer}");
    assert_eq!(answer["page"]["rows_in_page"], 3, "{answer}");
    assert_eq!(harness.database.executed().len(), 1);
    let statements: Vec<_> = harness
        .audit_rows()
        .await
        .into_iter()
        .filter(|row| row.action.as_deref() == Some("operator_execute_statement"))
        .collect();
    assert_eq!(
        statements.len(),
        1,
        "the statement is audited as any statement"
    );
}

#[tokio::test]
async fn an_execute_with_a_handle_answers_the_handle_of_the_statement() {
    let harness = Harness::start(FakeDatabase::new().with_executor(|_| Ok(numbered_rows(1)))).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::ExecuteWithHandle {
            request: request("SELECT id FROM orders"),
        },
    )
    .await;

    assert_eq!(
        response_kind(&answer),
        "ExecuteWithHandleResultSets",
        "{answer}"
    );
    let body = &answer["body"]["ExecuteWithHandleResultSets"];
    assert!(body["handle_id"].is_string(), "{answer}");
    assert_eq!(
        body["results"]["primary"]["result"]["rows"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
}

#[tokio::test]
async fn data_reads_are_audited_by_kind_and_metadata_reads_are_not() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    tunnel(
        &mut peer,
        &session,
        DriverRequestBody::KvKeyCount { keyspace: None },
    )
    .await;
    tunnel(&mut peer, &session, DriverRequestBody::RootSections).await;
    tunnel(&mut peer, &session, DriverRequestBody::ActiveDatabase).await;

    let rows = tunnel_audit(&harness).await;
    assert_eq!(rows.len(), 1, "only the data read is audited: {rows:?}");
    assert_eq!(rows[0]["request_kind"], "kv_key_count", "{rows:?}");
    assert_eq!(rows[0]["classification"], "Read", "{rows:?}");
    assert_eq!(rows[0]["confirmation"], "not_required", "{rows:?}");
}

#[tokio::test]
async fn a_session_of_another_connection_is_not_reachable_through_the_tunnel() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut owner = harness.full_peer().await;
    let session = owner.open_session(&harness.profile_id).await;
    let mut stranger = harness.full_peer().await;

    let answer = tunnel(&mut stranger, &session, DriverRequestBody::RootSections).await;

    assert_eq!(answer["code"], "session_not_found", "{answer}");
    assert!(harness.database.calls().is_empty());
}

#[tokio::test]
async fn a_tunnelled_hello_describes_the_sessions_driver_and_opens_nothing() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(
        &mut peer,
        &session,
        DriverRequestBody::Hello(dbflux_ipc::driver_protocol::DriverHelloRequest {
            client_name: "desktop".to_string(),
            client_version: "0".to_string(),
            supported_versions: vec![dbflux_ipc::DRIVER_RPC_VERSION],
            requested_capabilities: Vec::new(),
            auth_token: None,
        }),
    )
    .await;

    assert_eq!(response_kind(&answer), "Hello", "{answer}");
    let hello = &answer["body"]["Hello"];
    assert_eq!(hello["driver_metadata"]["id"], "postgres", "{answer}");
    assert_eq!(hello["driver_kind"], "Postgres", "{answer}");
}

#[tokio::test]
async fn a_tunnelled_open_session_answers_for_the_session_itself_and_cannot_switch_profile() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let open = |profile_json: &str, password: Option<&str>| DriverRequestBody::OpenSession {
        profile_json: profile_json.to_string(),
        password: password.map(str::to_string),
        ssh_secret: None,
    };

    let own = tunnel(&mut peer, &session, open("", None)).await;
    assert_eq!(response_kind(&own), "SessionOpened", "{own}");
    assert_eq!(
        own["body"]["SessionOpened"]["session_id"], session,
        "the operator session is the only session: {own}"
    );
    assert_eq!(
        own["body"]["SessionOpened"]["metadata"]["id"], "postgres",
        "{own}"
    );

    for attempt in [
        open(r#"{"id":"another","name":"other"}"#, None),
        open("", Some("a password")),
    ] {
        let refused = tunnel(&mut peer, &session, attempt).await;
        assert_eq!(refused["type"], "error", "{refused}");
        assert_eq!(refused["code"], "invalid_request", "{refused}");
    }
    let sessions_after = peer.call(json!({"op": "list_profiles"})).await;
    assert_eq!(sessions_after["profiles"].as_array().map(Vec::len), Some(1));
}

#[tokio::test]
async fn a_tunnelled_close_session_closes_nothing() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let refused = tunnel(&mut peer, &session, DriverRequestBody::CloseSession).await;

    assert_eq!(refused["code"], "invalid_request", "{refused}");
    let still_open = tunnel(&mut peer, &session, DriverRequestBody::RootSections).await;
    assert_eq!(response_kind(&still_open), "RootSections", "{still_open}");
}

#[tokio::test]
async fn cancelling_through_the_tunnel_is_the_sessions_own_cancel() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(&mut peer, &session, DriverRequestBody::CancelActive).await;

    assert_eq!(response_kind(&answer), "Cancelled", "{answer}");
}

fn filtered_browse(filter: &str) -> DriverRequestBody {
    let mut browse = TableBrowseRequest::new(TableRef::new("orders"));
    browse.filter = Some(filter.to_string());
    DriverRequestBody::BrowseTable { request: browse }
}

#[tokio::test]
async fn reads_pass_on_a_read_only_profile_and_raw_sql_in_a_read_runs_under_required_read_only() {
    for setup in [
        ProfileSetup {
            read_only: true,
            ..ProfileSetup::default()
        },
        ProfileSetup {
            environment_rule: Some(dbflux_core::EnvironmentRule::ReadOnly),
            ..ProfileSetup::default()
        },
    ] {
        let harness = Harness::start_with(FakeDatabase::new(), setup).await;
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;

        let structured = tunnel(
            &mut peer,
            &session,
            DriverRequestBody::BrowseTable {
                request: TableBrowseRequest::new(TableRef::new("orders")),
            },
        )
        .await;
        let raw = tunnel(&mut peer, &session, filtered_browse("status = 'new'")).await;

        assert_eq!(
            response_kind(&structured),
            "BrowseResultSets",
            "{structured}"
        );
        assert_eq!(response_kind(&raw), "BrowseResultSets", "{raw}");
        assert_eq!(
            harness.database.enforcements_of("browse_table"),
            vec![
                dbflux_core::ReadOnlyEnforcement::None,
                dbflux_core::ReadOnlyEnforcement::Required
            ],
            "the structured browse carries no raw SQL; the filter runs where writes are refused"
        );
    }
}

#[tokio::test]
async fn a_raw_filter_runs_on_a_profile_that_allows_writes_when_it_reads_like_a_read() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = tunnel(&mut peer, &session, filtered_browse("status = 'new'")).await;

    assert_eq!(response_kind(&answer), "BrowseResultSets", "{answer}");
    assert_eq!(answer["classification"], "Read", "{answer}");
}
