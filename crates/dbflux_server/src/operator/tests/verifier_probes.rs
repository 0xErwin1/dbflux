//! Regression tests for what the independent verifier probed in typed
//! confirmation, result paging and schema names, driven through the wire
//! protocol like the rest of the operator tests.

use std::time::Duration;

use dbflux_core::{ColumnKind, ColumnMeta, EnvironmentRule, QueryResult, Value};
use serde_json::{Value as Json, json};

use super::harness::{FakeDatabase, Harness, Peer, ProfileSetup, execute_op};

const WRITE: &str = "UPDATE orders SET status = 'shipped' WHERE id = 1";
const DANGEROUS: &str = "DELETE FROM orders";

fn typed_environment() -> ProfileSetup {
    ProfileSetup {
        environment_rule: Some(EnvironmentRule::TypedConfirmation),
        ..ProfileSetup::default()
    }
}

fn confirm_op(session: &str, sql: &str, token: &str, phrase: &str) -> Json {
    let mut op = execute_op(session, sql);
    op["confirmation"] = json!({"token": token, "phrase": phrase});
    op
}

async fn challenge_for(peer: &mut Peer, session: &str, sql: &str) -> Json {
    let answer = peer.execute(session, sql).await;
    assert_eq!(answer["code"], "confirmation_required", "{answer}");
    assert!(answer["confirmation"].is_object(), "{answer}");
    answer["confirmation"].clone()
}

fn token(challenge: &Json) -> String {
    challenge["token"].as_str().expect("a token").to_string()
}

async fn confirmation_labels(harness: &Harness) -> Vec<String> {
    harness
        .audit_rows()
        .await
        .into_iter()
        .filter(|row| row.action.as_deref() == Some("operator_execute_statement"))
        .filter_map(|row| {
            serde_json::from_str::<Json>(&row.details_json.unwrap_or_default())
                .ok()
                .and_then(|details| details["confirmation"].as_str().map(str::to_string))
        })
        .collect()
}

#[tokio::test]
async fn the_token_is_bound_to_every_field_of_the_request() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let alterations: [(&str, Json); 5] = [
        ("database", json!("other")),
        ("limit", json!(10)),
        ("offset", json!(5)),
        ("statement_timeout_ms", json!(1000)),
        ("params", json!([{"Int": 7}])),
    ];
    for (field, value) in alterations {
        let challenge = challenge_for(&mut peer, &session, WRITE).await;
        let mut altered = confirm_op(&session, WRITE, &token(&challenge), "prod-orders");
        altered["request"][field] = value;
        let answer = peer.call(altered).await;
        assert_eq!(answer["code"], "confirmation_refused", "{field}: {answer}");
    }

    assert!(harness.database.executed().is_empty());
    let labels = confirmation_labels(&harness).await;
    assert_eq!(
        labels
            .iter()
            .filter(|label| *label == "refused:statement_mismatch")
            .count(),
        5,
        "{labels:?}"
    );
}

#[tokio::test]
async fn whitespace_comment_and_case_changes_are_another_statement() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    for variant in [
        "UPDATE orders SET status = 'shipped' WHERE id = 1 ",
        "UPDATE  orders SET status = 'shipped' WHERE id = 1",
        "UPDATE orders SET status = 'shipped' WHERE id = 1 -- ok",
        "UPDATE orders SET status = 'shipped' /* x */ WHERE id = 1",
        "update orders set status = 'shipped' where id = 1",
        "\nUPDATE orders SET status = 'shipped' WHERE id = 1",
    ] {
        let challenge = challenge_for(&mut peer, &session, WRITE).await;
        let answer = peer
            .call(confirm_op(
                &session,
                variant,
                &token(&challenge),
                "prod-orders",
            ))
            .await;
        assert_eq!(
            answer["code"], "confirmation_refused",
            "{variant:?}: {answer}"
        );
    }
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn every_phrase_variant_other_than_the_profile_name_is_refused() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let variants = [
        "Prod-Orders",
        "PROD-ORDERS",
        " prod-orders",
        "prod-orders ",
        "prod-orders\n",
        "prod\u{2011}orders",
        "prod\u{200b}-orders",
        "prod-orders\u{200b}",
        "",
        "prod",
        "prod-order",
    ];

    for phrase in variants {
        let challenge = challenge_for(&mut peer, &session, WRITE).await;
        let answer = peer
            .call(confirm_op(&session, WRITE, &token(&challenge), phrase))
            .await;
        assert_eq!(
            answer["code"], "confirmation_refused",
            "{phrase:?}: {answer}"
        );
    }

    assert!(harness.database.executed().is_empty());
    let labels = confirmation_labels(&harness).await;
    assert_eq!(
        labels
            .iter()
            .filter(|label| *label == "refused:wrong_phrase")
            .count(),
        variants.len(),
        "{labels:?}"
    );
}

#[tokio::test]
async fn a_batch_whose_later_statement_is_dangerous_is_challenged() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    for batch in [
        format!("SELECT 1; {DANGEROUS}"),
        "SELECT 1; DROP TABLE orders".to_string(),
        format!("UPDATE orders SET a = 1 WHERE id = 1; {DANGEROUS};"),
    ] {
        let answer = peer.execute(&session, &batch).await;
        assert_eq!(answer["code"], "confirmation_required", "{batch}: {answer}");
        assert!(answer["confirmation"].is_object(), "{batch}: {answer}");
    }
    assert!(harness.database.executed().is_empty());
}

#[tokio::test]
async fn neither_the_token_nor_a_wrong_phrase_reaches_the_audit_rows() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let wrong = "zz-wrong-phrase-zz";

    let refused = challenge_for(&mut peer, &session, WRITE).await;
    let answer = peer
        .call(confirm_op(&session, WRITE, &token(&refused), wrong))
        .await;
    assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    let accepted = challenge_for(&mut peer, &session, WRITE).await;
    let answer = peer
        .call(confirm_op(
            &session,
            WRITE,
            &token(&accepted),
            "prod-orders",
        ))
        .await;
    assert_eq!(answer["type"], "statement_executed", "{answer}");

    let rows = format!("{:?}", harness.audit_rows().await);
    for secret in [token(&refused), token(&accepted), wrong.to_string()] {
        assert!(
            !rows.contains(&secret),
            "{secret} leaked into the audit rows"
        );
    }
}

#[tokio::test]
async fn one_token_sent_twice_at_once_runs_the_statement_once() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let challenge = challenge_for(&mut peer, &session, WRITE).await;

    let first = peer
        .send(confirm_op(
            &session,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;
    let second = peer
        .send(confirm_op(
            &session,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;
    let answers = [peer.answer(first).await, peer.answer(second).await];

    let executed = answers
        .iter()
        .filter(|answer| answer["type"] == "statement_executed")
        .count();
    let refused = answers
        .iter()
        .filter(|answer| answer["code"] == "confirmation_refused")
        .count();
    assert_eq!((executed, refused), (1, 1), "{answers:?}");
    assert_eq!(harness.database.executed().len(), 1);
}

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

#[tokio::test]
async fn a_confirmed_statement_pages_without_running_again() {
    let database = FakeDatabase::new().with_executor(|_| Ok(numbered_rows(1200)));
    let harness = Harness::start_with(database, typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let challenge = challenge_for(&mut peer, &session, WRITE).await;

    let answer = peer
        .call(confirm_op(
            &session,
            WRITE,
            &token(&challenge),
            "prod-orders",
        ))
        .await;
    assert_eq!(answer["type"], "statement_executed", "{answer}");
    let cursor = answer["page"]["next_cursor"].as_str().expect("a cursor");
    let next = peer
        .call(json!({"op": "fetch_page", "session_id": session, "cursor": cursor}))
        .await;

    assert_eq!(next["type"], "page_fetched", "{next}");
    assert_eq!(next["page"]["rows_before"], 500, "{next}");
    assert_eq!(
        harness.database.executed().len(),
        1,
        "the statement ran once"
    );
}

#[tokio::test]
async fn a_confirmation_from_a_client_without_the_capability_is_audited_and_not_executed() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness
        .peer(&["sessions", "copy_profile", "approvals", "audit", "unlock"])
        .await;
    let session = peer.open_session(&harness.profile_id).await;
    let token = harness.plant_challenge(&session, WRITE).await;

    let answer = peer
        .call(confirm_op(&session, WRITE, &token, "prod-orders"))
        .await;

    assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    assert!(harness.database.executed().is_empty());
    assert!(
        confirmation_labels(&harness)
            .await
            .contains(&"refused:not_declared".to_string())
    );
}

#[tokio::test]
async fn schema_names_with_nul_empty_or_oversize_values_are_refused_before_any_driver_call() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let bad_names = [String::new(), "a\u{0}b".to_string(), "x".repeat(513)];

    for name in &bad_names {
        for op in [
            json!({"op": "schema_for_database", "session_id": session, "database": name}),
            json!({"op": "table_details", "session_id": session, "database": name, "table": "t"}),
            json!({"op": "table_details", "session_id": session, "database": "d", "schema": name, "table": "t"}),
            json!({"op": "table_details", "session_id": session, "database": "d", "table": name}),
        ] {
            let answer = peer.call(op.clone()).await;
            assert_eq!(answer["code"], "invalid_request", "{op}: {answer}");
        }
    }
    assert_eq!(harness.database.catalog_calls(), 0);
}

/// Rows `500..600` of a result are what a cursor keeps of a 600-row result:
/// `[{"Int":500}]` is 13 bytes, so one cursor holds 1300.
const ONE_CURSOR_BYTES: usize = 1300;

/// A budget whose share per connection (it is split by the harness's cap of
/// eight connections) holds one cursor and not two.
const BUDGET_WITH_ROOM_FOR_ONE_CURSOR_PER_CONNECTION: usize = (ONE_CURSOR_BYTES + 400) * 8;

async fn page_a_result(peer: &mut Peer, profile_id: &str) -> Json {
    let session = peer.open_session(profile_id).await;
    let answer = peer.execute(&session, "SELECT id FROM orders").await;
    assert_eq!(answer["type"], "statement_executed", "{answer}");
    answer["page"].clone()
}

#[tokio::test]
async fn expired_cursors_of_another_session_do_not_starve_a_connections_next_cursor() {
    let harness = Harness::start_with(
        FakeDatabase::new().with_executor(|_| Ok(numbered_rows(600))),
        ProfileSetup {
            cursor_ttl: Some(Duration::from_millis(100)),
            retained_budget: Some(BUDGET_WITH_ROOM_FOR_ONE_CURSOR_PER_CONNECTION),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let page = page_a_result(&mut peer, &harness.profile_id).await;
    assert!(page["next_cursor"].is_string(), "{page}");

    tokio::time::sleep(Duration::from_millis(300)).await;
    // The first session never pages again to sweep its own cursor.
    let page = page_a_result(&mut peer, &harness.profile_id).await;

    assert!(page["next_cursor"].is_string(), "{page}");
    assert!(page["cursor_unavailable"].is_null(), "{page}");
}

#[tokio::test]
async fn a_connection_at_its_share_does_not_block_another_connection_of_the_same_uid() {
    let harness = Harness::start_with(
        FakeDatabase::new().with_executor(|_| Ok(numbered_rows(600))),
        ProfileSetup {
            retained_budget: Some(BUDGET_WITH_ROOM_FOR_ONE_CURSOR_PER_CONNECTION),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut greedy = harness.full_peer().await;
    let page = page_a_result(&mut greedy, &harness.profile_id).await;
    assert!(
        page["next_cursor"].is_string(),
        "a connection alone can use its share: {page}"
    );

    let page = page_a_result(&mut greedy, &harness.profile_id).await;
    assert_eq!(page["cursor_unavailable"], "memory_budget", "{page}");

    let mut other = harness.full_peer().await;
    let page = page_a_result(&mut other, &harness.profile_id).await;
    assert!(page["next_cursor"].is_string(), "{page}");
}

#[tokio::test]
async fn a_confirmation_on_a_statement_that_needs_none_is_refused() {
    let harness = Harness::start_with(FakeDatabase::new(), typed_environment()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let for_write = challenge_for(&mut peer, &session, WRITE).await;

    for presented in [
        "00000000000000000000000000000000".to_string(),
        token(&for_write),
    ] {
        let answer = peer
            .call(confirm_op(&session, "SELECT 1", &presented, "prod-orders"))
            .await;
        assert_eq!(answer["code"], "confirmation_refused", "{answer}");
    }
    assert!(harness.database.executed().is_empty());
}
