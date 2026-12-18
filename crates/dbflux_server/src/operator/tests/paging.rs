//! Paged results through the wire protocol: the first page with a cursor, the
//! later pages, and every way a cursor stops being good.

use std::sync::{Arc, Barrier};
use std::time::Duration;

use dbflux_core::{ColumnKind, ColumnMeta, QueryResult, Value};
use serde_json::{Value as Json, json};

use super::harness::{FakeDatabase, Harness, ProfileSetup};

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

/// A database whose every statement answers `count` numbered rows, ignoring
/// the row limit it is given, like a driver without `REQUEST_ROW_LIMIT`.
fn database_with_rows(count: usize) -> FakeDatabase {
    FakeDatabase::new().with_executor(move |_| Ok(numbered_rows(count)))
}

fn ids(rows: &Json) -> Vec<i64> {
    rows.as_array()
        .expect("rows")
        .iter()
        .map(|row| row[0]["Int"].as_i64().expect("an integer cell"))
        .collect()
}

fn first_page_rows(answer: &Json) -> Vec<i64> {
    ids(&answer["results"]["primary"]["result"]["rows"])
}

async fn fetch(peer: &mut super::harness::Peer, session: &str, cursor: &str) -> Json {
    peer.call(json!({"op": "fetch_page", "session_id": session, "cursor": cursor}))
        .await
}

#[tokio::test]
async fn the_hello_advertises_result_paging() {
    let harness = Harness::start(database_with_rows(1)).await;
    let peer = harness.full_peer().await;

    let capabilities = peer.hello["capabilities"].as_array().expect("capabilities");
    assert!(
        capabilities.contains(&json!("result_paging")),
        "{capabilities:?}"
    );
}

#[tokio::test]
async fn a_large_result_is_paged_from_one_run_of_the_statement() {
    let harness = Harness::start(database_with_rows(1200)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id FROM orders").await;

    assert_eq!(answer["type"], "statement_executed", "{answer}");
    assert_eq!(first_page_rows(&answer), (0..500).collect::<Vec<_>>());
    let page = &answer["page"];
    assert_eq!(page["page_size"], 500);
    assert_eq!(page["rows_in_page"], 500);
    assert_eq!(page["rows_before"], 0);
    assert_eq!(page["rows_retained"], 1200);
    assert_eq!(page["truncated_at_hard_cap"], false);
    let first_cursor = page["next_cursor"].as_str().expect("a cursor").to_string();

    let second = fetch(&mut peer, &session, &first_cursor).await;
    assert_eq!(second["type"], "page_fetched", "{second}");
    assert_eq!(ids(&second["rows"]), (500..1000).collect::<Vec<_>>());
    assert_eq!(second["page"]["rows_before"], 500);
    let second_cursor = second["page"]["next_cursor"]
        .as_str()
        .expect("a cursor for the last page")
        .to_string();
    assert_ne!(second_cursor, first_cursor, "every page has its own cursor");

    let third = fetch(&mut peer, &session, &second_cursor).await;
    assert_eq!(ids(&third["rows"]), (1000..1200).collect::<Vec<_>>());
    assert_eq!(third["page"]["rows_in_page"], 200);
    assert!(
        third["page"]["next_cursor"].is_null(),
        "the last page has no cursor"
    );

    assert_eq!(
        harness.database.executed().len(),
        1,
        "later pages never run the statement again"
    );
}

#[tokio::test]
async fn the_driver_is_asked_for_the_hard_cap_not_for_one_page() {
    let harness = Harness::start(database_with_rows(3)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    peer.execute(&session, "SELECT id FROM orders").await;

    assert_eq!(
        harness.database.executed(),
        vec![("SELECT id FROM orders".to_string(), Some(10_000))]
    );
}

#[tokio::test]
async fn a_result_that_fits_one_page_has_page_info_and_no_cursor() {
    let harness = Harness::start(database_with_rows(40)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id FROM orders").await;

    assert_eq!(first_page_rows(&answer).len(), 40);
    assert!(answer["page"]["next_cursor"].is_null(), "{answer}");
    assert_eq!(answer["page"]["rows_retained"], 40);
    assert_eq!(answer["page"]["truncated_at_hard_cap"], false);
}

#[tokio::test]
async fn the_request_limit_is_the_page_size_clamped_to_the_page_maximum() {
    let harness = Harness::start(database_with_rows(300)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let mut small = super::harness::execute_op(&session, "SELECT id FROM orders");
    small["request"]["limit"] = json!(100);
    let answer = peer.call(small).await;
    assert_eq!(first_page_rows(&answer).len(), 100);
    assert_eq!(answer["page"]["page_size"], 100);
    assert_eq!(answer["page"]["rows_retained"], 300);

    let mut huge = super::harness::execute_op(&session, "SELECT id FROM orders");
    huge["request"]["limit"] = json!(50_000);
    let answer = peer.call(huge).await;
    assert_eq!(
        first_page_rows(&answer).len(),
        300,
        "300 rows fit one page of 500"
    );
    assert_eq!(answer["page"]["page_size"], 500);
}

#[tokio::test]
async fn a_cursor_is_good_once() {
    let harness = Harness::start(database_with_rows(1200)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let answer = peer.execute(&session, "SELECT id FROM orders").await;
    let first = answer["page"]["next_cursor"]
        .as_str()
        .expect("cursor")
        .to_string();

    let second = fetch(&mut peer, &session, &first).await;
    let replay = fetch(&mut peer, &session, &first).await;

    assert_eq!(replay["type"], "error", "{replay}");
    assert_eq!(replay["code"], "cursor_not_found", "{replay}");
    // The refused replay did not disturb the live cursor.
    let live = second["page"]["next_cursor"].as_str().expect("cursor");
    let third = fetch(&mut peer, &session, live).await;
    assert_eq!(third["type"], "page_fetched", "{third}");
}

#[tokio::test]
async fn a_cursor_dies_when_the_sessions_next_statement_runs() {
    let harness = Harness::start(database_with_rows(1200)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let answer = peer.execute(&session, "SELECT id FROM orders").await;
    let cursor = answer["page"]["next_cursor"]
        .as_str()
        .expect("cursor")
        .to_string();

    peer.execute(&session, "SELECT 1").await;

    let stale = fetch(&mut peer, &session, &cursor).await;
    assert_eq!(stale["code"], "cursor_not_found", "{stale}");
}

#[tokio::test]
async fn a_cursor_dies_with_its_session() {
    let harness = Harness::start(database_with_rows(1200)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let answer = peer.execute(&session, "SELECT id FROM orders").await;
    let cursor = answer["page"]["next_cursor"]
        .as_str()
        .expect("cursor")
        .to_string();

    let closed = peer
        .call(json!({"op": "close_session", "session_id": session}))
        .await;
    assert_eq!(closed["type"], "session_closed", "{closed}");

    let stale = fetch(&mut peer, &session, &cursor).await;
    assert_eq!(stale["code"], "session_not_found", "{stale}");
}

#[tokio::test]
async fn a_cursor_is_bound_to_the_session_and_the_connection_that_ran_the_statement() {
    let harness = Harness::start(database_with_rows(1200)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let other_session = peer.open_session(&harness.profile_id).await;
    let answer = peer.execute(&session, "SELECT id FROM orders").await;
    let cursor = answer["page"]["next_cursor"]
        .as_str()
        .expect("cursor")
        .to_string();

    let wrong_session = fetch(&mut peer, &other_session, &cursor).await;
    assert_eq!(wrong_session["code"], "cursor_not_found", "{wrong_session}");

    let mut stranger = harness.full_peer().await;
    let wrong_connection = fetch(&mut stranger, &session, &cursor).await;
    assert_eq!(
        wrong_connection["code"], "session_not_found",
        "{wrong_connection}"
    );

    // Neither attempt spent the cursor.
    let page = fetch(&mut peer, &session, &cursor).await;
    assert_eq!(page["type"], "page_fetched", "{page}");
}

#[tokio::test]
async fn a_garbage_cursor_is_not_found() {
    let harness = Harness::start(database_with_rows(10)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    for cursor in ["", "0", "not-a-cursor", &"f".repeat(4096)] {
        let answer = fetch(&mut peer, &session, cursor).await;
        assert_eq!(answer["code"], "cursor_not_found", "{cursor:?}: {answer}");
    }
}

#[tokio::test]
async fn an_expired_cursor_is_refused() {
    let harness = Harness::start_with(
        database_with_rows(1200),
        ProfileSetup {
            cursor_ttl: Some(Duration::from_millis(100)),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    let answer = peer.execute(&session, "SELECT id FROM orders").await;
    let cursor = answer["page"]["next_cursor"]
        .as_str()
        .expect("cursor")
        .to_string();

    tokio::time::sleep(Duration::from_millis(300)).await;

    let expired = fetch(&mut peer, &session, &cursor).await;
    assert_eq!(expired["code"], "cursor_not_found", "{expired}");
}

#[tokio::test]
async fn a_session_holds_a_bounded_number_of_cursors() {
    let barrier = Arc::new(Barrier::new(6));
    let gate = Arc::clone(&barrier);
    let database = FakeDatabase::new().with_executor(move |_| {
        // Every statement is inside the driver before any of them returns, so
        // none of them is "the next statement" of another: they all keep
        // their cursor, up to the allowance.
        gate.wait();
        Ok(numbered_rows(600))
    });
    let harness = Harness::start(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let mut ids_sent = Vec::new();
    for _ in 0..6 {
        ids_sent.push(
            peer.send(super::harness::execute_op(
                &session,
                "SELECT id FROM orders",
            ))
            .await,
        );
    }
    let mut with_cursor = 0;
    let mut refused = 0;
    for id in ids_sent {
        let answer = peer.answer(id).await;
        assert_eq!(answer["type"], "statement_executed", "{answer}");
        assert_eq!(
            first_page_rows(&answer).len(),
            500,
            "the first page is always delivered"
        );
        if answer["page"]["next_cursor"].is_string() {
            with_cursor += 1;
        } else {
            assert_eq!(
                answer["page"]["cursor_unavailable"], "too_many_cursors",
                "{answer}"
            );
            refused += 1;
        }
    }
    assert_eq!((with_cursor, refused), (4, 2));
}

#[tokio::test]
async fn the_hard_cap_cuts_the_result_and_says_so() {
    let harness = Harness::start(database_with_rows(12_000)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id FROM orders").await;

    assert_eq!(answer["page"]["rows_retained"], 10_000);
    assert_eq!(answer["page"]["truncated_at_hard_cap"], true, "{answer}");
    let mut total = first_page_rows(&answer).len();
    let mut cursor = answer["page"]["next_cursor"].as_str().map(str::to_string);
    while let Some(current) = cursor {
        let page = fetch(&mut peer, &session, &current).await;
        total += ids(&page["rows"]).len();
        assert_eq!(page["page"]["truncated_at_hard_cap"], true);
        cursor = page["page"]["next_cursor"].as_str().map(str::to_string);
    }
    assert_eq!(total, 10_000, "exactly the rows the daemon kept are served");
}

#[tokio::test]
async fn the_row_cap_names_rows_as_the_cause_on_every_page() {
    let harness = Harness::start(database_with_rows(12_000)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id FROM orders").await;

    assert_eq!(answer["page"]["truncated_by"], "rows", "{answer}");
    let cursor = answer["page"]["next_cursor"].as_str().expect("a cursor");
    let later = fetch(&mut peer, &session, cursor).await;
    assert_eq!(later["page"]["truncated_by"], "rows", "{later}");
}

#[tokio::test]
async fn the_byte_cap_names_bytes_as_the_cause() {
    let body = "b".repeat(8 * 1024);
    let database = FakeDatabase::new().with_executor(move |_| {
        Ok(QueryResult::table(
            Vec::new(),
            (0..1500)
                .map(|index| vec![Value::Int(index), Value::Text(body.clone())])
                .collect(),
            None,
            Duration::ZERO,
        ))
    });
    let harness = Harness::start(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id, body FROM orders").await;

    assert_eq!(answer["page"]["truncated_at_hard_cap"], true, "{answer}");
    assert!(
        answer["page"]["rows_retained"].as_u64().expect("rows") < 10_000,
        "{answer}"
    );
    assert_eq!(answer["page"]["truncated_by"], "bytes", "{answer}");
}

#[tokio::test]
async fn a_result_that_was_not_cut_names_no_cause() {
    let harness = Harness::start(database_with_rows(700)).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id FROM orders").await;

    assert_eq!(answer["page"]["truncated_at_hard_cap"], false, "{answer}");
    assert!(
        answer["page"].get("truncated_by").is_none(),
        "no cause without a cut: {answer}"
    );
}

#[tokio::test]
async fn a_driver_that_reports_dropped_rows_marks_the_result_truncated() {
    let database = FakeDatabase::new().with_executor(|_| {
        let mut result = numbered_rows(700);
        result.set_rows_truncated(true);
        Ok(result)
    });
    let harness = Harness::start(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id FROM orders").await;

    assert_eq!(answer["page"]["rows_retained"], 700);
    assert_eq!(answer["page"]["truncated_at_hard_cap"], true, "{answer}");
    assert_eq!(
        answer["page"]["truncated_by"], "driver",
        "a cut the driver made is not the daemon's cap: {answer}"
    );
}

#[tokio::test]
async fn wide_rows_make_smaller_pages_and_every_row_is_still_served() {
    let wide = "w".repeat(1024 * 1024);
    let database = FakeDatabase::new().with_executor(move |_| {
        Ok(QueryResult::table(
            Vec::new(),
            (0..7)
                .map(|index| vec![Value::Int(index), Value::Text(wide.clone())])
                .collect(),
            None,
            Duration::ZERO,
        ))
    });
    let harness = Harness::start(database).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id, body FROM orders").await;

    let first = first_page_rows(&answer).len();
    assert!(
        first < 7,
        "a page stays within its byte budget: {first} rows"
    );
    assert_eq!(answer["page"]["rows_in_page"], first);
    let mut total = first;
    let mut cursor = answer["page"]["next_cursor"].as_str().map(str::to_string);
    while let Some(current) = cursor {
        let page = fetch(&mut peer, &session, &current).await;
        assert_eq!(page["type"], "page_fetched", "{page}");
        total += ids(&page["rows"]).len();
        cursor = page["page"]["next_cursor"].as_str().map(str::to_string);
    }
    assert_eq!(total, 7);
}

#[tokio::test]
async fn a_client_that_did_not_declare_paging_gets_the_old_clamp_and_no_page() {
    let harness = Harness::start(database_with_rows(1200)).await;
    let mut peer = harness
        .peer(&["sessions", "copy_profile", "approvals", "audit", "unlock"])
        .await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id FROM orders").await;

    assert_eq!(answer["type"], "statement_executed", "{answer}");
    assert!(
        answer.get("page").is_none(),
        "no page field for an old client: {answer}"
    );
    assert_eq!(
        harness.database.executed(),
        vec![("SELECT id FROM orders".to_string(), Some(500))]
    );
    assert_eq!(answer["classification"], "Read");
    assert_eq!(answer["environment"], "allow");
}

#[tokio::test]
async fn paging_leaves_the_statements_audit_row_and_rules_as_they_were() {
    let harness = Harness::start_with(
        database_with_rows(1200),
        ProfileSetup {
            read_only: true,
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let read = peer.execute(&session, "SELECT id FROM orders").await;
    assert_eq!(read["type"], "statement_executed", "{read}");
    let write = peer
        .execute(&session, "UPDATE orders SET id = 1 WHERE id = 2")
        .await;
    assert_eq!(write["code"], "read_only", "{write}");

    let rows = harness.audit_rows().await;
    let statements: Vec<_> = rows
        .iter()
        .filter(|row| row.action.as_deref() == Some("operator_execute_statement"))
        .collect();
    assert_eq!(statements.len(), 2, "one row per statement, none per page");
}

#[tokio::test]
async fn retained_rows_are_released_when_they_are_fetched_dropped_or_closed() {
    let harness = Harness::start(database_with_rows(1200)).await;
    let budget = Arc::clone(&harness.server.retained_budget);
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;
    assert_eq!(budget.used(), 0);

    // Fetched to the end.
    let answer = peer.execute(&session, "SELECT id FROM orders").await;
    assert!(budget.used() > 0, "the rest of the result is kept");
    let mut cursor = answer["page"]["next_cursor"].as_str().map(str::to_string);
    while let Some(current) = cursor {
        let page = fetch(&mut peer, &session, &current).await;
        cursor = page["page"]["next_cursor"].as_str().map(str::to_string);
    }
    assert_eq!(budget.used(), 0, "every page fetched frees its rows");

    // Dropped by the next statement.
    peer.execute(&session, "SELECT id FROM orders").await;
    assert!(budget.used() > 0);
    peer.execute(&session, "SELECT 1").await;
    // `SELECT 1` pages too (the fake answers 1200 rows); drop that as well.
    let closed = peer
        .call(json!({"op": "close_session", "session_id": session}))
        .await;
    assert_eq!(closed["type"], "session_closed", "{closed}");
    assert_eq!(budget.used(), 0, "closing the session frees what it kept");
}

#[tokio::test]
async fn the_connection_ending_frees_what_its_sessions_kept() {
    let harness = Harness::start(database_with_rows(1200)).await;
    let budget = Arc::clone(&harness.server.retained_budget);
    {
        let mut peer = harness.full_peer().await;
        let session = peer.open_session(&harness.profile_id).await;
        peer.execute(&session, "SELECT id FROM orders").await;
        assert!(budget.used() > 0);
    }

    for _ in 0..100 {
        if budget.used() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!(
        "the daemon kept {} bytes after the connection ended",
        budget.used()
    );
}

#[tokio::test]
async fn a_result_that_does_not_fit_the_daemons_budget_keeps_only_its_first_page() {
    let harness = Harness::start_with(
        database_with_rows(1200),
        ProfileSetup {
            retained_budget: Some(1024),
            ..ProfileSetup::default()
        },
    )
    .await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT id FROM orders").await;

    assert_eq!(first_page_rows(&answer).len(), 500);
    assert!(answer["page"]["next_cursor"].is_null(), "{answer}");
    assert_eq!(
        answer["page"]["cursor_unavailable"], "memory_budget",
        "{answer}"
    );
    assert_eq!(answer["page"]["rows_retained"], 1200);
}
