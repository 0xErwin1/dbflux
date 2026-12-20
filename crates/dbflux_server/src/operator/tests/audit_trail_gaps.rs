//! The two audit gaps the T11 verification found (C11): a refused protocol
//! violation left no row, and a statement that ran but whose row could not be
//! written was reported as plain success.

use serde_json::{Value, json};

use super::harness::{FakeDatabase, Harness, Peer};

const VIOLATION_ACTION: &str = "operator_protocol_violation";

async fn violation_rows(harness: &Harness) -> Vec<dbflux_audit::AuditEventDto> {
    harness
        .audit_rows()
        .await
        .into_iter()
        .filter(|row| row.action.as_deref() == Some(VIOLATION_ACTION))
        .collect()
}

fn details_of(row: &dbflux_audit::AuditEventDto) -> Value {
    serde_json::from_str(row.details_json.as_deref().expect("details")).expect("JSON details")
}

/// One forged frame per violation the handshake names, with the reason the
/// row must carry.
async fn forge(kind: &str, peer: &mut Peer) -> Value {
    let list = json!({"op": "list_profiles"});
    let used = peer.next_sequence();
    let nonce = peer.nonce();
    let id = match kind {
        "sequence_replayed" => {
            peer.call(list.clone()).await;
            peer.send_forged(list, Some(used), Some(&nonce)).await
        }
        "sequence_skipped" => peer.send_forged(list, Some(used + 5), Some(&nonce)).await,
        "wrong_session_nonce" => {
            peer.send_forged(list, Some(used), Some("not-this-session"))
                .await
        }
        "empty_session_nonce" => peer.send_forged(list, Some(used), Some("")).await,
        "hello_again" => {
            let hello = json!({
                "op": "hello",
                "protocol_version": 2,
                "client_name": "operator-test",
                "capabilities": [],
            });
            peer.send_forged(hello, None, None).await
        }
        other => panic!("unknown violation {other}"),
    };
    peer.answer(id).await
}

#[tokio::test]
async fn every_refused_protocol_violation_leaves_an_audit_row() {
    for (kind, reason) in [
        ("sequence_replayed", "sequence_replayed"),
        ("sequence_skipped", "sequence_skipped"),
        ("wrong_session_nonce", "wrong_session_nonce"),
        // An empty nonce is a nonce that is not this session's.
        ("empty_session_nonce", "wrong_session_nonce"),
        ("hello_again", "hello_again"),
    ] {
        let harness = Harness::start(FakeDatabase::new()).await;
        let mut peer = harness.full_peer().await;

        let answer = forge(kind, &mut peer).await;
        assert_eq!(answer["code"], "protocol_violation", "{kind}: {answer}");
        assert!(
            peer.read_line().await.is_none(),
            "{kind}: connection closed"
        );

        let rows = violation_rows(&harness).await;
        assert_eq!(rows.len(), 1, "{kind}: one row per refused violation");
        let details = details_of(&rows[0]);
        assert_eq!(details["reason"], reason, "{kind}: {details}");
        assert!(
            rows[0].actor_id.starts_with("operator-uid-"),
            "{kind}: the row names the operator uid"
        );
        // The row never carries the forged nonce.
        assert!(
            !rows[0]
                .details_json
                .as_deref()
                .unwrap()
                .contains("not-this-session"),
            "{kind}"
        );
    }
}

#[tokio::test]
async fn a_peer_that_reconnects_in_a_loop_writes_a_bounded_number_of_rows() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let allowance = crate::operator::audit::REFUSAL_AUDIT_ROWS_PER_WINDOW;

    for _ in 0..allowance + 7 {
        let mut peer = harness.full_peer().await;
        let answer = forge("sequence_skipped", &mut peer).await;
        assert_eq!(answer["code"], "protocol_violation", "{answer}");
    }

    let rows = violation_rows(&harness).await;
    assert_eq!(rows.len(), allowance, "past the allowance only counts");

    harness
        .server
        .flush_refusals(std::path::Path::new("/run/dbflux/operator.sock"))
        .await;
    let rows = violation_rows(&harness).await;
    assert_eq!(
        rows.len(),
        allowance + 1,
        "the suppressed rest is one aggregate row"
    );
    let aggregate = rows
        .iter()
        .find(|row| details_of(row)["suppressed"].is_number())
        .expect("an aggregate row");
    assert_eq!(details_of(aggregate)["suppressed"], 7);
}

fn block_rows_of(harness: &Harness, action: &str) {
    dbflux_storage::test_support::execute_batch_at(
        &harness.audit_path(),
        &format!(
            "CREATE TRIGGER block_{action} BEFORE INSERT ON aud_audit_events \
             WHEN NEW.action = '{action}' \
             BEGIN SELECT RAISE(ABORT, 'the audit table refuses this row'); END;"
        ),
    )
    .expect("block the audit rows");
}

#[tokio::test]
async fn a_statement_that_ran_but_was_not_audited_carries_its_result_and_the_marker() {
    let harness = Harness::start(FakeDatabase::new()).await;
    block_rows_of(&harness, "operator_execute_statement");
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["type"], "statement_executed", "{answer}");
    let marker = answer["audit_unavailable"]
        .as_str()
        .unwrap_or_else(|| panic!("the reply carries the marker: {answer}"));
    assert!(marker.contains("ran"), "{marker}");
    assert!(marker.contains("not in the audit trail"), "{marker}");
    assert_eq!(
        harness.database.executed().len(),
        1,
        "the statement did run"
    );
}

#[tokio::test]
async fn an_audited_statement_carries_no_marker() {
    let harness = Harness::start(FakeDatabase::new()).await;
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["type"], "statement_executed", "{answer}");
    assert!(answer.get("audit_unavailable").is_none(), "{answer}");
}

#[tokio::test]
async fn a_failed_statement_that_was_not_audited_keeps_its_error_and_the_marker() {
    let harness = Harness::start(
        FakeDatabase::new()
            .with_executor(|_| Err(Box::new(dbflux_core::DbError::connection_failed("boom")))),
    )
    .await;
    block_rows_of(&harness, "operator_execute_statement");
    let mut peer = harness.full_peer().await;
    let session = peer.open_session(&harness.profile_id).await;

    let answer = peer.execute(&session, "SELECT 1").await;

    assert_eq!(answer["type"], "error", "{answer}");
    assert_eq!(answer["code"], "execution_failed", "{answer}");
    assert!(answer["audit_unavailable"].is_string(), "{answer}");
}
