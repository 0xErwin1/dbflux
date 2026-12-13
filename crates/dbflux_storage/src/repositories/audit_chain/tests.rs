use std::path::PathBuf;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use super::{ChainBreakKind, ChainHead, ChainVerifyError, GENESIS_HASH};
use crate::repositories::audit::{AppendAuditEventExtended, AuditQueryFilter, AuditRepository};
use crate::test_support::{SqlValue, execute_batch_at, query_column_at};

fn event(timestamp_ms: i64, summary: &str) -> AppendAuditEventExtended<'_> {
    AppendAuditEventExtended {
        actor_id: "alice",
        tool_id: "select_data",
        decision: "allow",
        reason: None,
        profile_id: None,
        classification: Some("read"),
        duration_ms: Some(7),
        created_at_epoch_ms: timestamp_ms,
        level: Some("info"),
        category: Some("mcp"),
        action: Some("mcp_tool_execute"),
        outcome: Some("success"),
        actor_type: Some("user"),
        source_id: Some("local"),
        summary: Some(summary),
        connection_id: Some("conn-1"),
        database_name: None,
        driver_id: Some("postgres"),
        object_type: None,
        object_id: Some("orders"),
        details_json: Some("{\"k\":\"v\"}"),
        error_code: None,
        error_message: None,
        session_id: None,
        correlation_id: None,
    }
}

struct Fixture {
    _directory: tempfile::TempDir,
    path: PathBuf,
    repo: AuditRepository,
}

fn fixture() -> Fixture {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("audit.db");
    let repo = AuditRepository::open_at(&path).expect("open audit repository");

    Fixture {
        _directory: directory,
        path,
        repo,
    }
}

fn append_rows(repo: &AuditRepository, count: i64) {
    for index in 1..=count {
        repo.append_extended(event(index * 1_000, &format!("event {index}")))
            .expect("append");
    }
}

fn expect_break(result: Result<super::ChainVerification, ChainVerifyError>) -> super::ChainBreak {
    match result {
        Err(ChainVerifyError::Broken(found)) => found,
        other => panic!("expected a broken chain, got {other:?}"),
    }
}

#[test]
fn appended_rows_form_one_chain_from_genesis() {
    let fixture = fixture();
    append_rows(&fixture.repo, 3);

    let rows = fixture
        .repo
        .query_chained(&AuditQueryFilter::default())
        .expect("query");
    let mut rows = rows;
    rows.reverse();

    let sequence: Vec<_> = rows.iter().map(|row| row.chain_seq).collect();
    assert_eq!(sequence, [Some(1), Some(2), Some(3)]);
    assert_eq!(rows[0].prev_hash.as_deref(), Some(GENESIS_HASH));
    assert_eq!(rows[1].prev_hash, rows[0].row_hash);
    assert_eq!(rows[2].prev_hash, rows[1].row_hash);

    let verified = fixture.repo.verify_chain(None).expect("chain verifies");
    assert_eq!(verified.anchor, ChainHead::genesis());
    assert_eq!(verified.first_seq, Some(1));
    assert_eq!(verified.last_seq, Some(3));
    assert_eq!(verified.verified_rows, 3);
    assert_eq!(verified.head.seq, 3);
    assert_eq!(Some(verified.head.hash), rows[2].row_hash);
    assert!(!verified.head_confirmed);
}

#[test]
fn an_empty_log_verifies_with_the_genesis_head() {
    let fixture = fixture();

    let verified = fixture.repo.verify_chain(None).expect("empty log verifies");

    assert_eq!(verified.verified_rows, 0);
    assert_eq!(verified.first_seq, None);
    assert_eq!(verified.head, ChainHead::genesis());
}

#[test]
fn row_hash_follows_the_documented_encoding() {
    let fixture = fixture();
    fixture
        .repo
        .append_extended(event(5_000, "documented"))
        .expect("append");

    let stored = query_column_at(
        &fixture.path,
        "SELECT row_hash FROM aud_audit_events WHERE chain_seq = 1",
        &[],
    )
    .expect("read hash");

    let created_at = query_column_at(
        &fixture.path,
        "SELECT created_at FROM aud_audit_events WHERE chain_seq = 1",
        &[],
    )
    .expect("read created_at");
    let SqlValue::Text(created_at) = &created_at[0] else {
        panic!("created_at is text");
    };

    let mut expected = Vec::new();
    let text = |out: &mut Vec<u8>, value: &str| {
        out.push(0x03);
        out.extend_from_slice(&(value.len() as u64).to_be_bytes());
        out.extend_from_slice(value.as_bytes());
    };
    let integer = |out: &mut Vec<u8>, value: i64| {
        out.push(0x01);
        out.extend_from_slice(&value.to_be_bytes());
    };

    expected.extend_from_slice(&21_u64.to_be_bytes());
    expected.extend_from_slice(b"dbflux.audit.chain.v1");
    expected.extend_from_slice(&[0_u8; 32]);
    expected.extend_from_slice(&1_i64.to_be_bytes());
    expected.extend_from_slice(&27_u32.to_be_bytes());
    integer(&mut expected, 1);
    text(&mut expected, "alice");
    text(&mut expected, "select_data");
    text(&mut expected, "allow");
    expected.push(0x00);
    expected.push(0x00);
    text(&mut expected, "read");
    integer(&mut expected, 7);
    text(&mut expected, created_at);
    integer(&mut expected, 5_000);
    text(&mut expected, "info");
    text(&mut expected, "mcp");
    text(&mut expected, "mcp_tool_execute");
    text(&mut expected, "success");
    text(&mut expected, "user");
    text(&mut expected, "local");
    text(&mut expected, "documented");
    text(&mut expected, "conn-1");
    expected.push(0x00);
    text(&mut expected, "postgres");
    expected.push(0x00);
    text(&mut expected, "orders");
    text(&mut expected, "{\"k\":\"v\"}");
    expected.extend_from_slice(&[0x00, 0x00, 0x00, 0x00]);

    assert_eq!(
        stored,
        [SqlValue::Text(hex::encode(Sha256::digest(&expected)))]
    );
}

#[test]
fn an_edited_field_is_reported_at_its_sequence() {
    let fixture = fixture();
    append_rows(&fixture.repo, 4);

    execute_batch_at(
        &fixture.path,
        "UPDATE aud_audit_events SET summary = 'nothing happened' WHERE chain_seq = 3",
    )
    .expect("tamper");

    let found = expect_break(fixture.repo.verify_chain(None));
    assert_eq!(found.seq, 3);
    assert_eq!(found.kind, ChainBreakKind::Edited);
}

#[test]
fn a_changed_storage_class_is_an_edit() {
    let fixture = fixture();
    append_rows(&fixture.repo, 2);

    execute_batch_at(
        &fixture.path,
        "UPDATE aud_audit_events SET summary = CAST(summary AS BLOB) WHERE chain_seq = 2",
    )
    .expect("tamper");

    let found = expect_break(fixture.repo.verify_chain(None));
    assert_eq!((found.seq, found.kind), (2, ChainBreakKind::Edited));
}

#[test]
fn a_deleted_middle_row_is_reported_as_missing() {
    let fixture = fixture();
    append_rows(&fixture.repo, 4);

    execute_batch_at(
        &fixture.path,
        "DELETE FROM aud_audit_events WHERE chain_seq = 2",
    )
    .expect("tamper");

    let found = expect_break(fixture.repo.verify_chain(None));
    assert_eq!((found.seq, found.kind), (2, ChainBreakKind::Missing));
}

#[test]
fn deleting_the_oldest_rows_without_moving_the_anchor_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repo, 3);

    execute_batch_at(
        &fixture.path,
        "DELETE FROM aud_audit_events WHERE chain_seq = 1",
    )
    .expect("tamper");

    let found = expect_break(fixture.repo.verify_chain(None));
    assert_eq!((found.seq, found.kind), (1, ChainBreakKind::Missing));
}

#[test]
fn swapped_rows_are_reported_as_reordered() {
    let fixture = fixture();
    append_rows(&fixture.repo, 4);

    execute_batch_at(
        &fixture.path,
        "UPDATE aud_audit_events SET chain_seq = 100 WHERE chain_seq = 2;
         UPDATE aud_audit_events SET chain_seq = 2 WHERE chain_seq = 3;
         UPDATE aud_audit_events SET chain_seq = 3 WHERE chain_seq = 100;",
    )
    .expect("tamper");

    let found = expect_break(fixture.repo.verify_chain(None));
    assert_eq!((found.seq, found.kind), (2, ChainBreakKind::Reordered));
}

#[test]
fn a_row_inserted_without_chain_columns_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repo, 3);

    execute_batch_at(
        &fixture.path,
        "INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
         VALUES ('mallory', 'drop_table', 'allow', 9000)",
    )
    .expect("tamper");

    let found = expect_break(fixture.repo.verify_chain(None));
    assert_eq!((found.seq, found.kind), (4, ChainBreakKind::Inserted));
    assert!(found.row_id.is_some());
}

#[test]
fn a_row_inserted_with_forged_chain_columns_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repo, 2);

    let forged = "ab".repeat(32);
    execute_batch_at(
        &fixture.path,
        &format!(
            "INSERT INTO aud_audit_events
                 (actor_id, tool_id, decision, created_at_epoch_ms, chain_seq, prev_hash, row_hash)
             VALUES ('mallory', 'drop_table', 'allow', 9000, 3, '{forged}', '{forged}')"
        ),
    )
    .expect("tamper");

    let found = expect_break(fixture.repo.verify_chain(None));
    assert_eq!(found.seq, 3);
}

#[test]
fn a_repeated_sequence_number_cannot_be_stored() {
    let fixture = fixture();
    append_rows(&fixture.repo, 2);

    let duplicate = execute_batch_at(
        &fixture.path,
        "INSERT INTO aud_audit_events
             (actor_id, tool_id, decision, created_at_epoch_ms, chain_seq, prev_hash, row_hash)
         VALUES ('mallory', 'x', 'allow', 1, 2, 'a', 'b')",
    );

    assert!(duplicate.is_err(), "the unique index must refuse it");
}

#[test]
fn a_truncated_tail_is_only_detected_against_a_known_head() {
    let fixture = fixture();
    append_rows(&fixture.repo, 4);
    let head_before = fixture.repo.chain_head().expect("head");

    execute_batch_at(
        &fixture.path,
        "DELETE FROM aud_audit_events WHERE chain_seq > 2",
    )
    .expect("tamper");

    let without_head = fixture
        .repo
        .verify_chain(None)
        .expect("a shorter chain still verifies on its own");
    assert_eq!(without_head.last_seq, Some(2));

    let found = expect_break(fixture.repo.verify_chain(Some(&head_before)));
    assert_eq!((found.seq, found.kind), (3, ChainBreakKind::Truncated));
}

#[test]
fn a_matching_known_head_confirms_the_chain_after_more_appends() {
    let fixture = fixture();
    append_rows(&fixture.repo, 2);
    let known = fixture.repo.chain_head().expect("head");
    append_rows(&fixture.repo, 2);

    let verified = fixture
        .repo
        .verify_chain(Some(&known))
        .expect("known head is part of the chain");

    assert!(verified.head_confirmed);
    assert_eq!(verified.head.seq, 4);

    let wrong = ChainHead {
        seq: known.seq,
        hash: "cd".repeat(32),
    };
    let found = expect_break(fixture.repo.verify_chain(Some(&wrong)));
    assert_eq!((found.seq, found.kind), (2, ChainBreakKind::HeadMismatch));
}

#[test]
fn purge_moves_the_anchor_and_verification_starts_at_the_boundary() {
    let fixture = fixture();
    append_rows(&fixture.repo, 5);
    let boundary_hash = query_column_at(
        &fixture.path,
        "SELECT row_hash FROM aud_audit_events WHERE chain_seq = 2",
        &[],
    )
    .expect("hash");

    let deleted = fixture.repo.delete_older_than(2_500, 100).expect("purge");
    assert_eq!(deleted, 2);

    let verified = fixture
        .repo
        .verify_chain(None)
        .expect("purged log verifies");
    assert_eq!(verified.anchor.seq, 2);
    assert_eq!(
        [SqlValue::Text(verified.anchor.hash.clone())],
        boundary_hash[..]
    );
    assert_eq!(verified.first_seq, Some(3));
    assert_eq!(verified.last_seq, Some(5));
    assert_eq!(verified.verified_rows, 3);

    fixture
        .repo
        .append_extended(event(9_000, "after purge"))
        .expect("append after purge");
    let verified = fixture.repo.verify_chain(None).expect("still verifies");
    assert_eq!(verified.last_seq, Some(6));
}

#[test]
fn purge_deletes_only_a_prefix_of_the_chain() {
    let fixture = fixture();
    fixture
        .repo
        .append_extended(event(1_000, "old"))
        .expect("append");
    fixture
        .repo
        .append_extended(event(9_000, "new"))
        .expect("append");
    fixture
        .repo
        .append_extended(event(1_500, "old but late"))
        .expect("append");

    let deleted = fixture.repo.delete_older_than(5_000, 100).expect("purge");

    assert_eq!(deleted, 1);
    let verified = fixture.repo.verify_chain(None).expect("verifies");
    assert_eq!((verified.anchor.seq, verified.first_seq), (1, Some(2)));
}

#[test]
fn purge_respects_its_batch_limit() {
    let fixture = fixture();
    append_rows(&fixture.repo, 5);

    assert_eq!(fixture.repo.delete_older_than(10_000, 2).expect("purge"), 2);
    assert_eq!(fixture.repo.delete_older_than(10_000, 2).expect("purge"), 2);
    assert_eq!(fixture.repo.delete_older_than(10_000, 2).expect("purge"), 1);

    let verified = fixture.repo.verify_chain(None).expect("verifies");
    assert_eq!((verified.anchor.seq, verified.verified_rows), (5, 0));
    assert_eq!(verified.head, verified.anchor);
}

#[test]
fn a_known_head_older_than_the_anchor_cannot_be_confirmed() {
    let fixture = fixture();
    append_rows(&fixture.repo, 3);
    let known = fixture.repo.chain_head().expect("head");
    fixture.repo.delete_older_than(10_000, 100).expect("purge");

    let found = expect_break(fixture.repo.verify_chain(Some(&ChainHead {
        seq: 1,
        hash: known.hash.clone(),
    })));
    assert_eq!(found.kind, ChainBreakKind::HeadPurged);

    let verified = fixture
        .repo
        .verify_chain(Some(&known))
        .expect("the anchor is the known head");
    assert!(verified.head_confirmed);
}

#[test]
fn clear_keeps_the_chain_going() {
    let fixture = fixture();
    append_rows(&fixture.repo, 2);

    fixture.repo.clear().expect("clear");
    fixture
        .repo
        .append_extended(event(3_000, "after clear"))
        .expect("append");

    let verified = fixture.repo.verify_chain(None).expect("verifies");
    assert_eq!((verified.anchor.seq, verified.first_seq), (2, Some(3)));
}

#[test]
fn the_first_append_chains_rows_that_predate_the_chain() {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("legacy.db");

    {
        let connection = rusqlite::Connection::open(&path).expect("open");
        connection
            .execute_batch(
                "CREATE TABLE aud_audit_events (
                     id INTEGER PRIMARY KEY AUTOINCREMENT,
                     actor_id TEXT NOT NULL, tool_id TEXT NOT NULL, decision TEXT NOT NULL,
                     reason TEXT, profile_id TEXT, classification TEXT, duration_ms INTEGER,
                     created_at TEXT NOT NULL DEFAULT (datetime('now')),
                     created_at_epoch_ms INTEGER NOT NULL
                 );
                 INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
                     VALUES ('old-1', 't', 'allow', 1), ('old-2', 't', 'allow', 2);",
            )
            .expect("legacy schema");
    }

    let repo = AuditRepository::open_at(&path).expect("open reconciles the schema");

    let before = repo.verify_chain(None).expect("unstarted chain verifies");
    assert_eq!((before.verified_rows, before.unchained_rows), (0, 2));

    repo.append_extended(event(3_000, "new")).expect("append");

    let after = repo.verify_chain(None).expect("verifies");
    assert_eq!(
        (
            after.anchor.seq,
            after.first_seq,
            after.last_seq,
            after.unchained_rows
        ),
        (0, Some(1), Some(3), 0)
    );
}

#[test]
fn concurrent_appenders_produce_one_linear_chain() {
    const WRITERS: usize = 8;
    const PER_WRITER: usize = 25;

    let fixture = fixture();
    let path = Arc::new(fixture.path.clone());
    let barrier = Arc::new(std::sync::Barrier::new(WRITERS));

    let handles: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let path = Arc::clone(&path);
            let barrier = Arc::clone(&barrier);

            std::thread::spawn(move || {
                let repo = AuditRepository::open_at(&path).expect("own connection");
                barrier.wait();

                for index in 0..PER_WRITER {
                    repo.append_extended(event(1_000, &format!("writer {writer} event {index}")))
                        .expect("append");
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().expect("writer finished");
    }

    let total = (WRITERS * PER_WRITER) as i64;
    let verified = fixture.repo.verify_chain(None).expect("one linear chain");
    assert_eq!(verified.verified_rows, total as u64);
    assert_eq!(
        (verified.first_seq, verified.last_seq),
        (Some(1), Some(total))
    );

    let distinct = query_column_at(
        &fixture.path,
        "SELECT COUNT(DISTINCT prev_hash) FROM aud_audit_events",
        &[],
    )
    .expect("count");
    assert_eq!(
        distinct,
        [SqlValue::Integer(total)],
        "no two rows share a predecessor"
    );
}
