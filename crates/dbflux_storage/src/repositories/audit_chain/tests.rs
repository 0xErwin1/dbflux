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
    repository: AuditRepository,
}

fn fixture() -> Fixture {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("audit.db");
    let repository = AuditRepository::open_at(&path).expect("open audit repository");

    Fixture {
        _directory: directory,
        path,
        repository,
    }
}

fn append_rows(repository: &AuditRepository, count: i64) {
    for index in 1..=count {
        repository
            .append_extended(event(index * 1_000, &format!("event {index}")))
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
    append_rows(&fixture.repository, 3);

    let rows = fixture
        .repository
        .query_chained(&AuditQueryFilter::default())
        .expect("query");
    let mut rows = rows;
    rows.reverse();

    let sequence: Vec<_> = rows.iter().map(|row| row.chain_seq).collect();
    assert_eq!(sequence, [Some(1), Some(2), Some(3)]);
    assert_eq!(rows[0].prev_hash.as_deref(), Some(GENESIS_HASH));
    assert_eq!(rows[1].prev_hash, rows[0].row_hash);
    assert_eq!(rows[2].prev_hash, rows[1].row_hash);

    let verified = fixture
        .repository
        .verify_chain(None)
        .expect("chain verifies");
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

    let verified = fixture
        .repository
        .verify_chain(None)
        .expect("empty log verifies");

    assert_eq!(verified.verified_rows, 0);
    assert_eq!(verified.first_seq, None);
    assert_eq!(verified.head, ChainHead::genesis());
}

#[test]
fn row_hash_follows_the_documented_encoding() {
    let fixture = fixture();
    fixture
        .repository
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
    expected.extend_from_slice(b"dbflux.audit.chain.v2");
    expected.extend_from_slice(&[0_u8; 32]);
    expected.extend_from_slice(&1_i64.to_be_bytes());
    expected.extend_from_slice(&26_u32.to_be_bytes());
    integer(&mut expected, 1);
    text(&mut expected, "alice");
    text(&mut expected, "select_data");
    text(&mut expected, "allow");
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
    append_rows(&fixture.repository, 4);

    execute_batch_at(
        &fixture.path,
        "UPDATE aud_audit_events SET summary = 'nothing happened' WHERE chain_seq = 3",
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!(found.seq, 3);
    assert_eq!(found.kind, ChainBreakKind::Edited);
}

#[test]
fn a_changed_storage_class_is_an_edit() {
    let fixture = fixture();
    append_rows(&fixture.repository, 2);

    execute_batch_at(
        &fixture.path,
        "UPDATE aud_audit_events SET summary = CAST(summary AS BLOB) WHERE chain_seq = 2",
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!((found.seq, found.kind), (2, ChainBreakKind::Edited));
}

#[test]
fn a_deleted_middle_row_is_reported_as_missing() {
    let fixture = fixture();
    append_rows(&fixture.repository, 4);

    execute_batch_at(
        &fixture.path,
        "DELETE FROM aud_audit_events WHERE chain_seq = 2",
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!((found.seq, found.kind), (2, ChainBreakKind::Missing));
}

#[test]
fn deleting_the_oldest_rows_without_moving_the_anchor_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);

    execute_batch_at(
        &fixture.path,
        "DELETE FROM aud_audit_events WHERE chain_seq = 1",
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!((found.seq, found.kind), (1, ChainBreakKind::Missing));
}

#[test]
fn swapped_rows_are_reported_as_reordered() {
    let fixture = fixture();
    append_rows(&fixture.repository, 4);

    execute_batch_at(
        &fixture.path,
        "UPDATE aud_audit_events SET chain_seq = 100 WHERE chain_seq = 2;
         UPDATE aud_audit_events SET chain_seq = 2 WHERE chain_seq = 3;
         UPDATE aud_audit_events SET chain_seq = 3 WHERE chain_seq = 100;",
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!((found.seq, found.kind), (2, ChainBreakKind::Reordered));
}

#[test]
fn a_row_inserted_without_chain_columns_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);

    execute_batch_at(
        &fixture.path,
        "INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
         VALUES ('mallory', 'drop_table', 'allow', 9000)",
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!((found.seq, found.kind), (4, ChainBreakKind::Inserted));
    assert!(found.row_id.is_some());
}

#[test]
fn a_row_inserted_with_forged_chain_columns_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repository, 2);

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

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!(found.seq, 3);
}

#[test]
fn a_repeated_sequence_number_cannot_be_stored() {
    let fixture = fixture();
    append_rows(&fixture.repository, 2);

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
    append_rows(&fixture.repository, 4);
    let head_before = fixture.repository.chain_head().expect("head");

    execute_batch_at(
        &fixture.path,
        "DELETE FROM aud_audit_events WHERE chain_seq > 2",
    )
    .expect("tamper");

    let without_head = fixture
        .repository
        .verify_chain(None)
        .expect("a shorter chain still verifies on its own");
    assert_eq!(without_head.last_seq, Some(2));

    let found = expect_break(fixture.repository.verify_chain(Some(&head_before)));
    assert_eq!((found.seq, found.kind), (3, ChainBreakKind::Truncated));
}

#[test]
fn a_matching_known_head_confirms_the_chain_after_more_appends() {
    let fixture = fixture();
    append_rows(&fixture.repository, 2);
    let known = fixture.repository.chain_head().expect("head");
    append_rows(&fixture.repository, 2);

    let verified = fixture
        .repository
        .verify_chain(Some(&known))
        .expect("known head is part of the chain");

    assert!(verified.head_confirmed);
    assert_eq!(verified.head.seq, 4);

    let wrong = ChainHead {
        seq: known.seq,
        hash: "cd".repeat(32),
    };
    let found = expect_break(fixture.repository.verify_chain(Some(&wrong)));
    assert_eq!((found.seq, found.kind), (2, ChainBreakKind::HeadMismatch));
}

#[test]
fn purge_moves_the_anchor_and_verification_starts_at_the_boundary() {
    let fixture = fixture();
    append_rows(&fixture.repository, 5);
    let boundary_hash = query_column_at(
        &fixture.path,
        "SELECT row_hash FROM aud_audit_events WHERE chain_seq = 2",
        &[],
    )
    .expect("hash");

    let deleted = fixture
        .repository
        .delete_older_than(2_500, 100)
        .expect("purge");
    assert_eq!(deleted, 2);

    let verified = fixture
        .repository
        .verify_chain(None)
        .expect("purged log verifies");
    assert_eq!(verified.anchor.seq, 2);
    assert_eq!(
        [SqlValue::Text(verified.anchor.hash.clone())],
        boundary_hash[..]
    );
    assert_eq!(verified.first_seq, Some(3));
    assert_eq!(verified.last_seq, Some(6), "rows 3..=5 and the purge event");
    assert_eq!(verified.verified_rows, 4);
    assert_eq!(verified.anchor_event_seq, Some(6));

    fixture
        .repository
        .append_extended(event(9_000, "after purge"))
        .expect("append after purge");
    let verified = fixture
        .repository
        .verify_chain(None)
        .expect("still verifies");
    assert_eq!(verified.last_seq, Some(7));
}

#[test]
fn purge_deletes_only_a_prefix_of_the_chain() {
    let fixture = fixture();
    fixture
        .repository
        .append_extended(event(1_000, "old"))
        .expect("append");
    fixture
        .repository
        .append_extended(event(9_000, "new"))
        .expect("append");
    fixture
        .repository
        .append_extended(event(1_500, "old but late"))
        .expect("append");

    let deleted = fixture
        .repository
        .delete_older_than(5_000, 100)
        .expect("purge");

    assert_eq!(deleted, 1);
    let verified = fixture.repository.verify_chain(None).expect("verifies");
    assert_eq!((verified.anchor.seq, verified.first_seq), (1, Some(2)));
}

#[test]
fn purge_respects_its_batch_limit() {
    let fixture = fixture();
    append_rows(&fixture.repository, 5);

    assert_eq!(
        fixture
            .repository
            .delete_older_than(10_000, 2)
            .expect("purge"),
        2
    );
    assert_eq!(
        fixture
            .repository
            .delete_older_than(10_000, 2)
            .expect("purge"),
        2
    );
    assert_eq!(
        fixture
            .repository
            .delete_older_than(10_000, 2)
            .expect("purge"),
        1
    );

    let verified = fixture.repository.verify_chain(None).expect("verifies");
    assert_eq!(
        (verified.anchor.seq, verified.verified_rows),
        (5, 3),
        "one purge event per batch"
    );
}

#[test]
fn a_known_head_older_than_the_anchor_cannot_be_confirmed() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);
    let known = fixture.repository.chain_head().expect("head");
    fixture
        .repository
        .delete_older_than(10_000, 100)
        .expect("purge");

    let found = expect_break(fixture.repository.verify_chain(Some(&ChainHead {
        seq: 1,
        hash: known.hash.clone(),
    })));
    assert_eq!(found.kind, ChainBreakKind::HeadPurged);

    let verified = fixture
        .repository
        .verify_chain(Some(&known))
        .expect("the anchor is the known head");
    assert!(verified.head_confirmed);
}

#[test]
fn clear_keeps_the_chain_going() {
    let fixture = fixture();
    append_rows(&fixture.repository, 2);

    fixture.repository.clear().expect("clear");
    fixture
        .repository
        .append_extended(event(3_000, "after clear"))
        .expect("append");

    let verified = fixture.repository.verify_chain(None).expect("verifies");
    assert_eq!((verified.anchor.seq, verified.first_seq), (2, Some(3)));
}

#[test]
fn verification_reports_a_backfill_in_progress_instead_of_a_break() {
    let directory = tempfile::tempdir().expect("temp dir");
    let path = directory.path().join("audit.db");

    {
        let connection = rusqlite::Connection::open(&path).expect("legacy database");
        connection
            .execute_batch(
                "CREATE TABLE aud_audit_events (
                     id INTEGER PRIMARY KEY AUTOINCREMENT, actor_id TEXT NOT NULL,
                     tool_id TEXT NOT NULL, decision TEXT NOT NULL,
                     reason TEXT, profile_id TEXT, classification TEXT, duration_ms INTEGER,
                     created_at TEXT NOT NULL DEFAULT (datetime('now')),
                     created_at_epoch_ms INTEGER NOT NULL
                 );
                 INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
                     VALUES ('old-1', 't', 'allow', 1), ('old-2', 't', 'allow', 2);",
            )
            .expect("legacy schema");
    }

    let repository = AuditRepository::open_at(&path).expect("open reconciles the schema");

    let connection = rusqlite::Connection::open(&path).expect("second connection");
    super::seal_row(&connection, 1).expect("the first legacy row is chained");

    assert!(
        matches!(
            repository.verify_chain(None),
            Err(ChainVerifyError::BackfillInProgress)
        ),
        "half-chained legacy rows are not a break"
    );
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

    let repository = AuditRepository::open_at(&path).expect("open reconciles the schema");

    assert!(
        matches!(
            repository.verify_chain(None),
            Err(ChainVerifyError::BackfillInProgress)
        ),
        "rows that wait to be chained are reported as a backfill in progress"
    );

    repository
        .append_extended(event(3_000, "new"))
        .expect("append");

    let after = repository.verify_chain(None).expect("verifies");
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
                let repository = AuditRepository::open_at(&path)
                    .expect("own connection")
                    .with_write_deadline(PATIENT_DEADLINE);
                barrier.wait();

                for index in 0..PER_WRITER {
                    repository
                        .append_extended(event(1_000, &format!("writer {writer} event {index}")))
                        .expect("append");
                }
            })
        })
        .collect();

    for handle in handles {
        handle.join().expect("writer finished");
    }

    let total = (WRITERS * PER_WRITER) as i64;
    let verified = fixture
        .repository
        .verify_chain(None)
        .expect("one linear chain");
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

/// Holds the write lock on its own connection for `hold`, past the five
/// seconds a connection waits on a locked database, then releases it. Returns
/// once the lock is taken.
fn hold_write_lock(
    path: &std::path::Path,
    hold: std::time::Duration,
) -> std::thread::JoinHandle<()> {
    let (locked_sender, locked_receiver) = std::sync::mpsc::channel();
    let path = path.to_path_buf();

    let holder = std::thread::spawn(move || {
        let connection = rusqlite::Connection::open(&path).expect("holder connection");
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .expect("take the write lock");
        locked_sender.send(()).expect("announce the lock");

        std::thread::sleep(hold);

        connection
            .execute_batch("COMMIT")
            .expect("release the lock");
    });

    locked_receiver.recv().expect("lock taken");

    holder
}

const LONGER_THAN_THE_BUSY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(7);

/// A caller that outlasts a long write in another process raises the deadline.
const PATIENT_DEADLINE: std::time::Duration = std::time::Duration::from_secs(60);

#[test]
fn an_append_waits_for_a_write_lock_held_longer_than_the_busy_timeout() {
    let fixture = fixture();
    let repository = fixture
        .repository
        .clone()
        .with_write_deadline(PATIENT_DEADLINE);
    append_rows(&repository, 1);
    let holder = hold_write_lock(&fixture.path, LONGER_THAN_THE_BUSY_TIMEOUT);

    repository
        .append_extended(event(2_000, "waited for the lock"))
        .expect("the append waits for the lock instead of giving up");
    holder.join().expect("holder finished");

    let verified = fixture.repository.verify_chain(None).expect("one chain");
    assert_eq!(verified.verified_rows, 2);
}

#[test]
fn a_purge_waits_for_a_write_lock_held_longer_than_the_busy_timeout() {
    let fixture = fixture();
    let repository = fixture
        .repository
        .clone()
        .with_write_deadline(PATIENT_DEADLINE);
    append_rows(&repository, 2);
    let holder = hold_write_lock(&fixture.path, LONGER_THAN_THE_BUSY_TIMEOUT);

    let deleted = repository
        .delete_older_than(i64::MAX, 10)
        .expect("the purge waits for the lock instead of giving up");
    holder.join().expect("holder finished");

    assert_eq!(deleted, 2);
}

fn anchor_hash_of(path: &std::path::Path, sequence: i64) -> String {
    match query_column_at(
        path,
        &format!("SELECT row_hash FROM aud_audit_events WHERE chain_seq = {sequence}"),
        &[],
    )
    .expect("read hash")
    .remove(0)
    {
        SqlValue::Text(hash) => hash,
        other => panic!("row_hash is text, got {other:?}"),
    }
}

fn set_anchor_sql(sequence: i64, hash: &str) -> String {
    format!(
        "INSERT INTO aud_audit_chain_anchor (id, anchor_seq, anchor_hash, updated_at_epoch_ms)
         VALUES (1, {sequence}, '{hash}', 0)
         ON CONFLICT(id) DO UPDATE SET anchor_seq = excluded.anchor_seq,
                                       anchor_hash = excluded.anchor_hash"
    )
}

#[test]
fn a_chain_sequence_stored_as_text_is_reported_as_an_edit_at_that_row() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);

    execute_batch_at(
        &fixture.path,
        "UPDATE aud_audit_events SET chain_seq = 'three' WHERE chain_seq = 3",
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!(
        (found.seq, found.row_id, found.kind),
        (3, Some(3), ChainBreakKind::Edited)
    );
}

#[test]
fn an_anchor_stored_with_the_wrong_type_is_reported_as_an_invalid_anchor() {
    for anchor_sql in [
        "INSERT INTO aud_audit_chain_anchor VALUES (1, 0, x'00', 0)",
        "INSERT INTO aud_audit_chain_anchor VALUES (1, 'zero', '0000000000000000000000000000000000000000000000000000000000000000', 0)",
    ] {
        let fixture = fixture();
        append_rows(&fixture.repository, 2);
        execute_batch_at(&fixture.path, anchor_sql).expect("tamper");

        let found = expect_break(fixture.repository.verify_chain(None));
        assert_eq!(found.kind, ChainBreakKind::AnchorInvalid, "{anchor_sql}");
    }
}

#[test]
fn plain_queries_do_not_read_the_chain_columns() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);

    execute_batch_at(
        &fixture.path,
        "UPDATE aud_audit_events SET prev_hash = x'01', row_hash = x'02', chain_seq = 'x'
         WHERE id = 2",
    )
    .expect("tamper");

    let events = fixture
        .repository
        .query(&AuditQueryFilter::default())
        .expect("a plain query returns the rows");
    assert_eq!(events.len(), 3);
}

#[test]
fn the_chained_query_marks_malformed_chain_metadata_instead_of_failing() {
    let fixture = fixture();
    append_rows(&fixture.repository, 2);

    execute_batch_at(
        &fixture.path,
        "UPDATE aud_audit_events SET row_hash = x'02' WHERE id = 2",
    )
    .expect("tamper");

    let rows = fixture
        .repository
        .query_chained(&AuditQueryFilter::default())
        .expect("the rows are returned");
    let damaged = rows.iter().find(|row| row.event.id == 2).expect("row 2");
    assert_eq!(damaged.row_hash, None);
    assert!(damaged.chain_metadata_malformed);
    assert!(
        rows.iter()
            .filter(|row| row.event.id != 2)
            .all(|row| !row.chain_metadata_malformed)
    );
}

#[test]
fn the_genesis_head_of_an_empty_log_is_confirmed() {
    let fixture = fixture();
    let genesis = fixture.repository.chain_head().expect("head");
    assert_eq!(genesis, ChainHead::genesis());

    let verified = fixture
        .repository
        .verify_chain(Some(&genesis))
        .expect("the saved genesis head matches");
    assert!(verified.head_confirmed);

    let forged = ChainHead {
        seq: 0,
        hash: "1".repeat(64),
    };
    let found = expect_break(fixture.repository.verify_chain(Some(&forged)));
    assert_eq!(found.kind, ChainBreakKind::HeadMismatch);
}

fn assert_purge_rejected_and_nothing_changed(fixture: &Fixture, tamper_sql: &str) {
    execute_batch_at(&fixture.path, tamper_sql).expect("tamper");

    let error = fixture
        .repository
        .delete_older_than(1_500, 10)
        .expect_err("the purge refuses the damaged boundary");
    assert!(
        matches!(error, crate::error::RepositoryError::Validation(_)),
        "{error:?}"
    );

    let rows = query_column_at(&fixture.path, "SELECT COUNT(*) FROM aud_audit_events", &[])
        .expect("count rows");
    assert_eq!(
        rows,
        [SqlValue::Integer(3)],
        "no row was deleted and no event appended"
    );

    let anchors = query_column_at(
        &fixture.path,
        "SELECT COUNT(*) FROM aud_audit_chain_anchor",
        &[],
    )
    .expect("count anchors");
    assert_eq!(anchors, [SqlValue::Integer(0)], "the anchor did not move");
}

#[test]
fn a_purge_refuses_a_boundary_row_with_a_malformed_hash() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);

    assert_purge_rejected_and_nothing_changed(
        &fixture,
        "UPDATE aud_audit_events SET row_hash = 'abcd' WHERE chain_seq = 1",
    );
}

#[test]
fn a_purge_refuses_a_boundary_row_that_no_longer_matches_its_hash() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);

    assert_purge_rejected_and_nothing_changed(
        &fixture,
        "UPDATE aud_audit_events SET summary = 'edited' WHERE chain_seq = 1",
    );
}

#[test]
fn a_purge_refuses_a_boundary_the_next_row_does_not_continue() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);

    assert_purge_rejected_and_nothing_changed(
        &fixture,
        &format!(
            "UPDATE aud_audit_events SET prev_hash = '{}' WHERE chain_seq = 2",
            "a".repeat(64)
        ),
    );
}

#[test]
fn an_anchor_moved_by_a_raw_write_is_reported_even_against_the_head() {
    let fixture = fixture();
    append_rows(&fixture.repository, 5);
    let head = fixture.repository.chain_head().expect("head");
    let hash = anchor_hash_of(&fixture.path, 3);

    execute_batch_at(
        &fixture.path,
        &format!(
            "DELETE FROM aud_audit_events WHERE chain_seq <= 3; {}",
            set_anchor_sql(3, &hash)
        ),
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(Some(&head)));
    assert_eq!(found.kind, ChainBreakKind::AnchorUnbacked);
    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!(found.kind, ChainBreakKind::AnchorUnbacked);
}

#[test]
fn deleting_every_row_and_anchoring_the_head_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repository, 4);
    let head = fixture.repository.chain_head().expect("head");

    execute_batch_at(
        &fixture.path,
        &format!(
            "DELETE FROM aud_audit_events; {}",
            set_anchor_sql(head.seq, &head.hash)
        ),
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(Some(&head)));
    assert_eq!(found.kind, ChainBreakKind::AnchorUnbacked);
}

#[test]
fn purge_appends_a_chained_event_that_names_the_new_anchor() {
    let fixture = fixture();
    append_rows(&fixture.repository, 5);
    let boundary_hash = anchor_hash_of(&fixture.path, 2);

    fixture
        .repository
        .delete_older_than(2_500, 100)
        .expect("purge");

    let newest = fixture
        .repository
        .query_chained(&AuditQueryFilter {
            limit: Some(1),
            ..Default::default()
        })
        .expect("query")
        .remove(0);
    assert_eq!(newest.chain_seq, Some(6));
    assert_eq!(newest.event.action.as_deref(), Some("system_audit_purge"));
    assert_eq!(newest.event.category.as_deref(), Some("system"));

    let details: serde_json::Value =
        serde_json::from_str(newest.event.details_json.as_deref().expect("details"))
            .expect("details are JSON");
    assert_eq!(details["anchor_seq"], 2);
    assert_eq!(details["anchor_hash"], boundary_hash.as_str());
    assert_eq!(details["deleted"], 2);

    let verified = fixture.repository.verify_chain(None).expect("verifies");
    assert_eq!(verified.anchor_event_seq, Some(6));
}

#[test]
fn clear_appends_a_chained_event_and_a_purge_that_deletes_nothing_does_not() {
    let fixture = fixture();
    append_rows(&fixture.repository, 2);

    assert_eq!(
        fixture.repository.delete_older_than(0, 100).expect("purge"),
        0
    );
    assert_eq!(fixture.repository.chain_head().expect("head").seq, 2);

    fixture.repository.clear().expect("clear");

    let rows = fixture
        .repository
        .query_chained(&AuditQueryFilter::default())
        .expect("query");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].event.action.as_deref(), Some("system_audit_clear"));
    assert_eq!(rows[0].chain_seq, Some(3));
    let verified = fixture.repository.verify_chain(None).expect("verifies");
    assert_eq!(
        (verified.anchor.seq, verified.anchor_event_seq),
        (2, Some(3))
    );
}

fn forge_event(path: &std::path::Path, action: &str, anchor_seq: i64, anchor_hash: &str) {
    let connection = rusqlite::Connection::open(path).expect("open");
    let details = serde_json::json!({
        "anchor_seq": anchor_seq,
        "anchor_hash": anchor_hash,
        "deleted": 0,
    })
    .to_string();

    connection
        .execute(
            "INSERT INTO aud_audit_events
                 (actor_id, tool_id, decision, created_at_epoch_ms, category, action, details_json)
             VALUES ('system', 'x', 'success', 1, 'system', ?1, ?2)",
            rusqlite::params![action, details],
        )
        .expect("insert forged event");
    super::seal_row(&connection, connection.last_insert_rowid()).expect("seal forged event");
}

#[test]
fn a_purge_event_naming_another_anchor_than_the_stored_one_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);
    let hash = anchor_hash_of(&fixture.path, 1);

    forge_event(&fixture.path, "system_audit_purge", 1, &hash);

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!(found.kind, ChainBreakKind::AnchorUnbacked);
}

#[test]
fn an_older_event_naming_a_later_anchor_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);
    let later = anchor_hash_of(&fixture.path, 2);
    let earlier = anchor_hash_of(&fixture.path, 1);

    forge_event(&fixture.path, "system_audit_purge", 2, &later);
    forge_event(&fixture.path, "system_audit_purge", 1, &earlier);

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!(
        (found.seq, found.kind),
        (5, ChainBreakKind::AnchorEventInvalid)
    );
}

#[test]
fn an_event_naming_an_anchor_that_is_not_older_than_itself_is_reported() {
    let fixture = fixture();
    append_rows(&fixture.repository, 2);

    forge_event(&fixture.path, "system_audit_clear", 9, &"ab".repeat(32));

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!(
        (found.seq, found.kind),
        (3, ChainBreakKind::AnchorEventInvalid)
    );
}

#[test]
fn audit_rows_cannot_be_deleted_one_by_one() {
    use crate::repositories::traits::Repository;

    let fixture = fixture();
    append_rows(&fixture.repository, 2);

    assert!(Repository::delete(&fixture.repository, &1).is_err());
    assert_eq!(fixture.repository.count().expect("count"), 2);
}

#[test]
fn the_hashed_columns_are_the_table_columns_in_order() {
    let fixture = fixture();
    let connection = rusqlite::Connection::open(&fixture.path).expect("open");

    assert_eq!(
        super::tests_support_table_columns(&connection),
        super::HASHED_COLUMNS
    );
}

#[test]
fn a_malformed_anchor_hash_is_refused_before_chaining() {
    let fixture = fixture();
    execute_batch_at(&fixture.path, &set_anchor_sql(4, "abcd")).expect("tamper");

    let appended = fixture
        .repository
        .append_extended(event(1_000, "after a bad anchor"));

    assert!(appended.is_err(), "a 2-byte hash is not a SHA-256 digest");
    assert_eq!(
        fixture.repository.count().expect("count"),
        0,
        "the insert rolled back"
    );
}

#[test]
fn editing_only_prev_hash_is_reported_at_that_row() {
    let fixture = fixture();
    append_rows(&fixture.repository, 4);

    execute_batch_at(
        &fixture.path,
        &format!(
            "UPDATE aud_audit_events SET prev_hash = '{}' WHERE chain_seq = 3",
            "ef".repeat(32)
        ),
    )
    .expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(None));
    assert_eq!(found.seq, 3);
}

#[test]
fn an_integer_and_the_same_digits_as_text_encode_differently() {
    let connection = rusqlite::Connection::open_in_memory().expect("memory db");
    let columns: Vec<String> = (0..26).map(|index| format!("c{index}")).collect();
    connection
        .execute_batch(&format!("CREATE TABLE t ({})", columns.join(", ")))
        .expect("untyped table");

    let encode = |value: rusqlite::types::Value| {
        let mut values = vec![rusqlite::types::Value::Null; 26];
        values[7] = value;
        connection.execute("DELETE FROM t", []).expect("clear");
        connection
            .execute(
                &format!("INSERT INTO t VALUES ({})", vec!["?"; 26].join(", ")),
                rusqlite::params_from_iter(values),
            )
            .expect("insert");
        connection
            .query_row("SELECT * FROM t", [], |row| {
                super::encode_row(&[0; 32], 1, row)
            })
            .expect("encode")
    };

    let integer = encode(rusqlite::types::Value::Integer(1000));
    let text = encode(rusqlite::types::Value::Text("1000".to_string()));

    assert_ne!(integer, text);
}

#[test]
fn the_public_append_refuses_the_reserved_anchor_event_actions() {
    let fixture = fixture();
    append_rows(&fixture.repository, 1);

    for action in ["system_audit_purge", "system_audit_clear"] {
        let mut forged = event(2_000, "forged");
        forged.action = Some(action);

        let refused = fixture.repository.append_extended(forged.clone());
        assert!(
            matches!(&refused, Err(crate::error::RepositoryError::Validation(reason)) if reason.contains("reserved")),
            "{refused:?}"
        );
        assert!(
            fixture
                .repository
                .try_record_panic(forged, "panic")
                .is_err()
        );
    }

    assert_eq!(fixture.repository.count().expect("count"), 1);
    fixture
        .repository
        .verify_chain(None)
        .expect("still verifies");
}

#[test]
fn deleting_every_row_without_moving_the_anchor_is_truncation_against_a_known_head() {
    let fixture = fixture();
    append_rows(&fixture.repository, 2);
    let head = fixture.repository.chain_head().expect("head");

    execute_batch_at(&fixture.path, "DELETE FROM aud_audit_events").expect("tamper");

    let found = expect_break(fixture.repository.verify_chain(Some(&head)));
    assert_eq!(found.kind, ChainBreakKind::Truncated);
    fixture
        .repository
        .verify_chain(None)
        .expect("an empty log without a known head still verifies");
    fixture
        .repository
        .verify_chain(Some(&ChainHead::genesis()))
        .expect("the genesis head matches an empty log");
}

#[test]
fn an_anchor_sequence_at_the_integer_limit_is_reported_not_overflowed() {
    let fixture = fixture();
    append_rows(&fixture.repository, 1);
    let hash = anchor_hash_of(&fixture.path, 1);

    for sequence in [i64::MAX, -1] {
        execute_batch_at(&fixture.path, &set_anchor_sql(sequence, &hash)).expect("tamper");

        let found = expect_break(fixture.repository.verify_chain(None));
        assert_eq!(
            found.kind,
            ChainBreakKind::AnchorInvalid,
            "anchor seq {sequence}"
        );
    }
}

#[test]
fn a_hash_column_of_the_wrong_storage_class_is_a_chain_break() {
    for column in ["row_hash", "prev_hash"] {
        let fixture = fixture();
        append_rows(&fixture.repository, 3);

        execute_batch_at(
            &fixture.path,
            &format!(
                "UPDATE aud_audit_events SET {column} = CAST({column} AS BLOB) WHERE chain_seq = 2"
            ),
        )
        .expect("tamper");

        let found = expect_break(fixture.repository.verify_chain(None));
        assert_eq!(found.seq, 2, "{column}");
        assert_eq!(found.kind, ChainBreakKind::Edited, "{column}");
    }
}

const SEQUENCE_LIMIT_SQL: &str = "UPDATE aud_audit_events SET chain_seq = 9223372036854775807 \
     WHERE chain_seq = (SELECT MAX(chain_seq) FROM aud_audit_events)";

#[test]
fn an_append_after_a_head_at_the_integer_limit_is_refused_and_stores_nothing() {
    let fixture = fixture();
    append_rows(&fixture.repository, 1);
    execute_batch_at(&fixture.path, SEQUENCE_LIMIT_SQL).expect("tamper");

    let error = fixture
        .repository
        .append_extended(event(9_000, "after the limit"))
        .expect_err("the sequence cannot advance past the limit");
    assert!(
        matches!(error, crate::error::RepositoryError::Validation(_)),
        "{error:?}"
    );

    let rows = query_column_at(&fixture.path, "SELECT COUNT(*) FROM aud_audit_events", &[])
        .expect("count rows");
    assert_eq!(
        rows,
        [SqlValue::Integer(1)],
        "the refused event left no row"
    );
}

#[test]
fn a_clear_with_a_head_at_the_integer_limit_is_refused_and_deletes_nothing() {
    let fixture = fixture();
    append_rows(&fixture.repository, 1);
    execute_batch_at(&fixture.path, SEQUENCE_LIMIT_SQL).expect("tamper");

    let error = fixture
        .repository
        .clear()
        .expect_err("the clear event cannot be chained");
    assert!(
        matches!(error, crate::error::RepositoryError::Validation(_)),
        "{error:?}"
    );

    let rows = query_column_at(&fixture.path, "SELECT COUNT(*) FROM aud_audit_events", &[])
        .expect("count rows");
    assert_eq!(rows, [SqlValue::Integer(1)], "the clear rolled back");
}

#[test]
fn a_purge_refuses_a_boundary_followed_by_a_missing_sequence() {
    let fixture = fixture();
    append_rows(&fixture.repository, 3);
    execute_batch_at(
        &fixture.path,
        "DELETE FROM aud_audit_events WHERE chain_seq = 2",
    )
    .expect("tamper");

    let error = fixture
        .repository
        .delete_older_than(1_500, 10)
        .expect_err("the purge refuses a boundary whose successor is missing");
    assert!(
        matches!(error, crate::error::RepositoryError::Validation(_)),
        "{error:?}"
    );

    let rows = query_column_at(&fixture.path, "SELECT COUNT(*) FROM aud_audit_events", &[])
        .expect("count rows");
    assert_eq!(
        rows,
        [SqlValue::Integer(2)],
        "the boundary row was not deleted and no event was appended"
    );
}

#[test]
fn a_clear_leaves_no_backfill_marker_behind() {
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

    let repository = AuditRepository::open_at(&path).expect("open reconciles the schema");
    repository.clear().expect("clear");

    let markers = query_column_at(&path, "SELECT COUNT(*) FROM aud_audit_chain_backfill", &[])
        .expect("count markers");
    assert_eq!(markers, [SqlValue::Integer(0)]);
    repository
        .verify_chain(None)
        .expect("nothing waits to be chained after a clear");
}
