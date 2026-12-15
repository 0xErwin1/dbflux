use rusqlite::Connection;

use crate::migrations::MigrationRegistry;
use crate::repositories::audit::{AppendAuditEventExtended, AuditRepository};
use crate::repositories::audit_chain;
use crate::repositories::audit_chain::{ChainBreakKind, ChainVerifyError};

fn columns(connection: &Connection, table: &str) -> std::collections::HashSet<String> {
    let mut statement = connection
        .prepare(&format!("PRAGMA table_info({table})"))
        .unwrap();
    statement
        .query_map([], |row| row.get::<_, String>(1))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn fresh_database_has_the_chain_columns_and_the_anchor_table() {
    let connection = Connection::open_in_memory().unwrap();
    MigrationRegistry::new().run_all(&connection).unwrap();

    let audit_columns = columns(&connection, "aud_audit_events");
    for column in ["chain_seq", "prev_hash", "row_hash"] {
        assert!(audit_columns.contains(column), "missing {column}");
    }
    assert!(!columns(&connection, "aud_audit_chain_anchor").is_empty());
}

#[test]
fn existing_rows_are_chained_from_genesis_in_id_order() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let connection = Connection::open(&path).unwrap();
    let registry = MigrationRegistry::new();
    registry.run_all(&connection).unwrap();
    connection
        .execute_batch(
            "DROP INDEX idx_aud_audit_events_chain_seq;
         ALTER TABLE aud_audit_events DROP COLUMN chain_seq;
         ALTER TABLE aud_audit_events DROP COLUMN prev_hash;
         ALTER TABLE aud_audit_events DROP COLUMN row_hash;
         DROP TABLE aud_audit_chain_anchor;
         DROP TABLE IF EXISTS aud_audit_chain_backfill;
         DELETE FROM sys_migrations WHERE name = '057_aud_audit_hash_chain';
         INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
             VALUES ('a', 't', 'allow', 10), ('b', 't', 'allow', 20), ('c', 't', 'allow', 30);",
        )
        .expect("restore the pre-057 schema with existing rows");

    registry.run_all(&connection).expect("upgrade");
    drop(connection);

    let repository = AuditRepository::open_at(&path).unwrap();
    let verified = repository.verify_chain(None).expect("migrated rows verify");
    assert_eq!(verified.anchor.seq, 0);
    assert_eq!((verified.first_seq, verified.last_seq), (Some(1), Some(3)));
    assert_eq!(verified.verified_rows, 3);
    assert_eq!(verified.unchained_rows, 0);

    repository
        .append_extended(AppendAuditEventExtended {
            actor_id: "d",
            tool_id: "t",
            decision: "allow",
            reason: None,
            profile_id: None,
            classification: None,
            duration_ms: None,
            created_at_epoch_ms: 40,
            level: None,
            category: None,
            action: None,
            outcome: None,
            actor_type: None,
            source_id: None,
            summary: None,
            connection_id: None,
            database_name: None,
            driver_id: None,
            object_type: None,
            object_id: None,
            details_json: None,
            error_code: None,
            error_message: None,
            session_id: None,
            correlation_id: None,
        })
        .expect("append after migration");

    assert_eq!(repository.verify_chain(None).unwrap().last_seq, Some(4));
}

#[test]
fn rerunning_the_migration_keeps_the_chain() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let connection = Connection::open(&path).unwrap();
    let registry = MigrationRegistry::new();
    registry.run_all(&connection).unwrap();

    let repository = AuditRepository::open_at(&path).unwrap();
    repository.append_extended(plain_event(10)).unwrap();
    connection
        .execute_batch("DELETE FROM sys_migrations WHERE name = '057_aud_audit_hash_chain';")
        .unwrap();

    registry.run_all(&connection).expect("rerun");

    let verified = repository.verify_chain(None).expect("verifies");
    assert_eq!(verified.verified_rows, 1);
}

const PRE_057_SCHEMA: &str = "DROP INDEX idx_aud_audit_events_chain_seq;
     ALTER TABLE aud_audit_events DROP COLUMN chain_seq;
     ALTER TABLE aud_audit_events DROP COLUMN prev_hash;
     ALTER TABLE aud_audit_events DROP COLUMN row_hash;
     DROP TABLE aud_audit_chain_anchor;
     DROP TABLE IF EXISTS aud_audit_chain_backfill;
     DELETE FROM sys_migrations WHERE name = '057_aud_audit_hash_chain';
     INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
         VALUES ('a', 't', 'allow', 10), ('b', 't', 'allow', 20), ('c', 't', 'allow', 30);";

#[test]
fn an_interrupted_backfill_is_resumed_by_the_next_run() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let connection = Connection::open(&path).unwrap();
    let registry = MigrationRegistry::new();
    registry.run_all(&connection).unwrap();
    connection.execute_batch(PRE_057_SCHEMA).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER abort_chaining BEFORE UPDATE ON aud_audit_events
             WHEN NEW.actor_id = 'c' BEGIN SELECT RAISE(ABORT, 'interrupted'); END;",
        )
        .unwrap();

    assert!(
        registry.run_all(&connection).is_err(),
        "the backfill must fail"
    );
    assert!(
        columns(&connection, "aud_audit_events").contains("chain_seq"),
        "the schema step committed before the backfill started"
    );

    connection
        .execute_batch("DROP TRIGGER abort_chaining;")
        .unwrap();
    registry.run_all(&connection).expect("resume");
    drop(connection);

    let verified = AuditRepository::open_at(&path)
        .unwrap()
        .verify_chain(None)
        .expect("verifies");
    assert_eq!(verified.verified_rows, 3);
}

#[test]
fn the_migrated_table_columns_match_the_hashed_columns() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let connection = Connection::open(&path).unwrap();
    MigrationRegistry::new().run_all(&connection).unwrap();

    assert_eq!(
        crate::repositories::audit_chain::tests_support_table_columns(&connection),
        crate::repositories::audit_chain::HASHED_COLUMNS
    );
}

#[test]
fn deleting_a_connection_profile_does_not_break_the_chain() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let connection = Connection::open(&path).unwrap();
    MigrationRegistry::new().run_all(&connection).unwrap();
    connection
        .pragma_update(None, "foreign_keys", true)
        .unwrap();
    connection
        .execute(
            "INSERT INTO cfg_connection_profiles (id, name) VALUES ('profile-1', 'p')",
            [],
        )
        .unwrap();

    let repository = AuditRepository::open_at(&path).unwrap();
    repository
        .append_extended(AppendAuditEventExtended {
            actor_id: "a",
            tool_id: "t",
            decision: "allow",
            reason: None,
            profile_id: Some("profile-1"),
            classification: None,
            duration_ms: None,
            created_at_epoch_ms: 10,
            level: None,
            category: None,
            action: None,
            outcome: None,
            actor_type: None,
            source_id: None,
            summary: None,
            connection_id: None,
            database_name: None,
            driver_id: None,
            object_type: None,
            object_id: None,
            details_json: None,
            error_code: None,
            error_message: None,
            session_id: None,
            correlation_id: None,
        })
        .unwrap();

    connection
        .execute(
            "DELETE FROM cfg_connection_profiles WHERE id = 'profile-1'",
            [],
        )
        .unwrap();
    let profile_id: Option<String> = connection
        .query_row("SELECT profile_id FROM aud_audit_events", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(profile_id, None, "the foreign key still nulls the column");

    repository
        .verify_chain(None)
        .expect("a legitimate profile deletion is not tampering");
}

fn plain_event(created_at_epoch_ms: i64) -> AppendAuditEventExtended<'static> {
    AppendAuditEventExtended {
        actor_id: "writer",
        tool_id: "t",
        decision: "allow",
        reason: None,
        profile_id: None,
        classification: None,
        duration_ms: None,
        created_at_epoch_ms,
        level: None,
        category: None,
        action: None,
        outcome: None,
        actor_type: None,
        source_id: None,
        summary: None,
        connection_id: None,
        database_name: None,
        driver_id: None,
        object_type: None,
        object_id: None,
        details_json: None,
        error_code: None,
        error_message: None,
        session_id: None,
        correlation_id: None,
    }
}

const LEGACY_ROWS: i64 = 12_000;

/// A migrated database restored to its state before migration 057, holding
/// `LEGACY_ROWS` audit rows.
fn pre_057_database_with_legacy_rows(
    directory: &tempfile::TempDir,
) -> (std::path::PathBuf, Connection, MigrationRegistry) {
    let path = directory.path().join("dbflux.db");
    let connection = Connection::open(&path).unwrap();
    connection
        .pragma_update(None, "journal_mode", "WAL")
        .unwrap();
    connection
        .busy_timeout(std::time::Duration::from_secs(5))
        .unwrap();

    let registry = MigrationRegistry::new();
    registry.run_all(&connection).unwrap();
    connection
        .execute_batch(
            "DROP INDEX idx_aud_audit_events_chain_seq;
             ALTER TABLE aud_audit_events DROP COLUMN chain_seq;
             ALTER TABLE aud_audit_events DROP COLUMN prev_hash;
             ALTER TABLE aud_audit_events DROP COLUMN row_hash;
             DROP TABLE aud_audit_chain_anchor;
             DROP TABLE IF EXISTS aud_audit_chain_backfill;
             DELETE FROM sys_migrations WHERE name = '057_aud_audit_hash_chain';",
        )
        .unwrap();
    connection
        .execute(
            "WITH RECURSIVE sequence(value) AS (
                 SELECT 1 UNION ALL SELECT value + 1 FROM sequence WHERE value < ?1)
             INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
             SELECT 'legacy', 't', 'allow', value FROM sequence",
            [LEGACY_ROWS],
        )
        .unwrap();

    (path, connection, registry)
}

#[test]
fn the_backfill_commits_each_batch_and_a_later_run_resumes_after_it() {
    let directory = tempfile::tempdir().unwrap();
    let (path, connection, registry) = pre_057_database_with_legacy_rows(&directory);

    connection
        .execute_batch(
            "CREATE TRIGGER abort_second_batch BEFORE UPDATE ON aud_audit_events
             WHEN NEW.created_at_epoch_ms = 7000 BEGIN SELECT RAISE(ABORT, 'interrupted'); END;",
        )
        .unwrap();

    assert!(registry.run_all(&connection).is_err(), "the backfill stops");

    let chained: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM aud_audit_events WHERE chain_seq IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(chained, 5_000, "the first batch committed on its own");

    connection
        .execute_batch("DROP TRIGGER abort_second_batch;")
        .unwrap();
    registry.run_all(&connection).expect("resume");
    drop(connection);

    let verified = AuditRepository::open_at(&path)
        .unwrap()
        .verify_chain(None)
        .expect("the batches form one chain");
    assert_eq!(verified.verified_rows, LEGACY_ROWS as u64);
}

#[test]
fn a_writer_keeps_appending_while_the_backfill_runs() {
    let directory = tempfile::tempdir().unwrap();
    let (path, connection, registry) = pre_057_database_with_legacy_rows(&directory);

    connection
        .execute_batch(
            "CREATE TRIGGER abort_second_batch BEFORE UPDATE ON aud_audit_events
             WHEN NEW.created_at_epoch_ms = 7000 BEGIN SELECT RAISE(ABORT, 'interrupted'); END;",
        )
        .unwrap();
    assert!(registry.run_all(&connection).is_err(), "the backfill stops");
    connection
        .execute_batch("DROP TRIGGER abort_second_batch;")
        .unwrap();
    assert!(
        audit_chain::backfill_pending(&connection).unwrap(),
        "the marker is present while the writer starts"
    );

    let writer_path = path.clone();
    let migrating = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let writer_flag = std::sync::Arc::clone(&migrating);
    let (first_append, first_append_done) = std::sync::mpsc::channel();

    let writer = std::thread::spawn(move || {
        let repository = AuditRepository::open_at(&writer_path).expect("writer connection");
        let mut appended = 0_usize;

        while writer_flag.load(std::sync::atomic::Ordering::SeqCst) || appended < 5 {
            repository
                .append_extended(plain_event(1_000_000 + appended as i64))
                .expect("an append during the backfill is stored");
            appended += 1;

            if appended == 1 {
                first_append.send(()).expect("main thread waits");
            }
        }

        appended
    });

    first_append_done.recv().expect("the first append returned");
    assert!(
        !audit_chain::backfill_pending(&connection).unwrap(),
        "the append returned only after the remaining legacy rows were chained"
    );
    let chained: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM aud_audit_events WHERE chain_seq IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(
        chained > LEGACY_ROWS,
        "every legacy row and the event are chained"
    );

    registry.run_all(&connection).expect("resume");
    migrating.store(false, std::sync::atomic::Ordering::SeqCst);
    let appended = writer.join().expect("writer finished");
    drop(connection);

    let repository = AuditRepository::open_at(&path).unwrap();
    let verified = repository
        .verify_chain(None)
        .expect("legacy rows and appended rows form one chain");
    assert_eq!(verified.verified_rows, LEGACY_ROWS as u64 + appended as u64);
    assert_eq!(verified.unchained_rows, 0);
}

#[test]
fn a_run_with_nothing_pending_does_not_wait_for_the_write_lock() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let connection = Connection::open(&path).unwrap();
    let registry = MigrationRegistry::new();
    registry.run_all(&connection).unwrap();
    connection
        .busy_timeout(std::time::Duration::from_millis(200))
        .unwrap();

    let holder = Connection::open(&path).unwrap();
    holder.execute_batch("BEGIN IMMEDIATE").unwrap();

    registry
        .run_all(&connection)
        .expect("a current database opens while another connection writes");

    holder.execute_batch("COMMIT").unwrap();
}

#[test]
fn a_row_written_without_chain_columns_after_the_chain_started_stays_unchained() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let connection = Connection::open(&path).unwrap();
    let registry = MigrationRegistry::new();
    registry.run_all(&connection).unwrap();

    let repository = AuditRepository::open_at(&path).unwrap();
    repository.append_extended(plain_event(10)).unwrap();

    connection
        .execute(
            "INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
             VALUES ('older-build', 't', 'allow', 20)",
            [],
        )
        .unwrap();
    connection
        .execute_batch("DELETE FROM sys_migrations WHERE name = '057_aud_audit_hash_chain';")
        .unwrap();

    registry.run_all(&connection).expect("rerun");

    match repository.verify_chain(None) {
        Err(crate::repositories::audit_chain::ChainVerifyError::Broken(found)) => {
            assert_eq!(
                found.kind,
                crate::repositories::audit_chain::ChainBreakKind::Inserted
            );
        }
        other => panic!("the later unchained row must be reported as inserted, got {other:?}"),
    }
}

/// Measurement, not a regression test: `cargo nextest run -p dbflux_storage
/// --run-ignored only --no-capture backfill_of_a_million_rows`.
///
/// A probe connection takes and releases the write lock in a loop while the
/// backfill runs; the longest time one `BEGIN IMMEDIATE` waited is the longest
/// stretch the backfill kept the lock.
#[test]
#[ignore = "inserts a million rows and takes about a minute"]
fn backfill_of_a_million_rows_reports_total_time_and_longest_lock_hold() {
    let directory = tempfile::tempdir().unwrap();
    let (path, connection, registry) = pre_057_database_with_legacy_rows(&directory);
    connection
        .execute(
            "WITH RECURSIVE sequence(value) AS (
                 SELECT 1 UNION ALL SELECT value + 1 FROM sequence WHERE value < ?1)
             INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
             SELECT 'legacy', 't', 'allow', value FROM sequence",
            [1_000_000 - LEGACY_ROWS],
        )
        .unwrap();

    let running = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
    let probe_flag = std::sync::Arc::clone(&running);
    let probe = std::thread::spawn(move || {
        let probe = Connection::open(&path).unwrap();
        probe
            .busy_timeout(std::time::Duration::from_secs(60))
            .unwrap();
        let mut longest = std::time::Duration::ZERO;
        let begin = std::time::Instant::now();

        while probe_flag.load(std::sync::atomic::Ordering::SeqCst) {
            let started = std::time::Instant::now();
            probe.execute_batch("BEGIN IMMEDIATE; COMMIT;").unwrap();
            longest = longest.max(started.elapsed());
            if started.elapsed() > std::time::Duration::from_millis(400) {
                println!(
                    "probe waited {:?} at {:?}",
                    started.elapsed(),
                    begin.elapsed()
                );
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }

        longest
    });

    let started = std::time::Instant::now();
    registry.run_all(&connection).expect("migrate");
    let total = started.elapsed();
    running.store(false, std::sync::atomic::Ordering::SeqCst);
    let longest = probe.join().unwrap();

    println!("backfill of 1,000,000 rows: total {total:?}, longest lock wait {longest:?}");
}

fn count(connection: &Connection, sql: &str) -> i64 {
    connection.query_row(sql, [], |row| row.get(0)).unwrap()
}

/// Stops the backfill after its first batch, as a crash between two batches would.
fn interrupt_after_the_first_batch(connection: &Connection) {
    connection
        .execute_batch(
            "CREATE TRIGGER stop_second_batch BEFORE UPDATE ON aud_audit_events
             WHEN NEW.created_at_epoch_ms = 7000 BEGIN SELECT RAISE(ABORT, 'interrupted'); END;",
        )
        .unwrap();
}

#[test]
fn purge_while_backfill_pending_then_append() {
    let directory = tempfile::tempdir().unwrap();
    let (path, connection, registry) = pre_057_database_with_legacy_rows(&directory);
    interrupt_after_the_first_batch(&connection);
    assert!(registry.run_all(&connection).is_err(), "the backfill stops");
    connection
        .execute_batch("DROP TRIGGER stop_second_batch;")
        .unwrap();

    let repository = AuditRepository::open_at(&path).unwrap();
    let deleted = repository
        .delete_older_than(3_000, 500)
        .expect("the purge finishes the backfill first");
    assert_eq!(deleted, 500);

    repository.append_extended(plain_event(9_000_000)).unwrap();

    let verified = repository
        .verify_chain(None)
        .expect("an untampered log verifies after a purge and an append");
    assert_eq!(verified.verified_rows, LEGACY_ROWS as u64 - 500 + 2);
    assert_eq!(verified.unchained_rows, 0);
}

#[test]
fn clear_while_backfill_pending_then_append() {
    let directory = tempfile::tempdir().unwrap();
    let (path, connection, registry) = pre_057_database_with_legacy_rows(&directory);
    interrupt_after_the_first_batch(&connection);
    assert!(registry.run_all(&connection).is_err(), "the backfill stops");
    connection
        .execute_batch("DROP TRIGGER stop_second_batch;")
        .unwrap();

    let repository = AuditRepository::open_at(&path).unwrap();
    repository
        .clear()
        .expect("the clear finishes the backfill first");
    repository.append_extended(plain_event(9_000_000)).unwrap();

    let verified = repository
        .verify_chain(None)
        .expect("an untampered log verifies after a clear and an append");
    assert_eq!(verified.anchor.seq, LEGACY_ROWS);
    assert_eq!(verified.unchained_rows, 0);
}

#[test]
fn verify_right_after_the_schema_step() {
    let directory = tempfile::tempdir().unwrap();
    let (path, connection, registry) = pre_057_database_with_legacy_rows(&directory);
    interrupt_before_any_batch(&connection);
    assert!(registry.run_all(&connection).is_err(), "the backfill stops");
    assert_eq!(
        count(
            &connection,
            "SELECT COUNT(*) FROM aud_audit_events WHERE chain_seq IS NOT NULL"
        ),
        0,
        "the schema step ran and no row is chained yet"
    );

    let result = AuditRepository::open_at(&path).unwrap().verify_chain(None);
    assert!(
        matches!(result, Err(ChainVerifyError::BackfillInProgress)),
        "{result:?}"
    );
}

/// Aborts the first batch, so the schema step is committed and no row is chained.
fn interrupt_before_any_batch(connection: &Connection) {
    connection
        .execute_batch(
            "CREATE TRIGGER stop_first_batch BEFORE UPDATE ON aud_audit_events
             WHEN NEW.created_at_epoch_ms = 1 BEGIN SELECT RAISE(ABORT, 'interrupted'); END;",
        )
        .unwrap();
}

#[test]
fn older_build_row_during_pending_backfill_is_not_chained() {
    let directory = tempfile::tempdir().unwrap();
    let (path, connection, registry) = pre_057_database_with_legacy_rows(&directory);
    interrupt_after_the_first_batch(&connection);
    assert!(registry.run_all(&connection).is_err(), "the backfill stops");

    assert!(matches!(
        AuditRepository::open_at(&path).unwrap().verify_chain(None),
        Err(ChainVerifyError::BackfillInProgress)
    ));

    connection
        .execute(
            "INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
             VALUES ('older-build', 't', 'allow', 99999999)",
            [],
        )
        .unwrap();
    let older_id = connection.last_insert_rowid();
    connection
        .execute_batch("DROP TRIGGER stop_second_batch;")
        .unwrap();

    registry.run_all(&connection).expect("resume");

    let sequence: Option<i64> = connection
        .query_row(
            "SELECT chain_seq FROM aud_audit_events WHERE id = ?1",
            [older_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(sequence, None, "the backfill chains only the recorded rows");

    match AuditRepository::open_at(&path).unwrap().verify_chain(None) {
        Err(ChainVerifyError::Broken(found)) => {
            assert_eq!(found.kind, ChainBreakKind::Inserted);
            assert_eq!(found.row_id, Some(older_id));
        }
        other => panic!("the older build's row must be reported as inserted, got {other:?}"),
    }
}

#[test]
#[ignore = "child of kill_mid_backfill_resumes"]
fn child_runs_backfill() {
    let path = std::env::var("AUDIT_BACKFILL_DATABASE").unwrap();
    let connection = Connection::open(&path).unwrap();
    connection
        .busy_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    MigrationRegistry::new().run_all(&connection).unwrap();
}

#[test]
fn kill_mid_backfill_resumes() {
    let directory = tempfile::tempdir().unwrap();
    let (path, connection, registry) = pre_057_database_with_legacy_rows(&directory);

    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command.args([
        "--ignored",
        "--exact",
        "migrations::tests::audit_hash_chain_migration_057::child_runs_backfill",
    ]);
    std::process::Command::env(&mut command, "AUDIT_BACKFILL_DATABASE", &path);
    command
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    let mut child = command.spawn().unwrap();

    let watcher = Connection::open(&path).unwrap();
    watcher
        .busy_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    let started = std::time::Instant::now();
    loop {
        let has_column = count(
            &watcher,
            "SELECT COUNT(*) FROM pragma_table_info('aud_audit_events') WHERE name = 'chain_seq'",
        );
        if has_column == 1
            && count(
                &watcher,
                "SELECT COUNT(*) FROM aud_audit_events WHERE chain_seq IS NOT NULL",
            ) >= 5_000
        {
            break;
        }
        assert!(
            started.elapsed() < std::time::Duration::from_secs(120),
            "the child never chained a batch"
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    child.kill().unwrap();
    child.wait().unwrap();

    let chained = count(
        &watcher,
        "SELECT COUNT(*) FROM aud_audit_events WHERE chain_seq IS NOT NULL",
    );
    assert_eq!(chained % 5_000, 0, "only whole batches are committed");
    assert_eq!(
        count(&watcher, "SELECT cursor_id FROM aud_audit_chain_backfill"),
        count(
            &watcher,
            "SELECT MAX(id) FROM aud_audit_events WHERE chain_seq IS NOT NULL"
        )
    );

    registry.run_all(&connection).expect("resume");
    drop(connection);

    assert_eq!(
        count(
            &watcher,
            "SELECT COUNT(*) FROM aud_audit_events WHERE chain_seq IS NULL OR chain_seq != id"
        ),
        0,
        "no row is skipped or chained twice"
    );
    let verified = AuditRepository::open_at(&path)
        .unwrap()
        .verify_chain(None)
        .expect("the killed and resumed backfill verifies");
    assert_eq!(verified.verified_rows, LEGACY_ROWS as u64);
}
