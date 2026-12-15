/// Tests for the aud_schema DDL helper.
///
/// Verifies that the aud_audit_events table created by the helper has the same
/// columns as the table created by the full migration path (001 + 002), and that
/// the helper is idempotent and safe for old standalone databases.
use rusqlite::Connection;

use crate::bootstrap::StorageRuntime;
use crate::migrations::aud_schema;

fn columns_for_table(conn: &Connection, table: &str) -> std::collections::BTreeSet<String> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({})", table))
        .unwrap();
    stmt.query_map([], |row| row.get::<_, String>(1))
        .unwrap()
        .map(|r| r.unwrap())
        .collect()
}

/// Columns that must be present in aud_audit_events regardless of DB path.
fn expected_columns() -> std::collections::BTreeSet<String> {
    [
        "id",
        "actor_id",
        "tool_id",
        "decision",
        "reason",
        "profile_id",
        "classification",
        "duration_ms",
        "created_at",
        "created_at_epoch_ms",
        "level",
        "category",
        "action",
        "outcome",
        "actor_type",
        "source_id",
        "summary",
        "connection_id",
        "database_name",
        "driver_id",
        "object_type",
        "object_id",
        "details_json",
        "error_code",
        "error_message",
        "session_id",
        "correlation_id",
        "chain_seq",
        "prev_hash",
        "row_hash",
    ]
    .into_iter()
    .map(String::from)
    .collect()
}

#[test]
fn standalone_helper_creates_all_expected_columns_without_cfg_tables() {
    let conn = Connection::open_in_memory().unwrap();

    aud_schema::create_aud_audit_events(&conn, false).expect("helper should succeed");

    let cols = columns_for_table(&conn, "aud_audit_events");
    let expected = expected_columns();

    assert_eq!(
        cols, expected,
        "standalone helper must produce exactly the expected 30 columns"
    );

    // No cfg_connection_profiles table must have been created by the helper.
    let has_cfg: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='cfg_connection_profiles'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|n| n > 0)
        .unwrap_or(false);
    assert!(!has_cfg, "standalone helper must not create cfg_* tables");
}

#[test]
fn migration_path_produces_same_columns_as_standalone_helper() {
    // Migration path: run 001 + 002 through StorageRuntime.
    let rt = StorageRuntime::in_memory().expect("runtime should initialize");
    let migration_conn = rt.open_dbflux_db().expect("should open db");
    let migration_cols = columns_for_table(&migration_conn, "aud_audit_events");

    // Standalone helper path: fresh in-memory DB, helper only.
    let standalone_conn = Connection::open_in_memory().unwrap();
    aud_schema::create_aud_audit_events(&standalone_conn, false)
        .expect("standalone helper should succeed");
    let standalone_cols = columns_for_table(&standalone_conn, "aud_audit_events");

    assert_eq!(
        migration_cols, standalone_cols,
        "migration path and standalone helper must produce identical column sets"
    );
}

#[test]
fn standalone_helper_is_idempotent_on_second_call() {
    let conn = Connection::open_in_memory().unwrap();

    aud_schema::create_aud_audit_events(&conn, false).expect("first call should succeed");
    aud_schema::create_aud_audit_events(&conn, false).expect("second call must be idempotent");

    let cols = columns_for_table(&conn, "aud_audit_events");
    assert_eq!(cols, expected_columns());
}

#[test]
fn concurrent_opens_of_a_pre_chain_database_all_succeed() {
    const OPENERS: usize = 8;

    for round in 0..15 {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(format!("audit-{round}.db"));
        {
            let connection = Connection::open(&path).unwrap();
            connection
                .pragma_update(None, "journal_mode", "WAL")
                .unwrap();
            aud_schema::create_aud_audit_events(&connection, false).unwrap();
            connection
                .execute_batch(
                    "DROP INDEX idx_aud_audit_events_chain_seq;
                 ALTER TABLE aud_audit_events DROP COLUMN chain_seq;
                 ALTER TABLE aud_audit_events DROP COLUMN prev_hash;
                 ALTER TABLE aud_audit_events DROP COLUMN row_hash;
                 DROP TABLE aud_audit_chain_anchor;",
                )
                .unwrap();
        }

        let barrier = std::sync::Arc::new(std::sync::Barrier::new(OPENERS));
        let handles: Vec<_> = (0..OPENERS)
            .map(|_| {
                let path = path.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    crate::repositories::audit::AuditRepository::open_at(&path).map(|_| ())
                })
            })
            .collect();

        for handle in handles {
            let opened = handle.join().expect("opener thread");
            assert!(opened.is_ok(), "round {round}: {opened:?}");
        }
    }
}

#[test]
fn open_succeeds_on_a_complete_schema_while_another_connection_holds_the_write_lock() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("audit.db");

    {
        let connection = Connection::open(&path).unwrap();
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .unwrap();
        aud_schema::create_aud_audit_events(&connection, false).unwrap();
    }

    let writer = Connection::open(&path).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();

    let started = std::time::Instant::now();
    let opened = crate::repositories::audit::AuditRepository::open_at(&path);

    assert!(opened.is_ok(), "{:?}", opened.err());
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "opening a complete schema must not wait for the write lock"
    );

    writer.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn concurrent_migration_runs_on_a_pre_chain_database_all_succeed() {
    const MIGRATORS: usize = 8;

    for round in 0..5 {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(format!("dbflux-{round}.db"));
        {
            let connection = Connection::open(&path).unwrap();
            connection
                .pragma_update(None, "journal_mode", "WAL")
                .unwrap();
            crate::migrations::MigrationRegistry::new()
                .run_all(&connection)
                .unwrap();
            connection
                .execute_batch(
                    "DROP INDEX idx_aud_audit_events_chain_seq;
                     ALTER TABLE aud_audit_events DROP COLUMN chain_seq;
                     ALTER TABLE aud_audit_events DROP COLUMN prev_hash;
                     ALTER TABLE aud_audit_events DROP COLUMN row_hash;
                     DROP TABLE aud_audit_chain_anchor;
                     DELETE FROM sys_migrations WHERE name = '057_aud_audit_hash_chain';",
                )
                .unwrap();
        }

        let barrier = std::sync::Arc::new(std::sync::Barrier::new(MIGRATORS));
        let handles: Vec<_> = (0..MIGRATORS)
            .map(|_| {
                let path = path.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let connection = Connection::open(&path).map_err(|error| error.to_string())?;
                    connection
                        .busy_timeout(std::time::Duration::from_secs(10))
                        .map_err(|error| error.to_string())?;
                    barrier.wait();
                    crate::migrations::MigrationRegistry::new()
                        .run_all(&connection)
                        .map_err(|error| error.to_string())
                })
            })
            .collect();

        for handle in handles {
            let migrated = handle.join().expect("migrator thread");
            assert!(migrated.is_ok(), "round {round}: {migrated:?}");
        }
    }
}
