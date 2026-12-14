/// Tests for migration 057: hash chain over `aud_audit_events`.
use rusqlite::Connection;

use crate::migrations::MigrationRegistry;
use crate::repositories::audit::{AppendAuditEventExtended, AuditRepository};

fn columns(conn: &Connection, table: &str) -> std::collections::HashSet<String> {
    let mut stmt = conn
        .prepare(&format!("PRAGMA table_info({table})"))
        .unwrap();
    stmt.query_map([], |row| row.get::<_, String>(1))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

#[test]
fn fresh_database_has_the_chain_columns_and_the_anchor_table() {
    let conn = Connection::open_in_memory().unwrap();
    MigrationRegistry::new().run_all(&conn).unwrap();

    let audit_columns = columns(&conn, "aud_audit_events");
    for column in ["chain_seq", "prev_hash", "row_hash"] {
        assert!(audit_columns.contains(column), "missing {column}");
    }
    assert!(!columns(&conn, "aud_audit_chain_anchor").is_empty());
}

#[test]
fn existing_rows_are_chained_from_genesis_in_id_order() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let conn = Connection::open(&path).unwrap();
    let registry = MigrationRegistry::new();
    registry.run_all(&conn).unwrap();
    conn.execute_batch(
        "DROP INDEX idx_aud_audit_events_chain_seq;
         ALTER TABLE aud_audit_events DROP COLUMN chain_seq;
         ALTER TABLE aud_audit_events DROP COLUMN prev_hash;
         ALTER TABLE aud_audit_events DROP COLUMN row_hash;
         DROP TABLE aud_audit_chain_anchor;
         DELETE FROM sys_migrations WHERE name = '057_aud_audit_hash_chain';
         INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
             VALUES ('a', 't', 'allow', 10), ('b', 't', 'allow', 20), ('c', 't', 'allow', 30);",
    )
    .expect("restore the pre-057 schema with existing rows");

    registry.run_all(&conn).expect("upgrade");
    drop(conn);

    let repo = AuditRepository::open_at(&path).unwrap();
    let verified = repo.verify_chain(None).expect("migrated rows verify");
    assert_eq!(verified.anchor.seq, 0);
    assert_eq!((verified.first_seq, verified.last_seq), (Some(1), Some(3)));
    assert_eq!(verified.verified_rows, 3);
    assert_eq!(verified.unchained_rows, 0);

    repo.append_extended(AppendAuditEventExtended {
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

    assert_eq!(repo.verify_chain(None).unwrap().last_seq, Some(4));
}

#[test]
fn rerunning_the_migration_keeps_the_chain() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let conn = Connection::open(&path).unwrap();
    let registry = MigrationRegistry::new();
    registry.run_all(&conn).unwrap();
    conn.execute_batch(
        "INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
             VALUES ('a', 't', 'allow', 10);
         DELETE FROM sys_migrations WHERE name = '057_aud_audit_hash_chain';",
    )
    .unwrap();

    registry.run_all(&conn).expect("rerun");
    drop(conn);

    let verified = AuditRepository::open_at(&path)
        .unwrap()
        .verify_chain(None)
        .expect("verifies");
    assert_eq!(verified.verified_rows, 1);
}

const PRE_057_SCHEMA: &str = "DROP INDEX idx_aud_audit_events_chain_seq;
     ALTER TABLE aud_audit_events DROP COLUMN chain_seq;
     ALTER TABLE aud_audit_events DROP COLUMN prev_hash;
     ALTER TABLE aud_audit_events DROP COLUMN row_hash;
     DROP TABLE aud_audit_chain_anchor;
     DELETE FROM sys_migrations WHERE name = '057_aud_audit_hash_chain';
     INSERT INTO aud_audit_events (actor_id, tool_id, decision, created_at_epoch_ms)
         VALUES ('a', 't', 'allow', 10), ('b', 't', 'allow', 20), ('c', 't', 'allow', 30);";

#[test]
fn an_interrupted_migration_rolls_back_and_a_retry_chains_every_row() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let conn = Connection::open(&path).unwrap();
    let registry = MigrationRegistry::new();
    registry.run_all(&conn).unwrap();
    conn.execute_batch(PRE_057_SCHEMA).unwrap();
    // Abort when the third row is chained.
    conn.execute_batch(
        "CREATE TRIGGER abort_chaining BEFORE UPDATE ON aud_audit_events
         WHEN NEW.actor_id = 'c' BEGIN SELECT RAISE(ABORT, 'interrupted'); END;",
    )
    .unwrap();

    assert!(registry.run_all(&conn).is_err(), "the migration must fail");
    assert!(
        !columns(&conn, "aud_audit_events").contains("chain_seq"),
        "the failed migration rolled its DDL back"
    );
    let applied: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sys_migrations WHERE name = '057_aud_audit_hash_chain'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(applied, 0);

    conn.execute_batch("DROP TRIGGER abort_chaining;").unwrap();
    registry.run_all(&conn).expect("retry");
    drop(conn);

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

    let conn = Connection::open(&path).unwrap();
    MigrationRegistry::new().run_all(&conn).unwrap();

    assert_eq!(
        crate::repositories::audit_chain::tests_support_table_columns(&conn),
        crate::repositories::audit_chain::HASHED_COLUMNS
    );
}

#[test]
fn deleting_a_connection_profile_does_not_break_the_chain() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("dbflux.db");

    let conn = Connection::open(&path).unwrap();
    MigrationRegistry::new().run_all(&conn).unwrap();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    conn.execute(
        "INSERT INTO cfg_connection_profiles (id, name) VALUES ('profile-1', 'p')",
        [],
    )
    .unwrap();

    let repo = AuditRepository::open_at(&path).unwrap();
    repo.append_extended(AppendAuditEventExtended {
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

    conn.execute(
        "DELETE FROM cfg_connection_profiles WHERE id = 'profile-1'",
        [],
    )
    .unwrap();
    let profile_id: Option<String> = conn
        .query_row("SELECT profile_id FROM aud_audit_events", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(profile_id, None, "the foreign key still nulls the column");

    repo.verify_chain(None)
        .expect("a legitimate profile deletion is not tampering");
}
