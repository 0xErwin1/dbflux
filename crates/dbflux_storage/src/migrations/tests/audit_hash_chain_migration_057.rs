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
