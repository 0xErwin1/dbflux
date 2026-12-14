/// Canonical DDL helper for the `aud_audit_events` table.
///
/// This module is the single source of truth for the `aud_audit_events` schema.
/// Migration 001 calls `create_aud_audit_events` with `with_profile_fk = true`
/// to get the FK constraint; the standalone `SqliteAuditStore` calls it with
/// `with_profile_fk = false` because `cfg_connection_profiles` may not exist
/// outside the full `StorageRuntime` migration context.
///
/// The helper is idempotent: `CREATE TABLE IF NOT EXISTS` is a no-op when the
/// table already exists, and the `ADD COLUMN IF NOT EXISTS` loop skips columns
/// that are already present. This makes it safe to call on pre-existing
/// standalone databases that were created with an older schema.
use std::collections::HashSet;

use rusqlite::Connection;

/// The 17 TEXT columns added by migration 002 to the `aud_audit_events` table.
///
/// `duration_ms` is intentionally absent from this list: it was added as an
/// INTEGER base column in migration 001, not as part of the TEXT-column
/// reconciliation set here.
///
/// Listed here so the standalone store, migration 001, and this helper share
/// exactly the same column list without duplication.
const EXTENDED_COLUMNS: &[&str] = &[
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
];

const BASE_INDEXES: &[&str] = &[
    "idx_aud_audit_events_actor",
    "idx_aud_audit_events_tool",
    "idx_aud_audit_events_profile",
    "idx_aud_audit_events_decision",
    "idx_aud_audit_events_created",
    "idx_aud_audit_events_created_epoch",
];

const CHAIN_INDEX: &str = "idx_aud_audit_events_chain_seq";

/// Creates (or reconciles) the `aud_audit_events` table.
///
/// When `with_profile_fk` is `true`, the table includes a `FOREIGN KEY (profile_id)
/// REFERENCES cfg_connection_profiles(id) ON DELETE SET NULL` constraint (used by
/// migration 001, which runs inside the full storage runtime where that table
/// already exists). When `false`, the FK is omitted (standalone audit store path
/// where `cfg_connection_profiles` may not exist).
///
/// The function creates the table with all 27 columns in one shot, then runs an
/// idempotent `ADD COLUMN` loop for the 17 extended columns so that databases
/// created by an older version of the standalone store are brought up to date.
pub(crate) fn create_aud_audit_events(
    conn: &Connection,
    with_profile_fk: bool,
) -> rusqlite::Result<()> {
    serialized(conn, schema_complete, |conn| {
        create_and_reconcile(conn, with_profile_fk)
    })
}

/// Runs `reconcile` inside one `BEGIN IMMEDIATE` transaction when `conn` has
/// none open, so two processes that open the same old database take turns:
/// the second one inspects the schema only after the first committed its
/// `ADD COLUMN`s and finds nothing left to add. Inside a migration the
/// runner's transaction already serializes writers and is used as is.
///
/// `is_complete` is checked first without a write lock, so opening a current
/// database never waits on another writer, and again inside the transaction
/// because another opener may have finished the work in between.
fn serialized(
    conn: &Connection,
    is_complete: fn(&Connection) -> rusqlite::Result<bool>,
    reconcile: impl FnOnce(&Connection) -> rusqlite::Result<()>,
) -> rusqlite::Result<()> {
    if !conn.is_autocommit() {
        return reconcile(conn);
    }

    if is_complete(conn)? {
        return Ok(());
    }

    conn.execute_batch("BEGIN IMMEDIATE")?;

    let outcome = match is_complete(conn) {
        Ok(true) => Ok(()),
        Ok(false) => reconcile(conn),
        Err(error) => Err(error),
    };

    match outcome {
        Ok(()) => conn.execute_batch("COMMIT"),
        Err(error) => {
            if let Err(rollback_error) = conn.execute_batch("ROLLBACK") {
                log::warn!("rolling back the audit schema reconciliation failed: {rollback_error}");
            }

            Err(error)
        }
    }
}

fn schema_object_names(conn: &Connection, kind: &str) -> rusqlite::Result<HashSet<String>> {
    let mut stmt = conn.prepare("SELECT name FROM sqlite_master WHERE type = ?1")?;
    stmt.query_map([kind], |row| row.get::<_, String>(0))?
        .collect()
}

fn existing_columns(conn: &Connection) -> rusqlite::Result<HashSet<String>> {
    let mut stmt = conn.prepare("PRAGMA table_info(aud_audit_events)")?;
    stmt.query_map([], |row| row.get::<_, String>(1))?.collect()
}

/// Read-only: true when the table, every column, every index and the chain
/// anchor table already exist, so reconciling would change nothing.
fn schema_complete(conn: &Connection) -> rusqlite::Result<bool> {
    let columns = existing_columns(conn)?;
    let columns_present = EXTENDED_COLUMNS
        .iter()
        .all(|column| columns.contains(*column));
    if !columns_present {
        return Ok(false);
    }

    let indexes = schema_object_names(conn, "index")?;
    let indexes_present = BASE_INDEXES.iter().all(|index| indexes.contains(*index));

    Ok(indexes_present && chain_schema_complete(conn)?)
}

/// Read-only counterpart of [`add_chain_schema`].
fn chain_schema_complete(conn: &Connection) -> rusqlite::Result<bool> {
    let columns = existing_columns(conn)?;
    let columns_present = CHAIN_COLUMNS
        .iter()
        .all(|(column, _)| columns.contains(*column));
    if !columns_present {
        return Ok(false);
    }

    Ok(schema_object_names(conn, "index")?.contains(CHAIN_INDEX)
        && schema_object_names(conn, "table")?.contains("aud_audit_chain_anchor"))
}

fn create_and_reconcile(conn: &Connection, with_profile_fk: bool) -> rusqlite::Result<()> {
    let fk_clause = if with_profile_fk {
        ",\n    FOREIGN KEY (profile_id) REFERENCES cfg_connection_profiles(id) ON DELETE SET NULL"
    } else {
        ""
    };

    let create_sql = format!(
        "CREATE TABLE IF NOT EXISTS aud_audit_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    actor_id TEXT NOT NULL,
    tool_id TEXT NOT NULL,
    decision TEXT NOT NULL,
    reason TEXT,
    profile_id TEXT,
    classification TEXT,
    duration_ms INTEGER,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    created_at_epoch_ms INTEGER NOT NULL,
    level TEXT,
    category TEXT,
    action TEXT,
    outcome TEXT,
    actor_type TEXT,
    source_id TEXT,
    summary TEXT,
    connection_id TEXT,
    database_name TEXT,
    driver_id TEXT,
    object_type TEXT,
    object_id TEXT,
    details_json TEXT,
    error_code TEXT,
    error_message TEXT,
    session_id TEXT,
    correlation_id TEXT{fk_clause}
)"
    );

    conn.execute_batch(&create_sql)?;

    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_aud_audit_events_actor
             ON aud_audit_events(actor_id, created_at DESC);
         CREATE INDEX IF NOT EXISTS idx_aud_audit_events_tool
             ON aud_audit_events(tool_id, created_at DESC);
         CREATE INDEX IF NOT EXISTS idx_aud_audit_events_profile
             ON aud_audit_events(profile_id);
         CREATE INDEX IF NOT EXISTS idx_aud_audit_events_decision
             ON aud_audit_events(decision);
         CREATE INDEX IF NOT EXISTS idx_aud_audit_events_created
             ON aud_audit_events(created_at DESC);
         CREATE INDEX IF NOT EXISTS idx_aud_audit_events_created_epoch
             ON aud_audit_events(created_at_epoch_ms DESC);",
    )?;

    add_extended_columns_if_missing(conn)?;
    ensure_chain_schema(conn)?;

    Ok(())
}

/// The three hash-chain columns added to `aud_audit_events` by migration 057.
const CHAIN_COLUMNS: &[(&str, &str)] = &[
    ("chain_seq", "INTEGER"),
    ("prev_hash", "TEXT"),
    ("row_hash", "TEXT"),
];

/// Adds the hash-chain columns, the unique index over `chain_seq` and the
/// `aud_audit_chain_anchor` table. Idempotent.
///
/// Called by [`create_aud_audit_events`] so the standalone audit store and
/// the full migration path end up with the same schema, and by migration 057
/// for databases that already hold rows.
pub(crate) fn ensure_chain_schema(conn: &Connection) -> rusqlite::Result<()> {
    serialized(conn, chain_schema_complete, add_chain_schema)
}

fn add_chain_schema(conn: &Connection) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare("PRAGMA table_info(aud_audit_events)")?;
    let existing: std::collections::HashSet<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<_>>()?;
    drop(stmt);

    for (column, column_type) in CHAIN_COLUMNS {
        if !existing.contains(*column) {
            conn.execute_batch(&format!(
                "ALTER TABLE aud_audit_events ADD COLUMN {column} {column_type}"
            ))?;
        }
    }

    conn.execute_batch(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_aud_audit_events_chain_seq
             ON aud_audit_events(chain_seq) WHERE chain_seq IS NOT NULL;
         CREATE TABLE IF NOT EXISTS aud_audit_chain_anchor (
             id INTEGER PRIMARY KEY CHECK (id = 1),
             anchor_seq INTEGER NOT NULL,
             anchor_hash TEXT NOT NULL,
             updated_at_epoch_ms INTEGER NOT NULL
         );",
    )
}

/// Adds each of the 17 extended TEXT columns to `aud_audit_events` if they
/// are not already present.
///
/// This reconciles databases that were created by an older version of the
/// standalone store (which had only the 10 base columns) without requiring a
/// full DROP/CREATE cycle. The INTEGER `duration_ms` base column is not
/// included here as it is part of the original schema, not the extended set.
fn add_extended_columns_if_missing(conn: &Connection) -> rusqlite::Result<()> {
    let mut stmt = conn.prepare("PRAGMA table_info(aud_audit_events)")?;
    let existing: std::collections::HashSet<String> = stmt
        .query_map([], |row| row.get::<_, String>(1))?
        .collect::<rusqlite::Result<_>>()?;

    for col in EXTENDED_COLUMNS {
        if !existing.contains(*col) {
            conn.execute_batch(&format!(
                "ALTER TABLE aud_audit_events ADD COLUMN {} TEXT",
                col
            ))?;
        }
    }

    Ok(())
}
