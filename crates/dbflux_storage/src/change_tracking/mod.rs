//! Tracking of local changes and deletes, the input of the future sync engine.
//!
//! Tracking is off until [`ChangeTracking::enable`] creates its tables and
//! triggers. It is deliberately not a numbered migration, so the shape can
//! still change. SQLite triggers record the changes, so every writer of the
//! database file counts.

mod collections;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use self::collections::{COLLECTIONS, Trigger};
use crate::error::StorageError;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS syn_meta (
    id              INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
    space_id        TEXT    NOT NULL,
    applying_remote INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS syn_records (
    space_id       TEXT    NOT NULL,
    collection     TEXT    NOT NULL,
    record_id      TEXT    NOT NULL,
    synced_version INTEGER NOT NULL DEFAULT 0,
    dirty          INTEGER NOT NULL,
    deleted        INTEGER NOT NULL,
    change_counter INTEGER NOT NULL,
    PRIMARY KEY (space_id, collection, record_id)
);
";

/// A record with local changes that have not been synced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingChange {
    pub collection: String,
    pub record_id: String,
    /// The last synced version, 0 if the record was never synced.
    pub synced_version: i64,
    pub deleted: bool,
    /// Grows on every tracked change of the record.
    pub change_counter: i64,
}

/// Access to the change tracking state over its own database connection.
pub struct ChangeTracking {
    conn: Connection,
}

impl ChangeTracking {
    pub(crate) fn new(conn: Connection) -> Self {
        Self { conn }
    }

    /// Starts tracking for `space_id` and records every existing tracked row
    /// as changed. Enabling the same space again changes nothing.
    pub fn enable(&self, space_id: &str) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;
        tx.execute_batch(SCHEMA)?;

        let enabled: Option<String> = tx
            .query_row("SELECT space_id FROM syn_meta", [], |row| row.get(0))
            .optional()?;

        if let Some(enabled) = enabled {
            if enabled == space_id {
                return Ok(());
            }

            return Err(StorageError::TrackingSpaceMismatch {
                enabled,
                requested: space_id.to_string(),
            });
        }

        tx.execute(
            "INSERT INTO syn_meta (id, space_id) VALUES (1, ?1)",
            [space_id],
        )?;
        replace_triggers(&tx, &outdated_triggers(&tx)?)?;
        record_existing_rows(&tx, space_id)?;

        tx.commit()?;
        Ok(())
    }

    /// The records with unsynced changes, empty while tracking is off.
    pub fn pending(&self) -> Result<Vec<PendingChange>, StorageError> {
        if !is_enabled(&self.conn)? {
            return Ok(Vec::new());
        }

        let mut statement = self.conn.prepare(
            "SELECT collection, record_id, synced_version, deleted, change_counter
             FROM syn_records JOIN syn_meta USING (space_id)
             WHERE dirty = 1
             ORDER BY collection, record_id",
        )?;

        let changes = statement
            .query_map([], |row| {
                Ok(PendingChange {
                    collection: row.get(0)?,
                    record_id: row.get(1)?,
                    synced_version: row.get(2)?,
                    deleted: row.get(3)?,
                    change_counter: row.get(4)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        Ok(changes)
    }

    /// Stores `version` for a pushed change. The record stays pending if it
    /// changed again after `change` was read, and an older version never
    /// replaces a newer one.
    pub fn mark_synced(&self, change: &PendingChange, version: i64) -> Result<(), StorageError> {
        let updated = self.conn.execute(
            "UPDATE syn_records
             SET synced_version = MAX(synced_version, ?1),
                 dirty = CASE WHEN change_counter = ?2 THEN 0 ELSE dirty END
             WHERE space_id = (SELECT space_id FROM syn_meta)
               AND collection = ?3 AND record_id = ?4",
            params![
                version,
                change.change_counter,
                change.collection,
                change.record_id
            ],
        )?;

        if updated == 0 {
            return Err(rusqlite::Error::QueryReturnedNoRows.into());
        }

        Ok(())
    }

    /// Runs `apply` in one transaction whose writes are not recorded as local
    /// changes. `apply` must write through the connection it receives.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the sync engine that will call it does not exist")
    )]
    pub(crate) fn apply_remote<T>(
        &self,
        apply: impl FnOnce(&Connection) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let tx = immediate(&self.conn)?;
        let enabled = is_enabled(&tx)?;

        if enabled {
            tx.execute("UPDATE syn_meta SET applying_remote = 1", [])?;
        }

        let value = apply(&tx)?;

        if enabled {
            tx.execute("UPDATE syn_meta SET applying_remote = 0", [])?;
        }

        tx.commit()?;
        Ok(value)
    }
}

/// Puts back the triggers a table rebuild dropped, or that an older build
/// wrote differently. Does nothing while tracking is off.
pub(crate) fn restore_triggers(conn: &Connection) -> Result<(), StorageError> {
    if !is_enabled(conn)? || outdated_triggers(conn)?.is_empty() {
        return Ok(());
    }

    let tx = immediate(conn)?;
    replace_triggers(&tx, &outdated_triggers(&tx)?)?;
    tx.commit()?;
    Ok(())
}

fn immediate(conn: &Connection) -> Result<Transaction<'_>, StorageError> {
    Ok(Transaction::new_unchecked(
        conn,
        TransactionBehavior::Immediate,
    )?)
}

fn is_enabled(conn: &Connection) -> Result<bool, StorageError> {
    let enabled = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'syn_meta')",
        [],
        |row| row.get(0),
    )?;
    Ok(enabled)
}

fn outdated_triggers(conn: &Connection) -> Result<Vec<Trigger>, StorageError> {
    let mut statement =
        conn.prepare("SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1")?;
    let mut outdated = Vec::new();

    for trigger in COLLECTIONS.iter().flat_map(|c| c.triggers()) {
        let installed: Option<String> = statement
            .query_row([&trigger.name], |row| row.get(0))
            .optional()?;

        if installed.as_ref() != Some(&trigger.sql) {
            outdated.push(trigger);
        }
    }

    Ok(outdated)
}

fn replace_triggers(tx: &Transaction<'_>, triggers: &[Trigger]) -> Result<(), StorageError> {
    for trigger in triggers {
        tx.execute_batch(&format!("DROP TRIGGER IF EXISTS {}", trigger.name))?;
        tx.execute_batch(&trigger.sql)?;
    }
    Ok(())
}

fn record_existing_rows(tx: &Transaction<'_>, space_id: &str) -> Result<(), StorageError> {
    for collection in &COLLECTIONS {
        let sql = format!(
            "INSERT INTO syn_records
                 (space_id, collection, record_id, dirty, deleted, change_counter)
             SELECT ?1, ?2, {id}, 1, 0, 1 FROM {table} WHERE {filter}",
            id = collection.id_column,
            table = collection.table,
            filter = collection.filter(collection.table),
        );
        tx.execute(&sql, [space_id, collection.name])?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
