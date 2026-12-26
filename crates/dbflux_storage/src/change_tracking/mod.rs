//! Tracking of local changes and deletes, the input of the future sync engine.
//!
//! Tracking is off until [`ChangeTracking::enable`] creates its tables and
//! triggers. It is deliberately not a numbered migration, so the shape can
//! still change. SQLite triggers record the changes, so every writer of the
//! database file counts.

mod apply;
mod collections;
mod records;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

pub use self::collections::SyncCollection;
use self::collections::Trigger;
pub use self::records::{
    EnabledCollection, Record, RecordContent, RecordState, RemoteBatch, RemoteOp,
    SavedQueryContent, Snapshot,
};
use crate::error::StorageError;

/// The shape of the tables and triggers. Every build keeps `syn_meta.format`,
/// so an older one can tell that tracking is not its own.
const FORMAT: i64 = 2;

const SCHEMA: &str = "
CREATE TABLE syn_meta (
    id              INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
    space_id        TEXT    NOT NULL,
    applying_remote INTEGER NOT NULL DEFAULT 0,
    format          INTEGER NOT NULL,
    feed_position   INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE syn_kinds (
    collection TEXT    NOT NULL PRIMARY KEY,
    generation INTEGER NOT NULL,
    life       INTEGER NOT NULL
);

CREATE TABLE syn_records (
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

/// Format 1 had no format column and always tracked every collection.
const UPGRADE_FROM_1: &str = "
ALTER TABLE syn_meta ADD COLUMN format INTEGER NOT NULL DEFAULT 2;
ALTER TABLE syn_meta ADD COLUMN feed_position INTEGER NOT NULL DEFAULT 0;
CREATE TABLE syn_kinds (
    collection TEXT    NOT NULL PRIMARY KEY,
    generation INTEGER NOT NULL,
    life       INTEGER NOT NULL
);
INSERT INTO syn_kinds VALUES ('saved_sql_query', 0, random()), ('snippet', 0, random());
";

/// A record with local changes that have not been synced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingChange {
    pub collection: SyncCollection,
    pub record_id: String,
    /// The last synced version, 0 if the record was never synced.
    pub synced_version: i64,
    pub deleted: bool,
    /// Grows on every tracked change of the record.
    pub change_counter: i64,
    /// Drawn anew each time the collection is enabled or forgotten, one of its
    /// records is renamed or a snippet of it becomes a built-in one, so that a
    /// change read before matches nothing.
    life: i64,
}

/// Access to the change tracking state over its own database connection.
///
/// While tracking belongs to a newer build every method but [`Self::rows`]
/// fails with [`StorageError::TrackingNewerFormat`].
pub struct ChangeTracking {
    conn: Connection,
}

impl ChangeTracking {
    pub(crate) fn new(conn: Connection) -> Self {
        Self { conn }
    }

    /// Starts tracking `collection` for `space_id` and records its rows as
    /// changed. Enabling it again changes nothing.
    pub fn enable(
        &self,
        space_id: &str,
        collection: SyncCollection,
        generation: i64,
    ) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        if is_on(&tx)? {
            let enabled: String =
                tx.query_row("SELECT space_id FROM syn_meta", [], |row| row.get(0))?;

            if enabled != space_id {
                return Err(StorageError::TrackingSpaceMismatch {
                    enabled,
                    requested: space_id.to_string(),
                });
            }
        } else {
            tx.execute_batch(SCHEMA)?;
            tx.execute(
                "INSERT INTO syn_meta (id, space_id, format) VALUES (1, ?1, ?2)",
                params![space_id, FORMAT],
            )?;
        }

        let added = tx.execute(
            "INSERT OR IGNORE INTO syn_kinds (collection, generation, life)
             VALUES (?1, ?2, random())",
            params![collection.name(), generation],
        )?;

        if added == 0 {
            return Ok(());
        }

        restore_triggers_in(&tx)?;
        record_existing_rows(&tx, collection)?;
        tx.commit()?;
        Ok(())
    }

    /// Stops tracking `collection` and drops its state. The last one takes the
    /// tracking tables with it.
    pub fn disable(&self, collection: SyncCollection) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        if !is_on(&tx)? {
            return Ok(());
        }

        for name in collection.definition().trigger_names() {
            tx.execute_batch(&format!("DROP TRIGGER IF EXISTS {name}"))?;
        }

        tx.execute(
            "DELETE FROM syn_kinds WHERE collection = ?1",
            [collection.name()],
        )?;
        tx.execute(
            "DELETE FROM syn_records WHERE collection = ?1",
            [collection.name()],
        )?;

        let remaining: i64 =
            tx.query_row("SELECT COUNT(*) FROM syn_kinds", [], |row| row.get(0))?;
        if remaining == 0 {
            tx.execute_batch("DROP TABLE syn_records; DROP TABLE syn_kinds; DROP TABLE syn_meta")?;
        }

        tx.commit()?;
        Ok(())
    }

    /// Drops what is known about the feed for a tracked collection, keeping
    /// the items: versions and delete marks go, and every item is pending as
    /// never synced, also one that had no state. Does nothing when the
    /// collection is off.
    pub fn forget(&self, collection: SyncCollection, generation: i64) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        if !is_on(&tx)? {
            return Ok(());
        }

        let tracked = tx.execute(
            "UPDATE syn_kinds SET generation = ?2, life = random() WHERE collection = ?1",
            params![collection.name(), generation],
        )?;
        if tracked == 0 {
            return Ok(());
        }

        tx.execute(
            "DELETE FROM syn_records WHERE collection = ?1 AND deleted = 1",
            [collection.name()],
        )?;
        tx.execute(
            "UPDATE syn_records
             SET synced_version = 0, dirty = 1, change_counter = change_counter + 1
             WHERE collection = ?1",
            [collection.name()],
        )?;
        record_existing_rows(&tx, collection)?;

        tx.commit()?;
        Ok(())
    }

    /// The tracked collections with their choice counters.
    pub fn enabled(&self) -> Result<Vec<EnabledCollection>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(Vec::new());
        }

        enabled_collections(&tx)
    }

    /// The items of the tracked collections and their unsynced changes, read
    /// in one transaction: the content of a change is the one it counts, so an
    /// edit made meanwhile is not acknowledged with it. Empty while tracking is
    /// off.
    pub fn snapshot(&self) -> Result<Snapshot, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(Snapshot::default());
        }

        let mut items = Vec::new();
        for enabled in enabled_collections(&tx)? {
            items.extend(records::read(&tx, enabled.collection)?);
        }

        Ok(Snapshot {
            items,
            pending: pending_changes(&tx)?,
        })
    }

    #[cfg(test)]
    fn pending(&self) -> Result<Vec<PendingChange>, StorageError> {
        Ok(self.snapshot()?.pending)
    }

    /// The state of one record, `None` if it is not tracked.
    pub fn state(
        &self,
        collection: SyncCollection,
        record_id: &str,
    ) -> Result<Option<RecordState>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(None);
        }

        record_state(&tx, collection, record_id)
    }

    /// The items of `collection` as they are stored, whether or not it is
    /// tracked.
    pub fn rows(&self, collection: SyncCollection) -> Result<Vec<Record>, StorageError> {
        records::read(&self.conn, collection)
    }

    /// How far into the feed the applied changes go, 0 while tracking is off.
    pub fn feed_position(&self) -> Result<i64, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(0);
        }

        Ok(tx.query_row("SELECT feed_position FROM syn_meta", [], |row| row.get(0))?)
    }

    /// Applies what one pull brought, with its versions, delete marks and feed
    /// position, all or nothing. None of it is recorded as a local change.
    pub fn apply(&self, batch: &RemoteBatch) -> Result<(), StorageError> {
        self.apply_remote(|conn| apply::batch(conn, batch))
    }

    /// Stores `version` for a pushed change. The record stays pending if it
    /// changed again after `change` was read, and an older version never
    /// replaces a newer one. Fails with [`StorageError::StaleChange`] when
    /// `change` matches no record any more.
    pub fn mark_synced(&self, change: &PendingChange, version: i64) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        let updated = if is_on(&tx)? && is_of_this_life(&tx, change)? {
            tx.execute(
                "UPDATE syn_records
                 SET synced_version = MAX(synced_version, ?1),
                     dirty = CASE WHEN change_counter = ?2 THEN 0 ELSE dirty END
                 WHERE space_id = (SELECT space_id FROM syn_meta)
                   AND collection = ?3 AND record_id = ?4",
                params![
                    version,
                    change.change_counter,
                    change.collection.name(),
                    change.record_id
                ],
            )?
        } else {
            0
        };

        if updated == 0 {
            return Err(StorageError::StaleChange {
                collection: change.collection.name(),
                id: change.record_id.clone(),
            });
        }

        tx.commit()?;
        Ok(())
    }

    /// Runs `write` in one transaction whose writes are not recorded as local
    /// changes. `write` must write through the connection it receives.
    fn apply_remote<T>(
        &self,
        write: impl FnOnce(&Connection) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let tx = immediate(&self.conn)?;
        let on = is_on(&tx)?;

        if on {
            tx.execute("UPDATE syn_meta SET applying_remote = 1", [])?;
        }

        let value = write(&tx)?;

        if on {
            tx.execute("UPDATE syn_meta SET applying_remote = 0", [])?;
        }

        tx.commit()?;
        Ok(value)
    }
}

/// Upgrades tracking of an older format and puts back the triggers a table
/// rebuild dropped. Does nothing while tracking is off or belongs to a newer
/// build.
pub(crate) fn restore_triggers(conn: &Connection) -> Result<(), StorageError> {
    // Deferred, so that it waits for no writer, and one transaction, so that
    // tracking turned off meanwhile is not seen halfway.
    let read = conn.unchecked_transaction()?;
    let Some(format) = stored_format(&read)? else {
        return Ok(());
    };

    if format > FORMAT {
        log::warn!("Change tracking belongs to a newer build (format {format}), leaving it alone");
        return Ok(());
    }

    if format == FORMAT && outdated_triggers(&read)?.is_empty() {
        return Ok(());
    }
    drop(read);

    let tx = immediate(conn)?;
    restore_triggers_in(&tx)?;
    tx.commit()?;
    Ok(())
}

/// [`restore_triggers`] inside the caller's transaction, so that a migration
/// leaves no moment in which a write goes unrecorded.
pub(crate) fn restore_triggers_in(conn: &Connection) -> Result<(), StorageError> {
    match stored_format(conn)? {
        Some(format) if format < FORMAT => conn.execute_batch(UPGRADE_FROM_1)?,
        Some(FORMAT) => {}
        _ => return Ok(()),
    }

    for trigger in outdated_triggers(conn)? {
        conn.execute_batch(&format!("DROP TRIGGER IF EXISTS {}", trigger.name))?;
        conn.execute_batch(&trigger.sql)?;
    }

    Ok(())
}

fn immediate(conn: &Connection) -> Result<Transaction<'_>, StorageError> {
    Ok(Transaction::new_unchecked(
        conn,
        TransactionBehavior::Immediate,
    )?)
}

/// `None` while tracking is off.
fn stored_format(conn: &Connection) -> Result<Option<i64>, StorageError> {
    let columns: (i64, i64) = conn.query_row(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE name = 'format')
         FROM pragma_table_info('syn_meta')",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;

    match columns {
        (0, _) => Ok(None),
        (_, 0) => Ok(Some(1)),
        _ => Ok(conn
            .query_row("SELECT format FROM syn_meta", [], |row| row.get(0))
            .optional()?),
    }
}

/// Whether tracking is on, and an error when it belongs to a newer build.
fn is_on(conn: &Connection) -> Result<bool, StorageError> {
    match stored_format(conn)? {
        Some(found) if found > FORMAT => Err(StorageError::TrackingNewerFormat { found }),
        format => Ok(format.is_some()),
    }
}

fn collection_at(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<SyncCollection> {
    let name: String = row.get(index)?;

    SyncCollection::from_name(&name).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(
            index,
            rusqlite::types::Type::Text,
            format!("unknown collection {name}").into(),
        )
    })
}

fn enabled_collections(conn: &Connection) -> Result<Vec<EnabledCollection>, StorageError> {
    let mut statement =
        conn.prepare("SELECT collection, generation FROM syn_kinds ORDER BY collection")?;

    let enabled = statement
        .query_map([], |row| {
            Ok(EnabledCollection {
                collection: collection_at(row, 0)?,
                generation: row.get(1)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(enabled)
}

fn pending_changes(conn: &Connection) -> Result<Vec<PendingChange>, StorageError> {
    let mut statement = conn.prepare(
        "SELECT collection, record_id, synced_version, deleted, change_counter, life
         FROM syn_records JOIN syn_meta USING (space_id) JOIN syn_kinds USING (collection)
         WHERE dirty = 1
         ORDER BY collection, record_id",
    )?;

    let changes = statement
        .query_map([], |row| {
            Ok(PendingChange {
                collection: collection_at(row, 0)?,
                record_id: row.get(1)?,
                synced_version: row.get(2)?,
                deleted: row.get(3)?,
                change_counter: row.get(4)?,
                life: row.get(5)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(changes)
}

/// Whether `change` was read in the current life of its collection.
fn is_of_this_life(conn: &Connection, change: &PendingChange) -> Result<bool, StorageError> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM syn_kinds WHERE collection = ?1 AND life = ?2)",
        params![change.collection.name(), change.life],
        |row| row.get(0),
    )?)
}

fn record_state(
    conn: &Connection,
    collection: SyncCollection,
    record_id: &str,
) -> Result<Option<RecordState>, StorageError> {
    let state = conn
        .query_row(
            "SELECT synced_version, dirty, deleted, change_counter
             FROM syn_records JOIN syn_meta USING (space_id)
             WHERE collection = ?1 AND record_id = ?2",
            [collection.name(), record_id],
            |row| {
                Ok(RecordState {
                    synced_version: row.get(0)?,
                    dirty: row.get(1)?,
                    deleted: row.get(2)?,
                    change_counter: row.get(3)?,
                })
            },
        )
        .optional()?;

    Ok(state)
}

/// The triggers of the tracked collections that are missing or differ. A
/// collection whose columns do not exist yet, between two migrations, is left
/// as it is.
fn outdated_triggers(conn: &Connection) -> Result<Vec<Trigger>, StorageError> {
    let mut installed_sql =
        conn.prepare("SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name = ?1")?;
    let mut column_exists =
        conn.prepare("SELECT EXISTS (SELECT 1 FROM pragma_table_info(?1) WHERE name = ?2)")?;
    let mut outdated = Vec::new();

    for enabled in enabled_collections(conn)? {
        let collection = enabled.collection.definition();
        let mut complete = true;

        for column in collection.columns() {
            complete &=
                column_exists.query_row([collection.table, column], |row| row.get::<_, bool>(0))?;
        }

        if !complete {
            continue;
        }

        for trigger in collection.triggers() {
            let installed: Option<String> = installed_sql
                .query_row([&trigger.name], |row| row.get(0))
                .optional()?;

            if installed.as_ref() != Some(&trigger.sql) {
                outdated.push(trigger);
            }
        }
    }

    Ok(outdated)
}

/// Records as never synced every item that has no state yet.
fn record_existing_rows(
    tx: &Transaction<'_>,
    collection: SyncCollection,
) -> Result<(), StorageError> {
    let collection = collection.definition();
    let sql = format!(
        "INSERT OR IGNORE INTO syn_records
             (space_id, collection, record_id, dirty, deleted, change_counter)
         SELECT (SELECT space_id FROM syn_meta), ?1, {id}, 1, 0, 1 FROM {table}
         WHERE {filter}",
        id = collection.id_column,
        table = collection.table,
        filter = collection.filter(collection.table),
    );
    tx.execute(&sql, [collection.name])?;
    Ok(())
}

#[cfg(test)]
mod tests;
