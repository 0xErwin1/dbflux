//! Tracking of local changes and deletes, the input of the future sync engine.
//!
//! Tracking is off until [`ChangeTracking::enable`] creates its tables and
//! triggers. It is deliberately not a numbered migration, so the shape can
//! still change. SQLite triggers record the changes, so every writer of the
//! database file counts.

mod apply;
mod choice;
mod collections;
mod direction;
mod records;
pub(crate) mod renames;
mod sent;
mod unread;

use std::{path::Path, time::Duration};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};

pub use self::choice::{KindChoice, PreferenceRecord, PreferencesState, QueryRename};
pub use self::collections::SyncCollection;
use self::collections::Trigger;
pub use self::direction::KindDirections;
pub use self::records::{
    BuiltInPrefix, DeleteMark, EnabledCollection, Record, RecordContent, RecordState, RemoteBatch,
    RemoteOp, SavedQueryContent, Snapshot, SshTunnelAuth, SshTunnelContent, TrackedItem,
};
pub use self::renames::{ReplacedMoves, SecretMove};
use self::sent::{Pushed, acknowledge};
pub use self::sent::{SentChange, SentCommit};
use crate::error::StorageError;

/// The shape of the tables and triggers. Every build keeps `syn_meta.format`,
/// so an older one can tell that tracking is not its own.
const FORMAT: i64 = 4;
/// Format 2 is kept until a later kind is turned on: the choice of the first
/// kinds stays in `syn_meta`.
const FORMAT_2: i64 = 2;
/// A choice record of its own for a later kind. Format 4 has the same tables:
/// it says that a kind is on which the builds of format 3 do not know.
const FORMAT_3: i64 = 3;

/// How long [`ChangeTracking::erase_free_space`] waits for another connection.
const ERASE_WAIT: Duration = Duration::from_millis(100);

const SCHEMA: &str = "
CREATE TABLE syn_meta (
    id                  INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
    space_id            TEXT    NOT NULL,
    applying_remote     INTEGER NOT NULL DEFAULT 0,
    format              INTEGER NOT NULL,
    feed_position       INTEGER NOT NULL DEFAULT 0,
    preferences_version INTEGER,
    preferences_digest  BLOB,
    preferences_body    TEXT
);

CREATE TABLE syn_kinds (
    collection      TEXT    NOT NULL PRIMARY KEY,
    generation      INTEGER NOT NULL,
    life            INTEGER NOT NULL,
    first_sync_done INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE syn_records (
    space_id       TEXT    NOT NULL,
    collection     TEXT    NOT NULL,
    record_id      TEXT    NOT NULL,
    synced_version INTEGER NOT NULL DEFAULT 0,
    digest         BLOB,
    dirty          INTEGER NOT NULL,
    deleted        INTEGER NOT NULL,
    change_counter INTEGER NOT NULL,
    PRIMARY KEY (space_id, collection, record_id)
);

CREATE TABLE syn_unread (
    record_id TEXT NOT NULL PRIMARY KEY
);

-- A late settle or drop names an id, so none is ever used again: it is random,
-- and `place` keeps the order.
CREATE TABLE syn_sent (
    place       INTEGER NOT NULL PRIMARY KEY,
    id          INTEGER NOT NULL UNIQUE,
    commit_text TEXT    NOT NULL
);

CREATE TABLE syn_sent_changes (
    sent_id        INTEGER NOT NULL,
    collection     TEXT    NOT NULL,
    record_id      TEXT    NOT NULL,
    version        INTEGER NOT NULL,
    digest         BLOB,
    change_counter INTEGER NOT NULL,
    life           INTEGER NOT NULL,
    PRIMARY KEY (sent_id, collection, record_id)
);
";

/// Format 1 had no format column and always tracked every collection.
const UPGRADE_FROM_1: &str = "
ALTER TABLE syn_meta ADD COLUMN format INTEGER NOT NULL DEFAULT 2;
ALTER TABLE syn_meta ADD COLUMN feed_position INTEGER NOT NULL DEFAULT 0;
ALTER TABLE syn_meta ADD COLUMN preferences_version INTEGER;
ALTER TABLE syn_meta ADD COLUMN preferences_digest BLOB;
ALTER TABLE syn_meta ADD COLUMN preferences_body TEXT;
ALTER TABLE syn_records ADD COLUMN digest BLOB;
CREATE TABLE syn_kinds (
    collection      TEXT    NOT NULL PRIMARY KEY,
    generation      INTEGER NOT NULL,
    life            INTEGER NOT NULL,
    first_sync_done INTEGER NOT NULL DEFAULT 0
);
INSERT INTO syn_kinds (collection, generation, life)
    VALUES ('saved_sql_query', 0, random()), ('snippet', 0, random());
CREATE TABLE syn_unread (record_id TEXT NOT NULL PRIMARY KEY);
CREATE TABLE syn_sent (
    place INTEGER NOT NULL PRIMARY KEY, id INTEGER NOT NULL UNIQUE, commit_text TEXT NOT NULL);
CREATE TABLE syn_sent_changes (
    sent_id INTEGER NOT NULL, collection TEXT NOT NULL, record_id TEXT NOT NULL,
    version INTEGER NOT NULL, digest BLOB, change_counter INTEGER NOT NULL,
    life INTEGER NOT NULL, PRIMARY KEY (sent_id, collection, record_id));
";

/// Format 2 kept the shared choice record in columns of `syn_meta`; format 3
/// keeps a row for each choice record.
const UPGRADE_FROM_2: &str = "
CREATE TABLE syn_preferences (
    record_id TEXT    NOT NULL PRIMARY KEY,
    version   INTEGER NOT NULL,
    digest    BLOB    NOT NULL,
    body      TEXT    NOT NULL
);
INSERT INTO syn_preferences (record_id, version, digest, body)
    SELECT 'sync', preferences_version, preferences_digest, preferences_body
    FROM syn_meta WHERE preferences_version IS NOT NULL;
ALTER TABLE syn_meta DROP COLUMN preferences_version;
ALTER TABLE syn_meta DROP COLUMN preferences_digest;
ALTER TABLE syn_meta DROP COLUMN preferences_body;
UPDATE syn_meta SET format = 3;
";

/// A hash of the content of a record, which storage keeps and never reads.
pub type Digest = [u8; 32];

/// A record with local changes that have not been synced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingChange {
    pub collection: SyncCollection,
    pub record_id: String,
    /// The last synced version, 0 if the record was never synced.
    pub synced_version: i64,
    /// Of the content at `synced_version`, `None` at version 0 and if that
    /// version is a deletion.
    pub digest: Option<Digest>,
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

    /// Opens the tracking of an existing database on a connection of its own.
    pub fn open(database: &Path) -> Result<Self, StorageError> {
        Ok(Self::new(crate::sqlite::open_database(database)?))
    }

    /// The database file the connection is on.
    pub(crate) fn database(&self) -> Option<&Path> {
        self.conn
            .path()
            .filter(|path| !path.is_empty())
            .map(Path::new)
    }

    /// The space tracking is for, `None` while it is off.
    pub fn space_id(&self) -> Result<Option<String>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(None);
        }

        Ok(Some(tx.query_row(
            "SELECT space_id FROM syn_meta",
            [],
            |row| row.get(0),
        )?))
    }

    /// The tracked collections with their choice counters.
    pub fn enabled(&self) -> Result<Vec<EnabledCollection>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(Vec::new());
        }

        enabled_collections(&tx)
    }

    /// The items of the tracked collections, their unsynced changes and delete
    /// marks, read in one transaction: the content of a change is the one it
    /// counts, so an edit made meanwhile is not acknowledged with it.
    ///
    /// Each collection of `preview` that is off is given too, as it would be if
    /// it were enabled now, every item at version 0 and without pending changes,
    /// which only tracking records. Nothing is enabled or created, so without
    /// `preview` the snapshot is empty while tracking is off.
    pub fn snapshot(&self, preview: &[SyncCollection]) -> Result<Snapshot, StorageError> {
        let tx = self.conn.unchecked_transaction()?;
        let on = is_on(&tx)?;
        let enabled = if on {
            enabled_collections(&tx)?
        } else {
            Vec::new()
        };
        let mut snapshot = Snapshot::default();

        for collection in SyncCollection::ALL {
            if enabled.iter().any(|kind| kind.collection == collection) {
                snapshot
                    .items
                    .extend(records::read_tracked(&tx, collection)?);
                snapshot
                    .delete_marks
                    .extend(records::read_delete_marks(&tx, collection)?);
            } else if preview.contains(&collection) {
                snapshot
                    .items
                    .extend(records::read_untracked(&tx, collection)?);
            } else {
                continue;
            }

            if collection == SyncCollection::Snippet {
                snapshot.built_ins = records::read_built_ins(&tx)?;
            }
        }
        if on {
            snapshot.pending = pending_changes(&tx)?;
        }

        Ok(snapshot)
    }

    #[cfg(test)]
    fn pending(&self) -> Result<Vec<PendingChange>, StorageError> {
        Ok(self.snapshot(&[])?.pending)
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

    /// How many items [`Self::rows`] would give, without reading what they
    /// hold.
    pub fn count(&self, collection: SyncCollection) -> Result<usize, StorageError> {
        records::count(&self.conn, collection)
    }

    /// Whether a record of `collection` with this id is stored here, tracked
    /// or not. It is the question a reference that may be missing asks: an id
    /// that names nothing here answers `false`, and the same question answers
    /// `true` once the record arrives, without a new edit of the item that
    /// names it.
    pub fn has(&self, collection: SyncCollection, id: &str) -> Result<bool, StorageError> {
        records::has(&self.conn, collection, id)
    }

    /// How far into the feed the applied changes go, 0 while tracking is off.
    /// One position for every kind: forgetting or enabling a kind leaves it
    /// where it is, so the first sync of that kind has to read from 0 itself.
    pub fn feed_position(&self) -> Result<i64, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(0);
        }

        Ok(tx.query_row("SELECT feed_position FROM syn_meta", [], |row| row.get(0))?)
    }

    /// A number that changes when another connection writes to the database, of
    /// this process or not, whatever it writes. It costs no read of a table, so
    /// it tells cheaply when to look for local changes.
    pub fn data_version(&self) -> Result<i64, StorageError> {
        Ok(self
            .conn
            .query_row("PRAGMA data_version", [], |row| row.get(0))?)
    }

    /// Applies what one pull brought, with its versions, delete marks, feed
    /// position, unread records and finished first syncs, all or nothing. None
    /// of it is recorded as a local change. The position never goes back, so a
    /// batch below it, as of a first sync, is applied and leaves it.
    pub fn apply(&self, batch: &RemoteBatch) -> Result<(), StorageError> {
        self.apply_remote(|conn| apply::batch(conn, batch))
    }

    /// Rewrites the database without its free space, where what was deleted or
    /// written over stays readable, and empties the write-ahead log, which
    /// holds pages as they were.
    ///
    /// The writes of the others wait while it rewrites. It waits only briefly
    /// for another connection that writes or reads the log, and fails then: try
    /// it again.
    pub fn erase_free_space(&self) -> Result<(), StorageError> {
        let before: i64 = self
            .conn
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))?;
        self.conn.busy_timeout(ERASE_WAIT)?;
        let erased = self.rewrite_without_free_space();
        self.conn
            .busy_timeout(Duration::from_millis(u64::try_from(before).unwrap_or(0)))?;

        erased
    }

    fn rewrite_without_free_space(&self) -> Result<(), StorageError> {
        let rewritten = self.conn.execute_batch("VACUUM");
        // Also after a failure: with no room left, the log holds what there was
        // and keeps it from everything else on the disk.
        let busy: i64 = self
            .conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
        rewritten?;
        if busy != 0 {
            return Err(StorageError::Data(
                "the log could not be emptied while another connection used it".to_owned(),
            ));
        }

        Ok(())
    }

    /// Holds a read open on the connection until the tracking is dropped, so
    /// that tests can keep the log from being emptied.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_read(&self) -> Result<(), StorageError> {
        self.conn.execute_batch("BEGIN")?;
        let _tables: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM sqlite_master", [], |row| row.get(0))?;
        Ok(())
    }

    /// Stores `version` for a pushed change, with the digest of the content
    /// that was pushed, `None` for a deletion. The record stays pending if it
    /// changed again after `change` was read, and an older version replaces
    /// neither. Fails with [`StorageError::StaleChange`] when `change` matches
    /// no record any more.
    pub fn mark_synced(
        &self,
        change: &PendingChange,
        version: i64,
        digest: Option<Digest>,
    ) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;
        let pushed = Pushed {
            collection: change.collection.name(),
            record_id: &change.record_id,
            change_counter: change.change_counter,
            life: change.life,
        };

        if !is_on(&tx)? || !acknowledge(&tx, &pushed, version, digest)? {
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

    if format >= FORMAT_2 && outdated_triggers(&read)?.is_empty() {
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
        Some(1) => conn.execute_batch(UPGRADE_FROM_1)?,
        Some(FORMAT_2..=FORMAT) => {}
        // A secret that waits keeps its table while nothing is tracked.
        None => return renames::restore_triggers(conn),
        _ => return Ok(()),
    }
    renames::restore_triggers(conn)?;

    for trigger in outdated_triggers(conn)? {
        conn.execute_batch(&format!("DROP TRIGGER IF EXISTS {}", trigger.name))?;
        conn.execute_batch(&trigger.sql)?;
    }

    Ok(())
}

/// Raises the format to `format` at least. From format 3 there is a table for
/// the choice records of later kinds, and the shared one moves to it from
/// `syn_meta`. Must be called inside the transaction that needs it.
fn upgrade_to(conn: &Connection, format: i64) -> Result<(), StorageError> {
    if format > FORMAT_2 && stored_format(conn)? == Some(FORMAT_2) {
        conn.execute_batch(UPGRADE_FROM_2)?;
    }
    conn.execute(
        "UPDATE syn_meta SET format = ?1 WHERE format < ?1",
        [format],
    )?;
    if format == FORMAT {
        renames::create(conn)?;
    }

    Ok(())
}

pub(crate) fn immediate(conn: &Connection) -> Result<Transaction<'_>, StorageError> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate).map_err(|source| {
        StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        }
    })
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

/// Whether writes of `collection` are synced in this database. Tables of
/// another format count as syncing it: they cannot be read here, so a kind
/// cannot be told to be off.
pub(crate) fn tracks(conn: &Connection, collection: SyncCollection) -> Result<bool, StorageError> {
    match stored_format(conn)? {
        None => Ok(false),
        Some(FORMAT_2..=FORMAT) => Ok(enabled_collections(conn)?
            .iter()
            .any(|enabled| enabled.collection == collection)),
        Some(_) => Ok(true),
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
    let mut statement = conn.prepare(
        "SELECT collection, generation, first_sync_done FROM syn_kinds ORDER BY collection",
    )?;

    let enabled = statement
        .query_map([], |row| {
            Ok(EnabledCollection {
                collection: collection_at(row, 0)?,
                generation: row.get(1)?,
                first_sync_done: row.get(2)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(enabled)
}

fn pending_changes(conn: &Connection) -> Result<Vec<PendingChange>, StorageError> {
    let mut statement = conn.prepare(
        "SELECT collection, record_id, synced_version, deleted, change_counter, life, digest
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
                digest: row.get(6)?,
                deleted: row.get(3)?,
                change_counter: row.get(4)?,
                life: row.get(5)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(changes)
}

/// Whether `life` is the current one of `collection`.
fn is_of_this_life(conn: &Connection, collection: &str, life: i64) -> Result<bool, StorageError> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM syn_kinds WHERE collection = ?1 AND life = ?2)",
        rusqlite::params![collection, life],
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
            "SELECT synced_version, dirty, deleted, change_counter, digest
             FROM syn_records JOIN syn_meta USING (space_id)
             WHERE collection = ?1 AND record_id = ?2",
            [collection.name(), record_id],
            |row| {
                Ok(RecordState {
                    synced_version: row.get(0)?,
                    digest: row.get(4)?,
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
fn record_existing_rows(tx: &Connection, collection: SyncCollection) -> Result<(), StorageError> {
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
