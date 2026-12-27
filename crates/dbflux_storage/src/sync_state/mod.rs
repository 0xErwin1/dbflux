//! What the sync client keeps between two runs, as opaque text: the messages
//! of its copy, in named lists, and the saved state of its flows.
//!
//! The tables exist only while something is saved in them, and are not a
//! numbered migration: a build without sync leaves them alone. `syn_store.format`
//! is kept by every build, so that an older one refuses what is not its own.

mod lock;

use std::{collections::BTreeMap, sync::Arc};

use rusqlite::{Connection, OptionalExtension, Transaction, params, types::ValueRef};

use self::lock::HeldLock;

pub use self::lock::SyncLock;
use crate::{change_tracking::immediate, error::StorageError};

const FORMAT: i64 = 1;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS syn_store (
    id         INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
    format     INTEGER NOT NULL,
    flow_state TEXT
);

CREATE TABLE IF NOT EXISTS syn_store_messages (
    list  TEXT    NOT NULL,
    place INTEGER NOT NULL,
    body  TEXT    NOT NULL,
    PRIMARY KEY (list, place)
);
";

/// Access to the saved state of sync over its own connection, whose commits
/// are on disk when they return. It keeps the lock it came from held.
pub struct SyncState {
    conn: Connection,
    _lock: Arc<HeldLock>,
}

impl SyncState {
    fn new(conn: Connection, lock: Arc<HeldLock>) -> Result<Self, StorageError> {
        // The other connections may lose their last commits in a power cut.
        // What sync saves names what the server already stored.
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "fullfsync", "ON")?;

        Ok(Self { conn, _lock: lock })
    }

    /// Gives every message to `take` as `(list, place, body)`, each list in
    /// the order of its places, which start at 1, all read at one moment. An
    /// error of `take` ends the reading and is given back.
    pub fn read_messages<E>(
        &self,
        mut take: impl FnMut(&str, u64, &str) -> Result<(), E>,
    ) -> Result<Result<(), E>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_saved(&tx)? {
            return Ok(Ok(()));
        }

        let mut statement =
            tx.prepare("SELECT list, place, body FROM syn_store_messages ORDER BY list, place")?;
        let mut rows = statement.query([])?;

        while let Some(row) = rows.next()? {
            let list: String = row.get(0).map_err(damaged)?;
            let place = row
                .get::<_, i64>(1)
                .map_err(damaged)?
                .try_into()
                .ok()
                .filter(|place: &u64| *place > 0)
                .ok_or_else(|| {
                    StorageError::Data(format!("a message of {list} has an impossible place"))
                })?;
            let body = row.get_ref(2)?.as_str().map_err(|_| {
                StorageError::Data(format!("message {place} of {list} is not text"))
            })?;

            if let Err(error) = take(&list, place, body) {
                return Ok(Err(error));
            }
        }

        Ok(Ok(()))
    }

    /// Appends each list of `added`, all of it or nothing, if the stored lists
    /// are as long as `base` says: a list it does not name is empty. `false`,
    /// with nothing written, if they are not.
    pub fn append_messages(
        &self,
        base: &BTreeMap<String, u64>,
        added: &BTreeMap<String, Vec<String>>,
    ) -> Result<bool, StorageError> {
        let tx = immediate(&self.conn)?;
        let held = if is_saved(&tx)? {
            lengths(&tx)?
        } else {
            BTreeMap::new()
        };
        let named = base.iter().filter(|(_, length)| **length > 0);

        if !named.eq(held.iter()) {
            return Ok(false);
        }
        if added.values().all(Vec::is_empty) {
            return Ok(true);
        }

        create(&tx)?;
        {
            let mut insert = tx.prepare(
                "INSERT INTO syn_store_messages (list, place, body) VALUES (?1, ?2, ?3)",
            )?;

            for (list, bodies) in added {
                let length = held.get(list).copied().unwrap_or_default();

                for (place, body) in (length + 1..).zip(bodies) {
                    insert.execute(params![list, place.cast_signed(), body])?;
                }
            }
        }
        tx.commit()?;
        Ok(true)
    }

    /// Removes every message.
    pub fn clear_messages(&self) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        if is_saved(&tx)? {
            tx.execute("DELETE FROM syn_store_messages", [])?;
            drop_if_empty(&tx)?;
        }

        tx.commit()?;
        Ok(())
    }

    /// The saved state of the flows, `None` before the first.
    pub fn flow_state(&self) -> Result<Option<String>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_saved(&tx)? {
            return Ok(None);
        }

        stored_flow_state(&tx)
    }

    /// Stores what `replace` makes of the saved state, `None` to keep none.
    /// `replace` runs inside the transaction of the write, so nothing changes
    /// between its comparison and the write. Its error writes nothing.
    pub fn replace_flow_state<E>(
        &self,
        replace: impl FnOnce(Option<&str>) -> Result<Option<String>, E>,
    ) -> Result<Result<(), E>, StorageError> {
        let tx = immediate(&self.conn)?;
        let saved = is_saved(&tx)?;
        let stored = if saved { stored_flow_state(&tx)? } else { None };

        let next = match replace(stored.as_deref()) {
            Ok(next) => next,
            Err(error) => return Ok(Err(error)),
        };

        if next.is_some() {
            create(&tx)?;
        }
        if saved || next.is_some() {
            tx.execute("UPDATE syn_store SET flow_state = ?1", [next])?;
            drop_if_empty(&tx)?;
        }

        tx.commit()?;
        Ok(Ok(()))
    }
}

/// Whether the tables of the state of sync are there.
pub(crate) fn has_tables(conn: &Connection) -> Result<bool, StorageError> {
    let tables: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'syn_store'",
        [],
        |row| row.get(0),
    )?;

    Ok(tables > 0)
}

/// Whether the tables are there, and an error when a newer build made them.
fn is_saved(tx: &Transaction<'_>) -> Result<bool, StorageError> {
    if !has_tables(tx)? {
        return Ok(false);
    }

    let format: Option<i64> = tx
        .query_row("SELECT format FROM syn_store", [], |row| row.get(0))
        .optional()
        .map_err(damaged)?;

    match format {
        Some(found) if found > FORMAT => Err(StorageError::SyncStateNewerFormat { found }),
        _ => Ok(true),
    }
}

/// Tells a value of another type than its column holds, which trying again does
/// not change, from an error of the database.
fn damaged(error: rusqlite::Error) -> StorageError {
    match error {
        rusqlite::Error::InvalidColumnType(..)
        | rusqlite::Error::FromSqlConversionFailure(..)
        | rusqlite::Error::IntegralValueOutOfRange(..) => {
            StorageError::Data("a value of the saved state of sync has another type".to_owned())
        }
        error => error.into(),
    }
}

fn create(tx: &Transaction<'_>) -> Result<(), StorageError> {
    tx.execute_batch(SCHEMA)?;
    tx.execute(
        "INSERT OR IGNORE INTO syn_store (id, format) VALUES (1, ?1)",
        [FORMAT],
    )?;
    Ok(())
}

fn drop_if_empty(tx: &Transaction<'_>) -> Result<(), StorageError> {
    let empty: bool = tx.query_row(
        "SELECT NOT EXISTS (SELECT 1 FROM syn_store WHERE flow_state IS NOT NULL)
            AND NOT EXISTS (SELECT 1 FROM syn_store_messages)",
        [],
        |row| row.get(0),
    )?;

    if empty {
        tx.execute_batch("DROP TABLE syn_store_messages; DROP TABLE syn_store")?;
    }

    Ok(())
}

/// How many messages each list holds. A list without one is not named.
fn lengths(tx: &Transaction<'_>) -> Result<BTreeMap<String, u64>, StorageError> {
    let mut statement =
        tx.prepare("SELECT list, COUNT(*) FROM syn_store_messages GROUP BY list")?;

    let lengths = statement
        .query_map([], |row| {
            Ok((row.get(0)?, row.get::<_, i64>(1)?.unsigned_abs()))
        })?
        .collect::<Result<_, _>>()
        .map_err(damaged)?;

    Ok(lengths)
}

fn stored_flow_state(tx: &Transaction<'_>) -> Result<Option<String>, StorageError> {
    tx.query_row("SELECT flow_state FROM syn_store", [], |row| {
        Ok(match row.get_ref(0)? {
            ValueRef::Null => Ok(None),
            value => value
                .as_str()
                .map(|text| Some(text.to_owned()))
                .map_err(|_| StorageError::Data("the saved state of sync is not text".to_owned())),
        })
    })?
}

#[cfg(test)]
mod tests;
