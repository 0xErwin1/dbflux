//! Changes pushed to the server: the commits that are not yet known to be
//! stored, and what a stored one settles.

use rusqlite::{Connection, params};

use super::{ChangeTracking, Digest, PendingChange, immediate, is_of_this_life, is_on};
use crate::error::StorageError;

/// A change that a commit carries, and what it gets if the commit is stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentChange {
    pub change: PendingChange,
    pub version: i64,
    /// Of the content that was pushed, `None` for a deletion.
    pub digest: Option<Digest>,
}

/// A saved commit, as the caller gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SentCommit {
    pub id: i64,
    pub commit: String,
}

impl ChangeTracking {
    /// Keeps `commit`, to be saved before it is sent, with the changes it
    /// carries. Gives the id to settle or drop it by, which no other commit
    /// gets. Fails with [`StorageError::StaleChange`], saving nothing, when
    /// the life of one of the changes has ended.
    pub fn save_sent(&self, commit: &str, changes: &[SentChange]) -> Result<i64, StorageError> {
        let tx = immediate(&self.conn)?;

        if !is_on(&tx)? {
            return Err(StorageError::TrackingOff {
                collection: "every collection",
            });
        }

        let id: i64 = tx.query_row(
            "INSERT INTO syn_sent (id, commit_text) VALUES (random(), ?1) RETURNING id",
            [commit],
            |row| row.get(0),
        )?;

        for SentChange {
            change,
            version,
            digest,
        } in changes
        {
            if !is_of_this_life(&tx, change.collection.name(), change.life)? {
                return Err(StorageError::StaleChange {
                    collection: change.collection.name(),
                    id: change.record_id.clone(),
                });
            }

            tx.execute(
                "INSERT INTO syn_sent_changes
                     (sent_id, collection, record_id, version, digest, change_counter, life)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    id,
                    change.collection.name(),
                    change.record_id,
                    version,
                    digest,
                    change.change_counter,
                    change.life
                ],
            )?;
        }

        tx.commit()?;
        Ok(id)
    }

    /// The saved commits, oldest first.
    pub fn sent(&self) -> Result<Vec<SentCommit>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(Vec::new());
        }

        let mut statement = tx.prepare("SELECT id, commit_text FROM syn_sent ORDER BY place")?;
        let sent = statement
            .query_map([], |row| {
                Ok(SentCommit {
                    id: row.get(0)?,
                    commit: row.get(1)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        Ok(sent)
    }

    /// For a commit that is stored: each of its changes gets what
    /// [`Self::mark_synced`] would give it, one that matches no record any more
    /// is skipped, and the commit is dropped. Does nothing for an unknown id.
    pub fn settle_sent(&self, id: i64) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        if !is_on(&tx)? {
            return Ok(());
        }

        acknowledge_all(&tx, id)?;
        delete(&tx, id)?;
        tx.commit()?;
        Ok(())
    }

    /// For a commit that will never be stored.
    pub fn drop_sent(&self, id: i64) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        if !is_on(&tx)? {
            return Ok(());
        }

        delete(&tx, id)?;
        tx.commit()?;
        Ok(())
    }
}

fn acknowledge_all(conn: &Connection, sent_id: i64) -> Result<(), StorageError> {
    let mut statement = conn.prepare(
        "SELECT collection, record_id, change_counter, life, version, digest
         FROM syn_sent_changes WHERE sent_id = ?1",
    )?;
    let mut rows = statement.query([sent_id])?;

    while let Some(row) = rows.next()? {
        let collection: String = row.get(0)?;
        let record_id: String = row.get(1)?;
        let pushed = Pushed {
            collection: &collection,
            record_id: &record_id,
            change_counter: row.get(2)?,
            life: row.get(3)?,
        };

        acknowledge(conn, &pushed, row.get(4)?, row.get(5)?)?;
    }

    Ok(())
}

/// What tells whether a record is still the one a pushed change was read from.
pub(super) struct Pushed<'a> {
    pub(super) collection: &'a str,
    pub(super) record_id: &'a str,
    pub(super) change_counter: i64,
    pub(super) life: i64,
}

/// Records the version and digest of a pushed change, unless the record already
/// has a newer version. The record stays as it was if it has one, as the feed
/// no longer holds what was pushed. Otherwise it is pending if it changed again
/// after the change was read, also if it was marked clean meanwhile: what the
/// feed holds now is not what is here. `false` if the change matches no record
/// any more.
pub(super) fn acknowledge(
    conn: &Connection,
    pushed: &Pushed<'_>,
    version: i64,
    digest: Option<Digest>,
) -> Result<bool, StorageError> {
    if !is_of_this_life(conn, pushed.collection, pushed.life)? {
        return Ok(false);
    }

    let updated = conn.execute(
        "UPDATE syn_records
         SET synced_version = MAX(synced_version, ?1),
             digest = CASE WHEN ?1 >= synced_version THEN ?2 ELSE digest END,
             dirty = CASE WHEN ?1 >= synced_version
                          THEN change_counter <> ?3 ELSE dirty END
         WHERE space_id = (SELECT space_id FROM syn_meta)
           AND collection = ?4 AND record_id = ?5",
        params![
            version,
            digest,
            pushed.change_counter,
            pushed.collection,
            pushed.record_id
        ],
    )?;

    Ok(updated > 0)
}

fn delete(conn: &Connection, id: i64) -> Result<(), StorageError> {
    conn.execute("DELETE FROM syn_sent_changes WHERE sent_id = ?1", [id])?;
    conn.execute("DELETE FROM syn_sent WHERE id = ?1", [id])?;
    Ok(())
}
