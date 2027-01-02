//! The choice of which kinds are synced, and the record that holds it for the
//! account.

use std::fmt;

use rusqlite::{Connection, OptionalExtension, params};

use super::{
    ChangeTracking, Digest, FORMAT_2, FORMAT_3, SCHEMA, SyncCollection, immediate, is_on,
    record_existing_rows, renames, restore_triggers_in, stored_format, upgrade_to,
};
use crate::error::StorageError;

/// One change to the choice of kinds, as [`ChangeTracking::enable`],
/// [`ChangeTracking::forget`] and [`ChangeTracking::disable`] make it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KindChoice {
    Enable {
        collection: SyncCollection,
        generation: i64,
    },
    Forget {
        collection: SyncCollection,
        generation: i64,
    },
    Disable {
        collection: SyncCollection,
    },
}

/// A saved query that is to take another name, if it still has `from`.
#[derive(Clone, PartialEq, Eq)]
pub struct QueryRename {
    pub id: String,
    pub from: String,
    pub to: String,
}

/// The names are text of the person, so they are not printed.
impl fmt::Debug for QueryRename {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueryRename")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// The record that holds the choice of kinds, as last synced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreferencesState {
    pub version: i64,
    pub digest: Digest,
    /// The body of the record, which storage keeps and never reads.
    pub body: String,
}

/// A choice record and its state, under its local id in the collection
/// `preferences`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreferenceRecord {
    pub record_id: String,
    pub state: PreferencesState,
}

/// The local id of the record that holds the choice of the first kinds.
const SHARED_RECORD_ID: &str = "sync";

impl ChangeTracking {
    /// Starts tracking `collection` for `space_id` and records its rows as
    /// changed. Enabling it again with the same generation changes nothing.
    pub fn enable(
        &self,
        space_id: &str,
        collection: SyncCollection,
        generation: i64,
    ) -> Result<(), StorageError> {
        self.change_kinds(|conn| enable(conn, space_id, collection, generation))
    }

    /// Stops tracking `collection` and drops its state. The last one takes the
    /// tracking tables with it, and all they keep.
    pub fn disable(&self, collection: SyncCollection) -> Result<(), StorageError> {
        self.change_kinds(|conn| disable(conn, collection))
    }

    /// Drops what is known about the feed for a tracked collection, keeping
    /// the items: versions, digests, delete marks and the end of its first sync
    /// go, and every item is pending as never synced, also one that had no
    /// state. Does nothing when the collection is off.
    pub fn forget(&self, collection: SyncCollection, generation: i64) -> Result<(), StorageError> {
        self.change_kinds(|conn| forget(conn, collection, generation).map(drop))
    }

    /// Makes `choices` in order and saves the record they come from, all or
    /// nothing. The tracking tables go only if no kind is on after the last
    /// choice, and `preferences` is kept only while they exist.
    ///
    /// Choices of an older version of the record than the saved one are
    /// refused; without choices an older version changes nothing. Forgetting
    /// a kind that is off is [`StorageError::TrackingOff`] here.
    pub fn choose(
        &self,
        space_id: &str,
        choices: &[KindChoice],
        preferences: Option<PreferencesState>,
    ) -> Result<(), StorageError> {
        let record = preferences.map(|state| PreferenceRecord {
            record_id: SHARED_RECORD_ID.to_string(),
            state,
        });
        let records = record.as_slice();
        self.choose_records(space_id, choices, records, &[])
    }

    /// Saves the given choice records with its choices in one transaction,
    /// and optionally renames saved queries.
    pub fn choose_records(
        &self,
        space_id: &str,
        choices: &[KindChoice],
        preferences: &[PreferenceRecord],
        renames: &[QueryRename],
    ) -> Result<(), StorageError> {
        self.change_kinds(|conn| {
            if is_on(conn)? {
                require_space(conn, space_id)?;
                if !choices.is_empty() {
                    for preferences in preferences {
                        require_current(conn, preferences)?;
                    }
                }
            }

            for choice in choices {
                match *choice {
                    KindChoice::Enable {
                        collection,
                        generation,
                    } => enable(conn, space_id, collection, generation)?,
                    KindChoice::Forget {
                        collection,
                        generation,
                    } => {
                        if !forget(conn, collection, generation)? {
                            return Err(StorageError::TrackingOff {
                                collection: collection.name(),
                            });
                        }
                    }
                    KindChoice::Disable { collection } => disable(conn, collection)?,
                }
            }

            for rename in renames {
                conn.execute(
                    "UPDATE st_saved_queries SET name = ?3 WHERE id = ?1 AND name = ?2",
                    params![rename.id, rename.from, rename.to],
                )?;
            }

            if is_on(conn)? {
                for preferences in preferences {
                    save_preference(conn, preferences)?;
                }
            }

            Ok(())
        })
    }

    /// `None` until one is saved, and while tracking is off.
    pub fn preferences(&self) -> Result<Option<PreferencesState>, StorageError> {
        self.preference(SHARED_RECORD_ID)
    }

    /// The state of the choice record `record_id`, `None` until one is saved
    /// and while tracking is off.
    pub fn preference(&self, record_id: &str) -> Result<Option<PreferencesState>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(None);
        }

        match stored_format(&tx)? {
            Some(FORMAT_2) if record_id == SHARED_RECORD_ID => {
                let stored: (Option<i64>, Option<Digest>, Option<String>) = tx.query_row(
                    "SELECT preferences_version, preferences_digest, preferences_body FROM syn_meta",
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;
                Ok(match stored {
                    (Some(version), Some(digest), Some(body)) => Some(PreferencesState {
                        version,
                        digest,
                        body,
                    }),
                    _ => None,
                })
            }
            Some(FORMAT_2) => Ok(None),
            _ => Ok(tx
                .query_row(
                    "SELECT version, digest, body FROM syn_preferences WHERE record_id = ?1",
                    [record_id],
                    |row| {
                        Ok(PreferencesState {
                            version: row.get(0)?,
                            digest: row.get(1)?,
                            body: row.get(2)?,
                        })
                    },
                )
                .optional()?),
        }
    }

    /// Runs `write` in one transaction and drops the tracking tables if it
    /// left no kind on.
    pub(super) fn change_kinds(
        &self,
        write: impl FnOnce(&Connection) -> Result<(), StorageError>,
    ) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        write(&tx)?;
        drop_if_unused(&tx)?;

        tx.commit()?;
        Ok(())
    }
}

fn require_space(conn: &Connection, space_id: &str) -> Result<(), StorageError> {
    let enabled: String = conn.query_row("SELECT space_id FROM syn_meta", [], |row| row.get(0))?;

    if enabled != space_id {
        return Err(StorageError::TrackingSpaceMismatch {
            enabled,
            requested: space_id.to_string(),
        });
    }

    Ok(())
}

fn enable(
    conn: &Connection,
    space_id: &str,
    collection: SyncCollection,
    generation: i64,
) -> Result<(), StorageError> {
    if is_on(conn)? {
        require_space(conn, space_id)?;
    } else {
        conn.execute_batch(SCHEMA)?;
        conn.execute(
            "INSERT INTO syn_meta (id, space_id, format) VALUES (1, ?1, ?2)",
            params![space_id, FORMAT_2],
        )?;
    }
    upgrade_to(conn, collection.definition().format)?;

    let enabled: Option<i64> = conn
        .query_row(
            "SELECT generation FROM syn_kinds WHERE collection = ?1",
            [collection.name()],
            |row| row.get(0),
        )
        .optional()?;

    match enabled {
        Some(enabled) if enabled == generation => return Ok(()),
        Some(enabled) => {
            return Err(StorageError::TrackingGenerationMismatch {
                collection: collection.name(),
                enabled,
                requested: generation,
            });
        }
        None => {}
    }

    conn.execute(
        "INSERT INTO syn_kinds (collection, generation, life) VALUES (?1, ?2, random())",
        params![collection.name(), generation],
    )?;
    restore_triggers_in(conn)?;
    record_existing_rows(conn, collection)
}

pub(super) fn disable(conn: &Connection, collection: SyncCollection) -> Result<(), StorageError> {
    if !is_on(conn)? {
        return Ok(());
    }

    for name in collection.definition().trigger_names() {
        conn.execute_batch(&format!("DROP TRIGGER IF EXISTS {name}"))?;
    }

    conn.execute(
        "DELETE FROM syn_kinds WHERE collection = ?1",
        [collection.name()],
    )?;
    conn.execute(
        "DELETE FROM syn_records WHERE collection = ?1",
        [collection.name()],
    )?;
    Ok(())
}

fn forget(
    conn: &Connection,
    collection: SyncCollection,
    generation: i64,
) -> Result<bool, StorageError> {
    if !is_on(conn)? {
        return Ok(false);
    }

    let tracked = conn.execute(
        "UPDATE syn_kinds SET generation = ?2, life = random(), first_sync_done = 0
         WHERE collection = ?1",
        params![collection.name(), generation],
    )?;
    if tracked == 0 {
        return Ok(false);
    }

    conn.execute(
        "DELETE FROM syn_records WHERE collection = ?1 AND deleted = 1",
        [collection.name()],
    )?;
    conn.execute(
        "UPDATE syn_records
         SET synced_version = 0, digest = NULL, dirty = 1, change_counter = change_counter + 1
         WHERE collection = ?1",
        [collection.name()],
    )?;
    record_existing_rows(conn, collection)?;
    Ok(true)
}

fn drop_if_unused(conn: &Connection) -> Result<(), StorageError> {
    if !is_on(conn)? {
        return Ok(());
    }

    let kinds: i64 = conn.query_row("SELECT COUNT(*) FROM syn_kinds", [], |row| row.get(0))?;
    if kinds == 0 {
        conn.execute_batch(
            "DROP TABLE syn_sent_changes; DROP TABLE syn_sent; DROP TABLE syn_unread;
             DROP TABLE syn_records; DROP TABLE syn_kinds; DROP TABLE IF EXISTS syn_preferences;
             DROP TABLE syn_meta",
        )?;
        renames::drop_if_done(conn)?;
    }

    Ok(())
}

fn require_current(conn: &Connection, preferences: &PreferenceRecord) -> Result<(), StorageError> {
    let saved: Option<i64> = match stored_format(conn)? {
        Some(FORMAT_2) if preferences.record_id == SHARED_RECORD_ID => conn
            .query_row("SELECT preferences_version FROM syn_meta", [], |row| {
                row.get::<_, Option<i64>>(0)
            })
            .optional()?
            .flatten(),
        Some(FORMAT_2) => None,
        _ => conn
            .query_row(
                "SELECT version FROM syn_preferences WHERE record_id = ?1",
                [&preferences.record_id],
                |row| row.get(0),
            )
            .optional()?,
    };

    match saved {
        Some(applied) if preferences.state.version < applied => {
            Err(StorageError::StaleRemoteVersion {
                collection: "preferences",
                id: preferences.record_id.clone(),
                version: preferences.state.version,
                applied,
            })
        }
        _ => Ok(()),
    }
}

fn save_preference(conn: &Connection, preferences: &PreferenceRecord) -> Result<(), StorageError> {
    if preferences.record_id != SHARED_RECORD_ID {
        upgrade_to(conn, FORMAT_3)?;
    }

    if stored_format(conn)? == Some(FORMAT_2) {
        conn.execute(
            "UPDATE syn_meta
             SET preferences_version = ?1, preferences_digest = ?2, preferences_body = ?3
             WHERE preferences_version IS NULL OR preferences_version <= ?1",
            params![
                preferences.state.version,
                preferences.state.digest,
                preferences.state.body
            ],
        )?;
    } else {
        conn.execute(
            "INSERT INTO syn_preferences (record_id, version, digest, body)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (record_id) DO UPDATE
             SET version = excluded.version, digest = excluded.digest, body = excluded.body
             WHERE syn_preferences.version <= excluded.version",
            params![
                preferences.record_id,
                preferences.state.version,
                preferences.state.digest,
                preferences.state.body
            ],
        )?;
    }

    Ok(())
}
