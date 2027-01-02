//! SSH tunnels that took another id, for what still names the old one: the
//! secret kept under it in the keyring, and what is saved from a copy read
//! before.

use rusqlite::{Connection, OptionalExtension, params};

use super::{ChangeTracking, immediate, is_on};
use crate::error::StorageError;

/// Without a foreign key to the tracking: a secret that waits has to survive
/// turning every kind off. `now_id` is where a former id leads, and `NULL`
/// once that id is in use again. `replaced` is set when another secret was
/// saved under `to_id` while the one of `from_id` waited.
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS syn_renames (
    place   INTEGER NOT NULL PRIMARY KEY,
    from_id TEXT    NOT NULL,
    to_id   TEXT    NOT NULL,
    now_id  TEXT,
    moved   INTEGER NOT NULL DEFAULT 0,
    replaced INTEGER NOT NULL DEFAULT 0
);
";

/// A connection saved from a copy that is older than a rename names the
/// tunnel by its former id, which would leave it without one.
const TRIGGERS: [(&str, &str); 2] = [
    ("syn_renames_connection_insert", "AFTER INSERT"),
    (
        "syn_renames_connection_update",
        "AFTER UPDATE OF ssh_tunnel_profile_id",
    ),
];

/// A secret that is still kept under the id its tunnel had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretMove {
    place: i64,
    pub from: String,
    pub to: String,
    /// A newer secret is under `to`, so the one under `from` only has to go.
    pub replaced: bool,
}

/// What a secret that is about to be saved changed among the moves that wait.
#[derive(Debug)]
pub struct ReplacedMoves {
    replaced: Vec<i64>,
    dropped: Vec<i64>,
}

impl ChangeTracking {
    /// The secrets that wait to be moved, in the order the renames happened,
    /// whether or not anything is still tracked.
    pub fn secret_moves(&self) -> Result<Vec<SecretMove>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;
        is_on(&tx)?;

        if !exists(&tx)? {
            return Ok(Vec::new());
        }

        let mut statement = tx.prepare(
            "SELECT place, from_id, to_id, replaced FROM syn_renames
             WHERE moved = 0 ORDER BY place",
        )?;
        let moves = statement
            .query_map([], |row| {
                Ok(SecretMove {
                    place: row.get(0)?,
                    from: row.get(1)?,
                    to: row.get(2)?,
                    replaced: row.get(3)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;

        Ok(moves)
    }

    /// Records that a secret is about to be saved under `to`: the ones that
    /// wait to be moved there are older, and must not replace it. When it could
    /// not be saved, [`Self::keep_secret_moves`] undoes this.
    pub fn replace_secret_moves_to(&self, to: &str) -> Result<ReplacedMoves, StorageError> {
        let tx = immediate(&self.conn)?;
        is_on(&tx)?;

        if !exists(&tx)? {
            return Ok(ReplacedMoves {
                replaced: Vec::new(),
                dropped: Vec::new(),
            });
        }

        let changed = |sql: &str| -> Result<Vec<i64>, StorageError> {
            Ok(tx
                .prepare(sql)?
                .query_map([to], |row| row.get(0))?
                .collect::<Result<_, _>>()?)
        };
        let moves = ReplacedMoves {
            replaced: changed(
                "UPDATE syn_renames SET replaced = 1
                 WHERE to_id = ?1 AND moved = 0 AND replaced = 0 RETURNING place",
            )?,
            // A tunnel is under `to` again, the one that left or another, so
            // the new secret is of that one and must not leave. Without a
            // tunnel it is saved from an old copy, and follows the rename.
            dropped: changed(
                "UPDATE syn_renames SET moved = 1
                 WHERE from_id = ?1 AND moved = 0
                     AND (now_id IS NULL
                          OR EXISTS (SELECT 1 FROM cfg_ssh_tunnel_profiles WHERE id = ?1))
                 RETURNING place",
            )?,
        };

        tx.commit()?;
        Ok(moves)
    }

    /// Lets the moves wait as they did before `moves` was recorded.
    pub fn keep_secret_moves(&self, moves: &ReplacedMoves) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        for place in &moves.replaced {
            tx.execute(
                "UPDATE syn_renames SET replaced = 0 WHERE place = ?1",
                [place],
            )?;
        }
        for place in &moves.dropped {
            tx.execute("UPDATE syn_renames SET moved = 0 WHERE place = ?1", [place])?;
        }

        tx.commit()?;
        Ok(())
    }

    /// The id under which the tunnel that had `id` is now. `None` when `id`
    /// is no former id, or a tunnel has it.
    pub fn renamed_tunnel(&self, id: &str) -> Result<Option<String>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;
        if !is_former_tunnel_id(&tx, id)? {
            return Ok(None);
        }

        Ok(tx
            .query_row(
                "SELECT now_id FROM syn_renames WHERE from_id = ?1 AND now_id IS NOT NULL
                 ORDER BY place DESC LIMIT 1",
                [id],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Records that the secret of `done` is under the new id.
    pub fn finish_secret_move(&self, done: &SecretMove) -> Result<(), StorageError> {
        let tx = immediate(&self.conn)?;

        if exists(&tx)? {
            tx.execute(
                "UPDATE syn_renames SET moved = 1
                 WHERE place = ?1 AND from_id = ?2 AND to_id = ?3",
                params![done.place, done.from, done.to],
            )?;
            if !is_on(&tx)? {
                drop_if_done(&tx)?;
            }
        }

        tx.commit()?;
        Ok(())
    }
}

fn exists(conn: &Connection) -> Result<bool, StorageError> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'syn_renames')",
        [],
        |row| row.get(0),
    )?)
}

pub(super) fn create(conn: &Connection) -> Result<(), StorageError> {
    conn.execute_batch(SCHEMA)?;
    restore_triggers(conn)
}

/// Takes the triggers away while a migration runs: they name the table of
/// tunnels from the one of connections, and SQLite refuses to rename a table
/// while a trigger names one that is gone.
pub(crate) fn drop_triggers(conn: &Connection) -> Result<(), StorageError> {
    for (name, _) in TRIGGERS {
        conn.execute_batch(&format!("DROP TRIGGER IF EXISTS {name}"))?;
    }
    Ok(())
}

/// Puts back what a rebuild of the table of connections dropped.
pub(super) fn restore_triggers(conn: &Connection) -> Result<(), StorageError> {
    if !exists(conn)? {
        return Ok(());
    }

    for (name, event) in TRIGGERS {
        conn.execute_batch(&format!(
            "CREATE TRIGGER IF NOT EXISTS {name} {event} ON cfg_connection_profiles
             WHEN EXISTS (SELECT 1 FROM syn_renames
                     WHERE from_id = NEW.ssh_tunnel_profile_id AND now_id IS NOT NULL)
                 AND NOT EXISTS (SELECT 1 FROM cfg_ssh_tunnel_profiles
                     WHERE id = NEW.ssh_tunnel_profile_id)
             BEGIN
                 UPDATE cfg_connection_profiles
                 SET ssh_tunnel_profile_id = (SELECT now_id FROM syn_renames
                     WHERE from_id = NEW.ssh_tunnel_profile_id AND now_id IS NOT NULL
                     ORDER BY place DESC LIMIT 1)
                 WHERE id = NEW.id;
             END"
        ))?;
    }

    Ok(())
}

/// Must be called in the transaction of the rename, before the rows that name
/// the tunnel move to `to`.
pub(super) fn record(conn: &Connection, from: &str, to: &str) -> Result<(), StorageError> {
    conn.execute(
        "UPDATE syn_renames SET now_id = ?2 WHERE now_id = ?1",
        [from, to],
    )?;
    conn.execute(
        "UPDATE syn_renames SET now_id = NULL WHERE from_id = ?1",
        [to],
    )?;
    conn.execute(
        "INSERT INTO syn_renames (from_id, to_id, now_id) VALUES (?1, ?2, ?2)",
        [from, to],
    )?;
    Ok(())
}

/// Whether the tunnel that had `id` is now under another one.
pub(crate) fn is_former_tunnel_id(conn: &Connection, id: &str) -> Result<bool, StorageError> {
    if !exists(conn)? {
        return Ok(false);
    }

    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM syn_renames WHERE from_id = ?1 AND now_id IS NOT NULL)
             AND NOT EXISTS (SELECT 1 FROM cfg_ssh_tunnel_profiles WHERE id = ?1)",
        [id],
        |row| row.get(0),
    )?)
}

/// Drops the table once no secret waits.
pub(super) fn drop_if_done(conn: &Connection) -> Result<(), StorageError> {
    if !exists(conn)? {
        return Ok(());
    }

    let waiting: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM syn_renames WHERE moved = 0)",
        [],
        |row| row.get(0),
    )?;
    if waiting {
        return Ok(());
    }

    drop_triggers(conn)?;
    conn.execute_batch("DROP TABLE syn_renames")?;
    Ok(())
}
