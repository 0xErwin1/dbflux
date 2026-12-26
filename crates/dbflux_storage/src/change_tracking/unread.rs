//! Records of the feed that could not be used and are to be asked for again.

use rusqlite::Connection;

use super::{ChangeTracking, is_on};
use crate::error::StorageError;

impl ChangeTracking {
    /// The unread records in the order of their ids: up to `limit` of those
    /// after `after`, which is the last id of the piece before. Empty while
    /// tracking is off.
    pub fn unread(&self, after: Option<&str>, limit: usize) -> Result<Vec<String>, StorageError> {
        let tx = self.conn.unchecked_transaction()?;

        if !is_on(&tx)? {
            return Ok(Vec::new());
        }

        let mut statement = tx.prepare(
            "SELECT record_id FROM syn_unread WHERE record_id > ?1 ORDER BY record_id LIMIT ?2",
        )?;
        let unread = statement
            .query_map(
                (
                    after.unwrap_or_default(),
                    i64::try_from(limit).unwrap_or(i64::MAX),
                ),
                |row| row.get(0),
            )?
            .collect::<Result<Vec<_>, _>>()?;

        Ok(unread)
    }
}

/// A record in both lists stays unread: asking once more loses nothing.
pub(super) fn write(
    conn: &Connection,
    unread: &[String],
    settled: &[String],
) -> Result<(), StorageError> {
    for record_id in settled {
        conn.execute("DELETE FROM syn_unread WHERE record_id = ?1", [record_id])?;
    }

    for record_id in unread {
        conn.execute(
            "INSERT OR IGNORE INTO syn_unread (record_id) VALUES (?1)",
            [record_id],
        )?;
    }

    Ok(())
}
