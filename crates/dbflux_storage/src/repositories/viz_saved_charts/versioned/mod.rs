//! Writes that apply only to the version of a chart the caller read, for
//! writers that must not overwrite an edit made somewhere else.
//!
//! The version of a chart is its `updated_at`. The check and the write share one
//! immediate transaction, so no other writer can change the chart in between.

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::{SavedChartDto, SavedChartsRepository, lock_err, now_millis, rows, sqlite_err};
use crate::error::StorageError;

/// What a versioned write did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersionedWrite {
    /// The write was applied. `updated_at` is the version now stored, or the
    /// one that was deleted.
    Written { updated_at: i64 },
    /// The chart changed since the caller read it; nothing was written.
    Stale { current: i64 },
    /// The profile has no chart with that id; nothing was written.
    Missing,
}

pub(super) struct StoredVersion {
    created_at: i64,
    updated_at: i64,
}

impl StoredVersion {
    /// The version of a write over this one: the current time, or one more
    /// when the clock has not moved past it.
    pub(super) fn next(&self) -> i64 {
        now_millis().max(self.updated_at.saturating_add(1))
    }
}

impl SavedChartsRepository {
    /// Stores a chart that must not exist yet and returns its version, which is
    /// also its creation time.
    pub fn insert_new(&self, chart: &SavedChartDto) -> Result<i64, StorageError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let tx = immediate(&conn)?;
        let version = now_millis();

        rows::write_parent(&tx, rows::INSERT, chart, version, version)?;
        rows::replace_children(&tx, chart)?;
        tx.commit().map_err(sqlite_err)?;

        Ok(version)
    }

    /// Replaces the definition of `chart` if its profile still stores it at
    /// `base_version`. The creation time is kept, and the new version is
    /// greater than the previous one even within the same millisecond.
    pub fn update_if_version(
        &self,
        chart: &SavedChartDto,
        base_version: i64,
    ) -> Result<VersionedWrite, StorageError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let tx = immediate(&conn)?;

        let Some(stored) = stored_version(&tx, &chart.id, &chart.profile_id)? else {
            return Ok(VersionedWrite::Missing);
        };
        if stored.updated_at != base_version {
            return Ok(VersionedWrite::Stale {
                current: stored.updated_at,
            });
        }

        let updated_at = stored.next();
        rows::write_parent(&tx, rows::UPDATE, chart, stored.created_at, updated_at)?;
        rows::replace_children(&tx, chart)?;
        tx.commit().map_err(sqlite_err)?;

        Ok(VersionedWrite::Written { updated_at })
    }

    /// Deletes a chart if `profile_id` still stores it at `base_version`.
    pub fn delete_if_version(
        &self,
        id: &str,
        profile_id: &str,
        base_version: i64,
    ) -> Result<VersionedWrite, StorageError> {
        let conn = self.conn.lock().map_err(lock_err)?;
        let tx = immediate(&conn)?;

        let Some(stored) = stored_version(&tx, id, profile_id)? else {
            return Ok(VersionedWrite::Missing);
        };
        if stored.updated_at != base_version {
            return Ok(VersionedWrite::Stale {
                current: stored.updated_at,
            });
        }

        tx.execute("DELETE FROM viz_saved_charts WHERE id = ?1", [id])
            .map_err(sqlite_err)?;
        tx.commit().map_err(sqlite_err)?;

        Ok(VersionedWrite::Written {
            updated_at: stored.updated_at,
        })
    }
}

pub(super) fn immediate(conn: &Connection) -> Result<Transaction<'_>, StorageError> {
    Transaction::new_unchecked(conn, TransactionBehavior::Immediate).map_err(sqlite_err)
}

pub(super) fn stored_version(
    conn: &Connection,
    id: &str,
    profile_id: &str,
) -> Result<Option<StoredVersion>, StorageError> {
    conn.query_row(
        "SELECT created_at, updated_at FROM viz_saved_charts
         WHERE id = ?1 AND profile_id = ?2",
        [id, profile_id],
        |row| {
            Ok(StoredVersion {
                created_at: row.get(0)?,
                updated_at: row.get(1)?,
            })
        },
    )
    .optional()
    .map_err(sqlite_err)
}

#[cfg(test)]
mod tests;
