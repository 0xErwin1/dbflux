//! Repository for the `cfg_linked_machines` table in dbflux.db.
//!
//! Stores the headless servers the desktop links to. Values are stored as the
//! machine-link core writes them; this repository does not interpret them and
//! never sees a key or a secret: the pinned host key lives in a pin file with
//! an integrity copy in the OS keyring, not here.

use rusqlite::{Connection, OptionalExtension, params};

use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

pub struct LinkedMachinesRepository {
    conn: OwnedConnection,
}

impl LinkedMachinesRepository {
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    /// Opens a repository over its own connection to the database at `path`,
    /// for a caller that has no [`crate::StorageRuntime`] on its thread.
    pub fn open_at(path: &std::path::Path) -> Result<Self, StorageError> {
        let connection = crate::sqlite::open_database(path)?;

        // The connection never leaves the thread that opened it.
        #[allow(clippy::arc_with_non_send_sync)]
        let connection = std::sync::Arc::new(connection);

        Ok(Self::new(connection))
    }

    fn conn(&self) -> &Connection {
        &self.conn
    }

    fn sqlite_error(&self, source: rusqlite::Error) -> StorageError {
        StorageError::Sqlite {
            path: self.conn().path().unwrap_or_default().into(),
            source,
        }
    }

    /// Every linked machine, in the order they were linked.
    pub fn list(&self) -> Result<Vec<LinkedMachineDto>, StorageError> {
        let mut statement = self
            .conn()
            .prepare(
                r#"
                SELECT id, display_name, host, port, user, identity_file,
                       remote_socket_path, pinned_fingerprint, enrollment
                FROM cfg_linked_machines
                ORDER BY position, created_at
                "#,
            )
            .map_err(|source| self.sqlite_error(source))?;

        let rows = statement
            .query_map([], Self::read_row)
            .map_err(|source| self.sqlite_error(source))?;

        rows.collect::<Result<Vec<_>, _>>()
            .map_err(|source| self.sqlite_error(source))
    }

    /// One linked machine by id.
    pub fn get(&self, id: &str) -> Result<Option<LinkedMachineDto>, StorageError> {
        self.conn()
            .query_row(
                r#"
                SELECT id, display_name, host, port, user, identity_file,
                       remote_socket_path, pinned_fingerprint, enrollment
                FROM cfg_linked_machines
                WHERE id = ?1
                "#,
                params![id],
                Self::read_row,
            )
            .optional()
            .map_err(|source| self.sqlite_error(source))
    }

    /// Inserts a machine after the existing ones, or updates the display name,
    /// destination and socket path of an existing row. The pinned fingerprint
    /// and the enrollment state of an existing row never change here: only
    /// [`Self::record_pin`] writes them, so editing a machine cannot swap the
    /// fingerprint the user confirmed.
    pub fn upsert(&self, machine: &LinkedMachineDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_linked_machines (
                    id, display_name, host, port, user, identity_file,
                    remote_socket_path, pinned_fingerprint, enrollment, position
                )
                VALUES (
                    ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9,
                    (SELECT COALESCE(MAX(position), -1) + 1 FROM cfg_linked_machines)
                )
                ON CONFLICT(id) DO UPDATE SET
                    display_name = excluded.display_name,
                    host = excluded.host,
                    port = excluded.port,
                    user = excluded.user,
                    identity_file = excluded.identity_file,
                    remote_socket_path = excluded.remote_socket_path,
                    updated_at = datetime('now')
                "#,
                params![
                    machine.id,
                    machine.display_name,
                    machine.host,
                    machine.port,
                    machine.user,
                    machine.identity_file,
                    machine.remote_socket_path,
                    machine.pinned_fingerprint,
                    machine.enrollment,
                ],
            )
            .map_err(|source| self.sqlite_error(source))?;

        Ok(())
    }

    /// Records the fingerprint the user confirmed and marks the machine
    /// enrolled. Returns whether a row was updated.
    pub fn record_pin(&self, id: &str, fingerprint: &str) -> Result<bool, StorageError> {
        let updated = self
            .conn()
            .execute(
                r#"
                UPDATE cfg_linked_machines
                SET pinned_fingerprint = ?2, enrollment = 'pinned', updated_at = datetime('now')
                WHERE id = ?1
                "#,
                params![id, fingerprint],
            )
            .map_err(|source| self.sqlite_error(source))?;

        Ok(updated > 0)
    }

    /// Deletes a machine. Returns whether a row was removed.
    pub fn delete(&self, id: &str) -> Result<bool, StorageError> {
        let removed = self
            .conn()
            .execute("DELETE FROM cfg_linked_machines WHERE id = ?1", params![id])
            .map_err(|source| self.sqlite_error(source))?;

        Ok(removed > 0)
    }

    fn read_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<LinkedMachineDto> {
        Ok(LinkedMachineDto {
            id: row.get(0)?,
            display_name: row.get(1)?,
            host: row.get(2)?,
            port: row.get(3)?,
            user: row.get(4)?,
            identity_file: row.get(5)?,
            remote_socket_path: row.get(6)?,
            pinned_fingerprint: row.get(7)?,
            enrollment: row.get(8)?,
        })
    }
}

/// Row shape of `cfg_linked_machines`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkedMachineDto {
    pub id: String,
    pub display_name: String,
    pub host: String,
    pub port: u16,
    pub user: String,
    pub identity_file: Option<String>,
    pub remote_socket_path: String,
    pub pinned_fingerprint: Option<String>,
    /// `unenrolled` until the pin is written, then `pinned`.
    pub enrollment: String,
}

#[cfg(test)]
mod tests;
