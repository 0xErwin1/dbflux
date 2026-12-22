//! Repository for the `cfg_server_identity` table in dbflux.db.
//!
//! The headless daemon's own id: one random UUIDv4, created the first time it
//! is asked for and never changed afterwards. It is not a secret and is not
//! derived from the host.

use rusqlite::{Connection, OptionalExtension};
use uuid::Uuid;

use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

pub struct ServerIdentityRepository {
    conn: OwnedConnection,
}

impl ServerIdentityRepository {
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

    /// The stored id, or `None` before the first [`Self::get_or_create`].
    pub fn get(&self) -> Result<Option<Uuid>, StorageError> {
        let stored: Option<String> = self
            .conn()
            .query_row(
                "SELECT server_id FROM cfg_server_identity WHERE id = 1",
                [],
                |row| row.get(0),
            )
            .optional()
            .map_err(|source| self.sqlite_error(source))?;
        stored.map(|raw| Self::parse(&raw)).transpose()
    }

    /// The server's id, minted and stored on the first call. The insert ignores
    /// an existing row, so two processes racing on a fresh database settle on
    /// the one id that won.
    pub fn get_or_create(&self) -> Result<Uuid, StorageError> {
        self.conn()
            .execute(
                "INSERT OR IGNORE INTO cfg_server_identity (id, server_id) VALUES (1, ?1)",
                [Uuid::new_v4().to_string()],
            )
            .map_err(|source| self.sqlite_error(source))?;
        self.get()?
            .ok_or_else(|| self.sqlite_error(rusqlite::Error::QueryReturnedNoRows))
    }

    // A stored id that is not a random UUID is corruption, never silently replaced:
    // replacing it would split one server into two in every desktop's count.
    fn parse(raw: &str) -> Result<Uuid, StorageError> {
        Uuid::parse_str(raw)
            .ok()
            .filter(|id| id.get_version() == Some(uuid::Version::Random))
            .ok_or_else(|| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: rusqlite::Error::InvalidColumnType(
                    0,
                    "server_id".to_string(),
                    rusqlite::types::Type::Text,
                ),
            })
    }
}

#[cfg(test)]
mod tests;
