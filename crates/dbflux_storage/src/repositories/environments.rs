//! Repository for the `cfg_environments` table in dbflux.db.
//!
//! Stores the environments a connection profile can be assigned to, with
//! their badge tone and safety rule. Values are stored as the stable ids the
//! core model writes; this repository does not interpret them.

use rusqlite::{Connection, OptionalExtension, params};

use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

pub struct EnvironmentsRepository {
    conn: OwnedConnection,
}

impl EnvironmentsRepository {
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

    fn sqlite_error(source: rusqlite::Error) -> StorageError {
        StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        }
    }

    /// Returns every environment: built-in ones first, then custom ones in
    /// the order they were added.
    pub fn list(&self) -> Result<Vec<EnvironmentDto>, StorageError> {
        let mut statement = self
            .conn()
            .prepare(
                r#"
                SELECT id, name, tone, rule, built_in
                FROM cfg_environments
                ORDER BY built_in DESC, position, created_at
                "#,
            )
            .map_err(Self::sqlite_error)?;

        let rows = statement
            .query_map([], |row| {
                Ok(EnvironmentDto {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    tone: row.get(2)?,
                    rule: row.get(3)?,
                    built_in: row.get::<_, i64>(4)? != 0,
                })
            })
            .map_err(Self::sqlite_error)?;

        rows.collect::<Result<Vec<_>, _>>()
            .map_err(Self::sqlite_error)
    }

    /// Inserts a custom environment after the existing ones, or updates the
    /// name, tone and rule of an existing row. The built-in flag of an
    /// existing row never changes.
    pub fn upsert(&self, environment: &EnvironmentDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO cfg_environments (id, name, tone, rule, built_in, position)
                VALUES (
                    ?1, ?2, ?3, ?4, 0,
                    (SELECT COALESCE(MAX(position), -1) + 1 FROM cfg_environments)
                )
                ON CONFLICT(id) DO UPDATE SET
                    name = excluded.name,
                    tone = excluded.tone,
                    rule = excluded.rule
                "#,
                params![
                    environment.id,
                    environment.name,
                    environment.tone,
                    environment.rule
                ],
            )
            .map_err(Self::sqlite_error)?;

        Ok(())
    }

    /// Deletes a custom environment.
    ///
    /// Built-in environments are never deleted, and a custom environment
    /// still assigned to a profile is kept: removing it would silently drop
    /// that profile's rule. Both cases return
    /// [`EnvironmentDeleteOutcome::Kept`] with the reason.
    pub fn delete_custom(&self, id: &str) -> Result<EnvironmentDeleteOutcome, StorageError> {
        let built_in: Option<bool> = self
            .conn()
            .query_row(
                "SELECT built_in FROM cfg_environments WHERE id = ?1",
                params![id],
                |row| row.get::<_, i64>(0).map(|value| value != 0),
            )
            .optional()
            .map_err(Self::sqlite_error)?;

        match built_in {
            None => return Ok(EnvironmentDeleteOutcome::NotFound),
            Some(true) => return Ok(EnvironmentDeleteOutcome::Kept(KeptReason::BuiltIn)),
            Some(false) => {}
        }

        let assigned: i64 = self
            .conn()
            .query_row(
                "SELECT COUNT(*) FROM cfg_connection_profiles WHERE custom_environment_id = ?1",
                params![id],
                |row| row.get(0),
            )
            .map_err(Self::sqlite_error)?;

        if assigned > 0 {
            return Ok(EnvironmentDeleteOutcome::Kept(
                KeptReason::AssignedToProfiles(assigned as usize),
            ));
        }

        // The assignment check is repeated inside the DELETE so a profile
        // assigned by another process in between keeps its environment.
        let removed = self
            .conn()
            .execute(
                r#"
                DELETE FROM cfg_environments
                WHERE id = ?1
                  AND built_in = 0
                  AND NOT EXISTS (
                      SELECT 1 FROM cfg_connection_profiles WHERE custom_environment_id = ?1
                  )
                "#,
                params![id],
            )
            .map_err(Self::sqlite_error)?;

        if removed == 0 {
            // Another process changed the row between the checks above and
            // the DELETE; report what is there now.
            return self.delete_outcome_after_race(id);
        }

        Ok(EnvironmentDeleteOutcome::Deleted)
    }
}

impl EnvironmentsRepository {
    fn delete_outcome_after_race(
        &self,
        id: &str,
    ) -> Result<EnvironmentDeleteOutcome, StorageError> {
        let still_present: bool = self
            .conn()
            .query_row(
                "SELECT COUNT(*) FROM cfg_environments WHERE id = ?1",
                params![id],
                |row| row.get::<_, i64>(0),
            )
            .map(|count| count > 0)
            .map_err(Self::sqlite_error)?;

        if !still_present {
            return Ok(EnvironmentDeleteOutcome::NotFound);
        }

        let assigned: i64 = self
            .conn()
            .query_row(
                "SELECT COUNT(*) FROM cfg_connection_profiles WHERE custom_environment_id = ?1",
                params![id],
                |row| row.get(0),
            )
            .map_err(Self::sqlite_error)?;

        Ok(EnvironmentDeleteOutcome::Kept(
            KeptReason::AssignedToProfiles(assigned.max(1) as usize),
        ))
    }
}

/// Row shape of `cfg_environments`.
///
/// `id` is the built-in id (`development`, `staging`, `production`) or a
/// hyphenated UUID for a custom environment. `tone` and `rule` hold the core
/// model's stable ids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnvironmentDto {
    pub id: String,
    pub name: Option<String>,
    pub tone: String,
    pub rule: String,
    pub built_in: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvironmentDeleteOutcome {
    Deleted,
    NotFound,
    Kept(KeptReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeptReason {
    BuiltIn,
    AssignedToProfiles(usize),
}

#[cfg(test)]
mod tests;
