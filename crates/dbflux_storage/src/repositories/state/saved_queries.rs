//! Repository for saved queries and folders in dbflux.db.
//!
//! Stores named query definitions with folder organization.

use log::info;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::bootstrap::OwnedConnection;
use crate::change_tracking::{SyncCollection, immediate};
use crate::error::StorageError;
use crate::sync_gate::SyncGate;

/// Repository for saved queries and their folder organization.
pub struct SavedQueriesRepository {
    conn: OwnedConnection,
    gate: SyncGate,
}

fn sqlite_error(source: rusqlite::Error) -> StorageError {
    StorageError::Sqlite {
        path: "dbflux.db".into(),
        source,
    }
}

/// A write that matched no row saved nothing, so it is an error.
fn written(rows: rusqlite::Result<usize>) -> Result<(), StorageError> {
    match rows {
        Ok(0) => Err(sqlite_error(rusqlite::Error::QueryReturnedNoRows)),
        Ok(_) => Ok(()),
        Err(source) => Err(sqlite_error(source)),
    }
}

impl SavedQueriesRepository {
    pub(crate) fn new(conn: OwnedConnection, gate: SyncGate) -> Self {
        Self { conn, gate }
    }

    fn conn(&self) -> &Connection {
        &self.conn
    }

    /// A repository over its own connection to `path`, for a read that runs
    /// off the thread that owns the runtime's connection. It does not ask the
    /// sync gate: what writes takes its repository from the runtime.
    pub fn open(path: &std::path::Path) -> Result<Self, StorageError> {
        #[allow(clippy::arc_with_non_send_sync)]
        let conn = std::sync::Arc::new(crate::sqlite::open_database(path)?);
        Ok(Self::new(conn, SyncGate::ungated()))
    }

    /// Runs a write of saved queries in one immediate transaction, unless the
    /// sync gate refuses it there.
    fn gated<T>(
        &self,
        write: impl FnOnce(&Connection) -> Result<T, StorageError>,
    ) -> Result<T, StorageError> {
        let transaction = immediate(self.conn())?;
        self.gate
            .check(&transaction, SyncCollection::SavedSqlQuery)?;
        let value = write(&transaction)?;
        transaction.commit().map_err(sqlite_error)?;
        Ok(value)
    }

    // --- Folders ---

    /// Creates a new folder.
    pub fn create_folder(&self, dto: &SavedQueryFolderDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO st_saved_query_folders (id, parent_id, name, position)
                VALUES (?1, ?2, ?3, ?4)
                "#,
                params![dto.id, dto.parent_id, dto.name, dto.position as i64],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        info!("Created saved query folder: {}", dto.name);
        Ok(())
    }

    /// Returns all folders.
    pub fn folders(&self) -> Result<Vec<SavedQueryFolderDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare("SELECT id, parent_id, name, position, created_at, updated_at FROM st_saved_query_folders ORDER BY position")
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let rows = stmt
            .query_map([], |row| {
                Ok(SavedQueryFolderDto {
                    id: row.get(0)?,
                    parent_id: row.get(1)?,
                    name: row.get(2)?,
                    position: row.get::<_, i64>(3)? as usize,
                    created_at: row.get(4)?,
                    updated_at: row.get(5)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for row in rows {
            match row {
                Ok(r) => result.push(r),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result)
    }

    /// Deletes a folder (and orphan children via ON DELETE CASCADE).
    pub fn delete_folder(&self, id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute("DELETE FROM st_saved_query_folders WHERE id = ?1", [id])
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        Ok(())
    }

    // --- Queries ---

    /// Inserts a new saved query.
    pub fn insert(&self, dto: &SavedQueryDto) -> Result<(), StorageError> {
        self.gated(|conn| {
            conn.execute(
                r#"
                INSERT INTO st_saved_queries (id, folder_id, name, sql, is_favorite, connection_id)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                "#,
                params![
                    dto.id,
                    dto.folder_id,
                    dto.name,
                    dto.sql,
                    dto.is_favorite as i32,
                    dto.connection_id,
                ],
            )
            .map_err(sqlite_error)
        })?;
        info!("Inserted saved query: {}", dto.name);
        Ok(())
    }

    /// Updates an existing saved query.
    pub fn update(&self, dto: &SavedQueryDto) -> Result<(), StorageError> {
        self.gated(|conn| {
            written(conn.execute(
                r#"
                UPDATE st_saved_queries SET
                    folder_id = ?2, name = ?3, sql = ?4, is_favorite = ?5,
                    connection_id = ?6, last_used_at = datetime('now')
                WHERE id = ?1
                "#,
                params![
                    dto.id,
                    dto.folder_id,
                    dto.name,
                    dto.sql,
                    dto.is_favorite as i32,
                    dto.connection_id,
                ],
            ))
        })
    }

    /// Writes `next` only while the stored row still holds what `previous`
    /// read, and returns whether it did.
    pub fn update_if_unchanged(
        &self,
        previous: &SavedQueryDto,
        next: &SavedQueryDto,
    ) -> Result<bool, StorageError> {
        let rows = self.gated(|conn| {
            conn.execute(
                r#"
                UPDATE st_saved_queries SET
                    folder_id = ?2, name = ?3, sql = ?4, is_favorite = ?5,
                    connection_id = ?6, last_used_at = datetime('now')
                WHERE id = ?1 AND folder_id IS ?7 AND name = ?8 AND sql = ?9
                    AND is_favorite = ?10 AND connection_id IS ?11
                "#,
                params![
                    previous.id,
                    next.folder_id,
                    next.name,
                    next.sql,
                    next.is_favorite as i32,
                    next.connection_id,
                    previous.folder_id,
                    previous.name,
                    previous.sql,
                    previous.is_favorite as i32,
                    previous.connection_id,
                ],
            )
            .map_err(sqlite_error)
        })?;

        Ok(rows > 0)
    }

    /// Returns all saved queries ordered by last_used descending.
    pub fn all(&self) -> Result<Vec<SavedQueryDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                "SELECT id, folder_id, name, sql, is_favorite, connection_id, created_at, last_used_at
                 FROM st_saved_queries ORDER BY last_used_at DESC",
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let rows = stmt
            .query_map([], |row| {
                Ok(SavedQueryDto {
                    id: row.get(0)?,
                    folder_id: row.get(1)?,
                    name: row.get(2)?,
                    sql: row.get(3)?,
                    is_favorite: row.get::<_, i32>(4)? != 0,
                    connection_id: row.get(5)?,
                    created_at: row.get(6)?,
                    last_used_at: row.get(7)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for row in rows {
            match row {
                Ok(r) => result.push(r),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result)
    }

    /// Returns a single saved query by ID.
    pub fn get(&self, id: &str) -> Result<Option<SavedQueryDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                "SELECT id, folder_id, name, sql, is_favorite, connection_id, created_at, last_used_at
                 FROM st_saved_queries WHERE id = ?1",
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        match stmt.query_row([id], |row| {
            Ok(SavedQueryDto {
                id: row.get(0)?,
                folder_id: row.get(1)?,
                name: row.get(2)?,
                sql: row.get(3)?,
                is_favorite: row.get::<_, i32>(4)? != 0,
                connection_id: row.get(5)?,
                created_at: row.get(6)?,
                last_used_at: row.get(7)?,
            })
        }) {
            Ok(dto) => Ok(Some(dto)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            }),
        }
    }

    /// Deletes a saved query by ID.
    pub fn delete(&self, id: &str) -> Result<(), StorageError> {
        self.gated(|conn| {
            conn.execute("DELETE FROM st_saved_queries WHERE id = ?1", [id])
                .map_err(sqlite_error)?;
            Ok(())
        })
    }

    /// Changes the name and nothing else.
    pub fn rename(&self, id: &str, name: &str) -> Result<(), StorageError> {
        self.gated(|conn| {
            written(conn.execute(
                "UPDATE st_saved_queries SET name = ?2 WHERE id = ?1",
                params![id, name],
            ))
        })
    }

    /// Changes the SQL text and, with it, the date of last use.
    pub fn set_sql(&self, id: &str, sql: &str) -> Result<(), StorageError> {
        self.gated(|conn| {
            written(conn.execute(
                "UPDATE st_saved_queries SET sql = ?2, last_used_at = datetime('now') WHERE id = ?1",
                params![id, sql],
            ))
        })
    }

    /// Sets the favorite flag to `is_favorite`, whatever it was.
    pub fn set_favorite(&self, id: &str, is_favorite: bool) -> Result<(), StorageError> {
        self.gated(|conn| {
            written(conn.execute(
                "UPDATE st_saved_queries SET is_favorite = ?2 WHERE id = ?1",
                params![id, is_favorite],
            ))
        })
    }

    /// Updates the last_used_at timestamp.
    pub fn touch(&self, id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute(
                "UPDATE st_saved_queries SET last_used_at = datetime('now') WHERE id = ?1",
                [id],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        Ok(())
    }

    /// Searches by name or SQL text.
    pub fn search(&self, query: &str, limit: usize) -> Result<Vec<SavedQueryDto>, StorageError> {
        let pattern = format!("%{}%", query.to_lowercase());
        let mut stmt = self
            .conn()
            .prepare(
                "SELECT id, folder_id, name, sql, is_favorite, connection_id, created_at, last_used_at
                 FROM st_saved_queries
                 WHERE LOWER(name) LIKE ?1 OR LOWER(sql) LIKE ?1
                 ORDER BY last_used_at DESC LIMIT ?2",
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let rows = stmt
            .query_map(params![pattern, limit as i64], |row| {
                Ok(SavedQueryDto {
                    id: row.get(0)?,
                    folder_id: row.get(1)?,
                    name: row.get(2)?,
                    sql: row.get(3)?,
                    is_favorite: row.get::<_, i32>(4)? != 0,
                    connection_id: row.get(5)?,
                    created_at: row.get(6)?,
                    last_used_at: row.get(7)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for row in rows {
            match row {
                Ok(r) => result.push(r),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result)
    }

    /// Returns favorite queries.
    pub fn favorites(&self) -> Result<Vec<SavedQueryDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                "SELECT id, folder_id, name, sql, is_favorite, connection_id, created_at, last_used_at
                 FROM st_saved_queries WHERE is_favorite = 1 ORDER BY last_used_at DESC",
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let rows = stmt
            .query_map([], |row| {
                Ok(SavedQueryDto {
                    id: row.get(0)?,
                    folder_id: row.get(1)?,
                    name: row.get(2)?,
                    sql: row.get(3)?,
                    is_favorite: row.get::<_, i32>(4)? != 0,
                    connection_id: row.get(5)?,
                    created_at: row.get(6)?,
                    last_used_at: row.get(7)?,
                })
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut result = Vec::new();
        let mut last_err = None;
        for row in rows {
            match row {
                Ok(r) => result.push(r),
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(result)
    }

    /// Clears all saved queries (for reset).
    pub fn clear(&self) -> Result<(), StorageError> {
        self.gated(|conn| {
            conn.execute("DELETE FROM st_saved_queries", [])
                .map_err(sqlite_error)?;
            conn.execute("DELETE FROM st_saved_query_folders", [])
                .map_err(sqlite_error)?;
            Ok(())
        })
    }
}

/// DTO for saved query folders.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedQueryFolderDto {
    pub id: String,
    pub parent_id: Option<String>,
    pub name: String,
    pub position: usize,
    pub created_at: String,
    pub updated_at: String,
}

/// DTO for saved queries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedQueryDto {
    pub id: String,
    pub folder_id: Option<String>,
    pub name: String,
    pub sql: String,
    pub is_favorite: bool,
    pub connection_id: Option<String>,
    pub created_at: String,
    pub last_used_at: String,
}

impl SavedQueryDto {
    pub fn new(name: String, sql: String, connection_id: Option<Uuid>) -> Self {
        let now = chrono::Utc::now().to_rfc3339();
        Self {
            id: Uuid::new_v4().to_string(),
            folder_id: None,
            name,
            sql,
            is_favorite: false,
            connection_id: connection_id.map(|u| u.to_string()),
            created_at: now.clone(),
            last_used_at: now,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrations::MigrationRegistry;
    use crate::sqlite::open_database;
    use std::sync::Arc;

    fn temp_db(name: &str) -> std::path::PathBuf {
        let path =
            std::env::temp_dir().join(format!("dbflux_repo_sq_{}_{}", name, std::process::id()));
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));
        path
    }

    #[test]
    fn insert_update_delete() {
        let path = temp_db("sq_crud");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SavedQueriesRepository::new(Arc::new(conn), SyncGate::ungated());

        let dto = SavedQueryDto::new("Test Query".to_string(), "SELECT 1".to_string(), None);
        repo.insert(&dto).expect("should insert");

        repo.rename(&dto.id, "Updated").expect("should rename");

        let fetched = repo
            .get(&dto.id)
            .expect("should get")
            .expect("should exist");
        assert_eq!(fetched.name, "Updated");

        repo.delete(&dto.id).expect("should delete");
        assert!(repo.get(&dto.id).expect("should get").is_none());
    }

    #[test]
    fn folders_crud() {
        let path = temp_db("sq_folders");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SavedQueriesRepository::new(Arc::new(conn), SyncGate::ungated());

        let folder = SavedQueryFolderDto {
            id: Uuid::new_v4().to_string(),
            parent_id: None,
            name: "My Folder".to_string(),
            position: 0,
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        repo.create_folder(&folder).expect("create folder");

        let folders = repo.folders().expect("should list");
        assert_eq!(folders.len(), 1);
        assert_eq!(folders[0].name, "My Folder");

        repo.delete_folder(&folder.id).expect("delete");
        assert_eq!(repo.folders().expect("should list").len(), 0);
    }

    #[test]
    fn search_and_favorites() {
        let path = temp_db("sq_search");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SavedQueriesRepository::new(Arc::new(conn), SyncGate::ungated());

        repo.insert(&SavedQueryDto::new(
            "Users Query".to_string(),
            "SELECT * FROM users".to_string(),
            None,
        ))
        .expect("add");
        repo.insert(&SavedQueryDto::new(
            "Orders Query".to_string(),
            "SELECT * FROM orders".to_string(),
            None,
        ))
        .expect("add");

        let results = repo.search("users", 10).expect("should search");
        assert_eq!(results.len(), 1);

        repo.set_favorite(&results[0].id, true).expect("favorite");

        let favs = repo.favorites().expect("should list favs");
        assert_eq!(favs.len(), 1);
    }

    #[test]
    fn a_stale_copy_does_not_write_over_a_newer_row() {
        let runtime = crate::bootstrap::StorageRuntime::in_memory().expect("runtime");
        let other = crate::bootstrap::StorageRuntime::for_path(runtime.dbflux_db_path().into())
            .expect("second process");
        let repo = runtime.saved_queries();
        let read = SavedQueryDto::new("name".into(), "SELECT 1".into(), None);
        repo.insert(&read).expect("insert");

        let mut newer = read.clone();
        newer.sql = "SELECT 2".into();
        assert!(
            other
                .saved_queries()
                .update_if_unchanged(&read, &newer)
                .expect("fresh write")
        );

        let mut stale = read.clone();
        stale.name = "stale".into();
        assert!(
            !repo
                .update_if_unchanged(&read, &stale)
                .expect("stale write")
        );

        let stored = repo.get(&read.id).expect("get").expect("row");
        assert_eq!(
            (stored.name, stored.sql),
            ("name".into(), "SELECT 2".into())
        );
    }

    #[test]
    fn a_copy_read_before_a_move_to_a_folder_does_not_undo_it() {
        let runtime = crate::bootstrap::StorageRuntime::in_memory().expect("runtime");
        let repo = runtime.saved_queries();
        let read = SavedQueryDto::new("name".into(), "SELECT 1".into(), None);
        repo.insert(&read).expect("insert");
        repo.create_folder(&SavedQueryFolderDto {
            id: "folder".into(),
            parent_id: None,
            name: "f".into(),
            position: 0,
            created_at: String::new(),
            updated_at: String::new(),
        })
        .expect("folder");

        let mut moved = read.clone();
        moved.folder_id = Some("folder".into());
        assert!(repo.update_if_unchanged(&read, &moved).expect("move"));

        let mut stale = read.clone();
        stale.name = "stale".into();
        assert!(
            !repo
                .update_if_unchanged(&read, &stale)
                .expect("stale write")
        );

        let stored = repo.get(&read.id).expect("get").expect("row");
        assert_eq!(
            (stored.name, stored.folder_id),
            ("name".into(), Some("folder".into()))
        );
    }

    fn saved(runtime: &crate::bootstrap::StorageRuntime) -> SavedQueryDto {
        let dto = SavedQueryDto::new("name".into(), "SELECT 1".into(), None);
        runtime.saved_queries().insert(&dto).expect("insert");
        dto
    }

    #[test]
    fn each_targeted_write_changes_only_its_column() {
        let runtime = crate::bootstrap::StorageRuntime::in_memory().expect("runtime");
        let repo = runtime.saved_queries();
        let dto = saved(&runtime);
        repo.create_folder(&SavedQueryFolderDto {
            id: "folder".into(),
            parent_id: None,
            name: "f".into(),
            position: 0,
            created_at: String::new(),
            updated_at: String::new(),
        })
        .expect("folder");
        crate::test_support::execute_batch(
            &runtime,
            "UPDATE st_saved_queries SET folder_id = 'folder', last_used_at = '2001-01-01 00:00:00'",
        )
        .expect("move");
        let row = || repo.get(&dto.id).expect("get").expect("row");
        let before = row();

        repo.rename(&dto.id, "renamed").expect("rename");
        assert_eq!(
            row(),
            SavedQueryDto {
                name: "renamed".into(),
                ..before.clone()
            }
        );

        repo.set_favorite(&dto.id, true).expect("set");
        repo.set_favorite(&dto.id, true).expect("set again");
        assert_eq!(
            row(),
            SavedQueryDto {
                name: "renamed".into(),
                is_favorite: true,
                ..before.clone()
            }
        );

        repo.set_sql(&dto.id, "SELECT 2").expect("sql");
        let after = row();
        assert_eq!(
            (after.sql.as_str(), after.folder_id.as_deref()),
            ("SELECT 2", Some("folder"))
        );
        assert_ne!(after.last_used_at, before.last_used_at);
    }

    #[test]
    fn a_write_to_a_row_that_is_gone_is_an_error() {
        let runtime = crate::bootstrap::StorageRuntime::in_memory().expect("runtime");
        let repo = runtime.saved_queries();

        assert!(repo.rename("missing", "name").is_err());
        assert!(repo.set_sql("missing", "SELECT 1").is_err());
        assert!(repo.set_favorite("missing", true).is_err());
    }

    #[test]
    fn a_repository_opened_by_path_reads_the_same_rows() {
        let runtime = crate::bootstrap::StorageRuntime::in_memory().expect("runtime");
        let dto = saved(&runtime);

        let opened = SavedQueriesRepository::open(runtime.dbflux_db_path()).expect("open");

        assert_eq!(opened.all().expect("all")[0].id, dto.id);
    }
}
