//! Repository for session and tab metadata in dbflux.db.
//!
//! Session metadata (which tabs are open, their kind, paths, positions, active index)
//! lives in `dbflux.db`. Actual file content (scratch files, shadow files) stays on disk
//! in `~/.local/share/dbflux/st_sessions/` via `ArtifactStore`.
//!
//! `restore_session()` provides the authoritative session data for the app:
//! it returns a `SessionManifest` (the same shape the old JSON-based `SessionStore` used)
//! so that callers in `actions.rs` and elsewhere don't need to change.

use log::info;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use uuid::Uuid;

use crate::artifacts::ArtifactStore;
use crate::bootstrap::OwnedConnection;
use crate::error::StorageError;

/// Payload structure for session tab restore — used only in test fixtures.
/// Kept for any potential test fixture use; the actual storage uses native columns.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(dead_code)]
struct TabRestorePayload {
    id: String,
    tab_kind: String, // "Scratch" or "FileBacked"
    language: String,
    exec_ctx_json: String,
    title: String,
    scratch_path: Option<String>,
    shadow_path: Option<String>,
    file_path: Option<String>,
    position: i32,
    is_pinned: bool,
}

/// Full session data assembled from `st_sessions` + `st_session_tabs` rows.
#[derive(Debug, Clone)]
pub(crate) struct FullSession {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub active_index: Option<usize>,
    pub tabs: Vec<FullTab>,
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct FullTab {
    pub id: String,
    pub title: String,
    pub tab_kind: String,
    pub language: String,
    pub position: i32,
    pub is_pinned: bool,
    pub scratch_file_path: Option<String>,
    pub shadow_file_path: Option<String>,
    pub file_path: Option<String>,
    pub exec_ctx_json: Option<String>,
    /// Execution context fields (extracted from exec_ctx_json, stored as native columns)
    pub exec_ctx_connection_id: Option<String>,
    pub exec_ctx_database: Option<String>,
    pub exec_ctx_schema: Option<String>,
    pub exec_ctx_container: Option<String>,
}

/// Session repository — manages session and tab metadata in dbflux.db.
pub struct SessionRepository {
    conn: OwnedConnection,
}

impl SessionRepository {
    pub(crate) fn new(conn: OwnedConnection) -> Self {
        Self { conn }
    }

    fn conn(&self) -> &Connection {
        &self.conn
    }

    /// Returns all st_sessions ordered by `last_opened_at` descending.
    pub fn all(&self) -> Result<Vec<SessionDto>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                "SELECT id, name, kind, created_at, updated_at, last_opened_at, is_last_active
                 FROM st_sessions ORDER BY last_opened_at DESC",
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let rows = stmt
            .query_map([], |row| {
                Ok(SessionDto {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    kind: row.get(2)?,
                    created_at: row.get(3)?,
                    updated_at: row.get(4)?,
                    last_opened_at: row.get(5)?,
                    is_last_active: row.get::<_, i32>(6)? != 0,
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

    /// Returns the last-active session, if any.
    pub(crate) fn last_active(&self) -> Result<Option<FullSession>, StorageError> {
        let mut stmt = self
            .conn()
            .prepare(
                "SELECT id FROM st_sessions WHERE is_last_active = 1 ORDER BY last_opened_at DESC LIMIT 1",
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let session_id: Option<String> = stmt.query_row([], |row| row.get(0)).ok();

        match session_id {
            Some(id) => self.get_full_session(&id),
            None => Ok(None),
        }
    }

    /// Returns a full session by ID with its tabs assembled.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(crate) fn get_full_session(&self, id: &str) -> Result<Option<FullSession>, StorageError> {
        let mut session_stmt = self
            .conn()
            .prepare(
                "SELECT id, name, kind, active_index, created_at, updated_at, last_opened_at
                 FROM st_sessions WHERE id = ?1",
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        #[allow(clippy::type_complexity)]
        let session_row: Option<(
            String,
            String,
            String,
            Option<i64>,
            String,
            String,
            String,
        )> = session_stmt
            .query_row([id], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                ))
            })
            .ok();

        let Some((session_id, name, kind, db_active_index, _created_at, _updated_at, _last_opened)) =
            session_row
        else {
            return Ok(None);
        };

        // Convert from database INTEGER to Option<usize>.
        // We use the persisted active_index rather than inferring from tab positions.
        let active_index = db_active_index.map(|i| i as usize);

        let mut tab_stmt = self
            .conn()
            .prepare(
                "SELECT id, tab_kind, title, position, is_pinned,
                        scratch_file_path, shadow_file_path, language, file_path,
                        exec_ctx_json, exec_ctx_connection_id, exec_ctx_database, exec_ctx_schema,
                        exec_ctx_container, created_at, updated_at
                 FROM st_session_tabs WHERE session_id = ?1 ORDER BY position ASC",
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let tab_rows = tab_stmt
            .query_map([&session_id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i32>(3)?,
                    row.get::<_, i32>(4)? != 0,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, Option<String>>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, Option<String>>(8)?,
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, Option<String>>(10)?,
                    row.get::<_, Option<String>>(11)?,
                    row.get::<_, Option<String>>(12)?,
                    row.get::<_, Option<String>>(13)?,
                    row.get::<_, String>(14)?,
                    row.get::<_, String>(15)?,
                ))
            })
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        let mut tabs = Vec::new();
        let mut last_err = None;

        for tab_row in tab_rows {
            match tab_row {
                Ok((
                    tab_id,
                    tab_kind,
                    title,
                    position,
                    is_pinned,
                    scratch_file_path,
                    shadow_file_path,
                    language,
                    file_path,
                    exec_ctx_json,
                    exec_ctx_connection_id,
                    exec_ctx_database,
                    exec_ctx_schema,
                    exec_ctx_container,
                    _tab_created,
                    _tab_updated,
                )) => {
                    // Native columns hold the data previously extracted from JSON.
                    tabs.push(FullTab {
                        id: tab_id,
                        title,
                        tab_kind,
                        language,
                        position,
                        is_pinned,
                        scratch_file_path,
                        shadow_file_path,
                        file_path,
                        exec_ctx_json,
                        exec_ctx_connection_id,
                        exec_ctx_database,
                        exec_ctx_schema,
                        exec_ctx_container,
                    });
                }
                Err(e) => last_err = Some(e),
            }
        }

        if let Some(e) = last_err {
            return Err(StorageError::Sqlite {
                path: "dbflux.db".into(),
                source: e,
            });
        }

        Ok(Some(FullSession {
            id: session_id,
            name,
            kind,
            active_index,
            tabs,
        }))
    }

    /// Upserts a session. Creates a new session or updates an existing one,
    /// clearing `is_last_active` on all others if this session becomes the active one.
    pub fn upsert(&self, dto: &SessionDto) -> Result<(), StorageError> {
        let tx = self
            .conn()
            .unchecked_transaction()
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        if dto.is_last_active {
            tx.execute("UPDATE st_sessions SET is_last_active = 0", [])
                .map_err(|source| StorageError::Sqlite {
                    path: "dbflux.db".into(),
                    source,
                })?;
        }

        tx.execute(
            r#"
            INSERT INTO st_sessions (id, name, kind, created_at, updated_at, last_opened_at, is_last_active)
            VALUES (?1, ?2, ?3, datetime('now'), datetime('now'), datetime('now'), ?4)
            ON CONFLICT(id) DO UPDATE SET
                name = excluded.name,
                kind = excluded.kind,
                updated_at = datetime('now'),
                last_opened_at = datetime('now'),
                is_last_active = excluded.is_last_active
            "#,
            params![dto.id, dto.name, dto.kind, dto.is_last_active as i32],
        )
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        tx.commit().map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        info!("Upserted session: {} ({})", dto.name, dto.id);
        Ok(())
    }

    /// Inserts or updates a session tab. All tab state is stored in native columns.
    pub fn upsert_tab(&self, dto: &SessionTabDto) -> Result<(), StorageError> {
        self.conn()
            .execute(
                r#"
                INSERT INTO st_session_tabs (id, session_id, tab_kind, title, position, is_pinned,
                                         scratch_file_path, shadow_file_path,
                                         language, file_path, exec_ctx_json, exec_ctx_connection_id,
                                         exec_ctx_database, exec_ctx_schema, exec_ctx_container,
                                         created_at, updated_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15,
                        datetime('now'), datetime('now'))
                ON CONFLICT(id) DO UPDATE SET
                    tab_kind = excluded.tab_kind,
                    title = excluded.title,
                    position = excluded.position,
                    is_pinned = excluded.is_pinned,
                    scratch_file_path = excluded.scratch_file_path,
                    shadow_file_path = excluded.shadow_file_path,
                    language = excluded.language,
                    file_path = excluded.file_path,
                    exec_ctx_json = excluded.exec_ctx_json,
                    exec_ctx_connection_id = excluded.exec_ctx_connection_id,
                    exec_ctx_database = excluded.exec_ctx_database,
                    exec_ctx_schema = excluded.exec_ctx_schema,
                    exec_ctx_container = excluded.exec_ctx_container,
                    updated_at = datetime('now')
                "#,
                params![
                    dto.id,
                    dto.session_id,
                    dto.tab_kind,
                    dto.title,
                    dto.position as i32,
                    dto.is_pinned as i32,
                    dto.scratch_file_path,
                    dto.shadow_file_path,
                    dto.language,
                    dto.file_path,
                    dto.exec_ctx_json,
                    dto.exec_ctx_connection_id,
                    dto.exec_ctx_database,
                    dto.exec_ctx_schema,
                    dto.exec_ctx_container,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        Ok(())
    }

    /// Removes a tab by ID.
    pub fn remove_tab(&self, tab_id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute("DELETE FROM st_session_tabs WHERE id = ?1", [tab_id])
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        Ok(())
    }

    /// Removes all tabs for a session.
    pub fn clear_st_session_tabs(&self, session_id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute(
                "DELETE FROM st_session_tabs WHERE session_id = ?1",
                [session_id],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        Ok(())
    }

    /// Deletes a session and its tabs (cascade).
    pub fn delete(&self, id: &str) -> Result<(), StorageError> {
        self.conn()
            .execute("DELETE FROM st_sessions WHERE id = ?1", [id])
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        info!("Deleted session: {}", id);
        Ok(())
    }

    /// Clears all st_sessions and tabs (for reset).
    pub fn clear_all(&self) -> Result<(), StorageError> {
        self.conn()
            .execute("DELETE FROM st_session_tabs", [])
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        self.conn()
            .execute("DELETE FROM st_sessions", [])
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        Ok(())
    }

    /// Builds a `SessionManifest` from the last-active session in the database.
    ///
    /// This is the primary entry point for app startup: it returns the manifest
    /// the UI uses to restore tabs. Calls `artifact_store.cleanup_orphans()` with
    /// all scratch/shadow paths found in the manifest before returning.
    ///
    /// Returns `None` if there is no active session or if the session has no tabs.
    pub fn restore_session(
        &self,
        artifact_store: &ArtifactStore,
    ) -> Result<Option<RestoredSession>, StorageError> {
        let Some(session) = self.last_active()? else {
            return Ok(None);
        };

        let referenced_paths: Vec<std::path::PathBuf> = session
            .tabs
            .iter()
            .filter_map(|tab| {
                let scratch = tab.scratch_file_path.as_ref();
                let shadow = tab.shadow_file_path.as_ref();
                if scratch.is_some() {
                    scratch.map(PathBuf::from)
                } else {
                    shadow.map(PathBuf::from)
                }
            })
            .collect();

        artifact_store.cleanup_orphans(&referenced_paths);

        if session.tabs.is_empty() {
            return Ok(None);
        }

        let manifest = RestoredSession {
            id: session.id,
            name: session.name,
            kind: session.kind,
            active_index: session.active_index,
            tabs: session
                .tabs
                .into_iter()
                .map(|tab| {
                    let exec_ctx_json = tab
                        .exec_ctx_json
                        .clone()
                        .filter(|json| {
                            serde_json::from_str::<dbflux_core::ExecutionContext>(json).is_ok()
                        })
                        .unwrap_or_else(|| {
                            let exec_ctx = dbflux_core::ExecutionContext {
                                connection_id: tab
                                    .exec_ctx_connection_id
                                    .as_ref()
                                    .and_then(|s| uuid::Uuid::parse_str(s).ok()),
                                database: tab.exec_ctx_database.clone(),
                                schema: tab.exec_ctx_schema.clone(),
                                container: tab.exec_ctx_container.clone(),
                                source: None,
                            };

                            serde_json::to_string(&exec_ctx).unwrap_or_else(|_| "{}".to_string())
                        });

                    RestoredTab {
                        id: tab.id,
                        title: tab.title,
                        tab_kind: tab.tab_kind,
                        language: tab.language,
                        scratch_path: tab.scratch_file_path.map(PathBuf::from),
                        shadow_path: tab.shadow_file_path.map(PathBuf::from),
                        file_path: tab.file_path.clone().map(PathBuf::from),
                        exec_ctx_json,
                        position: tab.position,
                        is_pinned: tab.is_pinned,
                    }
                })
                .collect(),
        };

        Ok(Some(manifest))
    }

    /// Saves the current workspace session from the old JSON manifest shape.
    ///
    /// This bridges the gap: callers (e.g. `actions.rs`) already have a
    /// `SessionManifest` from the app's document state. We convert it to
    /// DB storage and replace the session+tabs atomically.
    ///
    /// We always reuse the single active workspace session so that repeated
    /// saves do not accumulate stale rows. If no workspace session exists yet,
    /// we create one with a stable UUID that persists across saves.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub fn save_workspace_session(
        &self,
        manifest: &WorkspaceSessionManifest,
    ) -> Result<(), StorageError> {
        // Reuse the single active workspace session, or create one with a stable ID.
        // We name the session "workspace" and kind "workspace" so we can find it again.
        let session_id = match self.find_workspace_session_id() {
            Some(id) => id,
            None => {
                let id = Uuid::new_v4().to_string();
                let tx =
                    self.conn()
                        .unchecked_transaction()
                        .map_err(|source| StorageError::Sqlite {
                            path: "dbflux.db".into(),
                            source,
                        })?;

                tx.execute(
                    r#"
                    INSERT INTO st_sessions (id, name, kind, created_at, updated_at, last_opened_at, is_last_active)
                    VALUES (?1, 'workspace', 'workspace', datetime('now'), datetime('now'), datetime('now'), 1)
                    "#,
                    params![id],
                )
                .map_err(|source| StorageError::Sqlite {
                    path: "dbflux.db".into(),
                    source,
                })?;

                tx.commit().map_err(|source| StorageError::Sqlite {
                    path: "dbflux.db".into(),
                    source,
                })?;

                id
            }
        };

        let tx = self
            .conn()
            .unchecked_transaction()
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        // Deactivate all other st_sessions so this one is the sole active workspace.
        tx.execute("UPDATE st_sessions SET is_last_active = 0", [])
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;

        // Mark our session as active and update its metadata, including active_index.
        tx.execute(
            r#"
            UPDATE st_sessions
            SET name = 'workspace',
                kind = 'workspace',
                active_index = ?2,
                updated_at = datetime('now'),
                last_opened_at = datetime('now'),
                is_last_active = 1
            WHERE id = ?1
            "#,
            params![
                session_id,
                manifest.active_index.map(|i| i as i64).unwrap_or(-1)
            ],
        )
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        // Delete all existing tabs for this session so we can replace them cleanly.
        tx.execute(
            "DELETE FROM st_session_tabs WHERE session_id = ?1",
            params![session_id],
        )
        .map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        // Insert all tabs from the manifest.
        for tab in &manifest.tabs {
            let scratch_path_str: Option<String> = tab
                .scratch_path
                .as_ref()
                .map(|p| p.to_string_lossy().to_string());
            let shadow_path_str: Option<String> = tab
                .shadow_path
                .as_ref()
                .map(|p| p.to_string_lossy().to_string());
            let file_path_str: Option<String> = tab
                .file_path
                .as_ref()
                .map(|p| p.to_string_lossy().to_string());

            // Extract exec_ctx fields for native columns
            let exec_ctx_connection_id = tab.exec_ctx.connection_id.map(|u| u.to_string());
            let exec_ctx_database = tab.exec_ctx.database.clone();
            let exec_ctx_schema = tab.exec_ctx.schema.clone();
            let exec_ctx_container = tab.exec_ctx.container.clone();
            let exec_ctx_json = serde_json::to_string(&tab.exec_ctx)
                .map_err(|error| StorageError::Data(error.to_string()))?;

            // Validate exec_ctx_connection_id FK — if the referenced profile doesn't exist,
            // null it to avoid FK constraint failures (mirrors legacy import behavior).
            let exec_ctx_connection_id = if let Some(ref id) = exec_ctx_connection_id {
                let exists: Option<String> = tx
                    .query_row(
                        "SELECT id FROM cfg_connection_profiles WHERE id = ?1",
                        [id],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(|source| StorageError::Sqlite {
                        path: "dbflux.db".into(),
                        source,
                    })?;
                if exists.is_none() {
                    log::warn!(
                        "Nulling orphan exec_ctx_connection_id {} in session_tab {}",
                        id,
                        tab.id
                    );
                }
                exists
            } else {
                None
            };

            tx.execute(
                r#"
                INSERT INTO st_session_tabs (id, session_id, tab_kind, title, position, is_pinned,
                                         scratch_file_path, shadow_file_path,
                                         language, file_path, exec_ctx_json, exec_ctx_connection_id,
                                         exec_ctx_database, exec_ctx_schema, exec_ctx_container,
                                         created_at, updated_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15,
                        datetime('now'), datetime('now'))
                "#,
                params![
                    tab.id,
                    session_id,
                    tab.tab_kind,
                    tab.title,
                    tab.position as i32,
                    tab.is_pinned as i32,
                    scratch_path_str,
                    shadow_path_str,
                    tab.language,
                    file_path_str,
                    exec_ctx_json,
                    exec_ctx_connection_id,
                    exec_ctx_database,
                    exec_ctx_schema,
                    exec_ctx_container,
                ],
            )
            .map_err(|source| StorageError::Sqlite {
                path: "dbflux.db".into(),
                source,
            })?;
        }

        tx.commit().map_err(|source| StorageError::Sqlite {
            path: "dbflux.db".into(),
            source,
        })?;

        info!(
            "Saved workspace session with {} tabs (id={})",
            manifest.tabs.len(),
            session_id
        );
        Ok(())
    }

    /// Returns the ID of the single active workspace session, if any.
    fn find_workspace_session_id(&self) -> Option<String> {
        self.conn()
            .query_row(
                "SELECT id FROM st_sessions WHERE name = 'workspace' AND kind = 'workspace' AND is_last_active = 1 LIMIT 1",
                [],
                |row| row.get(0),
            )
            .ok()
    }
}

// ---------------------------------------------------------------------------
// DTOs
// ---------------------------------------------------------------------------

/// DTO for a session row.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionDto {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub created_at: String,
    pub updated_at: String,
    pub last_opened_at: String,
    pub is_last_active: bool,
}

/// DTO for a session tab row.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionTabDto {
    pub id: String,
    pub session_id: String,
    pub tab_kind: String,
    pub title: String,
    pub position: usize,
    pub is_pinned: bool,
    pub scratch_file_path: Option<String>,
    pub shadow_file_path: Option<String>,
    pub language: Option<String>,
    pub exec_ctx_json: Option<String>,
    pub exec_ctx_connection_id: Option<String>,
    pub exec_ctx_database: Option<String>,
    pub exec_ctx_schema: Option<String>,
    pub exec_ctx_container: Option<String>,
    pub file_path: Option<String>,
}

/// A session manifest restored from dbflux.db.
///
/// This is what `actions.rs` expects — the same shape the old `SessionStore`
/// returned from `load_manifest()`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoredSession {
    pub id: String,
    pub name: String,
    pub kind: String,
    pub active_index: Option<usize>,
    pub tabs: Vec<RestoredTab>,
}

/// A tab restored from dbflux.db.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoredTab {
    pub id: String,
    pub title: String,
    pub tab_kind: String,
    pub language: String,
    pub scratch_path: Option<std::path::PathBuf>,
    pub shadow_path: Option<std::path::PathBuf>,
    pub file_path: Option<std::path::PathBuf>,
    pub exec_ctx_json: String,
    pub position: i32,
    pub is_pinned: bool,
}

impl Default for TabRestorePayload {
    fn default() -> Self {
        Self {
            id: String::new(),
            tab_kind: "Scratch".to_string(),
            language: "sql".to_string(),
            exec_ctx_json: "{}".to_string(),
            title: String::new(),
            scratch_path: None,
            shadow_path: None,
            file_path: None,
            position: 0,
            is_pinned: false,
        }
    }
}

/// A session manifest used when saving from app state (workspace session).
///
/// This mirrors the old `SessionManifest` type from `dbflux_core::storage::session`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceSessionManifest {
    pub version: u32,
    pub active_index: Option<usize>,
    pub tabs: Vec<WorkspaceTab>,
}

/// A tab when saving workspace state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceTab {
    pub id: String,
    pub tab_kind: String,
    pub language: String,
    pub exec_ctx: dbflux_core::ExecutionContext,
    pub scratch_path: Option<std::path::PathBuf>,
    pub shadow_path: Option<std::path::PathBuf>,
    pub file_path: Option<std::path::PathBuf>,
    pub title: String,
    pub position: usize,
    pub is_pinned: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifacts::ArtifactStore;
    use crate::migrations::MigrationRegistry;
    use crate::repositories::connection_profiles::{
        ConnectionProfileDto, ConnectionProfileRepository,
    };
    use crate::sqlite::open_database;
    use std::path::PathBuf;
    use std::sync::Arc;

    fn temp_db(name: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "dbflux_repo_st_sessions_{}_{}",
            name,
            std::process::id()
        ));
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
    fn upsert_and_list_st_sessions() {
        let path = temp_db("upsert");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SessionRepository::new(Arc::new(conn));

        let dto = SessionDto {
            id: Uuid::new_v4().to_string(),
            name: "Test Session".to_string(),
            kind: "workspace".to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            last_opened_at: chrono::Utc::now().to_rfc3339(),
            is_last_active: true,
        };

        repo.upsert(&dto).expect("should upsert");

        let all = repo.all().expect("should list");
        assert_eq!(all.len(), 1);
        assert_eq!(all[0].name, "Test Session");
    }

    #[test]
    fn upsert_clears_last_active() {
        let path = temp_db("last_active");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SessionRepository::new(Arc::new(conn));

        let dto1 = SessionDto {
            id: Uuid::new_v4().to_string(),
            name: "First".to_string(),
            kind: "workspace".to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            last_opened_at: chrono::Utc::now().to_rfc3339(),
            is_last_active: true,
        };
        repo.upsert(&dto1).expect("upsert first");

        let dto2 = SessionDto {
            id: Uuid::new_v4().to_string(),
            name: "Second".to_string(),
            kind: "workspace".to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            last_opened_at: chrono::Utc::now().to_rfc3339(),
            is_last_active: true,
        };
        repo.upsert(&dto2).expect("upsert second");

        let all = repo.all().expect("should list");
        let active: Vec<_> = all.iter().filter(|s| s.is_last_active).collect();
        assert_eq!(active.len(), 1, "only one session should be last_active");
        assert_eq!(active[0].name, "Second");
    }

    #[test]
    fn upsert_tabs_and_restore() {
        let path = temp_db("tabs");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SessionRepository::new(Arc::new(conn));

        let session_id = Uuid::new_v4().to_string();
        let tab_id = Uuid::new_v4().to_string();
        let scratch_path = "/tmp/scratch-test.sql";

        repo.upsert(&SessionDto {
            id: session_id.clone(),
            name: "Test".to_string(),
            kind: "workspace".to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            last_opened_at: chrono::Utc::now().to_rfc3339(),
            is_last_active: true,
        })
        .expect("upsert session");

        repo.upsert_tab(&SessionTabDto {
            id: tab_id.clone(),
            session_id: session_id.clone(),
            tab_kind: "Scratch".to_string(),
            title: "Query 1".to_string(),
            position: 0,
            is_pinned: false,
            scratch_file_path: Some(scratch_path.to_string()),
            shadow_file_path: None,
            language: Some("sql".to_string()),
            exec_ctx_json: None,
            exec_ctx_connection_id: None,
            exec_ctx_database: None,
            exec_ctx_schema: None,
            exec_ctx_container: None,
            file_path: None,
        })
        .expect("upsert tab");

        let full = repo
            .get_full_session(&session_id)
            .expect("get session")
            .expect("session exists");
        assert_eq!(full.tabs.len(), 1);
        assert_eq!(full.tabs[0].title, "Query 1");
    }

    #[test]
    fn save_and_restore_workspace_session() {
        let path = temp_db("workspace");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SessionRepository::new(Arc::new(conn));

        let manifest = WorkspaceSessionManifest {
            version: 1,
            active_index: Some(0),
            tabs: vec![WorkspaceTab {
                id: Uuid::new_v4().to_string(),
                tab_kind: "Scratch".to_string(),
                language: "sql".to_string(),
                exec_ctx: dbflux_core::ExecutionContext::default(),
                scratch_path: Some(PathBuf::from("/tmp/test-scratch.sql")),
                shadow_path: None,
                file_path: None,
                title: "Query 1".to_string(),
                position: 0,
                is_pinned: false,
            }],
        };

        repo.save_workspace_session(&manifest)
            .expect("save session");

        // Verify the session was saved
        let all = repo.all().expect("list st_sessions");
        assert_eq!(all.len(), 1);
        assert!(all[0].is_last_active);

        // Verify tab was saved
        let full = repo
            .get_full_session(&all[0].id)
            .expect("get")
            .expect("exists");
        assert_eq!(full.tabs.len(), 1);
    }

    #[test]
    fn delete_clears_session_and_tabs() {
        let path = temp_db("delete");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SessionRepository::new(Arc::new(conn));

        let session_id = Uuid::new_v4().to_string();
        repo.upsert(&SessionDto {
            id: session_id.clone(),
            name: "To Delete".to_string(),
            kind: "workspace".to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            last_opened_at: chrono::Utc::now().to_rfc3339(),
            is_last_active: true,
        })
        .expect("upsert");

        repo.delete(&session_id).expect("delete");

        let all = repo.all().expect("list");
        assert_eq!(all.len(), 0);
    }

    #[test]
    fn restore_session_cleans_orphans_via_artifact_store() {
        // Integration test: session restore should trigger artifact orphan cleanup.
        // We create a temp artifact store, add a session with one referenced tab
        // and one orphan file, then verify only the orphan is removed.
        let path = temp_db("restore_orphan");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SessionRepository::new(Arc::new(conn));

        // Create a temp artifact store directory
        let artifact_root = std::env::temp_dir().join(format!(
            "dbflux_test_artifacts_{}_{}",
            std::process::id(),
            Uuid::new_v4()
        ));
        let store = ArtifactStore::for_root(artifact_root.clone()).expect("temp store");

        // Create a session with one tab that references a scratch path
        let session_id = Uuid::new_v4().to_string();
        let tab_id = Uuid::new_v4().to_string();
        let scratch_file = store.scratch_path("tab-referenced", "sql");
        store
            .write_content(&scratch_file, "referenced content")
            .expect("write");

        repo.upsert(&SessionDto {
            id: session_id.clone(),
            name: "Test".to_string(),
            kind: "workspace".to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            last_opened_at: chrono::Utc::now().to_rfc3339(),
            is_last_active: true,
        })
        .expect("upsert session");

        repo.upsert_tab(&SessionTabDto {
            id: tab_id.clone(),
            session_id: session_id.clone(),
            tab_kind: "Scratch".to_string(),
            title: "Test Tab".to_string(),
            position: 0,
            is_pinned: false,
            scratch_file_path: Some(scratch_file.to_string_lossy().to_string()),
            shadow_file_path: None,
            language: Some("sql".to_string()),
            exec_ctx_json: None,
            exec_ctx_connection_id: None,
            exec_ctx_database: None,
            exec_ctx_schema: None,
            exec_ctx_container: None,
            file_path: None,
        })
        .expect("upsert tab");

        // Add an orphan file that is NOT referenced by any tab
        let orphan_file = store.scratch_path("tab-orphan", "sql");
        store
            .write_content(&orphan_file, "orphan content")
            .expect("write orphan");

        // Verify both files exist before restore
        assert!(
            scratch_file.exists(),
            "referenced file should exist before restore"
        );
        assert!(
            orphan_file.exists(),
            "orphan file should exist before restore"
        );

        // Restore session — this should clean up the orphan
        let result = repo
            .restore_session(&store)
            .expect("restore should succeed");
        assert!(result.is_some(), "should return a session");

        // Referenced file should still exist; orphan should be gone
        assert!(
            scratch_file.exists(),
            "referenced file should survive restore"
        );
        assert!(
            !orphan_file.exists(),
            "orphan file should be cleaned up after restore"
        );

        // Cleanup
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&artifact_root);
    }

    #[test]
    fn save_and_restore_file_backed_tab() {
        // Verifies that file_path round-trips correctly through save and restore.
        let path = temp_db("file_backed");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let arc_conn = Arc::new(conn);
        let repo = SessionRepository::new(arc_conn.clone());

        // Insert a connection profile so the exec_ctx FK is valid.
        let profile_id = Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        let profile = ConnectionProfileDto::new(profile_id, "Test Profile".to_string());
        let profile_repo = ConnectionProfileRepository::new(arc_conn.clone());
        profile_repo.insert(&profile).expect("insert profile");

        // Create a temp artifact store so we have a real file to reference.
        let artifact_root = std::env::temp_dir().join(format!(
            "dbflux_test_file_backed_{}_{}",
            std::process::id(),
            Uuid::new_v4()
        ));
        let store = ArtifactStore::for_root(artifact_root.clone()).expect("store");
        let file_path = store.scratch_path("my-script", "sql");
        store.write_content(&file_path, "SELECT 1;").expect("write");

        let exec_ctx = dbflux_core::ExecutionContext {
            connection_id: Some(profile_id),
            database: Some("testdb".into()),
            schema: Some("public".into()),
            container: None,
            source: None,
        };

        let manifest = WorkspaceSessionManifest {
            version: 1,
            active_index: Some(0),
            tabs: vec![WorkspaceTab {
                id: Uuid::new_v4().to_string(),
                tab_kind: "FileBacked".to_string(),
                language: "sql".to_string(),
                exec_ctx,
                scratch_path: None,
                shadow_path: None,
                file_path: Some(file_path.clone()),
                title: "my-script.sql".to_string(),
                position: 0,
                is_pinned: false,
            }],
        };

        repo.save_workspace_session(&manifest).expect("save");

        let restored = repo.restore_session(&store).expect("restore");
        let restored = restored.expect("should have a session");

        assert_eq!(restored.tabs.len(), 1);
        let tab = &restored.tabs[0];
        assert_eq!(tab.tab_kind, "FileBacked");
        assert!(tab.file_path.is_some(), "file_path must round-trip");
        assert_eq!(tab.file_path.as_ref().unwrap(), &file_path);

        // Verify exec_ctx round-tripped correctly.
        let exec_ctx_restored: dbflux_core::ExecutionContext =
            serde_json::from_str(&tab.exec_ctx_json).expect("exec_ctx_json must deserialize");
        assert_eq!(
            exec_ctx_restored.connection_id,
            Some(Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap())
        );
        assert_eq!(exec_ctx_restored.database.as_deref(), Some("testdb"));
        assert_eq!(exec_ctx_restored.schema.as_deref(), Some("public"));

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&artifact_root);
    }

    #[test]
    fn exec_context_roundtrip_in_restore_payload() {
        // Verifies that the full ExecutionContext survives through the JSON payload.
        let path = temp_db("exec_ctx");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let arc_conn = Arc::new(conn);
        let repo = SessionRepository::new(arc_conn.clone());

        // Insert a connection profile so the exec_ctx FK is valid.
        let profile_id = Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap();
        let profile = ConnectionProfileDto::new(profile_id, "Test Profile".to_string());
        let profile_repo = ConnectionProfileRepository::new(arc_conn.clone());
        profile_repo.insert(&profile).expect("insert profile");

        let exec_ctx = dbflux_core::ExecutionContext {
            connection_id: Some(profile_id),
            database: Some("analytics".into()),
            schema: Some("metrics".into()),
            container: Some("events".into()),
            source: None,
        };

        let manifest = WorkspaceSessionManifest {
            version: 1,
            active_index: Some(0),
            tabs: vec![WorkspaceTab {
                id: Uuid::new_v4().to_string(),
                tab_kind: "Scratch".to_string(),
                language: "sql".to_string(),
                exec_ctx,
                scratch_path: Some(PathBuf::from("/tmp/scratch-exec-ctx.sql")),
                shadow_path: None,
                file_path: None,
                title: "Query with context".to_string(),
                position: 0,
                is_pinned: false,
            }],
        };

        repo.save_workspace_session(&manifest).expect("save");

        // Restore and verify exec_ctx persisted — use the same Arc'd connection.
        let artifact_root = std::env::temp_dir().join(format!(
            "dbflux_test_exec_ctx2_{}_{}",
            std::process::id(),
            Uuid::new_v4()
        ));
        let store = ArtifactStore::for_root(artifact_root.clone()).expect("store");

        let restored = repo.restore_session(&store).expect("restore");
        let restored = restored.expect("should have a session");

        assert_eq!(restored.tabs.len(), 1);
        let tab = &restored.tabs[0];

        let restored_ctx: dbflux_core::ExecutionContext =
            serde_json::from_str(&tab.exec_ctx_json).expect("must deserialize");
        assert_eq!(
            restored_ctx.connection_id,
            Some(Uuid::parse_str("11111111-1111-1111-1111-111111111111").unwrap())
        );
        assert_eq!(restored_ctx.database.as_deref(), Some("analytics"));
        assert_eq!(restored_ctx.schema.as_deref(), Some("metrics"));
        assert_eq!(restored_ctx.container.as_deref(), Some("events"));

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&artifact_root);
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn cloudwatch_exec_context_roundtrips_per_document() {
        let path = temp_db("cloudwatch_exec_ctx");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let arc_conn = Arc::new(conn);
        let repo = SessionRepository::new(arc_conn.clone());

        let profile_id = Uuid::parse_str("22222222-2222-2222-2222-222222222222").unwrap();
        let profile = ConnectionProfileDto::new(profile_id, "CloudWatch Profile".to_string());
        let profile_repo = ConnectionProfileRepository::new(arc_conn.clone());
        profile_repo.insert(&profile).expect("insert profile");

        let manifest = WorkspaceSessionManifest {
            version: 1,
            active_index: Some(1),
            tabs: vec![
                WorkspaceTab {
                    id: "cw-1".to_string(),
                    tab_kind: "Scratch".to_string(),
                    language: "sql".to_string(),
                    exec_ctx: dbflux_core::ExecutionContext {
                        connection_id: Some(profile_id),
                        database: Some("logs".into()),
                        schema: None,
                        container: None,
                        source: Some(dbflux_core::ExecutionSourceContext::CollectionWindow {
                            targets: vec!["/aws/lambda/app".into()],
                            start_ms: 10,
                            end_ms: 20,
                            query_mode: Some("cwli".into()),
                        }),
                    },
                    scratch_path: Some(PathBuf::from("/tmp/cloudwatch-1.sql")),
                    shadow_path: None,
                    file_path: None,
                    title: "CloudWatch One".to_string(),
                    position: 0,
                    is_pinned: false,
                },
                WorkspaceTab {
                    id: "cw-2".to_string(),
                    tab_kind: "Scratch".to_string(),
                    language: "sql".to_string(),
                    exec_ctx: dbflux_core::ExecutionContext {
                        connection_id: Some(profile_id),
                        database: Some("logs".into()),
                        schema: None,
                        container: None,
                        source: Some(dbflux_core::ExecutionSourceContext::CollectionWindow {
                            targets: vec!["/aws/ecs/api".into(), "/aws/batch/job".into()],
                            start_ms: 30,
                            end_ms: 40,
                            query_mode: Some("cwli".into()),
                        }),
                    },
                    scratch_path: Some(PathBuf::from("/tmp/cloudwatch-2.sql")),
                    shadow_path: None,
                    file_path: None,
                    title: "CloudWatch Two".to_string(),
                    position: 1,
                    is_pinned: false,
                },
            ],
        };

        repo.save_workspace_session(&manifest).expect("save");

        let artifact_root = std::env::temp_dir().join(format!(
            "dbflux_test_cloudwatch_exec_ctx_{}_{}",
            std::process::id(),
            Uuid::new_v4()
        ));
        let store = ArtifactStore::for_root(artifact_root.clone()).expect("store");

        let restored = repo
            .restore_session(&store)
            .expect("restore")
            .expect("session");
        assert_eq!(restored.tabs.len(), 2);

        let restored_contexts = restored
            .tabs
            .iter()
            .map(|tab| {
                serde_json::from_str::<dbflux_core::ExecutionContext>(&tab.exec_ctx_json)
                    .expect("exec ctx json")
            })
            .collect::<Vec<_>>();

        match &restored_contexts[0].source {
            Some(dbflux_core::ExecutionSourceContext::CollectionWindow {
                targets,
                start_ms,
                end_ms,
                query_mode,
            }) => {
                assert_eq!(targets, &vec!["/aws/lambda/app".to_string()]);
                assert_eq!((*start_ms, *end_ms), (10, 20));
                assert_eq!(query_mode.as_deref(), Some("cwli"));
            }
            other => panic!("unexpected first source: {other:?}"),
        }

        match &restored_contexts[1].source {
            Some(dbflux_core::ExecutionSourceContext::CollectionWindow {
                targets,
                start_ms,
                end_ms,
                query_mode,
            }) => {
                assert_eq!(
                    targets,
                    &vec!["/aws/ecs/api".to_string(), "/aws/batch/job".to_string()]
                );
                assert_eq!((*start_ms, *end_ms), (30, 40));
                assert_eq!(query_mode.as_deref(), Some("cwli"));
            }
            other => panic!("unexpected second source: {other:?}"),
        }

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&artifact_root);
    }

    #[test]
    fn restore_prefers_exec_ctx_json_over_legacy_columns() {
        let path = temp_db("cloudwatch_exec_ctx_json_backfill");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let arc_conn = Arc::new(conn);
        let repo = SessionRepository::new(arc_conn.clone());

        let profile_id = Uuid::parse_str("33333333-3333-3333-3333-333333333333").unwrap();
        let profile = ConnectionProfileDto::new(profile_id, "CloudWatch Profile".to_string());
        let profile_repo = ConnectionProfileRepository::new(arc_conn.clone());
        profile_repo.insert(&profile).expect("insert profile");

        repo.upsert(&SessionDto {
            id: "workspace-json".to_string(),
            name: "workspace".to_string(),
            kind: "workspace".to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
            updated_at: chrono::Utc::now().to_rfc3339(),
            last_opened_at: chrono::Utc::now().to_rfc3339(),
            is_last_active: true,
        })
        .expect("upsert session");

        let exec_ctx_json = serde_json::to_string(&dbflux_core::ExecutionContext {
            connection_id: Some(profile_id),
            database: Some("logs".into()),
            schema: None,
            container: None,
            source: Some(dbflux_core::ExecutionSourceContext::CollectionWindow {
                targets: vec!["/aws/json/preferred".into()],
                start_ms: 111,
                end_ms: 222,
                query_mode: Some("cwli".into()),
            }),
        })
        .expect("serialize exec ctx");

        arc_conn
            .execute(
                r#"
                INSERT INTO st_session_tabs (
                    id, session_id, tab_kind, title, position, is_pinned,
                    scratch_file_path, shadow_file_path, language, file_path,
                    exec_ctx_connection_id, exec_ctx_database, exec_ctx_schema, exec_ctx_container,
                    exec_ctx_json, created_at, updated_at
                ) VALUES (
                    ?1, ?2, 'Scratch', 'CloudWatch', 0, 0,
                    ?3, NULL, 'sql', NULL,
                    ?4, 'legacy-db', 'legacy-schema', 'legacy-container',
                    ?5, datetime('now'), datetime('now')
                )
                "#,
                params![
                    "tab-json",
                    "workspace-json",
                    "/tmp/cloudwatch-json.sql",
                    profile_id.to_string(),
                    exec_ctx_json,
                ],
            )
            .expect("insert tab");

        let artifact_root = std::env::temp_dir().join(format!(
            "dbflux_test_cloudwatch_json_restore_{}_{}",
            std::process::id(),
            Uuid::new_v4()
        ));
        let store = ArtifactStore::for_root(artifact_root.clone()).expect("store");

        let restored = repo
            .restore_session(&store)
            .expect("restore")
            .expect("session");
        let restored_ctx: dbflux_core::ExecutionContext =
            serde_json::from_str(&restored.tabs[0].exec_ctx_json).expect("deserialize exec ctx");

        assert_eq!(restored_ctx.database.as_deref(), Some("logs"));
        assert!(restored_ctx.schema.is_none());
        assert!(restored_ctx.container.is_none());

        match restored_ctx.source {
            Some(dbflux_core::ExecutionSourceContext::CollectionWindow {
                targets,
                start_ms,
                end_ms,
                query_mode,
            }) => {
                assert_eq!(targets, vec!["/aws/json/preferred".to_string()]);
                assert_eq!((start_ms, end_ms), (111, 222));
                assert_eq!(query_mode.as_deref(), Some("cwli"));
            }
            other => panic!("unexpected restored source: {other:?}"),
        }

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&artifact_root);
    }

    #[test]
    fn active_index_persisted_and_restored() {
        // Verifies that active_index is stored on the session row and restored correctly.
        let path = temp_db("active_idx");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SessionRepository::new(Arc::new(conn));

        let manifest = WorkspaceSessionManifest {
            version: 1,
            active_index: Some(2),
            tabs: vec![
                WorkspaceTab {
                    id: "tab-0".to_string(),
                    tab_kind: "Scratch".to_string(),
                    language: "sql".to_string(),
                    exec_ctx: dbflux_core::ExecutionContext::default(),
                    scratch_path: Some(PathBuf::from("/tmp/tab0.sql")),
                    shadow_path: None,
                    file_path: None,
                    title: "Query 0".to_string(),
                    position: 0,
                    is_pinned: false,
                },
                WorkspaceTab {
                    id: "tab-1".to_string(),
                    tab_kind: "Scratch".to_string(),
                    language: "sql".to_string(),
                    exec_ctx: dbflux_core::ExecutionContext::default(),
                    scratch_path: Some(PathBuf::from("/tmp/tab1.sql")),
                    shadow_path: None,
                    file_path: None,
                    title: "Query 1".to_string(),
                    position: 1,
                    is_pinned: false,
                },
                WorkspaceTab {
                    id: "tab-2".to_string(),
                    tab_kind: "Scratch".to_string(),
                    language: "sql".to_string(),
                    exec_ctx: dbflux_core::ExecutionContext::default(),
                    scratch_path: Some(PathBuf::from("/tmp/tab2.sql")),
                    shadow_path: None,
                    file_path: None,
                    title: "Query 2 — active".to_string(),
                    position: 2,
                    is_pinned: false,
                },
            ],
        };

        repo.save_workspace_session(&manifest).expect("save");

        // Restore and verify active_index
        let artifact_root = std::env::temp_dir().join(format!(
            "dbflux_test_active_idx_{}_{}",
            std::process::id(),
            Uuid::new_v4()
        ));
        let store = ArtifactStore::for_root(artifact_root.clone()).expect("store");

        let restored = repo.restore_session(&store).expect("restore");
        let restored = restored.expect("should have a session");

        assert_eq!(
            restored.active_index,
            Some(2),
            "active_index must be restored"
        );

        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_dir_all(&artifact_root);
    }

    #[test]
    fn repeated_saves_do_not_create_duplicate_st_sessions() {
        // Verifies that repeated save_workspace_session calls reuse the same
        // session row rather than accumulating new rows.
        let path = temp_db("repeat_save");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migration should run");
        #[allow(clippy::arc_with_non_send_sync)]
        let repo = SessionRepository::new(Arc::new(conn));

        for i in 0..3 {
            let manifest = WorkspaceSessionManifest {
                version: 1,
                active_index: Some(0),
                tabs: vec![WorkspaceTab {
                    id: format!("tab-save-{}", i),
                    tab_kind: "Scratch".to_string(),
                    language: "sql".to_string(),
                    exec_ctx: dbflux_core::ExecutionContext::default(),
                    scratch_path: Some(PathBuf::from(format!("/tmp/scratch-save-{}.sql", i))),
                    shadow_path: None,
                    file_path: None,
                    title: format!("Save {}", i),
                    position: 0,
                    is_pinned: false,
                }],
            };

            repo.save_workspace_session(&manifest)
                .expect("save session");
        }

        // After 3 saves, there should still be exactly 1 session.
        let all = repo.all().expect("list st_sessions");
        assert_eq!(
            all.len(),
            1,
            "repeated saves must not create duplicate st_sessions — got {}",
            all.len()
        );

        // And the session should still be active.
        assert!(
            all[0].is_last_active,
            "workspace session must remain active"
        );

        // And get_full_session should work.
        let full = repo
            .get_full_session(&all[0].id)
            .expect("get full session")
            .expect("session exists");
        assert_eq!(full.tabs.len(), 1, "latest tab must be present");
        assert_eq!(
            full.tabs[0].title, "Save 2",
            "latest tab must be from last save"
        );
    }
}
