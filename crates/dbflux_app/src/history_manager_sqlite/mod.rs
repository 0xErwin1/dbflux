//! Repository-backed history manager using `dbflux.db`.
//!
//! This replaces the JSON-based `HistoryStore` with SQLite-backed storage
//! while preserving the same external interface.

use dbflux_core::chrono::{DateTime, NaiveDateTime, Utc};
use dbflux_core::{HistoryEntry, SavedQuery};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::error::StorageError;
use dbflux_storage::repositories::state::query_history::QueryHistoryRepository;
use dbflux_storage::repositories::state::recent_items::RecentItemDto;
use dbflux_storage::repositories::state::recent_items::RecentItemsRepository;
use dbflux_storage::repositories::state::saved_queries::SavedQueriesRepository;
use log::{error, info};
use std::path::PathBuf;
use std::time::Duration;
use uuid::Uuid;

/// Re-export for backwards compatibility.
pub type RecentFile = dbflux_core::RecentFile;

/// Repository-backed history manager.
pub struct HistoryManager {
    history_repo: QueryHistoryRepository,
    saved_queries_repo: SavedQueriesRepository,
    recent_items_repo: RecentItemsRepository,
    // Cached in-memory entries for fast reads
    history_entries: Vec<HistoryEntry>,
    saved_queries: Vec<SavedQuery>,
    /// Counts the changes of `saved_queries`, so an older read is not adopted.
    saved_queries_revision: u64,
    database_path: PathBuf,
    recent_files: Vec<RecentFile>,
    max_history_entries: usize,
}

const MAX_SAVED_QUERIES: usize = 500;

impl HistoryManager {
    /// Creates a manager backed by `dbflux.db` repositories.
    ///
    /// If initialization fails (e.g., fresh DB), falls back to empty state.
    pub fn new(runtime: &StorageRuntime) -> Self {
        let history_repo = runtime.query_history();
        let saved_queries_repo = runtime.saved_queries();
        let recent_items_repo = runtime.recent_items();

        let history_entries = Self::load_history(&history_repo);
        let saved_queries = read_saved_queries(&saved_queries_repo).unwrap_or_else(|e| {
            log::warn!("Failed to load saved queries from dbflux.db: {}", e);
            Vec::new()
        });
        let recent_files = Self::load_recent_files(&recent_items_repo);

        info!(
            "Loaded {} history entries, {} saved queries, {} recent files from dbflux.db",
            history_entries.len(),
            saved_queries.len(),
            recent_files.len()
        );

        Self {
            history_repo,
            saved_queries_repo,
            recent_items_repo,
            history_entries,
            saved_queries,
            saved_queries_revision: 0,
            database_path: runtime.dbflux_db_path().to_path_buf(),
            recent_files,
            max_history_entries: 1000,
        }
    }

    pub fn set_max_entries(&mut self, max: usize) {
        self.max_history_entries = max.max(10);
    }

    pub fn entries(&self) -> &[HistoryEntry] {
        &self.history_entries
    }

    pub fn add(&mut self, entry: HistoryEntry) {
        let dto = query_history_dto_from_entry(&entry);
        self.history_entries.insert(0, entry);

        const MAX_IN_MEMORY: usize = 500;
        if self.history_entries.len() > MAX_IN_MEMORY {
            self.history_entries.truncate(MAX_IN_MEMORY);
        }

        if let Err(e) = self.history_repo.add(&dto) {
            error!("Failed to save history entry: {:?}", e);
        }
    }

    pub fn toggle_favorite(&mut self, id: Uuid) -> bool {
        if let Some(entry) = self.history_entries.iter_mut().find(|e| e.id == id) {
            entry.is_favorite = !entry.is_favorite;
        }

        if let Ok(new_state) = self.history_repo.toggle_favorite(&id.to_string()) {
            if let Some(entry) = self.history_entries.iter_mut().find(|e| e.id == id) {
                entry.is_favorite = new_state;
            }
            return new_state;
        }
        false
    }

    pub fn remove(&mut self, id: Uuid) {
        self.history_entries.retain(|e| e.id != id);
        if let Err(e) = self.history_repo.remove(&id.to_string()) {
            error!("Failed to remove history entry: {:?}", e);
        }
    }

    // --- Saved Queries ---
    //
    // The cache changes only after the row was written, so what it lists is
    // what is stored.

    pub fn add_saved_query(&mut self, query: SavedQuery) -> Result<(), StorageError> {
        self.saved_queries_repo
            .insert(&saved_query_dto_from_query(&query))?;
        self.saved_queries_revision += 1;

        self.saved_queries.insert(0, query);
        self.saved_queries.truncate(MAX_SAVED_QUERIES);
        Ok(())
    }

    pub fn remove_saved_query(&mut self, id: Uuid) -> Result<(), StorageError> {
        self.saved_queries_repo.delete(&id.to_string())?;
        self.saved_queries_revision += 1;

        self.saved_queries.retain(|e| e.id != id);
        Ok(())
    }

    pub fn set_saved_query_favorite(
        &mut self,
        id: Uuid,
        is_favorite: bool,
    ) -> Result<(), StorageError> {
        self.saved_queries_repo
            .set_favorite(&id.to_string(), is_favorite)?;
        self.change_cached_query(id, |entry| entry.is_favorite = is_favorite);
        Ok(())
    }

    pub fn update_saved_query_last_used(&mut self, id: Uuid) -> Result<(), StorageError> {
        self.saved_queries_repo.touch(&id.to_string())?;
        self.change_cached_query(id, |entry| entry.last_used_at = Utc::now().timestamp());
        Ok(())
    }

    pub fn update_saved_query_sql(&mut self, id: Uuid, sql: &str) -> Result<(), StorageError> {
        self.saved_queries_repo.set_sql(&id.to_string(), sql)?;
        self.change_cached_query(id, |entry| {
            entry.sql = sql.to_string();
            entry.last_used_at = Utc::now().timestamp();
        });
        Ok(())
    }

    pub fn update_saved_query_name(&mut self, id: Uuid, name: &str) -> Result<(), StorageError> {
        self.saved_queries_repo.rename(&id.to_string(), name)?;
        self.change_cached_query(id, |entry| entry.name = name.to_string());
        Ok(())
    }

    fn change_cached_query(&mut self, id: Uuid, change: impl FnOnce(&mut SavedQuery)) {
        self.saved_queries_revision += 1;

        if let Some(entry) = self.saved_queries.iter_mut().find(|e| e.id == id) {
            change(entry);
        }
    }

    pub fn get_saved_query(&self, id: Uuid) -> Option<&SavedQuery> {
        self.saved_queries.iter().find(|e| e.id == id)
    }

    pub fn saved_queries_list(&self) -> &[SavedQuery] {
        &self.saved_queries
    }

    /// What reading the saved queries again needs, to run off the interface
    /// thread. Its result goes to [`Self::apply_saved_queries`].
    pub fn saved_queries_reload(&self) -> SavedQueriesReload {
        SavedQueriesReload {
            path: self.database_path.clone(),
            revision: self.saved_queries_revision,
        }
    }

    /// Adopts `read` unless the cache changed since the read was asked for,
    /// which would make it older than the cache. Returns whether it was
    /// adopted; when not, the caller reads again.
    pub fn apply_saved_queries(&mut self, read: SavedQueriesRead) -> bool {
        if read.revision != self.saved_queries_revision {
            return false;
        }

        self.saved_queries_revision += 1;
        self.saved_queries = read.queries;
        true
    }

    // --- Recent Files (delegated) ---

    pub fn recent_files_entries(&self) -> &[RecentFile] {
        &self.recent_files
    }

    pub fn record_recent_file(&mut self, path: std::path::PathBuf) {
        let path_str = path.to_string_lossy().to_string();
        let stable_id = Uuid::new_v5(&uuid::Uuid::NAMESPACE_DNS, path_str.as_bytes());
        let title = path
            .file_name()
            .map(|s| s.to_string_lossy().to_string())
            .unwrap_or_default();

        self.recent_files.retain(|e| e.path != path);

        self.recent_files.insert(
            0,
            RecentFile {
                path: path.clone(),
                last_opened: Utc::now().timestamp(),
            },
        );

        const MAX_RECENT: usize = 30;
        if self.recent_files.len() > MAX_RECENT {
            self.recent_files.truncate(MAX_RECENT);
        }

        let dto = RecentItemDto::file(stable_id, path_str, title);
        if let Err(e) = self.recent_items_repo.record_access(&dto) {
            error!("Failed to record recent file: {:?}", e);
        }
    }

    pub fn remove_recent_file(&mut self, path: &std::path::PathBuf) {
        let path_str = path.to_string_lossy().to_string();
        let stable_id = Uuid::new_v5(&uuid::Uuid::NAMESPACE_DNS, path_str.as_bytes());
        self.recent_files.retain(|e| &e.path != path);
        if let Err(e) = self.recent_items_repo.remove(&stable_id.to_string()) {
            error!("Failed to remove recent file from repo: {:?}", e);
        }
    }

    // --- Helpers ---

    fn load_history(repo: &QueryHistoryRepository) -> Vec<HistoryEntry> {
        match repo.recent(500) {
            Ok(entries) => entries
                .into_iter()
                .map(|dto| {
                    let id = Uuid::parse_str(&dto.id).unwrap_or_else(|_| Uuid::new_v4());
                    let duration = dto.duration_ms.map(|ms| Duration::from_millis(ms as u64));
                    let timestamp = parse_stored_timestamp(&dto.executed_at);
                    HistoryEntry {
                        id,
                        sql: dto.query_text,
                        timestamp,
                        database: dto.database_name,
                        connection_name: dto.connection_profile_id,
                        execution_time_ms: duration.map(|d| d.as_millis() as u64).unwrap_or(0),
                        row_count: dto.row_count.map(|n| n as usize),
                        is_favorite: dto.is_favorite,
                    }
                })
                .collect(),
            Err(e) => {
                log::warn!("Failed to load history from dbflux.db: {}", e);
                Vec::new()
            }
        }
    }

    fn load_recent_files(repo: &RecentItemsRepository) -> Vec<RecentFile> {
        match repo.all() {
            Ok(entries) => entries
                .into_iter()
                .filter_map(|dto| {
                    let path = dto.path.as_ref().map(std::path::PathBuf::from)?;
                    if path.as_os_str().is_empty() {
                        return None;
                    }
                    Some(RecentFile {
                        path,
                        last_opened: parse_stored_timestamp(&dto.accessed_at),
                    })
                })
                .collect(),
            Err(e) => {
                log::warn!("Failed to load recent files from dbflux.db: {}", e);
                Vec::new()
            }
        }
    }
}

/// A pending read of the saved queries; see
/// [`HistoryManager::saved_queries_reload`].
pub struct SavedQueriesReload {
    path: PathBuf,
    revision: u64,
}

impl SavedQueriesReload {
    pub fn read(&self) -> Result<SavedQueriesRead, StorageError> {
        let repo = SavedQueriesRepository::open(&self.path)?;

        Ok(SavedQueriesRead {
            queries: read_saved_queries(&repo)?,
            revision: self.revision,
        })
    }
}

/// The saved queries as a [`SavedQueriesReload`] found them.
pub struct SavedQueriesRead {
    queries: Vec<SavedQuery>,
    revision: u64,
}

/// The stored queries. A row whose id is not a UUID is left out and stays as
/// it is: under an id made up here, every write to it would miss the row.
fn read_saved_queries(repo: &SavedQueriesRepository) -> Result<Vec<SavedQuery>, StorageError> {
    let queries = repo
        .all()?
        .into_iter()
        .filter_map(|dto| {
            let Ok(id) = Uuid::parse_str(&dto.id) else {
                log::warn!(
                    "saved query {:?} is not listed: its id is not a UUID",
                    dto.id
                );
                return None;
            };

            Some(SavedQuery {
                id,
                name: dto.name,
                sql: dto.sql,
                is_favorite: dto.is_favorite,
                connection_id: dto
                    .connection_id
                    .as_ref()
                    .and_then(|s| Uuid::parse_str(s).ok()),
                created_at: parse_stored_timestamp(&dto.created_at),
                last_used_at: parse_stored_timestamp(&dto.last_used_at),
            })
        })
        .collect();

    Ok(queries)
}

/// Parses a stored timestamp to a Unix timestamp. Rows hold either RFC 3339 or
/// the form SQLite's `datetime('now')` writes, which is UTC without an offset.
/// Falls back to the current time if neither matches.
fn parse_stored_timestamp(stored: &str) -> i64 {
    DateTime::parse_from_rfc3339(stored)
        .map(|date_time| date_time.timestamp())
        .or_else(|_| {
            NaiveDateTime::parse_from_str(stored, "%Y-%m-%d %H:%M:%S")
                .map(|date_time| date_time.and_utc().timestamp())
        })
        .unwrap_or_else(|_| Utc::now().timestamp())
}

/// Converts a Unix timestamp (i64) to an RFC3339 string.
fn chrono_utc_to_rfc3339(timestamp: i64) -> String {
    use std::time::UNIX_EPOCH;
    let duration = UNIX_EPOCH + std::time::Duration::from_secs(timestamp.max(0) as u64);
    DateTime::<Utc>::from(duration).to_rfc3339()
}

fn query_history_dto_from_entry(
    entry: &HistoryEntry,
) -> dbflux_storage::repositories::state::query_history::QueryHistoryDto {
    dbflux_storage::repositories::state::query_history::QueryHistoryDto {
        id: entry.id.to_string(),
        connection_profile_id: None,
        driver_id: None,
        database_name: entry.database.clone(),
        query_text: entry.sql.clone(),
        query_kind: "select".to_string(),
        executed_at: Utc::now().to_rfc3339(),
        duration_ms: Some(entry.execution_time_ms as i64),
        succeeded: true,
        error_summary: None,
        row_count: entry.row_count.map(|n| n as i64),
        is_favorite: entry.is_favorite,
    }
}

fn saved_query_dto_from_query(
    query: &SavedQuery,
) -> dbflux_storage::repositories::state::saved_queries::SavedQueryDto {
    dbflux_storage::repositories::state::saved_queries::SavedQueryDto {
        id: query.id.to_string(),
        folder_id: None,
        name: query.name.clone(),
        sql: query.sql.clone(),
        is_favorite: query.is_favorite,
        connection_id: query.connection_id.map(|u| u.to_string()),
        created_at: chrono_utc_to_rfc3339(query.created_at),
        last_used_at: chrono_utc_to_rfc3339(query.last_used_at),
    }
}

#[cfg(test)]
mod tests;
