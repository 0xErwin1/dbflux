use std::path::PathBuf;

use thiserror::Error;

use crate::sync_gate::GateReason;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("storage sqlite error for {path}: {source}")]
    Sqlite {
        path: PathBuf,
        source: rusqlite::Error,
    },

    #[error("storage io error for {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },

    #[error("data directory not found — cannot resolve state database path")]
    DataDirUnavailable,

    #[error("storage data error: {0}")]
    Data(String),

    #[error("migration {kind} verification failed: {details}")]
    Migration { kind: String, details: String },

    #[error("synced items cannot be changed now ({reason:?})")]
    SyncGateClosed { reason: GateReason },

    #[error("change tracking is enabled for space {enabled}, not {requested}")]
    TrackingSpaceMismatch { enabled: String, requested: String },

    #[error("change tracking belongs to a newer build (format {found})")]
    TrackingNewerFormat { found: i64 },

    #[error("the saved state of sync belongs to a newer build (format {found})")]
    SyncStateNewerFormat { found: i64 },

    #[error("{collection} is synced with generation {enabled}, not {requested}")]
    TrackingGenerationMismatch {
        collection: &'static str,
        enabled: i64,
        requested: i64,
    },

    #[error("change tracking is off for {collection}")]
    TrackingOff { collection: &'static str },

    #[error("{collection} {id} has a change that has not been synced")]
    UnsyncedChange {
        collection: &'static str,
        id: String,
    },

    #[error("the change of {collection} {id} is no longer current, take a new snapshot")]
    StaleChange {
        collection: &'static str,
        id: String,
    },

    #[error("{collection} {id} is already at version {applied}, not {version}")]
    StaleRemoteVersion {
        collection: &'static str,
        id: String,
        version: i64,
        applied: i64,
    },

    #[error("snippet {holder} already uses the {language} prefix {prefix}, wanted for {id}")]
    SnippetPrefixTaken {
        id: String,
        language: String,
        prefix: String,
        holder: String,
    },

    #[error("snippet {id} is built in and is not synced")]
    BuiltInSnippet { id: String },

    /// A configuration list could not be read at startup. `list` names it
    /// (for example "connection profiles") so the report says what failed.
    #[error("could not read the {list} from storage: {source}")]
    ConfigRead {
        list: &'static str,
        source: Box<StorageError>,
    },
}

/// Error type for repository operations.
#[derive(Debug, Error)]
pub enum RepositoryError {
    #[error("repository sqlite error: {source}")]
    Sqlite { source: rusqlite::Error },

    #[error("entity not found: {0}")]
    NotFound(String),

    #[error("validation error: {0}")]
    Validation(String),

    #[error("serialization error: {source}")]
    Serialization { source: serde_json::Error },
}

impl RepositoryError {
    /// Whether another connection held the database lock for longer than this
    /// connection's busy timeout.
    pub(crate) fn is_lock_contention(&self) -> bool {
        matches!(
            self,
            RepositoryError::Sqlite { source }
                if matches!(
                    source.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
                )
        )
    }
}

impl From<rusqlite::Error> for RepositoryError {
    fn from(source: rusqlite::Error) -> Self {
        RepositoryError::Sqlite { source }
    }
}

impl From<serde_json::Error> for RepositoryError {
    fn from(source: serde_json::Error) -> Self {
        RepositoryError::Serialization { source }
    }
}

impl StorageError {
    /// Wraps this error with the name of the configuration list being read.
    pub fn reading(self, list: &'static str) -> Self {
        StorageError::ConfigRead {
            list,
            source: Box::new(self),
        }
    }

    /// Returns the inner `rusqlite::Error` if this is a `Sqlite` variant, otherwise `None`.
    pub fn into_sqlite_error(self) -> Option<rusqlite::Error> {
        match self {
            StorageError::Sqlite { source, .. } => Some(source),
            _ => None,
        }
    }
}

impl From<rusqlite::Error> for StorageError {
    fn from(source: rusqlite::Error) -> Self {
        StorageError::Sqlite {
            path: PathBuf::from("<unknown>"),
            source,
        }
    }
}

impl From<StorageError> for dbflux_core::DbError {
    fn from(err: StorageError) -> Self {
        match err {
            StorageError::Sqlite { source, .. } => {
                dbflux_core::DbError::query_failed(source.to_string())
            }
            StorageError::Io { source, .. } => dbflux_core::DbError::IoError(source),
            StorageError::DataDirUnavailable => {
                dbflux_core::DbError::InvalidProfile("data directory not available".to_string())
            }
            StorageError::Data(msg) => dbflux_core::DbError::InvalidProfile(msg),
            StorageError::Migration { kind, details } => dbflux_core::DbError::InvalidProfile(
                format!("migration {} failed: {}", kind, details),
            ),
            tracking @ (StorageError::SyncGateClosed { .. }
            | StorageError::TrackingSpaceMismatch { .. }
            | StorageError::TrackingNewerFormat { .. }
            | StorageError::SyncStateNewerFormat { .. }
            | StorageError::TrackingGenerationMismatch { .. }
            | StorageError::TrackingOff { .. }
            | StorageError::UnsyncedChange { .. }
            | StorageError::StaleChange { .. }
            | StorageError::StaleRemoteVersion { .. }
            | StorageError::SnippetPrefixTaken { .. }
            | StorageError::BuiltInSnippet { .. }) => {
                dbflux_core::DbError::InvalidProfile(tracking.to_string())
            }
            config_read @ StorageError::ConfigRead { .. } => {
                dbflux_core::DbError::InvalidProfile(config_read.to_string())
            }
        }
    }
}

impl From<RepositoryError> for StorageError {
    fn from(err: RepositoryError) -> Self {
        match err {
            RepositoryError::Sqlite { source } => StorageError::Sqlite {
                path: PathBuf::from("<unknown>"),
                source,
            },
            RepositoryError::NotFound(msg) => StorageError::Data(msg),
            RepositoryError::Validation(msg) => StorageError::Data(msg),
            RepositoryError::Serialization { source } => {
                StorageError::Data(format!("serialization error: {}", source))
            }
        }
    }
}
