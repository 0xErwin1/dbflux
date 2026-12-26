//! Repository for audit events in the unified database.
//!
//! Uses the `aud_audit_events` table from the unified schema.

mod append;
mod purge;
mod query;
mod retry;
#[cfg(test)]
mod tests;

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use rusqlite::Connection;
use serde::{Deserialize, Serialize};

use crate::error::{RepositoryError, StorageError};
use crate::migrations::aud_schema;
use crate::paths;
use crate::repositories::audit_chain::{
    self, ChainHead, ChainVerification, ChainVerifyError, verify_chain_rows,
};
use crate::repositories::traits::Repository;

pub(crate) use append::insert_event;
pub use append::refuse_reserved_action;
pub use query::{AuditAggregateParams, AuditGroupColumn};
pub(crate) use retry::{DEFAULT_WRITE_DEADLINE, UNBOUNDED_WRITE_WAIT, retry_while_locked};

/// Extended DTO for audit events stored in the unified database.
///
/// This extends the legacy MCP-only schema with the full RF-050/RF-051 fields.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEventDto {
    pub id: i64,
    // Legacy MCP fields (still used)
    pub actor_id: String,
    pub tool_id: String,
    pub decision: String,
    pub reason: Option<String>,
    pub profile_id: Option<String>,
    pub classification: Option<String>,
    pub duration_ms: Option<i64>,
    pub created_at: String,
    pub created_at_epoch_ms: i64,
    // Extended RF-050/RF-051 fields
    pub level: Option<String>,
    pub category: Option<String>,
    pub action: Option<String>,
    pub outcome: Option<String>,
    pub actor_type: Option<String>,
    pub source_id: Option<String>,
    pub summary: Option<String>,
    pub connection_id: Option<String>,
    pub database_name: Option<String>,
    pub driver_id: Option<String>,
    pub object_type: Option<String>,
    pub object_id: Option<String>,
    pub details_json: Option<String>,
    pub error_code: Option<String>,
    pub error_message: Option<String>,
    pub session_id: Option<String>,
    pub correlation_id: Option<String>,
}

impl AuditEventDto {
    pub fn project_legacy_tool_id(action: Option<&str>, tool_id: Option<&str>) -> String {
        match action.filter(|value| !value.is_empty()) {
            Some("mcp_approve_execution") => "approve_execution".to_string(),
            Some("mcp_reject_execution") => "reject_execution".to_string(),
            Some(action) => action.to_string(),
            None => tool_id.unwrap_or_default().to_string(),
        }
    }

    pub fn project_legacy_decision(
        action: Option<&str>,
        outcome: Option<&str>,
        decision: Option<&str>,
    ) -> String {
        match (
            action.filter(|value| !value.is_empty()),
            outcome.filter(|value| !value.is_empty()),
        ) {
            (Some("mcp_approve_execution"), Some("success")) => "allow".to_string(),
            (Some("mcp_reject_execution"), Some("failure")) => "deny".to_string(),
            (_, Some("cancelled")) => "failure".to_string(),
            (_, Some("pending")) => "failure".to_string(),
            (_, Some(outcome)) => outcome.to_string(),
            _ => decision.unwrap_or_default().to_string(),
        }
    }

    pub fn legacy_tool_id(&self) -> String {
        Self::project_legacy_tool_id(self.action.as_deref(), Some(self.tool_id.as_str()))
    }

    pub fn legacy_decision(&self) -> String {
        Self::project_legacy_decision(
            self.action.as_deref(),
            self.outcome.as_deref(),
            Some(self.decision.as_str()),
        )
    }
}

/// An audit event together with its hash-chain columns.
///
/// The chain fields are `None` only for a row that was inserted without them,
/// which verification reports.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChainedAuditEventDto {
    #[serde(flatten)]
    pub event: AuditEventDto,
    pub chain_seq: Option<i64>,
    pub prev_hash: Option<String>,
    pub row_hash: Option<String>,
    /// A chain column holds a value of another storage class than the chain
    /// writes (a BLOB where a hash is text, text where the sequence number is
    /// an integer). The affected fields are `None`; `verify_chain` reports the
    /// row.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub chain_metadata_malformed: bool,
}

/// Input struct for appending an audit event with extended fields.
#[derive(Debug, Clone)]
pub struct AppendAuditEventExtended<'a> {
    pub actor_id: &'a str,
    pub tool_id: &'a str,
    pub decision: &'a str,
    pub reason: Option<&'a str>,
    pub profile_id: Option<&'a str>,
    pub classification: Option<&'a str>,
    pub duration_ms: Option<i64>,
    pub created_at_epoch_ms: i64,
    // Extended fields
    pub level: Option<&'a str>,
    pub category: Option<&'a str>,
    pub action: Option<&'a str>,
    pub outcome: Option<&'a str>,
    pub actor_type: Option<&'a str>,
    pub source_id: Option<&'a str>,
    pub summary: Option<&'a str>,
    pub connection_id: Option<&'a str>,
    pub database_name: Option<&'a str>,
    pub driver_id: Option<&'a str>,
    pub object_type: Option<&'a str>,
    pub object_id: Option<&'a str>,
    pub details_json: Option<&'a str>,
    pub error_code: Option<&'a str>,
    pub error_message: Option<&'a str>,
    pub session_id: Option<&'a str>,
    pub correlation_id: Option<&'a str>,
}

/// Filter for querying audit events.
#[derive(Debug, Clone, Default)]
pub struct AuditQueryFilter {
    pub id: Option<i64>,
    pub actor_id: Option<String>,
    pub tool_id: Option<String>,
    pub decision: Option<String>,
    pub profile_id: Option<String>,
    pub classification: Option<String>,
    pub start_epoch_ms: Option<i64>,
    pub end_epoch_ms: Option<i64>,
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    // Extended filter fields
    pub level: Option<String>,
    /// Filter for multiple severity levels (OR'd together). Takes precedence over `level`.
    pub levels: Option<Vec<String>>,
    pub category: Option<String>,
    pub action: Option<String>,
    /// Filter for multiple categories (OR'd together). Takes precedence over `category`.
    pub categories: Option<Vec<String>>,
    pub source_id: Option<String>,
    pub outcome: Option<String>,
    /// Filter for multiple outcomes (OR'd together). Takes precedence over `outcome`.
    pub outcomes: Option<Vec<String>>,
    pub connection_id: Option<String>,
    pub driver_id: Option<String>,
    pub actor_type: Option<String>,
    pub object_type: Option<String>,
    pub free_text: Option<String>,
    /// Filter by correlation_id to find related events (for audit trails).
    pub correlation_id: Option<String>,
    /// Filter by session_id to find events in the same session.
    pub session_id: Option<String>,
}

/// Input struct for appending an audit event.
#[derive(Debug, Clone)]
pub struct AppendAuditEvent<'a> {
    pub actor_id: &'a str,
    pub tool_id: &'a str,
    pub decision: &'a str,
    pub reason: Option<&'a str>,
    pub profile_id: Option<&'a str>,
    pub classification: Option<&'a str>,
    pub duration_ms: Option<i64>,
    pub created_at_epoch_ms: i64,
}

/// Repository for audit events.
#[derive(Clone)]
pub struct AuditRepository {
    connection: Arc<Mutex<Connection>>,
    write_deadline: Duration,
}

impl AuditRepository {
    /// Creates a new repository with the given connection.
    pub(crate) fn new(connection: Arc<Mutex<Connection>>) -> Self {
        Self {
            connection,
            write_deadline: DEFAULT_WRITE_DEADLINE,
        }
    }

    /// Sets how long one append, purge or clear keeps retrying a database
    /// another connection holds locked before it gives up with an error.
    ///
    /// A write is committed within this time of the call or not at all, so a
    /// caller that bounds the write by a longer time of its own and reports
    /// the action undone when the bound passes never finds the row committed
    /// afterwards. The default is [`DEFAULT_WRITE_DEADLINE`]; a caller that
    /// must outlast a long write in another process raises it.
    pub fn with_write_deadline(mut self, deadline: Duration) -> Self {
        self.write_deadline = deadline;
        self
    }

    fn write_deadline_from_now(&self) -> std::time::Instant {
        std::time::Instant::now() + self.write_deadline
    }

    fn locked_connection(&self) -> Result<MutexGuard<'_, Connection>, RepositoryError> {
        self.connection
            .lock()
            .map_err(|error| RepositoryError::Sqlite {
                source: rusqlite::Error::InvalidParameterName(error.to_string()),
            })
    }
    /// Opens a repository over its own connection to the database at `path`
    /// and creates the `aud_audit_events` table when it does not exist yet.
    ///
    /// The audit log shares the WAL file with [`crate::StorageRuntime`] and
    /// several processes can open it at once, so the connection waits on a
    /// contended database instead of failing with `SQLITE_BUSY`.
    pub fn open_at(path: &Path) -> Result<Self, StorageError> {
        let sqlite_error = |source| StorageError::Sqlite {
            path: path.to_path_buf(),
            source,
        };

        let connection = Connection::open(path).map_err(sqlite_error)?;
        crate::sqlite::checkpoint_to_the_disk(&connection).map_err(sqlite_error)?;

        connection
            .busy_timeout(Duration::from_secs(5))
            .map_err(sqlite_error)?;

        // WAL must be set before any other operation so this connection is
        // compatible with the ones StorageRuntime opens on the same file.
        connection
            .pragma_update(None, "journal_mode", "WAL")
            .map_err(sqlite_error)?;

        aud_schema::create_aud_audit_events(&connection, false).map_err(sqlite_error)?;

        paths::secure_file_permissions(path)?;
        paths::secure_db_sidecars(path)?;

        Ok(Self::new(Arc::new(Mutex::new(connection))))
    }

    /// The head of the hash chain: the last row's sequence number and hash,
    /// or the anchor when no row is left.
    pub fn chain_head(&self) -> Result<ChainHead, RepositoryError> {
        let connection = self.locked_connection()?;

        audit_chain::read_head(&connection)
    }

    /// Verifies the whole hash chain in one read transaction.
    ///
    /// `expected_head` is a head recorded earlier outside the database; only
    /// against it can a truncated tail be detected. It is compared at its own
    /// sequence number, so it covers the rows up to it and nothing appended
    /// afterwards.
    ///
    /// A database file is verified on a connection of its own (WAL snapshot),
    /// so appends through this repository do not wait for a long check.
    pub fn verify_chain(
        &self,
        expected_head: Option<&ChainHead>,
    ) -> Result<ChainVerification, ChainVerifyError> {
        let mut connection = self.locked_connection()?;

        let path = connection
            .path()
            .filter(|path| !path.is_empty())
            .map(std::path::PathBuf::from);

        let Some(path) = path else {
            return verify_chain_rows(&mut connection, expected_head);
        };
        drop(connection);

        let mut reader = Connection::open_with_flags(
            &path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(RepositoryError::from)?;
        crate::sqlite::checkpoint_to_the_disk(&reader).map_err(RepositoryError::from)?;
        reader
            .busy_timeout(Duration::from_secs(5))
            .map_err(RepositoryError::from)?;

        verify_chain_rows(&mut reader, expected_head)
    }

    /// Updates the `log_capture_min_level` column on the singleton `cfg_audit_settings` row.
    ///
    /// This method lives on the audit repository because both tables share the
    /// same `dbflux.db` connection pool, so no additional connection is needed.
    pub fn update_log_capture_min_level(&self, level: &str) -> Result<(), RepositoryError> {
        let connection = self.locked_connection()?;

        connection.execute(
            "UPDATE cfg_audit_settings SET log_capture_min_level = ?1, updated_at = datetime('now') WHERE id = 1",
            rusqlite::params![level],
        )
        .map_err(|source| RepositoryError::Sqlite { source })?;

        Ok(())
    }
}

impl Repository for AuditRepository {
    type Entity = AuditEventDto;
    type Id = i64;

    fn all(&self) -> Result<Vec<Self::Entity>, RepositoryError> {
        self.query(&AuditQueryFilter {
            limit: Some(10000),
            ..Default::default()
        })
    }

    fn find_by_id(&self, id: &Self::Id) -> Result<Option<Self::Entity>, RepositoryError> {
        self.find_by_id(*id)
    }

    fn upsert(&self, _entity: &Self::Entity) -> Result<(), RepositoryError> {
        // Audit events are append-only; upsert is not applicable
        Err(RepositoryError::NotFound(
            "Audit events are append-only and do not support upsert".to_string(),
        ))
    }

    fn delete(&self, _id: &Self::Id) -> Result<(), RepositoryError> {
        // A row removed on its own breaks the hash chain; retention purge and
        // clear are the only deletions, and each records an anchor event.
        Err(RepositoryError::Validation(
            "audit rows are deleted only by purge or clear".to_string(),
        ))
    }
}
