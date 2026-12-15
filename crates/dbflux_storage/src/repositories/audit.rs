//! Repository for audit events in the unified database.
//!
//! Uses the `aud_audit_events` table from the unified schema.

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use rusqlite::{Connection, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::error::{RepositoryError, StorageError};
use crate::migrations::aud_schema;
use crate::paths;
use crate::repositories::audit_chain::{
    self, ChainHead, ChainVerification, ChainVerifyError, verify_chain_rows,
};
use crate::repositories::traits::Repository;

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
}

impl AuditRepository {
    fn canonical_tool_alias(tool_id: &str) -> Option<&'static str> {
        match tool_id {
            "approve_execution" => Some("mcp_approve_execution"),
            "reject_execution" => Some("mcp_reject_execution"),
            "mcp_approve_execution" => Some("approve_execution"),
            "mcp_reject_execution" => Some("reject_execution"),
            _ => None,
        }
    }

    fn canonical_decision_alias(decision: &str) -> Option<&'static str> {
        match decision {
            "allow" => Some("success"),
            "success" => Some("allow"),
            "deny" => Some("failure"),
            "failure" => Some("deny"),
            _ => None,
        }
    }

    fn build_where_clause(filter: &AuditQueryFilter) -> (String, Vec<Box<dyn rusqlite::ToSql>>) {
        let mut conditions: Vec<String> = Vec::new();
        let mut values: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();

        if let Some(id) = filter.id {
            conditions.push("id = ?".to_string());
            values.push(Box::new(id));
        }

        if let Some(ref actor_id) = filter.actor_id {
            conditions.push("actor_id = ?".to_string());
            values.push(Box::new(actor_id.clone()));
        }

        if let Some(ref tool_id) = filter.tool_id {
            if let Some(alias) = Self::canonical_tool_alias(tool_id) {
                conditions
                    .push("(tool_id = ? OR action = ? OR tool_id = ? OR action = ?)".to_string());
                values.push(Box::new(tool_id.clone()));
                values.push(Box::new(tool_id.clone()));
                values.push(Box::new(alias.to_string()));
                values.push(Box::new(alias.to_string()));
            } else {
                conditions.push("(tool_id = ? OR action = ?)".to_string());
                values.push(Box::new(tool_id.clone()));
                values.push(Box::new(tool_id.clone()));
            }
        }

        if let Some(ref decision) = filter.decision {
            if decision == "deny" {
                conditions.push(
                    "(decision = ? OR ((decision = ? OR outcome = ?) AND (COALESCE(tool_id, '') IN (?, ?) OR COALESCE(action, '') IN (?, ?))))".to_string(),
                );
                values.push(Box::new(decision.clone()));
                values.push(Box::new("failure".to_string()));
                values.push(Box::new("failure".to_string()));
                values.push(Box::new("reject_execution".to_string()));
                values.push(Box::new("mcp_reject_execution".to_string()));
                values.push(Box::new("reject_execution".to_string()));
                values.push(Box::new("mcp_reject_execution".to_string()));
            } else if decision == "allow" {
                conditions.push(
                    "(decision = ? OR ((outcome = ? OR decision = ?) AND (COALESCE(tool_id, '') IN (?, ?) OR COALESCE(action, '') IN (?, ?))))".to_string(),
                );
                values.push(Box::new(decision.clone()));
                values.push(Box::new("success".to_string()));
                values.push(Box::new("success".to_string()));
                values.push(Box::new("approve_execution".to_string()));
                values.push(Box::new("mcp_approve_execution".to_string()));
                values.push(Box::new("approve_execution".to_string()));
                values.push(Box::new("mcp_approve_execution".to_string()));
            } else if decision == "failure" {
                conditions.push(
                    "(decision = ? OR (outcome = ? AND COALESCE(tool_id, '') NOT IN (?, ?) AND COALESCE(action, '') NOT IN (?, ?)))".to_string(),
                );
                values.push(Box::new(decision.clone()));
                values.push(Box::new(decision.clone()));
                values.push(Box::new("reject_execution".to_string()));
                values.push(Box::new("mcp_reject_execution".to_string()));
                values.push(Box::new("reject_execution".to_string()));
                values.push(Box::new("mcp_reject_execution".to_string()));
            } else if let Some(alias) = Self::canonical_decision_alias(decision) {
                conditions.push(
                    "(decision = ? OR outcome = ? OR decision = ? OR outcome = ?)".to_string(),
                );
                values.push(Box::new(decision.clone()));
                values.push(Box::new(decision.clone()));
                values.push(Box::new(alias.to_string()));
                values.push(Box::new(alias.to_string()));
            } else {
                conditions.push("(decision = ? OR outcome = ?)".to_string());
                values.push(Box::new(decision.clone()));
                values.push(Box::new(decision.clone()));
            }
        }

        if let Some(ref profile_id) = filter.profile_id {
            conditions.push("profile_id = ?".to_string());
            values.push(Box::new(profile_id.clone()));
        }

        if let Some(ref classification) = filter.classification {
            conditions.push("classification = ?".to_string());
            values.push(Box::new(classification.clone()));
        }

        if let Some(start) = filter.start_epoch_ms {
            conditions.push("created_at_epoch_ms >= ?".to_string());
            values.push(Box::new(start));
        }

        if let Some(end) = filter.end_epoch_ms {
            conditions.push("created_at_epoch_ms <= ?".to_string());
            values.push(Box::new(end));
        }

        if let Some(ref levels) = filter.levels
            && !levels.is_empty()
        {
            let placeholders: Vec<String> = levels.iter().map(|_| "?".to_string()).collect();
            conditions.push(format!("level IN ({})", placeholders.join(", ")));
            for level in levels {
                values.push(Box::new(level.clone()));
            }
        } else if let Some(ref level) = filter.level {
            conditions.push("level = ?".to_string());
            values.push(Box::new(level.clone()));
        }

        if let Some(ref action) = filter.action {
            conditions.push("action = ?".to_string());
            values.push(Box::new(action.clone()));
        }

        if let Some(ref categories) = filter.categories
            && !categories.is_empty()
        {
            let placeholders: Vec<String> = categories.iter().map(|_| "?".to_string()).collect();
            conditions.push(format!("category IN ({})", placeholders.join(", ")));
            for category in categories {
                values.push(Box::new(category.clone()));
            }
        } else if let Some(ref category) = filter.category {
            conditions.push("category = ?".to_string());
            values.push(Box::new(category.clone()));
        }

        if let Some(ref source_id) = filter.source_id {
            conditions.push("source_id = ?".to_string());
            values.push(Box::new(source_id.clone()));
        }

        if let Some(ref outcomes) = filter.outcomes
            && !outcomes.is_empty()
        {
            let placeholders: Vec<String> = outcomes.iter().map(|_| "?".to_string()).collect();
            conditions.push(format!("outcome IN ({})", placeholders.join(", ")));
            for outcome in outcomes {
                values.push(Box::new(outcome.clone()));
            }
        } else if let Some(ref outcome) = filter.outcome {
            conditions.push("outcome = ?".to_string());
            values.push(Box::new(outcome.clone()));
        }

        if let Some(ref connection_id) = filter.connection_id {
            conditions.push("connection_id = ?".to_string());
            values.push(Box::new(connection_id.clone()));
        }

        if let Some(ref driver_id) = filter.driver_id {
            conditions.push("driver_id = ?".to_string());
            values.push(Box::new(driver_id.clone()));
        }

        if let Some(ref actor_type) = filter.actor_type {
            conditions.push("actor_type = ?".to_string());
            values.push(Box::new(actor_type.clone()));
        }

        if let Some(ref object_type) = filter.object_type {
            conditions.push("object_type = ?".to_string());
            values.push(Box::new(object_type.clone()));
        }

        if let Some(ref correlation_id) = filter.correlation_id {
            conditions.push("correlation_id = ?".to_string());
            values.push(Box::new(correlation_id.clone()));
        }

        if let Some(ref session_id) = filter.session_id {
            conditions.push("session_id = ?".to_string());
            values.push(Box::new(session_id.clone()));
        }

        if let Some(ref free_text) = filter.free_text {
            const FREE_TEXT_COLUMNS: [&str; 8] = [
                "summary",
                "action",
                "error_message",
                "details_json",
                "driver_id",
                "database_name",
                "connection_id",
                "object_id",
            ];

            let clauses: Vec<String> = FREE_TEXT_COLUMNS
                .iter()
                .map(|column| format!("{column} LIKE ?"))
                .collect();
            conditions.push(format!("({})", clauses.join(" OR ")));

            let pattern = format!("%{}%", free_text);
            for _ in FREE_TEXT_COLUMNS {
                values.push(Box::new(pattern.clone()));
            }
        }

        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conditions.join(" AND "))
        };

        (where_clause, values)
    }

    /// Creates a new repository with the given connection.
    pub(crate) fn new(connection: Arc<Mutex<Connection>>) -> Self {
        Self { connection }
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

    /// Appends a new audit event with extended fields and returns the created record.
    pub fn append_extended(
        &self,
        event: AppendAuditEventExtended<'_>,
    ) -> Result<AuditEventDto, RepositoryError> {
        refuse_reserved_action(event.action)?;

        let mut connection = self.locked_connection()?;

        let id = retry_while_locked(|| append_chained(&mut connection, &event))?;

        Ok(AuditEventDto {
            id,
            actor_id: event.actor_id.to_string(),
            tool_id: event.tool_id.to_string(),
            decision: event.decision.to_string(),
            reason: event.reason.map(ToOwned::to_owned),
            profile_id: event.profile_id.map(ToOwned::to_owned),
            classification: event.classification.map(ToOwned::to_owned),
            duration_ms: event.duration_ms,
            created_at: chrono::Utc::now().to_rfc3339(),
            created_at_epoch_ms: event.created_at_epoch_ms,
            level: event.level.map(ToOwned::to_owned),
            category: event.category.map(ToOwned::to_owned),
            action: event.action.map(ToOwned::to_owned),
            outcome: event.outcome.map(ToOwned::to_owned),
            actor_type: event.actor_type.map(ToOwned::to_owned),
            source_id: event.source_id.map(ToOwned::to_owned),
            summary: event.summary.map(ToOwned::to_owned),
            connection_id: event.connection_id.map(ToOwned::to_owned),
            database_name: event.database_name.map(ToOwned::to_owned),
            driver_id: event.driver_id.map(ToOwned::to_owned),
            object_type: event.object_type.map(ToOwned::to_owned),
            object_id: event.object_id.map(ToOwned::to_owned),
            details_json: event.details_json.map(ToOwned::to_owned),
            error_code: event.error_code.map(ToOwned::to_owned),
            error_message: event.error_message.map(ToOwned::to_owned),
            session_id: event.session_id.map(ToOwned::to_owned),
            correlation_id: event.correlation_id.map(ToOwned::to_owned),
        })
    }

    /// Queries audit events with the given filter.
    ///
    /// Reads no chain column, so a row whose chain metadata is damaged is
    /// still returned; `verify_chain` is what reports it.
    pub fn query(&self, filter: &AuditQueryFilter) -> Result<Vec<AuditEventDto>, RepositoryError> {
        self.select_events(filter, "", |row| read_event(row))
    }

    /// Queries audit events together with their hash-chain columns.
    ///
    /// A chain column that holds another storage class than the chain writes
    /// comes back as `None` with `chain_metadata_malformed` set; the row is
    /// not dropped and the read does not fail.
    pub fn query_chained(
        &self,
        filter: &AuditQueryFilter,
    ) -> Result<Vec<ChainedAuditEventDto>, RepositoryError> {
        self.select_events(filter, ", chain_seq, prev_hash, row_hash", |row| {
            let event = read_event(row)?;
            let (chain_seq, chain_seq_valid) = lenient_integer(row, 27)?;
            let (prev_hash, prev_hash_valid) = lenient_text(row, 28)?;
            let (row_hash, row_hash_valid) = lenient_text(row, 29)?;

            Ok(ChainedAuditEventDto {
                event,
                chain_seq,
                prev_hash,
                row_hash,
                chain_metadata_malformed: !(chain_seq_valid && prev_hash_valid && row_hash_valid),
            })
        })
    }

    fn select_events<T>(
        &self,
        filter: &AuditQueryFilter,
        extra_columns: &str,
        read: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>, RepositoryError> {
        let connection = self.locked_connection()?;

        let mut sql = format!("SELECT {EVENT_COLUMNS}{extra_columns} FROM aud_audit_events");

        let (where_clause, values) = Self::build_where_clause(filter);
        sql.push_str(&where_clause);

        sql.push_str(" ORDER BY created_at_epoch_ms DESC, id DESC");

        if let Some(limit) = filter.limit {
            sql.push_str(&format!(" LIMIT {}", limit));
        }

        if let Some(offset) = filter.offset {
            if filter.limit.is_none() {
                sql.push_str(" LIMIT -1");
            }
            sql.push_str(&format!(" OFFSET {}", offset));
        }

        let mut statement = connection.prepare(&sql)?;
        let params_refs: Vec<&dyn rusqlite::ToSql> = values.iter().map(|v| v.as_ref()).collect();
        let mut rows = statement.query(params_refs.as_slice())?;

        let mut events = Vec::new();
        while let Some(row) = rows.next()? {
            events.push(read(row)?);
        }

        Ok(events)
    }

    pub fn count_filtered(&self, filter: &AuditQueryFilter) -> Result<i64, RepositoryError> {
        let connection = self.locked_connection()?;

        let (where_clause, values) = Self::build_where_clause(filter);
        let sql = format!("SELECT COUNT(*) FROM aud_audit_events{}", where_clause);

        let mut stmt = connection.prepare(&sql)?;
        let params_refs: Vec<&dyn rusqlite::ToSql> = values.iter().map(|v| v.as_ref()).collect();
        let count = stmt.query_row(params_refs.as_slice(), |row| row.get(0))?;

        Ok(count)
    }

    /// Returns the count of audit events.
    pub fn count(&self) -> Result<i64, RepositoryError> {
        self.count_filtered(&AuditQueryFilter::default())
    }

    /// Clears all audit events.
    ///
    /// The chain anchor moves to the head, so appends continue the chain.
    pub fn clear(&self) -> Result<(), RepositoryError> {
        let mut connection = self.locked_connection()?;

        retry_while_locked(|| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            audit_chain::clear_chain(&transaction)?;
            transaction.commit()?;
            Ok(())
        })
    }

    /// Deletes the oldest audit events older than the given cutoff timestamp.
    ///
    /// Only a prefix of the hash chain is deleted (the scan stops at the first
    /// row that is not old enough) and the chain anchor moves to the last
    /// deleted row, so [`AuditRepository::verify_chain`] keeps passing.
    ///
    /// ## Arguments
    ///
    /// * `cutoff_ms` - Unix timestamp in milliseconds
    /// * `limit` - Maximum number of events to delete
    ///
    /// ## Returns
    ///
    /// The number of events deleted.
    pub fn delete_older_than(&self, cutoff_ms: i64, limit: usize) -> Result<i64, RepositoryError> {
        let mut connection = self.locked_connection()?;

        retry_while_locked(|| {
            let transaction =
                connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let deleted = audit_chain::purge_prefix(&transaction, cutoff_ms, limit)?;
            transaction.commit()?;

            Ok(deleted)
        })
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
        reader
            .busy_timeout(Duration::from_secs(5))
            .map_err(RepositoryError::from)?;

        verify_chain_rows(&mut reader, expected_head)
    }

    /// Counts the events whose timestamp is before `cutoff_ms`.
    pub fn count_older_than(&self, cutoff_ms: i64) -> Result<i64, RepositoryError> {
        let connection = self.locked_connection()?;

        Ok(connection.query_row(
            "SELECT COUNT(*) FROM aud_audit_events WHERE created_at_epoch_ms < ?1",
            [cutoff_ms],
            |row| row.get(0),
        )?)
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

    /// Finds an audit event by ID.
    pub fn find_by_id(&self, id: i64) -> Result<Option<AuditEventDto>, RepositoryError> {
        let filter = AuditQueryFilter {
            id: Some(id),
            ..Default::default()
        };
        let mut events = self.query(&filter)?;
        if events.is_empty() {
            return Ok(None);
        }
        Ok(Some(events.remove(0)))
    }

    /// Records a panic event using a non-blocking lock attempt.
    ///
    /// If the mutex cannot be acquired immediately (i.e., another thread holds it),
    /// this returns `Ok(None)` to indicate the fallback path should be used.
    /// If the lock is poisoned, logs and returns `Ok(None)`.
    ///
    /// # Arguments
    ///
    /// * `event` — The event to record (should be a `system_panic` event).
    /// * `panic_info_str` — A string describing the panic for the fallback log.
    ///
    /// # Returns
    ///
    /// `Ok(Some(_))` with the stored event ID on success.
    /// `Ok(None)` when the lock could not be acquired (caller should log fallback).
    /// `Err(_)` only on actual storage errors.
    pub fn try_record_panic(
        &self,
        event: AppendAuditEventExtended<'_>,
        panic_info_str: &str,
    ) -> Result<Option<i64>, RepositoryError> {
        use std::sync::TryLockError;

        refuse_reserved_action(event.action)?;

        // Arc<Mutex<T>>::try_lock returns Result<MutexGuard<'_, T>, TryLockError<MutexGuard<'_, T>>>
        match self.connection.try_lock() {
            Ok(mut connection) => {
                // Lock acquired — write the event inline
                let id = append_chained(&mut connection, &event)?;
                Ok(Some(id))
            }
            Err(TryLockError::WouldBlock) => {
                // Lock held by another thread — caller should log fallback
                Ok(None)
            }
            Err(TryLockError::Poisoned(_)) => {
                // Process is in bad state — log and continue
                eprintln!(
                    "[dbflux_audit] panic event (lock poisoned): {}",
                    panic_info_str
                );
                Ok(None)
            }
        }
    }
}

/// Refuses the actions only a purge or clear may write.
///
/// `system_audit_purge` and `system_audit_clear` events back the chain
/// anchor; one recorded through the public append path would make
/// verification report a break.
pub fn refuse_reserved_action(action: Option<&str>) -> Result<(), RepositoryError> {
    use dbflux_core::observability::actions::{SYSTEM_AUDIT_CLEAR, SYSTEM_AUDIT_PURGE};

    match action {
        Some(name)
            if name == SYSTEM_AUDIT_PURGE.as_str() || name == SYSTEM_AUDIT_CLEAR.as_str() =>
        {
            Err(RepositoryError::Validation(format!(
                "action `{name}` is reserved: only a purge or clear of the audit log may record it"
            )))
        }
        _ => Ok(()),
    }
}

const EVENT_COLUMNS: &str = "id, actor_id, tool_id, decision, reason,
    profile_id, classification, duration_ms, created_at, created_at_epoch_ms,
    level, category, action, outcome, actor_type, source_id, summary,
    connection_id, database_name, driver_id, object_type, object_id,
    details_json, error_code, error_message, session_id, correlation_id";

fn read_event(row: &rusqlite::Row<'_>) -> rusqlite::Result<AuditEventDto> {
    Ok(AuditEventDto {
        id: row.get(0)?,
        actor_id: row.get(1)?,
        tool_id: row.get(2)?,
        decision: row.get(3)?,
        reason: row.get(4)?,
        profile_id: row.get(5)?,
        classification: row.get(6)?,
        duration_ms: row.get(7)?,
        created_at: row.get(8)?,
        created_at_epoch_ms: row.get(9)?,
        level: row.get(10)?,
        category: row.get(11)?,
        action: row.get(12)?,
        outcome: row.get(13)?,
        actor_type: row.get(14)?,
        source_id: row.get(15)?,
        summary: row.get(16)?,
        connection_id: row.get(17)?,
        database_name: row.get(18)?,
        driver_id: row.get(19)?,
        object_type: row.get(20)?,
        object_id: row.get(21)?,
        details_json: row.get(22)?,
        error_code: row.get(23)?,
        error_message: row.get(24)?,
        session_id: row.get(25)?,
        correlation_id: row.get(26)?,
    })
}

/// An integer column, or `None` and `false` when it holds another storage
/// class. SQL NULL is a valid absent value.
fn lenient_integer(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<(Option<i64>, bool)> {
    use rusqlite::types::ValueRef;

    Ok(match row.get_ref(index)? {
        ValueRef::Null => (None, true),
        ValueRef::Integer(value) => (Some(value), true),
        _ => (None, false),
    })
}

/// A text column, or `None` and `false` when it holds another storage class
/// or text that is not UTF-8.
fn lenient_text(row: &rusqlite::Row<'_>, index: usize) -> rusqlite::Result<(Option<String>, bool)> {
    use rusqlite::types::ValueRef;

    Ok(match row.get_ref(index)? {
        ValueRef::Null => (None, true),
        ValueRef::Text(bytes) => match std::str::from_utf8(bytes) {
            Ok(text) => (Some(text.to_owned()), true),
            Err(_) => (None, false),
        },
        _ => (None, false),
    })
}

/// Inserts the event and chains it after the head in one immediate
/// transaction, so concurrent writers serialize instead of forking the chain.
fn append_chained(
    connection: &mut Connection,
    event: &AppendAuditEventExtended<'_>,
) -> Result<i64, RepositoryError> {
    audit_chain::finish_backfill(connection)?;

    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    let id = insert_event(&transaction, event)?;

    audit_chain::seal_row(&transaction, id)?;
    transaction.commit()?;

    Ok(id)
}

/// How long an audit write keeps retrying a locked database. A connection's
/// own busy timeout gives up after five seconds, which a burst of writers or a
/// long write in another process can outlast; an audit row that is dropped
/// then is lost for good, so the write retries until this deadline.
const WRITE_LOCK_DEADLINE: Duration = Duration::from_secs(60);

const WRITE_LOCK_RETRY_PAUSE: Duration = Duration::from_millis(25);

/// Runs `attempt` again while the database is locked by another connection.
/// An attempt that fails leaves no transaction behind, so it is safe to rerun.
pub(crate) fn retry_while_locked<T>(
    mut attempt: impl FnMut() -> Result<T, RepositoryError>,
) -> Result<T, RepositoryError> {
    let started = Instant::now();

    loop {
        match attempt() {
            Err(error) if error.is_lock_contention() && started.elapsed() < WRITE_LOCK_DEADLINE => {
                std::thread::sleep(WRITE_LOCK_RETRY_PAUSE);
            }
            outcome => return outcome,
        }
    }
}

/// Inserts the event without chain columns and returns its id. Callers seal
/// the row in the same transaction.
pub(crate) fn insert_event(
    connection: &Connection,
    event: &AppendAuditEventExtended<'_>,
) -> Result<i64, RepositoryError> {
    connection.execute(
        r#"
        INSERT INTO aud_audit_events (
            actor_id, tool_id, decision, reason,
            profile_id, classification, duration_ms, created_at_epoch_ms,
            level, category, action, outcome, actor_type, source_id, summary,
            connection_id, database_name, driver_id, object_type, object_id,
            details_json, error_code, error_message, session_id, correlation_id
        ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8,
            ?9, ?10, ?11, ?12, ?13, ?14, ?15,
            ?16, ?17, ?18, ?19, ?20,
            ?21, ?22, ?23, ?24, ?25
        )
        "#,
        params![
            event.actor_id,
            event.tool_id,
            event.decision,
            event.reason,
            event.profile_id,
            event.classification,
            event.duration_ms,
            event.created_at_epoch_ms,
            event.level,
            event.category,
            event.action,
            event.outcome,
            event.actor_type,
            event.source_id,
            event.summary,
            event.connection_id,
            event.database_name,
            event.driver_id,
            event.object_type,
            event.object_id,
            event.details_json,
            event.error_code,
            event.error_message,
            event.session_id,
            event.correlation_id,
        ],
    )?;

    Ok(connection.last_insert_rowid())
}

/// Column to group by in aggregate queries.
///
/// Maps to a fixed SQL column identifier — never derived from user input, so
/// there is no SQL injection risk from this enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditGroupColumn {
    Category,
    Outcome,
    Level,
}

impl AuditGroupColumn {
    /// Returns the exact SQL column name for this group column.
    pub fn column(&self) -> &'static str {
        match self {
            AuditGroupColumn::Category => "category",
            AuditGroupColumn::Outcome => "outcome",
            AuditGroupColumn::Level => "level",
        }
    }
}

/// Parameters for the audit aggregate query.
#[derive(Debug, Clone)]
pub struct AuditAggregateParams {
    /// Time bucket size in milliseconds. Must be > 0.
    pub bucket_ms: i64,
    /// Column to group results by within each bucket.
    pub group_by: AuditGroupColumn,
    /// Filter restricting which events are included.
    pub filter: AuditQueryFilter,
}

impl AuditRepository {
    /// Aggregates audit events into time buckets grouped by a chosen column.
    ///
    /// Returns `(bucket_ms, group_label, count)` tuples ordered by bucket
    /// ascending. NULL values in the group column are coalesced to `"unknown"`.
    ///
    /// # Errors
    ///
    /// Returns `RepositoryError` if `params.bucket_ms <= 0` (would cause a
    /// division-by-zero in SQLite) or if the underlying query fails.
    pub fn aggregate(
        &self,
        params: &AuditAggregateParams,
    ) -> Result<Vec<(i64, String, i64)>, RepositoryError> {
        if params.bucket_ms <= 0 {
            return Err(RepositoryError::Validation(format!(
                "bucket_ms must be > 0, got {}",
                params.bucket_ms
            )));
        }

        let connection = self.locked_connection()?;

        // group_col is a fixed identifier from the enum — not user input.
        let group_col = params.group_by.column();

        let (where_clause, where_values) = Self::build_where_clause(&params.filter);

        let sql = format!(
            "SELECT (created_at_epoch_ms / ?) * ? AS bucket_ms, \
                    COALESCE({group_col}, 'unknown') AS group_label, \
                    COUNT(*) AS count \
             FROM aud_audit_events\
             {where_clause} \
             GROUP BY bucket_ms, group_label \
             ORDER BY bucket_ms ASC, group_label ASC"
        );

        // Bucket value binds come first (two placeholders for the division and
        // the multiplication), then the filter params from build_where_clause.
        let mut all_values: Vec<Box<dyn rusqlite::ToSql>> = Vec::new();
        all_values.push(Box::new(params.bucket_ms));
        all_values.push(Box::new(params.bucket_ms));
        all_values.extend(where_values);

        let mut stmt = connection.prepare(&sql)?;
        let params_refs: Vec<&dyn rusqlite::ToSql> =
            all_values.iter().map(|v| v.as_ref()).collect();
        let mut rows = stmt.query(params_refs.as_slice())?;

        let mut results = Vec::new();
        while let Some(row) = rows.next()? {
            let bucket: i64 = row.get(0)?;
            let label: String = row.get(1)?;
            let count: i64 = row.get(2)?;
            results.push((bucket, label, count));
        }

        Ok(results)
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

#[cfg(test)]
mod tests {
    use dbflux_core::observability::actions::{CONFIG_CHANGE, QUERY_EXECUTE};

    use super::*;
    use crate::migrations::MigrationRegistry;
    use crate::sqlite::open_database;

    fn temp_db(name: &str) -> std::path::PathBuf {
        let path =
            std::env::temp_dir().join(format!("dbflux_repo_audit_{}_{}", name, std::process::id()));

        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(path.with_extension("sqlite-wal"));
        let _ = std::fs::remove_file(path.with_extension("sqlite-shm"));

        path
    }

    #[test]
    fn free_text_matches_connection_context_columns() {
        let path = temp_db("free_text_connection_context");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        repo.append_extended(AppendAuditEventExtended {
            actor_id: "local",
            tool_id: "",
            decision: "",
            reason: None,
            profile_id: None,
            classification: None,
            duration_ms: Some(10),
            created_at_epoch_ms: 1000,
            level: Some("info"),
            category: Some("query"),
            action: Some(QUERY_EXECUTE.as_str()),
            outcome: Some("success"),
            actor_type: Some("user"),
            source_id: Some("local"),
            summary: Some("Query executed"),
            connection_id: Some("conn-reporting"),
            database_name: Some("analytics"),
            driver_id: Some("postgres"),
            object_type: Some("table"),
            object_id: Some("orders"),
            details_json: Some("{}"),
            error_code: None,
            error_message: None,
            session_id: None,
            correlation_id: None,
        })
        .expect("insert should succeed");

        for term in ["postgres", "analytics", "conn-reporting", "orders"] {
            let events = repo
                .query(&AuditQueryFilter {
                    free_text: Some(term.to_string()),
                    ..Default::default()
                })
                .expect("free-text query should succeed");

            assert_eq!(events.len(), 1, "free text {term:?} should match");
        }

        let events = repo
            .query(&AuditQueryFilter {
                free_text: Some("mysql".to_string()),
                ..Default::default()
            })
            .expect("free-text query should succeed");

        assert!(events.is_empty());
    }

    #[test]
    fn query_filters_by_action_and_object_type() {
        let path = temp_db("action_object_type");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        repo.append_extended(AppendAuditEventExtended {
            actor_id: "alice",
            tool_id: "",
            decision: "",
            reason: None,
            profile_id: None,
            classification: None,
            duration_ms: Some(10),
            created_at_epoch_ms: 1000,
            level: Some("info"),
            category: Some("query"),
            action: Some(QUERY_EXECUTE.as_str()),
            outcome: Some("success"),
            actor_type: Some("user"),
            source_id: Some("local"),
            summary: Some("Query executed"),
            connection_id: Some("conn-1"),
            database_name: Some("main"),
            driver_id: Some("sqlite"),
            object_type: Some("table"),
            object_id: Some("users"),
            details_json: Some("{}"),
            error_code: None,
            error_message: None,
            session_id: None,
            correlation_id: None,
        })
        .expect("first insert should succeed");

        repo.append_extended(AppendAuditEventExtended {
            actor_id: "alice",
            tool_id: "",
            decision: "",
            reason: None,
            profile_id: None,
            classification: None,
            duration_ms: None,
            created_at_epoch_ms: 1001,
            level: Some("info"),
            category: Some("config"),
            action: Some(CONFIG_CHANGE.as_str()),
            outcome: Some("success"),
            actor_type: Some("user"),
            source_id: Some("local"),
            summary: Some("Config changed"),
            connection_id: None,
            database_name: None,
            driver_id: None,
            object_type: Some("profile"),
            object_id: Some("local-dev"),
            details_json: Some("{}"),
            error_code: None,
            error_message: None,
            session_id: None,
            correlation_id: None,
        })
        .expect("second insert should succeed");

        let query_events = repo
            .query(&AuditQueryFilter {
                action: Some(QUERY_EXECUTE.as_str().to_string()),
                object_type: Some("table".to_string()),
                ..Default::default()
            })
            .expect("query filter should succeed");

        assert_eq!(query_events.len(), 1);
        assert_eq!(
            query_events[0].action.as_deref(),
            Some(QUERY_EXECUTE.as_str())
        );
        assert_eq!(query_events[0].object_type.as_deref(), Some("table"));

        let config_events = repo
            .query(&AuditQueryFilter {
                action: Some(CONFIG_CHANGE.as_str().to_string()),
                object_type: Some("profile".to_string()),
                ..Default::default()
            })
            .expect("query filter should succeed");

        assert_eq!(config_events.len(), 1);
        assert_eq!(config_events[0].object_id.as_deref(), Some("local-dev"));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn query_matches_legacy_and_canonical_tool_and_decision_aliases() {
        let path = temp_db("tool_decision_aliases");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        repo.append_extended(AppendAuditEventExtended {
            actor_id: "reviewer-a",
            tool_id: "approve_execution",
            decision: "allow",
            reason: None,
            profile_id: None,
            classification: None,
            duration_ms: None,
            created_at_epoch_ms: 1000,
            level: None,
            category: None,
            action: Some("approve_execution"),
            outcome: Some("allow"),
            actor_type: None,
            source_id: None,
            summary: None,
            connection_id: None,
            database_name: None,
            driver_id: None,
            object_type: None,
            object_id: None,
            details_json: None,
            error_code: None,
            error_message: None,
            session_id: None,
            correlation_id: None,
        })
        .expect("legacy insert should succeed");

        repo.append_extended(AppendAuditEventExtended {
            actor_id: "reviewer-b",
            tool_id: "",
            decision: "",
            reason: None,
            profile_id: None,
            classification: None,
            duration_ms: None,
            created_at_epoch_ms: 1001,
            level: Some("info"),
            category: Some("mcp"),
            action: Some("mcp_approve_execution"),
            outcome: Some("success"),
            actor_type: Some("user"),
            source_id: Some("mcp"),
            summary: Some("Approved pending execution"),
            connection_id: Some("conn-1"),
            database_name: None,
            driver_id: None,
            object_type: Some("pending_execution"),
            object_id: Some("pending-1"),
            details_json: Some("{}"),
            error_code: None,
            error_message: None,
            session_id: None,
            correlation_id: None,
        })
        .expect("canonical insert should succeed");

        repo.append_extended(AppendAuditEventExtended {
            actor_id: "reviewer-c",
            tool_id: "",
            decision: "",
            reason: Some("unsafe change"),
            profile_id: None,
            classification: None,
            duration_ms: None,
            created_at_epoch_ms: 1002,
            level: Some("warn"),
            category: Some("mcp"),
            action: Some("mcp_reject_execution"),
            outcome: Some("failure"),
            actor_type: Some("mcp_client"),
            source_id: Some("mcp"),
            summary: Some("Rejected pending execution"),
            connection_id: Some("conn-1"),
            database_name: None,
            driver_id: None,
            object_type: Some("pending_execution"),
            object_id: Some("pending-2"),
            details_json: Some("{}"),
            error_code: Some("rejected"),
            error_message: Some("unsafe change"),
            session_id: None,
            correlation_id: None,
        })
        .expect("canonical reject insert should succeed");

        let legacy_query = repo
            .query(&AuditQueryFilter {
                tool_id: Some("approve_execution".to_string()),
                decision: Some("allow".to_string()),
                ..Default::default()
            })
            .expect("legacy query should succeed");
        assert_eq!(legacy_query.len(), 2);

        let canonical_query = repo
            .query(&AuditQueryFilter {
                tool_id: Some("mcp_approve_execution".to_string()),
                decision: Some("success".to_string()),
                ..Default::default()
            })
            .expect("canonical query should succeed");
        assert_eq!(canonical_query.len(), 2);

        let deny_query = repo
            .query(&AuditQueryFilter {
                decision: Some("deny".to_string()),
                ..Default::default()
            })
            .expect("deny query should succeed");
        assert_eq!(deny_query.len(), 1);
        assert!(
            deny_query
                .iter()
                .all(|event| event.action.as_deref() == Some("mcp_reject_execution"))
        );

        let failure_query = repo
            .query(&AuditQueryFilter {
                decision: Some("failure".to_string()),
                ..Default::default()
            })
            .expect("failure query should succeed");
        assert!(failure_query.is_empty());

        let _ = std::fs::remove_file(&path);
    }

    // --- Helper used by aggregate tests ---

    fn insert_event(
        repo: &AuditRepository,
        ts_ms: i64,
        category: Option<&str>,
        outcome: Option<&str>,
        level: Option<&str>,
    ) {
        repo.append_extended(AppendAuditEventExtended {
            actor_id: "test",
            tool_id: "test_tool",
            decision: "allow",
            reason: None,
            profile_id: None,
            classification: None,
            duration_ms: None,
            created_at_epoch_ms: ts_ms,
            level,
            category,
            action: Some("test_action"),
            outcome,
            actor_type: Some("user"),
            source_id: Some("local"),
            summary: Some("test event"),
            connection_id: None,
            database_name: None,
            driver_id: None,
            object_type: None,
            object_id: None,
            details_json: None,
            error_code: None,
            error_message: None,
            session_id: None,
            correlation_id: None,
        })
        .expect("insert should succeed");
    }

    #[test]
    fn group_column_names() {
        assert_eq!(AuditGroupColumn::Category.column(), "category");
        assert_eq!(AuditGroupColumn::Outcome.column(), "outcome");
        assert_eq!(AuditGroupColumn::Level.column(), "level");
    }

    #[test]
    fn aggregate_zero_bucket_returns_error() {
        let path = temp_db("aggregate_zero_bucket");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        let params = AuditAggregateParams {
            bucket_ms: 0,
            group_by: AuditGroupColumn::Category,
            filter: AuditQueryFilter::default(),
        };

        let err = repo
            .aggregate(&params)
            .expect_err("should reject bucket_ms <= 0");
        assert!(
            matches!(err, RepositoryError::Validation(_)),
            "expected Validation variant, got {:?}",
            err
        );

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn aggregate_empty_result() {
        let path = temp_db("aggregate_empty");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        let params = AuditAggregateParams {
            bucket_ms: 60_000,
            group_by: AuditGroupColumn::Category,
            filter: AuditQueryFilter {
                start_epoch_ms: Some(9_000_000_000),
                ..Default::default()
            },
        };

        let results = repo.aggregate(&params).expect("aggregate should succeed");
        assert!(results.is_empty());

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn aggregate_buckets_by_category() {
        let path = temp_db("aggregate_buckets_category");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        // bucket_ms = 60_000; bucket 0 = ts [0, 60_000), bucket 1 = ts [60_000, 120_000)
        // Insert 3 events in bucket 0 (category=query)
        insert_event(&repo, 0, Some("query"), Some("success"), Some("info"));
        insert_event(&repo, 10_000, Some("query"), Some("success"), Some("info"));
        insert_event(&repo, 50_000, Some("query"), Some("success"), Some("info"));

        // Insert 2 events in bucket 1 (category=connection)
        insert_event(
            &repo,
            60_000,
            Some("connection"),
            Some("success"),
            Some("info"),
        );
        insert_event(
            &repo,
            90_000,
            Some("connection"),
            Some("success"),
            Some("info"),
        );

        let params = AuditAggregateParams {
            bucket_ms: 60_000,
            group_by: AuditGroupColumn::Category,
            filter: AuditQueryFilter::default(),
        };

        let results = repo.aggregate(&params).expect("aggregate should succeed");

        assert_eq!(results.len(), 2);
        assert_eq!(results[0], (0, "query".to_string(), 3));
        assert_eq!(results[1], (60_000, "connection".to_string(), 2));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn aggregate_null_group_becomes_unknown() {
        let path = temp_db("aggregate_null_group");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        // NULL category — should appear as "unknown"
        insert_event(&repo, 0, None, Some("success"), Some("info"));
        insert_event(&repo, 1_000, None, Some("success"), Some("info"));

        let params = AuditAggregateParams {
            bucket_ms: 60_000,
            group_by: AuditGroupColumn::Category,
            filter: AuditQueryFilter::default(),
        };

        let results = repo.aggregate(&params).expect("aggregate should succeed");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].1, "unknown");
        assert_eq!(results[0].2, 2);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn aggregate_time_filter() {
        let path = temp_db("aggregate_time_filter");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        insert_event(&repo, 100, Some("query"), Some("success"), Some("info"));
        insert_event(&repo, 200, Some("query"), Some("success"), Some("info"));
        insert_event(&repo, 300, Some("query"), Some("success"), Some("info"));

        // Only the event at ts=200 should match [150, 250]
        let params = AuditAggregateParams {
            bucket_ms: 1_000,
            group_by: AuditGroupColumn::Category,
            filter: AuditQueryFilter {
                start_epoch_ms: Some(150),
                end_epoch_ms: Some(250),
                ..Default::default()
            },
        };

        let results = repo.aggregate(&params).expect("aggregate should succeed");

        assert_eq!(results.len(), 1);
        assert_eq!(results[0].2, 1);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn aggregate_group_by_outcome() {
        let path = temp_db("aggregate_group_by_outcome");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        insert_event(&repo, 0, Some("query"), Some("success"), Some("info"));
        insert_event(&repo, 1_000, Some("query"), Some("failure"), Some("error"));
        // NULL outcome -> "unknown"
        insert_event(&repo, 2_000, Some("query"), None, Some("info"));

        let params = AuditAggregateParams {
            bucket_ms: 60_000,
            group_by: AuditGroupColumn::Outcome,
            filter: AuditQueryFilter::default(),
        };

        let results = repo.aggregate(&params).expect("aggregate should succeed");

        assert_eq!(results.len(), 3);

        // Results are ordered by bucket_ms ASC, group_label ASC.
        // All events fall in bucket 0; labels sorted: "failure", "success", "unknown".
        let labels: Vec<&str> = results.iter().map(|(_, l, _)| l.as_str()).collect();
        assert!(labels.contains(&"success"));
        assert!(labels.contains(&"failure"));
        assert!(labels.contains(&"unknown"));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn aggregate_group_by_level() {
        let path = temp_db("aggregate_group_by_level");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        insert_event(&repo, 0, Some("query"), Some("success"), Some("info"));
        insert_event(&repo, 1_000, Some("query"), Some("failure"), Some("error"));
        insert_event(&repo, 2_000, Some("query"), Some("success"), Some("warn"));

        let params = AuditAggregateParams {
            bucket_ms: 60_000,
            group_by: AuditGroupColumn::Level,
            filter: AuditQueryFilter::default(),
        };

        let results = repo.aggregate(&params).expect("aggregate should succeed");

        assert_eq!(results.len(), 3);

        let labels: Vec<&str> = results.iter().map(|(_, l, _)| l.as_str()).collect();
        assert!(labels.contains(&"info"));
        assert!(labels.contains(&"error"));
        assert!(labels.contains(&"warn"));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn aggregate_ordering_ascending() {
        let path = temp_db("aggregate_ordering");
        let conn = open_database(&path).expect("should open");
        MigrationRegistry::new()
            .run_all(&conn)
            .expect("migrations should run");

        let repo = AuditRepository::new(Arc::new(Mutex::new(conn)));

        // Insert in reverse order to verify sorting is by bucket_ms ASC.
        insert_event(&repo, 120_000, Some("query"), Some("success"), Some("info"));
        insert_event(&repo, 60_000, Some("query"), Some("success"), Some("info"));
        insert_event(&repo, 0, Some("query"), Some("success"), Some("info"));

        let params = AuditAggregateParams {
            bucket_ms: 60_000,
            group_by: AuditGroupColumn::Category,
            filter: AuditQueryFilter::default(),
        };

        let results = repo.aggregate(&params).expect("aggregate should succeed");

        assert_eq!(results.len(), 3);
        assert_eq!(results[0].0, 0);
        assert_eq!(results[1].0, 60_000);
        assert_eq!(results[2].0, 120_000);

        let _ = std::fs::remove_file(&path);
    }
}
