//! Reading audit events: filters, queries, counts and aggregates.

use super::{AuditEventDto, AuditQueryFilter, AuditRepository, ChainedAuditEventDto};
use crate::error::RepositoryError;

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

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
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

    /// Queries audit events with the given filter.
    ///
    /// Reads no chain column, so a row whose chain metadata is damaged is
    /// still returned; `verify_chain` is what reports it.
    pub fn query(&self, filter: &AuditQueryFilter) -> Result<Vec<AuditEventDto>, RepositoryError> {
        self.select_events(filter, "", read_event)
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
