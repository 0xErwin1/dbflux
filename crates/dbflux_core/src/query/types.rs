use crate::{ExecutionContext, QueryLanguage, Value};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::time::Duration;
use uuid::Uuid;

pub(crate) const UNSUPPORTED_TYPES_METADATA_KEY: &str = "unsupported_types";

/// `metadata_extra` key marking that a driver omitted result rows because an
/// execution cap (e.g. a configured row limit) was reached. `true` must be
/// written only when rows were actually dropped — it is not a guarantee that
/// the driver enforced any cap, and its absence is not a promise of
/// completeness.
pub(crate) const ROWS_TRUNCATED_METADATA_KEY: &str = "rows_truncated";

/// `metadata_extra` key holding the notices and warnings the server raised
/// while running the statement that produced the result. It is presentation
/// data and must not be forwarded into audit details.
pub const SERVER_NOTICES_METADATA_KEY: &str = "server_notices";

/// A non-error message the server sent while running a statement, such as a
/// PostgreSQL `WARNING` or `NOTICE`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerNotice {
    /// Severity as reported by the server (`WARNING`, `NOTICE`, `INFO`, ...).
    pub severity: String,
    pub message: String,
}

/// `metadata_extra` key holding an [`AuditGap`]: the machine that ran the
/// action said it could not write its audit row. It is a typed note, not a
/// server notice, so the driver carries no wording and the UI localizes it.
pub const AUDIT_GAP_METADATA_KEY: &str = "audit_gap";

/// A machine ran an action and could not write its audit row, so the action is
/// not in that machine's audit log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditGap {
    /// The machine that ran the action.
    pub machine: String,
    /// What the machine said, as printable text.
    pub detail: String,
}

/// Replaces the gap in `metadata`; `None` removes the entry and an emptied map.
pub(crate) fn encode_audit_gap(
    metadata: &mut Option<HashMap<String, serde_json::Value>>,
    gap: Option<AuditGap>,
) {
    let Some(gap) = gap else {
        if let Some(entries) = metadata.as_mut() {
            entries.remove(AUDIT_GAP_METADATA_KEY);
            if entries.is_empty() {
                *metadata = None;
            }
        }
        return;
    };

    match serde_json::to_value(gap) {
        Ok(value) => {
            metadata
                .get_or_insert_with(HashMap::new)
                .insert(AUDIT_GAP_METADATA_KEY.to_string(), value);
        }
        Err(error) => log::warn!("Failed to encode an audit gap: {error}"),
    }
}

/// Reads the gap in `metadata`; a malformed entry reads as none.
pub(crate) fn read_audit_gap(
    metadata: &Option<HashMap<String, serde_json::Value>>,
) -> Option<AuditGap> {
    metadata
        .as_ref()
        .and_then(|entries| entries.get(AUDIT_GAP_METADATA_KEY))
        .and_then(|value| serde_json::from_value(value.clone()).ok())
}

pub(crate) fn encode_unsupported_types(
    metadata: &mut Option<HashMap<String, serde_json::Value>>,
    type_names: impl IntoIterator<Item = String>,
) {
    let type_names = type_names
        .into_iter()
        .filter(|type_name| !type_name.is_empty())
        .collect::<BTreeSet<_>>();

    if type_names.is_empty() {
        return;
    }

    metadata.get_or_insert_with(HashMap::new).insert(
        UNSUPPORTED_TYPES_METADATA_KEY.to_string(),
        serde_json::Value::Array(
            type_names
                .into_iter()
                .map(serde_json::Value::String)
                .collect(),
        ),
    );
}

/// Replaces the notices in `metadata`; an empty input removes the entry and
/// an emptied map, and other entries stay.
pub(crate) fn encode_server_notices(
    metadata: &mut Option<HashMap<String, serde_json::Value>>,
    notices: impl IntoIterator<Item = ServerNotice>,
) {
    let notices: Vec<ServerNotice> = notices.into_iter().collect();

    if notices.is_empty() {
        if let Some(entries) = metadata.as_mut() {
            entries.remove(SERVER_NOTICES_METADATA_KEY);
            if entries.is_empty() {
                *metadata = None;
            }
        }
        return;
    }

    match serde_json::to_value(notices) {
        Ok(value) => {
            metadata
                .get_or_insert_with(HashMap::new)
                .insert(SERVER_NOTICES_METADATA_KEY.to_string(), value);
        }
        Err(error) => log::warn!("Failed to encode server notices: {error}"),
    }
}

/// Removes the notices from `metadata` and returns them. A malformed entry is
/// removed and reads as none.
pub(crate) fn take_server_notices(
    metadata: &mut Option<HashMap<String, serde_json::Value>>,
) -> Vec<ServerNotice> {
    let value = metadata
        .as_mut()
        .and_then(|entries| entries.remove(SERVER_NOTICES_METADATA_KEY));

    if metadata.as_ref().is_some_and(HashMap::is_empty) {
        *metadata = None;
    }

    value
        .and_then(|value| serde_json::from_value(value).ok())
        .unwrap_or_default()
}

pub(crate) fn take_unsupported_types(
    metadata: &mut Option<HashMap<String, serde_json::Value>>,
) -> Vec<String> {
    let value = metadata
        .as_mut()
        .and_then(|metadata| metadata.remove(UNSUPPORTED_TYPES_METADATA_KEY));

    if metadata.as_ref().is_some_and(HashMap::is_empty) {
        *metadata = None;
    }

    match value {
        Some(serde_json::Value::Array(values)) => values
            .into_iter()
            .filter_map(|value| value.as_str().map(ToOwned::to_owned))
            .filter(|type_name| !type_name.is_empty())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
        _ => Vec::new(),
    }
}

// -- Query Result Shape --

/// Shape of data returned by a query. Set by the driver; the UI never sniffs content.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum QueryResultShape {
    /// Tabular data with columns and rows (SQL results, Redis arrays that
    /// fit a uniform structure).
    #[default]
    Table,

    /// Structured JSON (MongoDB documents, Redis hash results).
    Json,

    /// Plain text (Redis status replies, single-value results).
    Text,

    /// Raw binary data (Redis bulk strings that failed UTF-8 decode).
    Binary,
}

impl QueryResultShape {
    pub fn is_table(&self) -> bool {
        matches!(self, Self::Table)
    }

    pub fn is_json(&self) -> bool {
        matches!(self, Self::Json)
    }

    pub fn is_text(&self) -> bool {
        matches!(self, Self::Text)
    }

    pub fn is_binary(&self) -> bool {
        matches!(self, Self::Binary)
    }
}

// -- Query Request --

/// Whether the database itself must refuse writes while a request runs.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReadOnlyEnforcement {
    /// No read-only guarantee is requested: the request runs with the
    /// session's normal permissions.
    #[default]
    None,

    /// The request must run where every write is refused before it reaches
    /// storage, or not run at all. See [`QueryRequest::read_only`].
    Required,
}

impl ReadOnlyEnforcement {
    pub fn is_required(self) -> bool {
        matches!(self, Self::Required)
    }

    /// Refuses the enforcement for a driver that cannot provide it, for a call
    /// that runs raw SQL outside a [`QueryRequest`] (a browse, a count or an
    /// explain). Call it before anything runs, so the refusal has no side
    /// effects.
    pub fn refuse_unsupported(self, driver: &str) -> Result<(), crate::DbError> {
        if self.is_required() {
            return Err(crate::DbError::NotSupported(format!(
                "{driver}: database-enforced read-only execution is unsupported; the request was rejected before execution"
            )));
        }

        Ok(())
    }
}

/// Parameters for executing a SQL query.
#[derive(Debug, Clone, Default)]
pub struct QueryRequest {
    /// The SQL statement to execute.
    pub sql: String,

    /// Bind parameters for parameterized queries.
    pub params: Vec<Value>,

    /// Maximum number of rows the driver may retain, counted once across every
    /// result set the request produces.
    ///
    /// The SQL text is never rewritten with a `LIMIT`. A driver either enforces
    /// the budget while collecting rows, marking each result set that actually
    /// dropped rows through [`QueryResult::rows_truncated`], or refuses the whole
    /// request with [`DbError::NotSupported`](crate::DbError::NotSupported)
    /// before anything runs. It bounds retained rows only: not bytes, server work,
    /// or elapsed time, and a statement past the cap still runs to completion.
    pub limit: Option<u32>,

    /// Number of rows to skip.
    ///
    /// Only drivers that page through their own API apply it (DynamoDB envelope
    /// queries and ClickHouse); every other driver ignores it. Paged table
    /// browsing goes through [`TableBrowseRequest`](crate::TableBrowseRequest),
    /// which renders its own `OFFSET`, so callers must not rely on this field.
    pub offset: Option<u32>,

    /// Deadline for the statement.
    ///
    /// Trino and Presto enforce it through the `query_max_run_time` session
    /// property.
    /// Every other driver refuses a request that sets it with
    /// [`DbError::NotSupported`](crate::DbError::NotSupported) before executing
    /// anything, and so do external RPC drivers.
    pub statement_timeout: Option<Duration>,

    /// Target database for query execution (MySQL/MariaDB).
    ///
    /// When set, the driver issues `USE database` before executing the query
    /// if the connection's current database differs. Ignored by PostgreSQL
    /// and SQLite (which use connection-level database selection).
    pub database: Option<String>,

    /// Full per-document execution context for drivers that need more than
    /// the compatibility `database` field.
    pub execution_context: Option<ExecutionContext>,

    /// Governance ceiling authorised for this execution.
    ///
    /// Set by the caller that obtained authorisation — the editor's one-time
    /// dangerous-query confirmation, or the MCP policy decision. `None` means
    /// nothing was authorised and is treated as the restrictive default; it
    /// is never an escape hatch.
    ///
    /// INVARIANT: never populated from parsed document content. No file-header
    /// annotation maps to it, and `QueryRequest` deliberately does not derive
    /// `Deserialize` — every instance is constructed in Rust by code that just
    /// performed the authorisation, so this field cannot be built from
    /// untrusted bytes.
    pub confirmed_ceiling: Option<crate::ExecutionClassification>,

    /// Read-only enforcement requested for this execution.
    ///
    /// Only the code that authorised the request as a read may set
    /// [`ReadOnlyEnforcement::Required`]: the MCP policy decision for a
    /// `Read`/`Metadata` script, or the editor's auto-refresh of a read
    /// query. It is never derived from document content.
    ///
    /// With `Required`, a driver either applies a mode the database enforces
    /// (a read-only transaction, a query-only session flag, a per-request
    /// setting) inside the same locked session call that runs the SQL, never
    /// as a separate execution another caller could interleave with, and
    /// removes it before returning; or classifies every typed operation it is
    /// about to send and refuses any write or unknown operation before it
    /// reaches the server. Matching keywords in the query text never
    /// qualifies. A driver that cannot do either, or that finds the session
    /// inside a transaction it must not end, refuses the whole request with
    /// [`DbError::NotSupported`](crate::DbError::NotSupported) before anything
    /// runs. Drivers that honour it declare
    /// [`TransactionCapabilities::supports_read_only`](crate::TransactionCapabilities::supports_read_only).
    pub read_only: ReadOnlyEnforcement,
}

impl QueryRequest {
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            ..Default::default()
        }
    }

    /// Sets the governance ceiling authorised for this execution. See
    /// [`QueryRequest::confirmed_ceiling`] for the security invariant.
    pub fn with_confirmed_ceiling(mut self, ceiling: crate::ExecutionClassification) -> Self {
        self.confirmed_ceiling = Some(ceiling);
        self
    }

    /// Sets the read-only enforcement for this execution. See
    /// [`QueryRequest::read_only`] for who may set it.
    pub fn with_read_only(mut self, read_only: ReadOnlyEnforcement) -> Self {
        self.read_only = read_only;
        self
    }

    /// Refuses a request that requires read-only enforcement, for a driver
    /// that cannot provide it. Call it before anything runs, so the refusal
    /// has no side effects.
    pub fn refuse_read_only_enforcement(&self, driver: &str) -> Result<(), crate::DbError> {
        self.read_only.refuse_unsupported(driver)
    }

    /// Refuses a request that requires read-only enforcement when its source
    /// is an instance metric or inspector query, which a driver runs outside
    /// its read-only session. Call it before anything runs, so the refusal has
    /// no side effects.
    pub fn refuse_read_only_for_instance_catalog(
        &self,
        driver: &str,
    ) -> Result<(), crate::DbError> {
        let is_instance_catalog = matches!(
            self.execution_context
                .as_ref()
                .and_then(|context| context.source.as_ref()),
            Some(
                crate::ExecutionSourceContext::InstanceMetricQuery { .. }
                    | crate::ExecutionSourceContext::InstanceInspectorQuery { .. }
            )
        );

        if self.read_only.is_required() && is_instance_catalog {
            return Err(crate::DbError::NotSupported(format!(
                "{driver}: read-only enforcement cannot be applied to an instance catalog query; the request was rejected before execution"
            )));
        }

        Ok(())
    }

    pub fn with_limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn with_offset(mut self, offset: u32) -> Self {
        self.offset = Some(offset);
        self
    }

    pub fn with_database(mut self, database: Option<String>) -> Self {
        self.database = database;
        self
    }

    pub fn with_execution_context(mut self, execution_context: Option<ExecutionContext>) -> Self {
        self.execution_context = execution_context;
        self
    }
}

/// A single row of query results.
pub type Row = Vec<Value>;

/// Semantic classification of a result column.
///
/// Drivers populate this from their native type information. The chart engine
/// relies on this seam to detect time and numeric columns without inspecting
/// `type_name` strings or driver identifiers. `Unknown` is an explicit choice —
/// no `Default` impl is provided so every construction site opts in consciously.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ColumnKind {
    /// A date/time or timestamp column.
    Timestamp,
    /// A floating-point numeric column.
    Float,
    /// An integer numeric column.
    Integer,
    /// A text/string column.
    Text,
    /// The driver could not classify this column.
    Unknown,
}

/// Returns `ColumnKind::Unknown`. Used as a serde default so that JSON
/// fixtures serialised before this field was introduced deserialise cleanly.
pub(crate) fn default_column_kind_unknown() -> ColumnKind {
    ColumnKind::Unknown
}

/// Metadata for a result column.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnMeta {
    /// Column name as returned by the database.
    pub name: String,

    /// Database-specific type name (e.g., "varchar", "int4", "TEXT").
    pub type_name: String,

    /// Semantic classification inferred from the driver's native type system.
    ///
    /// The chart engine uses this to detect `Timestamp` (X axis) and
    /// `Float`/`Integer` (Y axis) candidates without inspecting `type_name`.
    /// Callers that do not have enough type information should pass `Unknown`.
    #[serde(default = "default_column_kind_unknown")]
    pub kind: ColumnKind,

    /// Whether the column allows NULL values.
    pub nullable: bool,

    /// Whether the column is part of the primary key.
    pub is_primary_key: bool,
}

/// The effective time window resolved by the driver after executing a time-series query.
///
/// Drivers that interpret relative time ranges (e.g., Flux `range(start: -1h)`) can populate
/// this so the UI can display the concrete UTC boundaries that were actually queried.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResolvedWindow {
    /// Start of the resolved window in milliseconds since Unix epoch (UTC).
    pub start_ms: i64,
    /// End of the resolved window in milliseconds since Unix epoch (UTC).
    pub end_ms: i64,
    /// Query language used to produce this result (used for UI context display).
    pub language: QueryLanguage,
}

// -- Query Result --

#[derive(Debug, Clone)]
pub struct QueryResult {
    pub shape: QueryResultShape,
    pub columns: Vec<ColumnMeta>,
    pub rows: Vec<Row>,
    pub affected_rows: Option<u64>,
    pub execution_time: Duration,
    pub text_body: Option<String>,
    pub raw_bytes: Option<Vec<u8>>,
    /// Pagination token for fetching the next page of results (used by PageToken-style pagination).
    pub next_page_token: Option<String>,
    /// Resolved time window for time-series queries. `None` for non-time-series results.
    pub resolved_window: Option<ResolvedWindow>,
    /// Driver-provided structured fields forwarded verbatim into the audit event's
    /// `details_json`. Drivers that need extra audit context (e.g., language, version,
    /// injected_window) populate this map; the runner merges it into the event without
    /// any driver-id branching.
    pub metadata_extra: Option<std::collections::HashMap<String, serde_json::Value>>,
    /// Additional result sets produced by the same query batch.
    ///
    /// Populated by drivers whose protocol can return more than one result
    /// set per statement-batch (e.g. SQL Server `SELECT 1; SELECT 2;`, or a
    /// stored procedure with multiple `SELECT`s). The primary result is
    /// `self`; the secondary sets follow in batch order. UIs that want every
    /// set should iterate `iter_result_sets()`.
    ///
    /// Each entry must itself have an empty `additional_results` field —
    /// `push_additional_result()` enforces this by flattening on insert.
    /// Drivers that always produce a single result set leave this empty
    /// (the default), so existing callers are unaffected.
    pub additional_results: Vec<QueryResult>,
}

impl QueryResult {
    pub fn empty() -> Self {
        Self {
            shape: QueryResultShape::Table,
            columns: Vec::new(),
            rows: Vec::new(),
            affected_rows: None,
            execution_time: Duration::ZERO,
            text_body: None,
            raw_bytes: None,
            next_page_token: None,
            resolved_window: None,
            metadata_extra: None,
            additional_results: Vec::new(),
        }
    }

    /// Attaches a resolved time window to this result (builder-style).
    pub fn with_resolved_window(mut self, window: ResolvedWindow) -> Self {
        self.resolved_window = Some(window);
        self
    }

    pub fn table(
        columns: Vec<ColumnMeta>,
        rows: Vec<Row>,
        affected_rows: Option<u64>,
        execution_time: Duration,
    ) -> Self {
        Self {
            shape: QueryResultShape::Table,
            columns,
            rows,
            affected_rows,
            execution_time,
            text_body: None,
            raw_bytes: None,
            next_page_token: None,
            resolved_window: None,
            metadata_extra: None,
            additional_results: Vec::new(),
        }
    }

    pub fn json(columns: Vec<ColumnMeta>, rows: Vec<Row>, execution_time: Duration) -> Self {
        Self {
            shape: QueryResultShape::Json,
            columns,
            rows,
            affected_rows: None,
            execution_time,
            text_body: None,
            raw_bytes: None,
            next_page_token: None,
            resolved_window: None,
            metadata_extra: None,
            additional_results: Vec::new(),
        }
    }

    pub fn text(body: String, execution_time: Duration) -> Self {
        Self {
            shape: QueryResultShape::Text,
            columns: Vec::new(),
            rows: Vec::new(),
            affected_rows: None,
            execution_time,
            text_body: Some(body),
            raw_bytes: None,
            next_page_token: None,
            resolved_window: None,
            metadata_extra: None,
            additional_results: Vec::new(),
        }
    }

    pub fn binary(data: Vec<u8>, execution_time: Duration) -> Self {
        Self {
            shape: QueryResultShape::Binary,
            columns: Vec::new(),
            rows: Vec::new(),
            affected_rows: None,
            execution_time,
            text_body: None,
            raw_bytes: Some(data),
            next_page_token: None,
            resolved_window: None,
            metadata_extra: None,
            additional_results: Vec::new(),
        }
    }

    pub fn set_unsupported_types(&mut self, type_names: impl IntoIterator<Item = String>) {
        encode_unsupported_types(&mut self.metadata_extra, type_names);
    }

    pub fn take_unsupported_types(&mut self) -> Vec<String> {
        take_unsupported_types(&mut self.metadata_extra)
    }

    /// Returns whether the driver omitted result rows in this result set
    /// because an execution cap was reached.
    ///
    /// Reads the [`ROWS_TRUNCATED_METADATA_KEY`] entry in `metadata_extra`
    /// without consuming it, so callers (e.g. the audit forwarder) can inspect
    /// the flag without destroying it for later consumers. Any value other
    /// than JSON `true` — including a missing entry or a malformed value —
    /// reads as `false`; `false` is the default and does not guarantee that
    /// the driver enforced a cap.
    pub fn rows_truncated(&self) -> bool {
        self.metadata_extra
            .as_ref()
            .and_then(|metadata| metadata.get(ROWS_TRUNCATED_METADATA_KEY))
            == Some(&serde_json::Value::Bool(true))
    }

    /// Marks whether this result set omitted rows because an execution cap
    /// was reached. Only `true` is recorded; passing `false` removes any
    /// previous flag so untouched results keep `metadata_extra` empty.
    /// Unrelated `metadata_extra` entries are preserved.
    pub fn set_rows_truncated(&mut self, truncated: bool) {
        if !truncated {
            if let Some(metadata) = self.metadata_extra.as_mut() {
                metadata.remove(ROWS_TRUNCATED_METADATA_KEY);
                if metadata.is_empty() {
                    self.metadata_extra = None;
                }
            }
            return;
        }

        self.metadata_extra.get_or_insert_with(HashMap::new).insert(
            ROWS_TRUNCATED_METADATA_KEY.to_string(),
            serde_json::Value::Bool(true),
        );
    }

    /// Replaces the server notices attached to this result. An empty input
    /// removes the entry; unrelated `metadata_extra` entries are preserved.
    pub fn set_server_notices(&mut self, notices: impl IntoIterator<Item = ServerNotice>) {
        encode_server_notices(&mut self.metadata_extra, notices);
    }

    /// Replaces the audit gap of this result: the machine that ran the
    /// statement could not write its audit row. `None` removes it.
    pub fn set_audit_gap(&mut self, gap: Option<AuditGap>) {
        encode_audit_gap(&mut self.metadata_extra, gap);
    }

    /// The audit gap, without consuming it. A malformed entry reads as none.
    pub fn audit_gap(&self) -> Option<AuditGap> {
        read_audit_gap(&self.metadata_extra)
    }

    /// Reads the server notices without consuming them. A missing or
    /// malformed entry reads as no notices.
    pub fn server_notices(&self) -> Vec<ServerNotice> {
        self.metadata_extra
            .as_ref()
            .and_then(|metadata| metadata.get(SERVER_NOTICES_METADATA_KEY))
            .and_then(|value| serde_json::from_value(value.clone()).ok())
            .unwrap_or_default()
    }

    pub fn row_count(&self) -> usize {
        self.rows.len()
    }

    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Whether this result came from a statement that returned no rows to
    /// read.
    ///
    /// `UPDATE`, `DELETE`, `COMMIT` and DDL arrive as a table-shaped set with
    /// no columns and carry [`QueryResult::affected_rows`] instead of rows. A
    /// `SELECT` that matched nothing still has its columns, so it is a result
    /// set and never a statement result.
    pub fn is_statement_without_result_set(&self) -> bool {
        self.shape == QueryResultShape::Table && self.columns.is_empty()
    }

    /// Returns the number of result sets in this query result, counting the
    /// primary set. Drivers that produce a single set return `1`.
    pub fn result_set_count(&self) -> usize {
        1 + self.additional_results.len()
    }

    /// Returns `true` when the driver produced more than one result set for
    /// this batch (a `SELECT 1; SELECT 2;` style query or a multi-`SELECT`
    /// stored procedure).
    pub fn has_additional_results(&self) -> bool {
        !self.additional_results.is_empty()
    }

    /// Iterate every result set produced by the batch, primary first.
    pub fn iter_result_sets(&self) -> impl Iterator<Item = &QueryResult> {
        std::iter::once(self).chain(self.additional_results.iter())
    }

    /// Consuming iterator over every result set in the batch, primary first.
    ///
    /// Each yielded `QueryResult` has an empty `additional_results` field;
    /// the recursion is flattened at construction time via
    /// `push_additional_result`.
    pub fn into_result_sets(mut self) -> impl Iterator<Item = QueryResult> {
        let extras = std::mem::take(&mut self.additional_results);
        std::iter::once(self).chain(extras)
    }

    /// Attach a result set produced by the same batch. Flattens any nested
    /// `additional_results` from the argument so callers can safely pass a
    /// full `QueryResult` without producing a recursive tree.
    pub fn push_additional_result(&mut self, mut other: QueryResult) {
        let nested = std::mem::take(&mut other.additional_results);
        self.additional_results.push(other);
        self.additional_results.extend(nested);
    }
}

/// Opaque handle for cancelling a running query.
///
/// Returned by `Connection::execute_with_handle()`. The internal data
/// is driver-specific (e.g., PostgreSQL backend PID) but hidden from the UI.
#[derive(Debug, Clone)]
pub struct QueryHandle {
    pub id: Uuid,
}

impl QueryHandle {
    pub fn new() -> Self {
        Self { id: Uuid::new_v4() }
    }
}

impl Default for QueryHandle {
    fn default() -> Self {
        Self::new()
    }
}

/// The statement a connection is running when a cancel is requested.
///
/// A cancel request records it first and cancels only that statement later,
/// so a request delivered after the statement finished cannot stop the next
/// one run on the same connection.
#[derive(Debug, Clone)]
pub enum ActiveQuery {
    /// The driver does not track its running statement.
    Untracked,
    /// No statement is running.
    Idle,
    /// The statement identified by the handle is running.
    Running(QueryHandle),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::QueryLanguage;

    #[test]
    fn a_driver_that_cannot_enforce_read_only_refuses_only_a_required_enforcement() {
        let refusal = ReadOnlyEnforcement::Required
            .refuse_unsupported("Turso")
            .expect_err("a required enforcement is refused");
        let message = refusal.to_string();
        assert!(message.contains("Turso"), "{message}");
        assert!(message.contains("rejected before execution"), "{message}");

        assert!(
            ReadOnlyEnforcement::None
                .refuse_unsupported("Turso")
                .is_ok()
        );
    }

    #[test]
    fn resolved_window_serde_roundtrip() {
        let window = ResolvedWindow {
            start_ms: 1_000_000,
            end_ms: 2_000_000,
            language: QueryLanguage::Flux,
        };

        let serialized = serde_json::to_string(&window).expect("serialize ResolvedWindow");
        let deserialized: ResolvedWindow =
            serde_json::from_str(&serialized).expect("deserialize ResolvedWindow");

        assert_eq!(deserialized.start_ms, 1_000_000);
        assert_eq!(deserialized.end_ms, 2_000_000);
        assert_eq!(deserialized.language, QueryLanguage::Flux);
    }

    #[test]
    fn a_result_without_columns_is_a_statement_result() {
        let statement =
            QueryResult::table(Vec::new(), Vec::new(), Some(1), std::time::Duration::ZERO);
        assert!(
            statement.is_statement_without_result_set(),
            "an UPDATE arrives as a table with no columns"
        );

        let empty_select = QueryResult::table(
            vec![ColumnMeta {
                name: "id".to_string(),
                type_name: "integer".to_string(),
                kind: ColumnKind::Unknown,
                nullable: false,
                is_primary_key: true,
            }],
            Vec::new(),
            None,
            std::time::Duration::ZERO,
        );
        assert!(
            !empty_select.is_statement_without_result_set(),
            "a SELECT that matched nothing still returned a result set"
        );
    }

    #[test]
    fn query_result_resolved_window_defaults_to_none() {
        let result = QueryResult::empty();
        assert!(
            result.resolved_window.is_none(),
            "resolved_window must default to None"
        );
    }

    #[test]
    fn query_result_with_resolved_window_builder() {
        let window = ResolvedWindow {
            start_ms: 0,
            end_ms: 3_600_000,
            language: QueryLanguage::InfluxQuery,
        };

        let result = QueryResult::empty().with_resolved_window(window.clone());
        assert_eq!(result.resolved_window.as_ref(), Some(&window));
    }

    fn make_set(label: &str) -> QueryResult {
        QueryResult::table(
            vec![ColumnMeta {
                name: label.to_string(),
                type_name: "text".to_string(),
                kind: ColumnKind::Unknown,
                nullable: true,
                is_primary_key: false,
            }],
            Vec::new(),
            None,
            Duration::ZERO,
        )
    }

    #[test]
    fn default_query_result_has_no_additional_sets() {
        let result = QueryResult::empty();
        assert_eq!(result.result_set_count(), 1);
        assert!(!result.has_additional_results());
        assert_eq!(result.iter_result_sets().count(), 1);
    }

    #[test]
    fn push_additional_result_appends_in_order() {
        let mut primary = make_set("a");
        primary.push_additional_result(make_set("b"));
        primary.push_additional_result(make_set("c"));

        assert_eq!(primary.result_set_count(), 3);
        assert!(primary.has_additional_results());

        let labels: Vec<&str> = primary
            .iter_result_sets()
            .map(|r| r.columns[0].name.as_str())
            .collect();
        assert_eq!(labels, vec!["a", "b", "c"]);
    }

    #[test]
    fn push_additional_result_flattens_nested_extras() {
        // Build a "chained" result and verify push_additional_result flattens
        // the nested additional_results to avoid building a recursive tree.
        let mut inner = make_set("b");
        inner.push_additional_result(make_set("c"));

        let mut primary = make_set("a");
        primary.push_additional_result(inner);

        // Three total sets, all at the same level.
        assert_eq!(primary.result_set_count(), 3);

        for extra in &primary.additional_results {
            assert!(
                extra.additional_results.is_empty(),
                "nested additional_results should have been flattened"
            );
        }
    }

    #[test]
    fn into_result_sets_yields_primary_then_extras() {
        let mut primary = make_set("a");
        primary.push_additional_result(make_set("b"));

        let labels: Vec<String> = primary
            .into_result_sets()
            .map(|r| r.columns[0].name.clone())
            .collect();
        assert_eq!(labels, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn an_audit_gap_round_trips_without_touching_the_server_notices() {
        let mut result = QueryResult::empty();
        result.set_server_notices([ServerNotice {
            severity: "NOTICE".to_string(),
            message: "hello".to_string(),
        }]);
        let gap = AuditGap {
            machine: "vps".to_string(),
            detail: "not written".to_string(),
        };

        result.set_audit_gap(Some(gap.clone()));

        assert_eq!(result.audit_gap(), Some(gap.clone()));
        assert_eq!(result.audit_gap(), Some(gap));
        assert_eq!(result.server_notices().len(), 1);

        result.set_audit_gap(None);
        assert_eq!(result.audit_gap(), None);
        assert_eq!(result.server_notices().len(), 1);
    }

    #[test]
    fn a_malformed_audit_gap_reads_as_none() {
        let mut result = QueryResult::empty();
        result.metadata_extra = Some(HashMap::from([(
            AUDIT_GAP_METADATA_KEY.to_string(),
            serde_json::json!("nope"),
        )]));

        assert_eq!(result.audit_gap(), None);
    }

    #[test]
    fn server_notices_round_trip_without_consuming() {
        let mut result = QueryResult::empty();
        let notice = ServerNotice {
            severity: "WARNING".to_string(),
            message: "there is no transaction in progress".to_string(),
        };
        result.set_server_notices([notice.clone()]);

        assert_eq!(result.server_notices(), vec![notice.clone()]);
        assert_eq!(result.server_notices(), vec![notice]);
    }

    #[test]
    fn empty_server_notices_remove_the_key() {
        let mut result = QueryResult::empty();
        result.set_server_notices([ServerNotice {
            severity: "NOTICE".to_string(),
            message: "hello".to_string(),
        }]);
        result.set_server_notices(Vec::new());

        assert!(result.server_notices().is_empty());
        assert!(result.metadata_extra.is_none());
    }

    #[test]
    fn malformed_server_notices_read_as_empty() {
        let mut result = QueryResult::empty();
        result.metadata_extra = Some(HashMap::from([(
            SERVER_NOTICES_METADATA_KEY.to_string(),
            serde_json::json!("not a list"),
        )]));

        assert!(result.server_notices().is_empty());
    }

    #[test]
    fn server_notices_preserve_unrelated_metadata() {
        let mut result = QueryResult::empty();
        result.set_rows_truncated(true);
        result.set_server_notices([ServerNotice {
            severity: "NOTICE".to_string(),
            message: "hello".to_string(),
        }]);
        result.set_server_notices(Vec::new());

        assert!(result.rows_truncated());
    }

    #[test]
    fn unsupported_types_are_sorted_and_deduplicated() {
        let mut result = QueryResult::empty();
        result.set_unsupported_types([
            "varbit".to_string(),
            "vector".to_string(),
            "varbit".to_string(),
            String::new(),
        ]);

        assert_eq!(result.take_unsupported_types(), vec!["varbit", "vector"]);
    }

    #[test]
    fn unsupported_types_remove_malformed_metadata_without_reporting() {
        let mut result = QueryResult::empty();
        result.metadata_extra = Some(HashMap::from([(
            UNSUPPORTED_TYPES_METADATA_KEY.to_string(),
            serde_json::json!({ "type": "vector" }),
        )]));

        assert!(result.take_unsupported_types().is_empty());
        assert!(result.metadata_extra.is_none());
    }

    #[test]
    fn taking_unsupported_types_is_idempotent() {
        let mut result = QueryResult::empty();
        result.set_unsupported_types(["vector".to_string()]);

        assert_eq!(result.take_unsupported_types(), vec!["vector"]);
        assert!(result.take_unsupported_types().is_empty());
    }

    #[test]
    fn query_result_safety_rows_truncated_defaults_to_false() {
        let result = QueryResult::empty();
        assert!(!result.rows_truncated());
    }

    #[test]
    fn query_result_safety_set_rows_truncated_survives_unrelated_metadata() {
        let mut result = QueryResult::empty();
        result.set_unsupported_types(["vector".to_string()]);

        result.set_rows_truncated(true);

        assert!(result.rows_truncated());
        assert_eq!(
            result
                .metadata_extra
                .as_ref()
                .and_then(|metadata| metadata.get(UNSUPPORTED_TYPES_METADATA_KEY)),
            Some(&serde_json::json!(["vector"]))
        );
    }

    #[test]
    fn query_result_safety_clearing_rows_truncated_drops_empty_metadata() {
        let mut result = QueryResult::empty();
        result.set_rows_truncated(true);

        result.set_rows_truncated(false);

        assert!(!result.rows_truncated());
        assert!(result.metadata_extra.is_none());
    }

    #[test]
    fn query_result_safety_getter_reads_legacy_metadata_without_consuming_it() {
        let mut result = QueryResult::empty();
        result.metadata_extra = Some(HashMap::from([(
            ROWS_TRUNCATED_METADATA_KEY.to_string(),
            serde_json::json!(true),
        )]));

        assert!(result.rows_truncated());
        assert!(result.metadata_extra.is_some());
    }

    #[test]
    fn query_result_safety_getter_treats_malformed_value_as_false() {
        let mut result = QueryResult::empty();
        result.metadata_extra = Some(HashMap::from([(
            ROWS_TRUNCATED_METADATA_KEY.to_string(),
            serde_json::json!({ "truncated": true }),
        )]));

        assert!(!result.rows_truncated());
    }

    #[test]
    fn query_result_safety_setter_rejects_reversed_value() {
        let mut result = QueryResult::empty();
        result.set_rows_truncated(true);

        result.set_rows_truncated(false);

        assert!(!result.rows_truncated());
    }

    #[test]
    fn query_request_requests_no_read_only_enforcement_by_default() {
        let request = QueryRequest::new("SELECT 1");

        assert_eq!(request.read_only, ReadOnlyEnforcement::None);
        assert!(!request.read_only.is_required());
    }

    #[test]
    fn with_read_only_marks_the_request_as_requiring_enforcement() {
        let request = QueryRequest::new("SELECT 1").with_read_only(ReadOnlyEnforcement::Required);

        assert!(request.read_only.is_required());
    }

    #[test]
    fn refuse_read_only_for_instance_catalog_rejects_only_required_catalog_requests() {
        let catalog_context = |source| ExecutionContext {
            source: Some(source),
            ..Default::default()
        };
        let metric = catalog_context(crate::ExecutionSourceContext::InstanceMetricQuery {
            metric_id: "metric".to_string(),
            start_ms: 0,
            end_ms: 1,
        });
        let inspector = catalog_context(crate::ExecutionSourceContext::InstanceInspectorQuery {
            metric_id: "inspector".to_string(),
        });

        for context in [metric, inspector] {
            let plain = QueryRequest::new("SELECT 1").with_execution_context(Some(context.clone()));
            assert!(
                plain
                    .refuse_read_only_for_instance_catalog("Test driver")
                    .is_ok()
            );

            let required = plain.with_read_only(ReadOnlyEnforcement::Required);
            match required.refuse_read_only_for_instance_catalog("Test driver") {
                Err(crate::DbError::NotSupported(message)) => {
                    assert!(message.starts_with("Test driver"), "{message}");
                }
                other => panic!("expected NotSupported, got {other:?}"),
            }
        }

        let required_query =
            QueryRequest::new("SELECT 1").with_read_only(ReadOnlyEnforcement::Required);
        assert!(
            required_query
                .refuse_read_only_for_instance_catalog("Test driver")
                .is_ok()
        );
    }

    #[test]
    fn refuse_read_only_enforcement_rejects_only_required_requests() {
        let plain = QueryRequest::new("SELECT 1");
        assert!(plain.refuse_read_only_enforcement("Test driver").is_ok());

        let required = QueryRequest::new("SELECT 1").with_read_only(ReadOnlyEnforcement::Required);
        match required.refuse_read_only_enforcement("Test driver") {
            Err(crate::DbError::NotSupported(message)) => {
                assert!(message.starts_with("Test driver"), "{message}");
            }
            other => panic!("expected NotSupported, got {other:?}"),
        }
    }
}
