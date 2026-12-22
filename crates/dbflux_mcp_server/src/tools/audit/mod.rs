//! Audit log tools for MCP server.
//!
//! Provides tools for querying and exporting audit logs:
//! - `query_audit_logs`: Query audit logs with filters
//! - `get_audit_entry`: Get a specific audit entry by ID
//! - `export_audit_logs`: Export audit logs in CSV or JSON format

use dbflux_audit::export::AuditExportFormat;
use dbflux_audit::query::AuditQueryFilter;
use dbflux_audit::{AuditEvent, AuditService};
use rmcp::{
    ErrorData,
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock},
    schemars::JsonSchema,
    tool, tool_router,
};
use serde::Deserialize;

use crate::{
    helper::{IntoErrorData, to_json_content},
    server::DbFluxServer,
};

/// Entries returned when the caller does not pass a `limit`.
pub const DEFAULT_AUDIT_LIMIT: usize = 100;

/// Largest `limit` honored; a bigger one is lowered to this.
pub const MAX_AUDIT_LIMIT: usize = 1000;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct QueryAuditLogsParams {
    #[schemars(
        description = "Ignored: results are always limited to the calling client's own events (optional)"
    )]
    pub actor_id: Option<String>,

    #[schemars(description = "Filter by tool ID (optional)")]
    pub tool_id: Option<String>,

    #[schemars(
        description = "Filter by decision (e.g., 'allow', 'deny', 'approved', 'rejected') (optional)"
    )]
    pub decision: Option<String>,

    #[schemars(
        description = "Filter by start date in ISO8601 format (e.g., '2024-03-20T10:00:00Z') (optional)"
    )]
    pub start_date: Option<String>,

    #[schemars(
        description = "Filter by end date in ISO8601 format (e.g., '2024-03-20T23:59:59Z') (optional)"
    )]
    pub end_date: Option<String>,

    #[schemars(
        description = "Maximum number of entries to return (optional, default 100, maximum 1000)"
    )]
    pub limit: Option<usize>,

    #[schemars(description = "Filter by category (e.g., 'mcp', 'query', 'governance') (optional)")]
    pub category: Option<String>,

    #[schemars(description = "Filter by level (e.g., 'info', 'warn', 'error') (optional)")]
    pub level: Option<String>,

    #[schemars(
        description = "Filter by outcome (e.g., 'success', 'failure', 'cancelled') (optional)"
    )]
    pub outcome: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct GetAuditEntryParams {
    #[schemars(description = "Audit entry ID")]
    pub id: i64,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct ExportAuditLogsParams {
    #[schemars(
        description = "Ignored: results are always limited to the calling client's own events (optional)"
    )]
    pub actor_id: Option<String>,

    #[schemars(description = "Filter by tool ID (optional)")]
    pub tool_id: Option<String>,

    #[schemars(
        description = "Filter by decision (e.g., 'allow', 'deny', 'approved', 'rejected') (optional)"
    )]
    pub decision: Option<String>,

    #[schemars(
        description = "Filter by start date in ISO8601 format (e.g., '2024-03-20T10:00:00Z') (optional)"
    )]
    pub start_date: Option<String>,

    #[schemars(
        description = "Filter by end date in ISO8601 format (e.g., '2024-03-20T23:59:59Z') (optional)"
    )]
    pub end_date: Option<String>,

    #[schemars(
        description = "Maximum number of entries to return (optional, default 100, maximum 1000)"
    )]
    pub limit: Option<usize>,

    #[schemars(description = "Filter by category (e.g., 'mcp', 'query', 'governance') (optional)")]
    pub category: Option<String>,

    #[schemars(description = "Filter by level (e.g., 'info', 'warn', 'error') (optional)")]
    pub level: Option<String>,

    #[schemars(
        description = "Filter by outcome (e.g., 'success', 'failure', 'cancelled') (optional)"
    )]
    pub outcome: Option<String>,

    #[schemars(description = "Export format: 'csv' or 'json'")]
    pub format: String,
}

#[allow(dead_code)] // Used by query_audit_logs and export_audit_logs tools
fn parse_iso8601_to_epoch_ms(date_str: &str) -> Result<i64, String> {
    use chrono::DateTime;

    DateTime::parse_from_rfc3339(date_str)
        .map(|dt| dt.timestamp_millis())
        .map_err(|e| format!("Invalid ISO8601 date '{}': {}", date_str, e))
}

/// Common filter fields shared by query and export audit params.
struct AuditFilterInput {
    tool_id: Option<String>,
    decision: Option<String>,
    start_date: Option<String>,
    end_date: Option<String>,
    limit: Option<usize>,
    category: Option<String>,
    level: Option<String>,
    outcome: Option<String>,
}

impl AuditFilterInput {
    fn from_query(p: &QueryAuditLogsParams) -> Self {
        Self {
            tool_id: p.tool_id.clone(),
            decision: p.decision.clone(),
            start_date: p.start_date.clone(),
            end_date: p.end_date.clone(),
            limit: p.limit,
            category: p.category.clone(),
            level: p.level.clone(),
            outcome: p.outcome.clone(),
        }
    }

    fn from_export(p: &ExportAuditLogsParams) -> Self {
        Self {
            tool_id: p.tool_id.clone(),
            decision: p.decision.clone(),
            start_date: p.start_date.clone(),
            end_date: p.end_date.clone(),
            limit: p.limit,
            category: p.category.clone(),
            level: p.level.clone(),
            outcome: p.outcome.clone(),
        }
    }

    /// Builds the filter for `client_id`: the actor is always the caller,
    /// whatever the input asked for, and the limit is defaulted and capped.
    fn into_filter(self, client_id: &str) -> Result<AuditQueryFilter, String> {
        let start_epoch_ms = self
            .start_date
            .as_deref()
            .map(parse_iso8601_to_epoch_ms)
            .transpose()?;

        let end_epoch_ms = self
            .end_date
            .as_deref()
            .map(parse_iso8601_to_epoch_ms)
            .transpose()?;

        Ok(AuditQueryFilter {
            actor_id: Some(client_id.to_string()),
            tool_id: self.tool_id,
            decision: self.decision,
            start_epoch_ms,
            end_epoch_ms,
            limit: Some(
                self.limit
                    .unwrap_or(DEFAULT_AUDIT_LIMIT)
                    .min(MAX_AUDIT_LIMIT),
            ),
            level: self.level,
            category: self.category,
            action: None,
            source_id: None,
            outcome: self.outcome,
            object_type: None,
            free_text: None,
            correlation_id: None,
        })
    }
}

fn query_for_client(
    audit_service: &AuditService,
    client_id: &str,
    input: AuditFilterInput,
) -> Result<Vec<AuditEvent>, String> {
    let filter = input.into_filter(client_id)?;

    audit_service
        .query(&filter)
        .map_err(|e| format!("Failed to query audit logs: {}", e))
}

/// An entry written by another actor looks exactly like a missing one.
fn get_for_client(
    audit_service: &AuditService,
    client_id: &str,
    id: i64,
) -> Result<AuditEvent, String> {
    audit_service
        .get(id)
        .map_err(|e| format!("Failed to get audit entry: {}", e))?
        .filter(|entry| entry.actor_id == client_id)
        .ok_or_else(|| format!("Audit entry with ID {} not found", id))
}

fn export_for_client(
    audit_service: &AuditService,
    client_id: &str,
    input: AuditFilterInput,
    format: &str,
) -> Result<String, String> {
    let filter = input.into_filter(client_id)?;

    let export_format = match format.to_lowercase().as_str() {
        "csv" => AuditExportFormat::Csv,
        "json" => AuditExportFormat::Json,
        _ => {
            return Err(format!(
                "Invalid export format '{}'. Must be 'csv' or 'json'",
                format
            ));
        }
    };

    audit_service
        .export(&filter, export_format)
        .map_err(|e| format!("Failed to export audit logs: {}", e))
}

#[tool_router(router = audit_router, vis = "pub")]
impl DbFluxServer {
    #[tool(
        description = "Query your own audit logs with optional filters (tool, decision, date range, limit). Only events recorded for the calling client are returned; actor_id is ignored. Default limit 100, maximum 1000"
    )]
    async fn query_audit_logs(
        &self,
        Parameters(params): Parameters<QueryAuditLogsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let filter_input = AuditFilterInput::from_query(&params);

        let state = self.state.clone();

        self.governance
            .authorize_and_execute(
                "query_audit_logs",
                None,
                ExecutionClassification::Read,
                move || async move {
                    let runtime = state.runtime.read().await;

                    let events =
                        query_for_client(runtime.audit_service(), &state.client_id, filter_input)
                            .map_err(|e| e.into_error_data())?;

                    Ok(CallToolResult::success(vec![to_json_content(&events)?]))
                },
            )
            .await
    }

    #[tool(
        description = "Get a specific audit entry by ID. Only entries recorded for the calling client are visible; any other entry is reported as not found"
    )]
    async fn get_audit_entry(
        &self,
        Parameters(params): Parameters<GetAuditEntryParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let id = params.id;

        let state = self.state.clone();

        self.governance
            .authorize_and_execute(
                "get_audit_entry",
                None,
                ExecutionClassification::Read,
                move || async move {
                    let runtime = state.runtime.read().await;

                    let entry = get_for_client(runtime.audit_service(), &state.client_id, id)
                        .map_err(|e| e.into_error_data())?;

                    Ok(CallToolResult::success(vec![to_json_content(&entry)?]))
                },
            )
            .await
    }

    #[tool(
        description = "Export your own audit logs in CSV or JSON format with optional filters. Only events recorded for the calling client are exported; actor_id is ignored. Default limit 100, maximum 1000"
    )]
    async fn export_audit_logs(
        &self,
        Parameters(params): Parameters<ExportAuditLogsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let filter_input = AuditFilterInput::from_export(&params);
        let format = params.format;

        let state = self.state.clone();

        self.governance
            .authorize_and_execute(
                "export_audit_logs",
                None,
                ExecutionClassification::Read,
                move || async move {
                    let runtime = state.runtime.read().await;

                    let output = export_for_client(
                        runtime.audit_service(),
                        &state.client_id,
                        filter_input,
                        &format,
                    )
                    .map_err(|e| e.into_error_data())?;

                    Ok(CallToolResult::success(vec![ContentBlock::text(output)]))
                },
            )
            .await
    }
}

#[cfg(test)]
mod tests;
