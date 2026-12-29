//! The read-only half of an approval's detail: the plan's text, the rows it
//! would touch and a sample of them.
//!
//! Three calls reach the database, and none of them writes: the connection's
//! own planner turns the redacted arguments into the statement text (planning
//! runs nothing), `count_table` counts the rows the call's predicate selects,
//! and `browse_table` reads a few of them. Both reads carry
//! `ReadOnlyEnforcement::Required`, so the database refuses a write while they
//! run, and a driver that cannot enforce that is not asked to run them at all.
//! The pending statement itself is never executed.

use std::sync::Arc;
use std::time::Duration;

use dbflux_approval::ExecutionPlan;
use dbflux_core::{
    ColumnAssignment, Connection, ConnectionProfile, DatabaseCategory, MutationRequest, Pagination,
    ReadOnlyEnforcement, SemanticFilter, SemanticRequest, SqlDeleteRequest, SqlUpdateRequest,
    TableBrowseRequest, TableCountRequest, TableRef, Value, parse_semantic_filter_json,
};
use dbflux_ipc::daemon_socket::{RowEstimate, RowSample, error_code};

use super::{unavailable_estimate, unavailable_sample};
use crate::operator::OperatorServer;
use crate::operator::connect::{AuthWait, connect_profile};

/// How many rows a sample holds.
const SAMPLE_ROWS: usize = 5;

/// How many columns a sample holds.
const SAMPLE_COLUMNS: usize = 24;

/// How many characters of a text cell a sample keeps.
const SAMPLE_CELL_CHARS: usize = 200;

/// How long the daemon waits for the connection and the three calls together.
const PREVIEW_TIMEOUT: Duration = Duration::from_secs(20);

const REDACTED: &str = "[REDACTED]";

/// What the preview found out.
pub(super) struct Preview {
    pub(super) language: Option<String>,
    pub(super) text: Option<String>,
    /// How many secret values the planned text had removed.
    pub(super) text_redactions: usize,
    pub(super) estimate: RowEstimate,
    pub(super) sample: RowSample,
}

impl Preview {
    fn unavailable(reason: impl Into<String>) -> Self {
        let reason = reason.into();
        Self {
            language: None,
            text: None,
            text_redactions: 0,
            estimate: unavailable_estimate(reason.clone()),
            sample: unavailable_sample(reason),
        }
    }
}

/// The tools the daemon can preview, and what each selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreviewKind {
    Delete,
    Update,
    Truncate,
}

fn kind_of(tool_id: &str) -> Option<PreviewKind> {
    match tool_id {
        "delete_records" => Some(PreviewKind::Delete),
        "update_records" => Some(PreviewKind::Update),
        "truncate_table" => Some(PreviewKind::Truncate),
        _ => None,
    }
}

/// The table and the predicate a call selects rows by.
struct Target {
    table: TableRef,
    filter: Option<SemanticFilter>,
}

fn target_of(kind: PreviewKind, payload: &serde_json::Value) -> Result<Target, String> {
    let table = payload
        .get("table")
        .and_then(serde_json::Value::as_str)
        .filter(|table| !table.is_empty())
        .ok_or_else(|| "the call names no table".to_string())?;
    let table = TableRef::from_qualified(table);
    let filter = match kind {
        PreviewKind::Truncate => None,
        PreviewKind::Delete | PreviewKind::Update => Some(
            parse_semantic_filter_json(payload.get("where").unwrap_or(&serde_json::Value::Null))?
                .ok_or_else(|| "the call has no where clause".to_string())?,
        ),
    };
    Ok(Target { table, filter })
}

/// The mutation the call asks for, built from `payload`.
fn mutation_of(
    kind: PreviewKind,
    payload: &serde_json::Value,
    target: &Target,
) -> Result<Option<MutationRequest>, String> {
    let Some(filter) = target.filter.clone() else {
        return Ok(None);
    };
    match kind {
        PreviewKind::Truncate => Ok(None),
        PreviewKind::Delete => Ok(Some(MutationRequest::sql_delete_many(
            SqlDeleteRequest::new(
                target.table.name.clone(),
                target.table.schema.clone(),
                filter,
            ),
        ))),
        PreviewKind::Update => {
            let set = payload
                .get("set")
                .and_then(serde_json::Value::as_object)
                .ok_or_else(|| "the call's set is not an object".to_string())?;
            let changes = set
                .iter()
                .map(|(name, value)| ColumnAssignment {
                    name: name.clone(),
                    value: json_to_value(value.clone()),
                    type_name: None,
                    expression: None,
                })
                .collect();
            Ok(Some(MutationRequest::sql_update_many(
                SqlUpdateRequest::with_typed_changes(
                    target.table.name.clone(),
                    target.table.schema.clone(),
                    filter,
                    changes,
                ),
            )))
        }
    }
}

fn json_to_value(value: serde_json::Value) -> Value {
    match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(flag) => Value::Bool(flag),
        serde_json::Value::Number(number) => number
            .as_i64()
            .map(Value::Int)
            .or_else(|| number.as_f64().map(Value::Float))
            .unwrap_or_else(|| Value::Text(number.to_string())),
        serde_json::Value::String(text) => Value::Text(text),
        other => Value::Json(other.to_string()),
    }
}

impl OperatorServer {
    /// Previews `plan` against its profile, read-only. `redacted` is the
    /// plan's arguments with their secrets replaced: the statement text is
    /// generated from them, while the estimate and the sample use the real
    /// predicate, which only the database sees.
    pub(super) async fn preview_plan(
        &self,
        profile: Option<&ConnectionProfile>,
        plan: &ExecutionPlan,
        redacted: &serde_json::Value,
    ) -> Preview {
        let Some(kind) = kind_of(&plan.tool_id) else {
            return Preview::unavailable(format!(
                "the daemon has no read-only preview for the tool '{}'; its arguments are \
                 shown redacted",
                plan.tool_id
            ));
        };
        let Some(profile) = profile else {
            return Preview::unavailable(format!(
                "the connection {} is not a profile of this daemon",
                plan.connection_id
            ));
        };
        let (real, shown) = match (target_of(kind, &plan.payload), target_of(kind, redacted)) {
            (Ok(real), Ok(shown)) => (real, shown),
            (Err(reason), _) | (_, Err(reason)) => {
                return Preview::unavailable(format!("the call cannot be previewed: {reason}"));
            }
        };
        if let Err(reason) = self.refuse_preview(profile) {
            return Preview::unavailable(reason);
        }

        let auth_wait = AuthWait::default();
        let connect = connect_profile(
            &self.state,
            &self.store,
            profile,
            "operator-approval-preview",
            &auth_wait,
            self.driver_connect_limit,
            None,
        );
        let (connection, lease) = match tokio::time::timeout(PREVIEW_TIMEOUT, connect).await {
            Ok(Ok(opened)) => opened,
            Ok(Err(failure)) => {
                return Preview::unavailable(format!(
                    "the daemon could not connect to run the preview ({}): {}",
                    failure.code, failure.message
                ));
            }
            Err(_) => {
                // A tunnel still starting stops with the wait for it.
                auth_wait.close();
                return Preview::unavailable(format!(
                    "connecting for the preview did not finish within {} s",
                    PREVIEW_TIMEOUT.as_secs()
                ));
            }
        };

        let worker = Arc::clone(&connection);
        let payload_for_text = redacted.clone();
        let outcome = tokio::time::timeout(
            PREVIEW_TIMEOUT,
            tokio::task::spawn_blocking(move || {
                let _lease = lease;
                run_preview(worker.as_ref(), kind, &real, &shown, &payload_for_text)
            }),
        )
        .await;
        close_quietly(connection);

        match outcome {
            Ok(Ok(preview)) => preview,
            Ok(Err(error)) => Preview::unavailable(format!("the preview did not finish: {error}")),
            Err(_) => Preview::unavailable(format!(
                "the preview did not finish within {} s",
                PREVIEW_TIMEOUT.as_secs()
            )),
        }
    }

    /// The reasons the daemon will not run any read for this profile at all.
    fn refuse_preview(&self, profile: &ConnectionProfile) -> Result<(), String> {
        crate::daemon::egress::check_served(
            &self.state.driver_registry,
            profile,
            self.egress_mode,
        )?;
        crate::daemon::egress::check_hop_egress_in(
            &self.state.driver_registry,
            profile,
            self.egress_mode,
        )
        .map_err(|refusal| format!("{}: {refusal}", error_code::EGRESS_UNVERIFIABLE))?;
        let driver = self
            .state
            .driver_registry
            .get(&profile.driver_id())
            .ok_or_else(|| {
                format!(
                    "the driver '{}' is not available on this daemon",
                    profile.driver_id()
                )
            })?;
        if !driver.metadata().enforces_read_only() {
            return Err(format!(
                "the driver '{}' cannot enforce read-only execution, so the daemon runs no read \
                 on it for a preview",
                profile.driver_id()
            ));
        }
        Ok(())
    }
}

/// Plans the text and runs the two reads. Runs on the blocking pool.
fn run_preview(
    connection: &dyn Connection,
    kind: PreviewKind,
    real: &Target,
    shown: &Target,
    redacted: &serde_json::Value,
) -> Preview {
    if connection.metadata().category != DatabaseCategory::Relational {
        return Preview::unavailable(
            "the preview reads rows of a relational table, and this connection's driver is not \
             relational",
        );
    }
    let (language, text, text_redactions) = plan_text(connection, kind, shown, redacted);
    Preview {
        language,
        text,
        text_redactions,
        estimate: estimate_rows(connection, real),
        sample: sample_rows(connection, real),
    }
}

/// The statement the tool would run, from the redacted arguments, planned and
/// never executed.
fn plan_text(
    connection: &dyn Connection,
    kind: PreviewKind,
    shown: &Target,
    redacted: &serde_json::Value,
) -> (Option<String>, Option<String>, usize) {
    let planned: Result<(Option<String>, String), String> = if kind == PreviewKind::Truncate {
        connection
            .build_truncate_sql(&shown.table.name)
            .map(|text| (Some(language_of(connection)), text))
            .map_err(|error| error.to_string())
    } else {
        plan_mutation_text(connection, kind, shown, redacted)
    };
    match planned {
        Ok((language, text)) => {
            let shown = dbflux_audit::redaction::redact_text(&text);
            (language, Some(shown.redacted), shown.redaction_count)
        }
        Err(error) => {
            log::debug!("an approval's statement could not be planned for display: {error}");
            (None, None, 0)
        }
    }
}

/// The grammar the connection's own statements are written in.
fn language_of(connection: &dyn Connection) -> String {
    connection
        .metadata()
        .query_language
        .editor_mode()
        .to_string()
}

fn plan_mutation_text(
    connection: &dyn Connection,
    kind: PreviewKind,
    shown: &Target,
    redacted: &serde_json::Value,
) -> Result<(Option<String>, String), String> {
    let mutation = mutation_of(kind, redacted, shown)?
        .ok_or_else(|| "the call has no mutation to plan".to_string())?;
    let plan = connection
        .plan_semantic_request(&SemanticRequest::Mutation(mutation))
        .map_err(|error| error.to_string())?;
    plan.primary_query()
        .map(|query| {
            (
                Some(query.language.editor_mode().to_string()),
                query.text.clone(),
            )
        })
        .ok_or_else(|| "the driver planned no query".to_string())
}

/// How many rows the call's predicate selects, counted read-only.
fn estimate_rows(connection: &dyn Connection, target: &Target) -> RowEstimate {
    let mut request =
        TableCountRequest::new(target.table.clone()).with_read_only(ReadOnlyEnforcement::Required);
    request.semantic_filter = target.filter.clone();
    match connection.count_table(&request) {
        Ok(rows) => RowEstimate::Available {
            rows,
            exact: true,
            method: "count".to_string(),
        },
        Err(error) => unavailable_estimate(format!("the driver could not count the rows: {error}")),
    }
}

/// A few of the rows the call's predicate selects, read read-only, with the
/// cells that look like secrets replaced and the rest bounded.
fn sample_rows(connection: &dyn Connection, target: &Target) -> RowSample {
    let mut request =
        TableBrowseRequest::new(target.table.clone()).with_read_only(ReadOnlyEnforcement::Required);
    request.pagination = Pagination::Offset {
        limit: u32::try_from(SAMPLE_ROWS + 1).unwrap_or(u32::MAX),
        offset: 0,
    };
    request.semantic_filter = target.filter.clone();
    let result = match connection.browse_table(&request) {
        Ok(result) => result,
        Err(error) => {
            return unavailable_sample(format!("the driver could not read the rows: {error}"));
        }
    };

    let mut truncated = result.rows.len() > SAMPLE_ROWS || result.columns.len() > SAMPLE_COLUMNS;
    let columns: Vec<String> = result
        .columns
        .iter()
        .take(SAMPLE_COLUMNS)
        .map(|column| column.name.clone())
        .collect();
    let secret_columns: Vec<bool> = columns
        .iter()
        .map(|name| dbflux_audit::redaction::is_secret_name(name))
        .collect();
    let redacted_columns = columns
        .iter()
        .zip(&secret_columns)
        .filter(|(_, secret)| **secret)
        .map(|(name, _)| name.clone())
        .collect();
    let rows = result
        .rows
        .into_iter()
        .take(SAMPLE_ROWS)
        .map(|row| {
            row.into_iter()
                .take(SAMPLE_COLUMNS)
                .zip(&secret_columns)
                .map(|(cell, secret)| {
                    if *secret {
                        Value::Text(REDACTED.to_string())
                    } else {
                        bounded_cell(cell, &mut truncated)
                    }
                })
                .collect()
        })
        .collect();
    RowSample::Available {
        columns,
        rows,
        truncated,
        redacted_columns,
    }
}

/// A cell as the sample carries it: text redacted of secret-looking content
/// and cut, bytes by their size.
fn bounded_cell(cell: Value, truncated: &mut bool) -> Value {
    let mut cut = |text: String| -> String {
        let text = dbflux_audit::redaction::redact_text(&text).redacted;
        if text.chars().count() > SAMPLE_CELL_CHARS {
            *truncated = true;
            let mut kept: String = text.chars().take(SAMPLE_CELL_CHARS).collect();
            kept.push('…');
            kept
        } else {
            text
        }
    };
    match cell {
        Value::Text(text) => Value::Text(cut(text)),
        Value::Json(text) => Value::Json(cut(text)),
        Value::Bytes(bytes) => {
            *truncated = true;
            Value::Text(format!("<{} bytes>", bytes.len()))
        }
        other => other,
    }
}

/// Closes a connection the preview opened, when nothing else holds it.
fn close_quietly(mut connection: Arc<dyn Connection>) {
    if let Some(connection) = Arc::get_mut(&mut connection)
        && let Err(error) = connection.close()
    {
        log::warn!("a preview's connection did not close: {error}");
    }
}
