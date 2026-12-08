//! Runs queries and scripts on a connected profile without any UI.
//!
//! Applies the same gate the code editor applies (read-only profile, approval,
//! dangerous-query settings) and records the same Query audit events.

mod audit;
mod error;
mod gate;

#[cfg(test)]
mod tests;

use std::time::Instant;

use dbflux_core::{
    ConnectedProfile, DangerousQueryKind, QueryRequest, QueryResult, SqlSplitOptions,
};
use uuid::Uuid;

use self::audit::AuditSink;
use self::gate::{Cleared, GateFailure, gate_statement};
use crate::AppState;

pub use error::{ExecuteError, PolicyRefusal};

/// How `ExecuteRequest::text` is turned into statements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecuteMode {
    /// The whole text is one statement.
    Statement,
    /// The text is split with the connection's query language and the
    /// statements run in order until one fails.
    Script,
}

#[derive(Debug, Clone)]
pub struct ExecuteRequest {
    pub text: String,
    pub mode: ExecuteMode,
    /// Lets a statement the GUI would ask to confirm run.
    pub confirm_dangerous: bool,
}

/// Result of one statement, with the text that produced it.
#[derive(Debug, Clone)]
pub struct StatementResult {
    pub text: String,
    pub result: QueryResult,
}

#[derive(Debug, Clone)]
pub struct ExecuteOutcome {
    pub results: Vec<StatementResult>,
}

/// Runs `request` on the connected profile `profile_id`.
///
/// Every statement is gated before any runs, so a script holding one refused
/// statement changes nothing. Statements then run in order and the first
/// failure stops the run. Each statement run, and each refusal, is recorded in
/// the audit trail.
pub fn execute(
    state: &AppState,
    profile_id: Uuid,
    request: &ExecuteRequest,
) -> Result<ExecuteOutcome, ExecuteError> {
    let connected = state
        .connections()
        .get(&profile_id)
        .ok_or(ExecuteError::NotConnected { profile_id })?;
    let sink = AuditSink::new(state, profile_id, connected);

    let statements = split_statements(connected, request);
    if statements.is_empty() {
        return Err(ExecuteError::EmptyRequest);
    }

    let cleared = gate_all(state, profile_id, connected, &sink, &statements, request)?;
    let script_confirmation =
        gate_script(state, profile_id, connected, &sink, &statements, request)?;
    if let Some(kind) = script_confirmation {
        sink.dangerous_confirmed(kind);
    }
    run_all(connected, &sink, statements, cleared)
}

/// The editor checks a multi-statement buffer as a whole before it runs it, so
/// a script can need confirmation even when no single statement does (with
/// `DELETE` without `WHERE` allowed, `DELETE FROM t; SELECT 1` is still a
/// dangerous script). Returns the kind that `confirm_dangerous` let through.
fn gate_script(
    state: &AppState,
    profile_id: Uuid,
    connected: &ConnectedProfile,
    sink: &AuditSink<'_>,
    statements: &[String],
    request: &ExecuteRequest,
) -> Result<Option<DangerousQueryKind>, ExecuteError> {
    if request.mode != ExecuteMode::Script || statements.len() < 2 {
        return Ok(None);
    }

    match gate::check_dangerous(
        state,
        profile_id,
        connected,
        &request.text,
        request.confirm_dangerous,
    ) {
        Ok(cleared) if cleared.confirmed => Ok(cleared.dangerous),
        Ok(_) => Ok(None),
        Err(refusal) => {
            sink.failed(&request.text, &refusal.to_string(), 0);
            Err(ExecuteError::ScriptPolicy { refusal })
        }
    }
}

fn split_statements(connected: &ConnectedProfile, request: &ExecuteRequest) -> Vec<String> {
    match request.mode {
        ExecuteMode::Statement => {
            let text = request.text.trim();
            if text.is_empty() {
                Vec::new()
            } else {
                vec![text.to_string()]
            }
        }
        ExecuteMode::Script => connected
            .connection
            .metadata()
            .query_language
            .split_statements_with(
                &request.text,
                SqlSplitOptions::for_dialect(connected.connection.dialect()),
            ),
    }
}

fn gate_all(
    state: &AppState,
    profile_id: Uuid,
    connected: &ConnectedProfile,
    sink: &AuditSink<'_>,
    statements: &[String],
    request: &ExecuteRequest,
) -> Result<Vec<Cleared>, ExecuteError> {
    let mut cleared = Vec::with_capacity(statements.len());
    for (statement_index, text) in statements.iter().enumerate() {
        match gate_statement(
            state,
            profile_id,
            connected,
            text,
            request.confirm_dangerous,
        ) {
            Ok(statement_cleared) => cleared.push(statement_cleared),
            Err(GateFailure::Policy(refusal)) => {
                sink.failed(text, &refusal.to_string(), 0);
                return Err(ExecuteError::Policy {
                    statement_index,
                    refusal,
                });
            }
            Err(GateFailure::Validation(message)) => {
                return Err(ExecuteError::Validation {
                    statement_index,
                    message,
                });
            }
        }
    }
    Ok(cleared)
}

fn run_all(
    connected: &ConnectedProfile,
    sink: &AuditSink<'_>,
    statements: Vec<String>,
    cleared: Vec<Cleared>,
) -> Result<ExecuteOutcome, ExecuteError> {
    let mut results = Vec::with_capacity(statements.len());
    for (statement_index, (text, cleared)) in statements.into_iter().zip(cleared).enumerate() {
        if cleared.confirmed
            && let Some(kind) = cleared.dangerous
        {
            sink.dangerous_confirmed(kind);
        }

        let mut query_request = QueryRequest::new(text.clone()).with_read_only(cleared.read_only);
        if let Some(kind) = cleared.dangerous {
            query_request = query_request.with_confirmed_ceiling(kind.confirmed_ceiling());
        }

        let started_at = Instant::now();
        let outcome = connected.connection.execute(&query_request);
        let duration_ms = i64::try_from(started_at.elapsed().as_millis()).unwrap_or(i64::MAX);

        match outcome {
            Ok(result) => {
                sink.executed(&text, &result, duration_ms);
                results.push(StatementResult { text, result });
            }
            Err(source) => {
                sink.failed(&text, &source.to_string(), duration_ms);
                return Err(ExecuteError::Query {
                    statement_index,
                    source: Box::new(source),
                    completed: results,
                });
            }
        }
    }
    Ok(ExecuteOutcome { results })
}
