//! Running a prepared apply and reporting how it went.

use dbflux_ui_base::toast::PendingToast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use gpui::AsyncApp;

use dbflux_core::{AuditGap, TableRef};

use super::prepare::{LegacyUnit, PreparedApply};
use crate::schema_diff::apply::{ExecutorError, FrozenDdlApply};
use crate::schema_diff::changeset::qualified;

/// Successful apply summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyRunOutcome {
    pub statements_applied: usize,
    pub tables_applied: usize,
    /// What the machine ran the apply's statements without an audit row for:
    /// each distinct gap once.
    pub audit_gaps: Vec<AuditGap>,
}

/// Apply failure carrying the running progress, so the user learns which
/// tables committed before the stop and which unit failed.
///
/// The table lists come from the execution itself, so
/// `applied.len() == tables_applied`, `not_attempted.len() == tables_remaining`
/// and `applied + failed + unfinished + not_attempted == total_tables`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyRunFailure {
    pub failed_table: String,
    pub tables_applied: usize,
    pub total_tables: usize,
    pub tables_remaining: usize,
    pub statements_applied: usize,
    pub message: String,
    /// Tables whose changes all committed.
    pub applied: Vec<TableRef>,
    /// The table whose change failed, when the execution says which: a
    /// managed table, a statement of a unit that does not run in a
    /// transaction, or the only table of a unit.
    pub failed: Option<TableRef>,
    /// Tables of the failing unit other than `failed` that did not fully
    /// apply: rolled back with it, or only partly committed.
    pub unfinished: Vec<TableRef>,
    /// Tables no statement of which ran.
    pub not_attempted: Vec<TableRef>,
    /// What the machine ran the statements that did run without an audit row
    /// for: each distinct gap once.
    pub audit_gaps: Vec<AuditGap>,
}

/// Runs the units in order. Synchronous: call it on a background executor.
pub fn execute_prepared(prepared: PreparedApply) -> Result<ApplyRunOutcome, Box<ApplyRunFailure>> {
    let PreparedApply {
        units,
        unit_tables,
        legacy,
        notices,
        ..
    } = prepared;
    let total_tables: usize = unit_tables.iter().map(Vec::len).sum();

    FrozenDdlApply::execute_all(units)
        .map(|outcome| ApplyRunOutcome {
            statements_applied: outcome.statements_applied,
            tables_applied: total_tables,
            audit_gaps: notices.take_gaps(),
        })
        .map_err(|failure| {
            let message = failure.error.to_string();
            let failed_unit = failure.tables_applied;
            let legacy_failed = failed_unit == 0 && legacy.is_some();
            let later: Vec<TableRef> = unit_tables
                .iter()
                .skip(failed_unit + 1)
                .flatten()
                .cloned()
                .collect();

            // A transactional unit that failed rolled back: nothing of it
            // committed. A non-transactional one committed every statement
            // before the failing one, which says how far each table got.
            let partial = legacy
                .as_ref()
                .filter(|unit| legacy_failed && !unit.transactional)
                .filter(|_| matches!(*failure.error, ExecutorError::Execution(_)));
            if let (Some(unit), Some(tables)) = (partial, unit_tables.first()) {
                let mut failed = partial_failure(
                    unit,
                    tables,
                    later,
                    total_tables,
                    failure.statements_applied,
                    message,
                );
                failed.audit_gaps = notices.take_gaps();
                return Box::new(failed);
            }

            let applied: Vec<TableRef> = unit_tables
                .iter()
                .take(failed_unit)
                .flatten()
                .cloned()
                .collect();
            let unit = unit_tables.get(failed_unit).cloned().unwrap_or_default();
            let (failed, unfinished) = match <[TableRef; 1]>::try_from(unit) {
                Ok([only]) => (Some(only), Vec::new()),
                Err(unit) => (None, unit),
            };
            let message = match &legacy {
                Some(unit) if legacy_failed && unit.transactional => {
                    format!("{message} (nothing of this unit was applied)")
                }
                _ => message,
            };
            Box::new(ApplyRunFailure {
                failed_table: qualified(&failure.failed_table),
                tables_applied: applied.len(),
                total_tables,
                tables_remaining: later.len(),
                statements_applied: failure.statements_applied,
                message,
                applied,
                failed,
                unfinished,
                not_attempted: later,
                audit_gaps: notices.take_gaps(),
            })
        })
}

/// A failure of the legacy unit on a driver without transactional DDL: the
/// first `committed_statements` statements are applied. `selected` are the
/// unit's tables and `later` the tables of the units that never started.
fn partial_failure(
    unit: &LegacyUnit,
    selected: &[TableRef],
    later: Vec<TableRef>,
    total_tables: usize,
    committed_statements: usize,
    message: String,
) -> ApplyRunFailure {
    let failing_table = unit.statement_tables.get(committed_statements);
    let (committed, pending) = unit
        .statement_tables
        .split_at(committed_statements.min(unit.statement_tables.len()));

    let mut applied = Vec::new();
    let mut failed = None;
    let mut unfinished = Vec::new();
    let mut not_attempted = Vec::new();
    for table in selected {
        if Some(table) == failing_table {
            failed = Some(table.clone());
        } else if !pending.contains(table) {
            applied.push(table.clone());
        } else if committed.contains(table) {
            unfinished.push(table.clone());
        } else {
            not_attempted.push(table.clone());
        }
    }
    not_attempted.extend(later);

    ApplyRunFailure {
        failed_table: qualified(failing_table.unwrap_or(&unit.label)),
        tables_applied: applied.len(),
        total_tables,
        tables_remaining: not_attempted.len(),
        statements_applied: committed_statements,
        message,
        applied,
        failed,
        unfinished,
        not_attempted,
        audit_gaps: Vec::new(),
    }
}

/// The sentence that says how far a failed apply got and where it stopped.
pub fn apply_failure_message(failure: &ApplyRunFailure) -> String {
    dbflux_i18n::t!(
        "document.schema_diff.toast.apply_partial_failure",
        applied = failure.tables_applied,
        total = failure.total_tables,
        statements = failure.statements_applied,
        table = failure.failed_table.as_str(),
        error = failure.message.as_str(),
        remaining = failure.tables_remaining
    )
}

/// Surfaces a failure to the user. Only the first catch site calls this.
pub fn report_apply_failure(failure: &ApplyRunFailure, cx: &AsyncApp) {
    report_error_async(
        UserFacingError::new(ErrorKind::Driver, apply_failure_message(failure)),
        cx,
    );
}

/// Tells the operator about each statement of the run that a machine ran
/// without an audit row, whether or not the run succeeded.
pub fn report_apply_audit_gaps(
    result: &Result<ApplyRunOutcome, Box<ApplyRunFailure>>,
    cx: &AsyncApp,
) {
    let gaps = match result {
        Ok(outcome) => &outcome.audit_gaps,
        Err(failure) => &failure.audit_gaps,
    };
    crate::result_warnings::report_audit_gaps_async(gaps, cx);
}

pub fn applied_toast(outcome: &ApplyRunOutcome) -> PendingToast {
    PendingToast {
        message: dbflux_i18n::t!(
            "document.schema_diff.toast.applied",
            statements = outcome.statements_applied,
            tables = outcome.tables_applied
        ),
        is_error: false,
    }
}
