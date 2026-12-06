//! Running a prepared apply and reporting how it went.

use dbflux_ui_base::toast::PendingToast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use gpui::AsyncApp;

use dbflux_core::TableRef;

use super::prepare::{LegacyUnit, PreparedApply};
use crate::schema_diff::apply::{ExecutorError, FrozenDdlApply};
use crate::schema_diff::changeset::qualified;

/// Successful apply summary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyRunOutcome {
    pub statements_applied: usize,
    pub tables_applied: usize,
}

/// Apply failure carrying the running progress, so the user learns how many
/// tables committed before the stop and which unit failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyRunFailure {
    pub failed_table: String,
    pub tables_applied: usize,
    pub total_tables: usize,
    pub tables_remaining: usize,
    pub statements_applied: usize,
    pub message: String,
}

/// Runs the units in order. Synchronous: call it on a background executor.
pub fn execute_prepared(prepared: PreparedApply) -> Result<ApplyRunOutcome, ApplyRunFailure> {
    let PreparedApply {
        units,
        unit_tables,
        legacy,
        ..
    } = prepared;
    let total_tables: usize = unit_tables.iter().sum();

    FrozenDdlApply::execute_all(units)
        .map(|outcome| ApplyRunOutcome {
            statements_applied: outcome.statements_applied,
            tables_applied: total_tables,
        })
        .map_err(|failure| {
            let message = failure.error.to_string();
            let failed_unit = failure.tables_applied;
            let legacy_failed = failed_unit == 0 && legacy.is_some();

            // A transactional unit that failed rolled back: nothing of it
            // committed. A non-transactional one committed every statement
            // before the failing one, which says how far each table got.
            let partial = legacy
                .as_ref()
                .filter(|unit| legacy_failed && !unit.transactional)
                .filter(|_| matches!(*failure.error, ExecutorError::Execution(_)));
            if let Some(unit) = partial {
                return partial_failure(unit, failure.statements_applied, total_tables, message);
            }

            let tables_applied = unit_tables.iter().take(failed_unit).sum();
            let failing = unit_tables.get(failed_unit).copied().unwrap_or(1);
            let message = match &legacy {
                Some(unit) if legacy_failed && unit.transactional => {
                    format!("{message} (nothing of this unit was applied)")
                }
                _ => message,
            };
            ApplyRunFailure {
                failed_table: qualified(&failure.failed_table),
                tables_applied,
                total_tables,
                tables_remaining: total_tables.saturating_sub(tables_applied + failing),
                statements_applied: failure.statements_applied,
                message,
            }
        })
}

/// A failure of the legacy unit on a driver without transactional DDL: the
/// first `committed_statements` statements are applied.
fn partial_failure(
    unit: &LegacyUnit,
    committed_statements: usize,
    total_tables: usize,
    message: String,
) -> ApplyRunFailure {
    let failing_table = unit.statement_tables.get(committed_statements);
    let finished = |table: &TableRef| {
        unit.statement_tables
            .iter()
            .rposition(|candidate| candidate == table)
            .is_none_or(|last| last < committed_statements)
    };
    let tables_applied = unit
        .selected
        .iter()
        .filter(|table| Some(*table) != failing_table && finished(table))
        .count();
    let failing_counts = failing_table.is_some_and(|table| unit.selected.contains(table));

    ApplyRunFailure {
        failed_table: qualified(failing_table.unwrap_or(&unit.label)),
        tables_applied,
        total_tables,
        tables_remaining: total_tables.saturating_sub(tables_applied + usize::from(failing_counts)),
        statements_applied: committed_statements,
        message,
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
