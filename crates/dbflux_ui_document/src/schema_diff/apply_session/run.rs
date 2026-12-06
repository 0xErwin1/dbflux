//! Running a prepared apply and reporting how it went.

use dbflux_ui_base::toast::PendingToast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use gpui::AsyncApp;

use super::prepare::PreparedApply;
use crate::schema_diff::apply::FrozenDdlApply;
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
        units, unit_tables, ..
    } = prepared;
    let total_tables: usize = unit_tables.iter().sum();

    FrozenDdlApply::execute_all(units)
        .map(|outcome| ApplyRunOutcome {
            statements_applied: outcome.statements_applied,
            tables_applied: total_tables,
        })
        .map_err(|failure| {
            let tables_applied = unit_tables.iter().take(failure.tables_applied).sum();
            let failing = unit_tables
                .get(failure.tables_applied)
                .copied()
                .unwrap_or(1);
            ApplyRunFailure {
                failed_table: qualified(&failure.failed_table),
                tables_applied,
                total_tables,
                tables_remaining: total_tables.saturating_sub(tables_applied + failing),
                statements_applied: failure.statements_applied,
                message: failure.error.to_string(),
            }
        })
}

/// Surfaces a failure to the user. Only the first catch site calls this.
pub fn report_apply_failure(failure: &ApplyRunFailure, cx: &AsyncApp) {
    report_error_async(
        UserFacingError::new(
            ErrorKind::Driver,
            dbflux_i18n::t!(
                "document.schema_diff.toast.apply_partial_failure",
                applied = failure.tables_applied,
                total = failure.total_tables,
                statements = failure.statements_applied,
                table = failure.failed_table.as_str(),
                error = failure.message.as_str(),
                remaining = failure.tables_remaining
            ),
        ),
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
