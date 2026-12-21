//! What the Review says after an apply stopped part-way: the driver's reason
//! and which tables were applied, which failed and which were never reached.

use dbflux_core::TableRef;

use crate::schema_diff::apply_session::ApplyRunFailure;

/// A failed apply as the callout shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct ApplyFailureReport {
    /// The driver's reason, as the run reported it.
    pub(in crate::schema_viz) reason: String,
    /// Tables of the changeset by outcome, as the run reported them.
    pub(in crate::schema_viz) tables: FailedTables,
    /// Tables that committed before the stop, by the run's own count.
    pub(in crate::schema_viz) tables_applied: usize,
    pub(in crate::schema_viz) tables_total: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct FailedTables {
    pub(in crate::schema_viz) applied: Vec<String>,
    /// Where the run stopped: the table that failed, then the tables of its
    /// unit that did not fully apply.
    pub(in crate::schema_viz) failed: Vec<String>,
    pub(in crate::schema_viz) not_attempted: Vec<String>,
}

impl ApplyFailureReport {
    /// The tables come from the run itself (`applied`, `failed`, `unfinished`
    /// and `not_attempted` on `ApplyRunFailure`); nothing is inferred from
    /// counts.
    pub(in crate::schema_viz) fn from_run(
        failure: &ApplyRunFailure,
        label: impl Fn(&TableRef) -> String,
    ) -> Self {
        let names = |tables: &[TableRef]| tables.iter().map(&label).collect::<Vec<_>>();
        let mut failed: Vec<String> = failure.failed.iter().map(&label).collect();
        failed.extend(names(&failure.unfinished));
        if failed.is_empty() {
            failed.push(failure.failed_table.clone());
        }
        Self {
            reason: failure.message.clone(),
            tables: FailedTables {
                applied: names(&failure.applied),
                failed,
                not_attempted: names(&failure.not_attempted),
            },
            tables_applied: failure.tables_applied,
            tables_total: failure.total_tables,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str) -> TableRef {
        TableRef {
            schema: None,
            name: name.to_owned(),
        }
    }

    fn failure() -> ApplyRunFailure {
        ApplyRunFailure {
            failed_table: "c".to_owned(),
            tables_applied: 2,
            total_tables: 4,
            tables_remaining: 1,
            statements_applied: 3,
            message: "boom".to_owned(),
            applied: vec![table("a"), table("b")],
            failed: Some(table("c")),
            unfinished: Vec::new(),
            not_attempted: vec![table("d")],
            audit_gaps: Vec::new(),
        }
    }

    #[test]
    fn the_runs_own_lists_name_the_tables_by_outcome() {
        let report = ApplyFailureReport::from_run(&failure(), |t| t.name.clone());
        assert_eq!(report.tables.applied, ["a", "b"]);
        assert_eq!(report.tables.failed, ["c"]);
        assert_eq!(report.tables.not_attempted, ["d"]);
        assert_eq!((report.tables_applied, report.tables_total), (2, 4));
    }

    #[test]
    fn a_unit_that_did_not_apply_is_listed_where_the_run_stopped() {
        let rolled_back = ApplyRunFailure {
            failed: None,
            unfinished: vec![table("c"), table("e")],
            ..failure()
        };
        let report = ApplyFailureReport::from_run(&rolled_back, |t| t.name.clone());
        assert_eq!(report.tables.failed, ["c", "e"]);
    }
}
