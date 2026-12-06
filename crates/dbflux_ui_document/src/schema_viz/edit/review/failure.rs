//! What the Review says after an apply stopped part-way: the driver's reason
//! and which tables were applied, which failed and which were never reached.

use dbflux_core::TableRef;

use crate::schema_diff::apply_session::ApplyRunFailure;

/// A failed apply as the callout shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct ApplyFailureReport {
    /// The driver's reason, as the run reported it.
    pub(in crate::schema_viz) reason: String,
    /// Tables of the changeset by outcome. `None` when the run's counts do
    /// not line up with the tables the Review listed, so no name is guessed.
    pub(in crate::schema_viz) tables: Option<FailedTables>,
    /// Tables that committed before the stop, by the run's own count.
    pub(in crate::schema_viz) tables_applied: usize,
    pub(in crate::schema_viz) tables_total: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::schema_viz) struct FailedTables {
    pub(in crate::schema_viz) applied: Vec<String>,
    pub(in crate::schema_viz) failed: Vec<String>,
    pub(in crate::schema_viz) not_attempted: Vec<String>,
}

impl ApplyFailureReport {
    /// `order` is the tables of the changeset in the order the apply reaches
    /// them. The run reports counts; the names come from that order: the
    /// first `tables_applied` committed, the last `tables_remaining` were not
    /// reached, and the ones between are the unit that failed.
    ///
    /// The session should report these tables itself (`applied`, `failed` and
    /// `not_attempted` as `TableRef`s on `ApplyRunFailure`), which would make
    /// this exact for a driver whose DDL is not transactional.
    pub(in crate::schema_viz) fn from_run(
        failure: &ApplyRunFailure,
        order: &[TableRef],
        label: impl Fn(&TableRef) -> String,
    ) -> Self {
        let tables = (order.len() == failure.total_tables
            && failure.tables_applied + failure.tables_remaining <= order.len())
        .then(|| {
            let failing_end = order.len() - failure.tables_remaining;
            let names = |from: usize, to: usize| {
                order
                    .iter()
                    .skip(from)
                    .take(to.saturating_sub(from))
                    .map(&label)
                    .collect::<Vec<_>>()
            };
            let mut failed = names(failure.tables_applied, failing_end);
            if failed.is_empty() {
                failed.push(failure.failed_table.clone());
            }
            FailedTables {
                applied: names(0, failure.tables_applied),
                failed,
                not_attempted: names(failing_end, order.len()),
            }
        });
        Self {
            reason: failure.message.clone(),
            tables,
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

    fn failure(applied: usize, total: usize, remaining: usize) -> ApplyRunFailure {
        ApplyRunFailure {
            failed_table: "orders".to_owned(),
            tables_applied: applied,
            total_tables: total,
            tables_remaining: remaining,
            statements_applied: 3,
            message: "boom".to_owned(),
        }
    }

    #[test]
    fn the_run_counts_split_the_order_into_applied_failed_and_not_attempted() {
        let order = [table("a"), table("b"), table("c"), table("d")];
        let report = ApplyFailureReport::from_run(&failure(2, 4, 1), &order, |t| t.name.clone());
        let tables = report.tables.expect("the counts line up");
        assert_eq!(tables.applied, ["a", "b"]);
        assert_eq!(tables.failed, ["c"]);
        assert_eq!(tables.not_attempted, ["d"]);
    }

    #[test]
    fn counts_that_do_not_match_the_listed_tables_name_nobody() {
        let order = [table("a"), table("b")];
        let report = ApplyFailureReport::from_run(&failure(1, 3, 1), &order, |t| t.name.clone());
        assert!(report.tables.is_none());
        assert_eq!((report.tables_applied, report.tables_total), (1, 3));
    }
}
