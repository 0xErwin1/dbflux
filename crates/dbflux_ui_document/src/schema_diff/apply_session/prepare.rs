//! Freezing a multi-table selection into the units an apply runs.
//!
//! The selection becomes one changeset ordered by `plan_apply_order`. Its
//! legacy statements run as a single unit (one transaction on a driver with
//! transactional DDL), followed by each table the driver rebuilds through its
//! own planner. Everything is generated and prepared before anything runs, so
//! a refusal leaves the database untouched.

use std::collections::BTreeSet;
use std::sync::Arc;

use dbflux_core::{
    ApplyPlan, Connection, DbError, ReviewRow, TableChange, TableCreationMetadata, TableInfo,
    TableRef,
};

use crate::schema_diff::apply::{DdlApplyDeps, ExecutorError, FrozenDdlApply};
use crate::schema_diff::changeset::{build_changeset_statements, qualified};

/// The changes to apply, as the diff reported them (`TableAdded`,
/// `TableRemoved` and `TableModified` with only the selected changes).
#[derive(Debug, Clone, Default)]
pub struct ChangesetSelection {
    pub changes: Vec<TableChange>,
    /// Creation metadata of the new tables, looked up by schema and name.
    pub creation_metadata: Vec<TableCreationMetadata>,
    /// Where the same connection can read the new tables while the target does
    /// not have them yet.
    pub copy_schema: Option<String>,
}

/// A selection prepared for execution.
pub struct PreparedApply {
    /// The units to run, in order: the legacy unit first, then the managed
    /// tables.
    pub(super) units: Vec<FrozenDdlApply>,
    /// The tables the user selected in each unit, aligned with `units`, in the
    /// order the unit reaches them. A table only touched by a dependent
    /// foreign key step is not listed.
    pub(super) unit_tables: Vec<Vec<TableRef>>,
    /// What the legacy unit (always `units[0]` when present) runs.
    pub(super) legacy: Option<LegacyUnit>,
    pub plan: ApplyPlan,
    /// Every warning of the apply, the units' own first and then what the
    /// apply as a whole adds. The schema diff shows this list.
    pub warnings: Vec<String>,
    /// What each unit's own driver or planner says, aligned with `units`, so
    /// a consumer can attribute a note to the table that raised it.
    pub(super) unit_warnings: Vec<Vec<String>>,
    /// Whether a failure leaves nothing applied: a single unit that is
    /// transactional.
    pub atomic: bool,
    /// Where the units' statements leave what a machine said about them.
    pub(super) notices: crate::result_warnings::NoticeLog,
}

/// The statements of the legacy unit and the tables they belong to, so a
/// failure part-way can be mapped back to a table.
pub(super) struct LegacyUnit {
    /// The table of each statement, aligned with the unit's statements.
    pub(super) statement_tables: Vec<TableRef>,
    /// Whether the unit runs in one transaction.
    pub(super) transactional: bool,
    pub(super) label: TableRef,
}

/// What a table the driver alters through its own planner shows in a preview.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedPreview {
    pub table: TableRef,
    pub statements: Vec<String>,
    /// The statements are the driver's illustrative plan, not SQL the apply
    /// submits.
    pub driver_managed: bool,
    /// How the driver carries the change out. A rebuild copies the table; the
    /// wording of its warnings is the driver's and says nothing the UI keys on.
    pub route: dbflux_core::TableAlterRoute,
}

impl PreparedApply {
    /// The Review rows in global apply order, for numbering.
    pub fn review_rows(&self) -> Vec<ReviewRow> {
        self.plan.review_rows()
    }

    /// The statements of each table the driver rebuilds through its own
    /// planner, which no plan step carries.
    pub fn managed_previews(&self) -> Vec<ManagedPreview> {
        let skip = usize::from(self.legacy.is_some());
        self.units
            .iter()
            .skip(skip)
            .map(|unit| ManagedPreview {
                table: unit.table().clone(),
                statements: unit.preview_statements(),
                driver_managed: unit.preview_is_driver_managed(),
                route: unit.preview_route(),
            })
            .collect()
    }

    /// The statements the apply submits as written, as one script. What a
    /// driver plans itself for a rebuilt table is illustrative and is not in
    /// it.
    pub fn executable_preview(&self) -> String {
        let statements: Vec<String> = self
            .units
            .iter()
            .filter(|unit| !unit.preview_is_driver_managed())
            .flat_map(FrozenDdlApply::preview_statements)
            .collect();
        preview_text(&statements)
    }

    /// What a confirmation shows: the executable statements, then one comment
    /// line for each table the driver rebuilds through its own planner.
    /// `label` names a table.
    pub fn confirm_preview(&self, label: impl Fn(&TableRef) -> String) -> String {
        let plans: Vec<(String, usize)> = self
            .managed_previews()
            .iter()
            .filter(|preview| preview.driver_managed)
            .map(|preview| (label(&preview.table), preview.statements.len()))
            .collect();
        with_driver_plan_notes(&self.executable_preview(), &plans)
    }

    /// What the driver's planner says about each table it rebuilds itself,
    /// beside the table, in the order of `managed_previews`.
    pub fn managed_warnings(&self) -> Vec<(TableRef, Vec<String>)> {
        let skip = usize::from(self.legacy.is_some());
        self.units
            .iter()
            .zip(&self.unit_warnings)
            .skip(skip)
            .map(|(unit, warnings)| (unit.table().clone(), warnings.clone()))
            .collect()
    }

    pub fn unit_count(&self) -> usize {
        self.units.len()
    }

    pub fn table_count(&self) -> usize {
        self.unit_tables.iter().map(Vec::len).sum()
    }
}

pub fn prepare_changeset(
    connection: &Arc<dyn Connection>,
    deps: DdlApplyDeps,
    before: &[TableInfo],
    selection: &ChangesetSelection,
) -> Result<PreparedApply, ExecutorError> {
    let built = build_changeset_statements(
        connection.as_ref(),
        before,
        &selection.changes,
        &selection.creation_metadata,
        selection.copy_schema.as_deref(),
    )?;

    let notices = deps.notices.clone();
    let mut units = Vec::new();
    let mut unit_tables = Vec::new();
    let mut atomic = true;
    let mut legacy = None;

    if !built.statements.is_empty() {
        let managed_tables: Vec<&TableRef> =
            built.managed.iter().map(|alter| &alter.table).collect();
        let statement_tables: Vec<TableRef> = built
            .plan
            .steps
            .iter()
            .zip(&built.step_statements)
            .flat_map(|(step, statements)| statements.iter().map(|_| step.table.clone()))
            .collect();
        let selected = selected_tables(&selection.changes, &managed_tables, &statement_tables);
        let touched = tables_with_statements(&built.plan, &built.step_statements);
        let label = unit_label(&touched);
        let transactional = connection.supports_transactional_ddl();
        unit_tables.push(selected);
        atomic &= transactional;
        units.push(FrozenDdlApply::legacy_unit(
            label.clone(),
            deps.clone(),
            built.statements.clone(),
        ));
        legacy = Some(LegacyUnit {
            statement_tables,
            transactional,
            label,
        });
    }

    for alter in &built.managed {
        let planner = connection.table_alter_planner().ok_or_else(|| {
            ExecutorError::Generation(
                "managed table alteration planner disappeared during preparation".to_string(),
            )
        })?;
        let prepared = planner
            .prepare(&alter.request)
            .map_err(|error| ExecutorError::Generation(managed_rejection(&alter.table, &error)))?;
        atomic &= prepared.preview().table_atomic;
        unit_tables.push(vec![alter.table.clone()]);
        units.push(FrozenDdlApply::managed_unit(
            alter.table.clone(),
            deps.clone(),
            alter.request.clone(),
            prepared,
        ));
    }

    atomic &= units.len() <= 1;

    let unit_warnings: Vec<Vec<String>> =
        units.iter().map(FrozenDdlApply::preview_warnings).collect();
    let mut warnings: Vec<String> = unit_warnings.iter().flatten().cloned().collect();
    if units.len() > 1 {
        warnings.push(format!(
            "the changeset is not atomic: it runs as {} separate units (the ordered statements, then each driver-managed table rebuild), and a failure does not roll back a unit that already committed",
            units.len()
        ));
    }

    Ok(PreparedApply {
        units,
        unit_tables,
        legacy,
        plan: built.plan,
        warnings,
        unit_warnings,
        atomic,
        notices,
    })
}

/// The statements as one script, each terminated by exactly one `;`: some
/// generators (SQLite) already end their statements with it.
pub(crate) fn preview_text(statements: &[String]) -> String {
    statements
        .iter()
        .map(|statement| {
            let trimmed = statement.trim_end();
            if trimmed.ends_with(';') {
                trimmed.to_owned()
            } else {
                format!("{trimmed};")
            }
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// The tables the user selected (one per table-level change), without the ones
/// the driver changes through its own planner, in the order the statements
/// first reach them.
fn selected_tables(
    changes: &[TableChange],
    managed: &[&TableRef],
    statement_tables: &[TableRef],
) -> Vec<TableRef> {
    let mut tables: Vec<TableRef> = Vec::new();
    for change in changes {
        let table = match change {
            TableChange::TableAdded(info) => TableRef {
                schema: info.schema.clone(),
                name: info.name.clone(),
            },
            TableChange::TableRemoved(table) | TableChange::TableModified { table, .. } => {
                table.clone()
            }
        };
        if !managed.contains(&&table) && !tables.contains(&table) {
            tables.push(table);
        }
    }
    tables.sort_by_key(|table| {
        statement_tables
            .iter()
            .position(|candidate| candidate == table)
            .unwrap_or(usize::MAX)
    });
    tables
}

/// The statements, then one comment line per table the driver rebuilds
/// itself, given as its label and the number of steps the driver plans.
pub fn with_driver_plan_notes(executable: &str, plans: &[(String, usize)]) -> String {
    let mut text = executable.trim_end().to_owned();
    for (table, steps) in plans {
        if !text.is_empty() {
            text.push_str("\n\n");
        }
        let key = if *steps == 1 {
            "document.schema_viz.edit.review.driver_plan.note.one"
        } else {
            "document.schema_viz.edit.review.driver_plan.note.many"
        };
        text.push_str(&dbflux_i18n::t!(
            key,
            table = table.as_str(),
            count = *steps
        ));
    }
    text
}

fn tables_with_statements(
    plan: &ApplyPlan,
    step_statements: &[Vec<String>],
) -> BTreeSet<(Option<String>, String)> {
    plan.steps
        .iter()
        .zip(step_statements)
        .filter(|(_, statements)| !statements.is_empty())
        .map(|(step, _)| (step.table.schema.clone(), step.table.name.clone()))
        .collect()
}

/// The table a unit is reported under: the only table it changes, otherwise a
/// count.
fn unit_label(tables: &BTreeSet<(Option<String>, String)>) -> TableRef {
    let mut iter = tables.iter();
    match (iter.next(), iter.next()) {
        (Some((schema, name)), None) => TableRef {
            schema: schema.clone(),
            name: name.clone(),
        },
        _ => TableRef {
            schema: None,
            name: format!("{} tables", tables.len()),
        },
    }
}

/// The refusal of a table the driver alters itself. The first line is the
/// sentence a person reads: the table and the cause. The second line is the
/// driver's own chain, kept for whoever needs to report it; the Review panel
/// shows it apart from the sentence, and `split_refusal` separates them.
pub(super) fn managed_rejection(table: &TableRef, error: &DbError) -> String {
    let cause = match error {
        DbError::NotSupported(reason) => reason.clone(),
        other => other.to_string(),
    };
    let name = qualified(table);
    let sentence = dbflux_i18n::t!(
        "document.schema_diff.refusal.table_alter",
        table = name.as_str(),
        cause = cause.as_str()
    );
    format!("{sentence}\n{name}: managed table alteration rejected: {error}")
}

/// Separates a refusal into the sentence and the driver chain behind it.
pub fn split_refusal(refusal: &str) -> (&str, Option<&str>) {
    match refusal.split_once('\n') {
        Some((sentence, details)) if !details.trim().is_empty() => (sentence, Some(details)),
        Some((sentence, _)) => (sentence, None),
        None => (refusal, None),
    }
}
