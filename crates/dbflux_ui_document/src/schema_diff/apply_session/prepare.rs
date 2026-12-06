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
    ApplyPlan, Connection, ReviewRow, TableChange, TableCreationMetadata, TableInfo, TableRef,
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
}

/// A selection prepared for execution.
pub struct PreparedApply {
    /// The units to run, in order: the legacy unit first, then the managed
    /// tables.
    pub(super) units: Vec<FrozenDdlApply>,
    /// How many tables each unit changes, aligned with `units`.
    pub(super) unit_tables: Vec<usize>,
    pub plan: ApplyPlan,
    pub preview: String,
    pub warnings: Vec<String>,
    /// Whether a failure leaves nothing applied: a single unit that is
    /// transactional.
    pub atomic: bool,
}

impl PreparedApply {
    /// The Review rows in global apply order, for numbering.
    pub fn review_rows(&self) -> Vec<ReviewRow> {
        self.plan.review_rows()
    }

    pub fn unit_count(&self) -> usize {
        self.units.len()
    }

    pub fn table_count(&self) -> usize {
        self.unit_tables.iter().sum()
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
    )?;

    let mut units = Vec::new();
    let mut unit_tables = Vec::new();
    let mut atomic = true;

    if !built.statements.is_empty() {
        let tables = tables_with_statements(&built.plan, &built.step_statements);
        unit_tables.push(tables.len());
        atomic &= connection.supports_transactional_ddl();
        units.push(FrozenDdlApply::legacy_unit(
            unit_label(&tables),
            deps.clone(),
            built.statements.clone(),
        ));
    }

    for alter in &built.managed {
        let planner = connection.table_alter_planner().ok_or_else(|| {
            ExecutorError::Generation(
                "managed table alteration planner disappeared during preparation".to_string(),
            )
        })?;
        let prepared = planner.prepare(&alter.request).map_err(|error| {
            ExecutorError::Generation(format!(
                "{}: managed table alteration rejected: {error}",
                qualified(&alter.table)
            ))
        })?;
        atomic &= prepared.preview().table_atomic;
        unit_tables.push(1);
        units.push(FrozenDdlApply::managed_unit(
            alter.table.clone(),
            deps.clone(),
            prepared,
        ));
    }

    atomic &= units.len() <= 1;

    let statements: Vec<String> = units
        .iter()
        .flat_map(FrozenDdlApply::preview_statements)
        .collect();
    let mut warnings: Vec<String> = units
        .iter()
        .flat_map(FrozenDdlApply::preview_warnings)
        .collect();
    if units.len() > 1 {
        warnings.push(format!(
            "the changeset is not atomic: it runs as {} separate units (the ordered statements, then each driver-managed table rebuild), and a failure does not roll back a unit that already committed",
            units.len()
        ));
    }

    Ok(PreparedApply {
        units,
        unit_tables,
        preview: statements.join(";\n\n") + ";",
        plan: built.plan,
        warnings,
        atomic,
    })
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
