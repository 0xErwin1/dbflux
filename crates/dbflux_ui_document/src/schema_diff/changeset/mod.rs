//! Statements for a multi-table changeset, in the order
//! [`dbflux_core::plan_apply_order`] decides.
//!
//! The order is pure core logic; this module turns each step into driver
//! statements with the same generators a single table uses. A table the driver
//! changes through its own planner (SQLite's rebuild) is one prepared unit that
//! cannot run between other statements, so it is returned apart. A changeset
//! that needs such a table to sit between foreign key changes is refused, never
//! reordered or skipped.

use std::collections::BTreeSet;

use dbflux_core::{
    ApplyPlan, ApplyStep, CodeGenerator, Connection, DdlRejection, ForeignKeySnapshot,
    SchemaChange, StepPart, StepSource, TableAlterRequest, TableChange, TableCreationMetadata,
    TableInfo, TableRef, plan_apply_order,
};

use super::apply::{
    ExecutorError, TableLevelAction, build_statements_for_change,
    build_statements_for_copied_table_action, build_statements_for_table_action,
};
use super::constraint_statements::constraint_statements;
use super::diff_source::{SelectedTableAlterRoute, select_table_alter_route};

/// A table changed by the driver's own planner, with the request to prepare.
#[derive(Debug, Clone)]
pub struct ManagedTableAlter {
    /// Index of its `TableModified` in the changes given to the builder.
    pub table_change: usize,
    pub table: TableRef,
    pub request: TableAlterRequest,
}

#[derive(Debug, Clone)]
pub struct ChangesetStatements {
    /// The order, with the Review rows it implies.
    pub plan: ApplyPlan,
    /// The statements of each plan step, aligned with `plan.steps`. Empty for
    /// the steps of a managed table.
    pub step_statements: Vec<Vec<String>>,
    /// Every statement of `step_statements`, in apply order.
    pub statements: Vec<String>,
    /// Managed tables, to run after `statements`; none of them is involved in a
    /// foreign key change.
    pub managed: Vec<ManagedTableAlter>,
}

/// The seams a driver supplies. Split from `Connection` so the order and the
/// refusals can be tested without one.
pub struct ChangesetDriver<'a> {
    pub code_generator: &'a dyn CodeGenerator,
    pub table_action: &'a dyn Fn(&TableLevelAction) -> Result<Vec<String>, DdlRejection>,
    pub has_table_alter_planner: bool,
}

/// Builds the ordered statements of `changes`, a diff against `before`.
///
/// `creation_metadata` is looked up by schema and name for each new table.
/// `copy_schema` is where a driver that reads a live table to create it finds
/// the new ones.
pub fn build_changeset_statements(
    connection: &dyn Connection,
    before: &[TableInfo],
    changes: &[TableChange],
    creation_metadata: &[TableCreationMetadata],
    copy_schema: Option<&str>,
) -> Result<ChangesetStatements, ExecutorError> {
    let table_action = |action: &TableLevelAction| {
        build_statements_for_copied_table_action(connection, action, copy_schema)
    };
    let driver = ChangesetDriver {
        code_generator: connection.code_generator(),
        table_action: &table_action,
        has_table_alter_planner: connection.table_alter_planner().is_some(),
    };
    build_changeset_with(&driver, before, changes, creation_metadata)
}

pub fn build_changeset_with(
    driver: &ChangesetDriver<'_>,
    before: &[TableInfo],
    changes: &[TableChange],
    creation_metadata: &[TableCreationMetadata],
) -> Result<ChangesetStatements, ExecutorError> {
    analyze_changeset_with(driver, before, changes, creation_metadata).into_statements()
}

/// What each part of a changeset generates or is refused with, kept apart so a
/// Review can show a refused change next to the ones that apply. The first
/// refusal, in the order below, is what [`build_changeset_with`] returns.
#[derive(Debug, Clone)]
pub struct ChangesetAnalysis {
    /// Empty when the changes cannot be ordered (`plan_refusal`).
    pub plan: ApplyPlan,
    /// The statements of each plan step, or why the driver refuses it, aligned
    /// with `plan.steps`. A step of a managed table has no statements.
    pub steps: Vec<Result<Vec<String>, ExecutorError>>,
    pub managed: Vec<ManagedTableAlter>,
    /// `TableModified` changes (by index) whose table cannot be altered as a
    /// whole, with the reason.
    pub table_refusals: Vec<(usize, ExecutorError)>,
    /// The changes cannot be ordered.
    pub plan_refusal: Option<ExecutorError>,
    /// A foreign key crosses a driver-managed table rebuild.
    pub managed_foreign_key_refusal: Option<ExecutorError>,
}

impl ChangesetAnalysis {
    /// Whether anything in the changeset is refused.
    pub fn is_refused(&self) -> bool {
        self.plan_refusal.is_some()
            || !self.table_refusals.is_empty()
            || self.managed_foreign_key_refusal.is_some()
            || self.steps.iter().any(Result::is_err)
    }

    pub fn into_statements(self) -> Result<ChangesetStatements, ExecutorError> {
        if let Some(refusal) = self.plan_refusal {
            return Err(refusal);
        }
        if let Some((_, refusal)) = self.table_refusals.into_iter().next() {
            return Err(refusal);
        }
        if let Some(refusal) = self.managed_foreign_key_refusal {
            return Err(refusal);
        }

        let step_statements = self.steps.into_iter().collect::<Result<Vec<_>, _>>()?;
        let statements = step_statements.iter().flatten().cloned().collect();
        Ok(ChangesetStatements {
            plan: self.plan,
            step_statements,
            statements,
            managed: self.managed,
        })
    }
}

pub fn analyze_changeset(
    connection: &dyn Connection,
    before: &[TableInfo],
    changes: &[TableChange],
    creation_metadata: &[TableCreationMetadata],
) -> ChangesetAnalysis {
    let table_action =
        |action: &TableLevelAction| build_statements_for_table_action(connection, action);
    let driver = ChangesetDriver {
        code_generator: connection.code_generator(),
        table_action: &table_action,
        has_table_alter_planner: connection.table_alter_planner().is_some(),
    };
    analyze_changeset_with(&driver, before, changes, creation_metadata)
}

pub fn analyze_changeset_with(
    driver: &ChangesetDriver<'_>,
    before: &[TableInfo],
    changes: &[TableChange],
    creation_metadata: &[TableCreationMetadata],
) -> ChangesetAnalysis {
    let plan = match plan_apply_order(before, changes, driver.code_generator.capabilities()) {
        Ok(plan) => plan,
        Err(error) => {
            return ChangesetAnalysis {
                plan: ApplyPlan::default(),
                steps: Vec::new(),
                managed: Vec::new(),
                table_refusals: Vec::new(),
                plan_refusal: Some(ExecutorError::Generation(error.to_string())),
                managed_foreign_key_refusal: None,
            };
        }
    };
    let (managed, table_refusals) = managed_tables(driver, changes);
    let managed_foreign_key_refusal =
        refuse_foreign_keys_around_managed_tables(&plan, changes, &managed).err();

    let managed_changes: BTreeSet<usize> = managed.iter().map(|alter| alter.table_change).collect();
    let steps = plan
        .steps
        .iter()
        .map(|step| {
            let own_change_of_managed_table = matches!(
                step.source,
                StepSource::Change { table_change, .. } if managed_changes.contains(&table_change)
            );
            if own_change_of_managed_table {
                return Ok(Vec::new());
            }
            step_statement_list(driver, step, changes, creation_metadata)
        })
        .collect();

    ChangesetAnalysis {
        plan,
        steps,
        managed,
        table_refusals,
        plan_refusal: None,
        managed_foreign_key_refusal,
    }
}

pub(crate) fn qualified(table: &TableRef) -> String {
    match &table.schema {
        Some(schema) => format!("{schema}.{}", table.name),
        None => table.name.clone(),
    }
}

fn managed_tables(
    driver: &ChangesetDriver<'_>,
    changes: &[TableChange],
) -> (Vec<ManagedTableAlter>, Vec<(usize, ExecutorError)>) {
    let mut managed = Vec::new();
    let mut refusals = Vec::new();
    for (table_change, change) in changes.iter().enumerate() {
        let TableChange::TableModified { table, changes } = change else {
            continue;
        };
        let route =
            select_table_alter_route(table.clone(), changes, driver.has_table_alter_planner);
        match route {
            Ok(SelectedTableAlterRoute::Managed(request)) => managed.push(ManagedTableAlter {
                table_change,
                table: table.clone(),
                request,
            }),
            Ok(_) => {}
            Err(reason) => refusals.push((
                table_change,
                ExecutorError::Generation(format!("{}: {reason}", qualified(table))),
            )),
        }
    }
    (managed, refusals)
}

/// The change a step carries, with the foreign keys no change names (new
/// tables' keys, dependent keys) expressed as the change that adds or drops one.
fn change_of_step(step: &ApplyStep, changes: &[TableChange]) -> Option<SchemaChange> {
    match &step.source {
        StepSource::Change {
            table_change,
            change,
        } => match changes.get(*table_change)? {
            TableChange::TableModified { changes, .. } => {
                changes.get(*change).map(|risked| risked.change.clone())
            }
            _ => None,
        },
        StepSource::NewTableForeignKey {
            table_change,
            foreign_key,
        } => match changes.get(*table_change)? {
            TableChange::TableAdded(info) => info
                .foreign_keys
                .as_deref()?
                .get(*foreign_key)
                .map(|key| SchemaChange::ForeignKeyAdded(ForeignKeySnapshot::from(key))),
            _ => None,
        },
        StepSource::DependentForeignKey(key) => Some(match step.part {
            StepPart::Drop => SchemaChange::ForeignKeyRemoved((**key).clone()),
            StepPart::Add | StepPart::Whole => SchemaChange::ForeignKeyAdded((**key).clone()),
        }),
        StepSource::CreateTable { .. } | StepSource::DropTable { .. } => None,
    }
}

fn foreign_keys_of(change: &SchemaChange) -> Vec<&ForeignKeySnapshot> {
    match change {
        SchemaChange::ForeignKeyAdded(key) | SchemaChange::ForeignKeyRemoved(key) => vec![key],
        SchemaChange::ForeignKeyModified { before, after } => vec![before, after],
        _ => Vec::new(),
    }
}

fn refuse_foreign_keys_around_managed_tables(
    plan: &ApplyPlan,
    changes: &[TableChange],
    managed: &[ManagedTableAlter],
) -> Result<(), ExecutorError> {
    if managed.is_empty() {
        return Ok(());
    }

    // A driver that declares a new table's keys in its CREATE has no step for
    // them, but the key still points at a table the rebuild would replace.
    for change in changes {
        let TableChange::TableAdded(info) = change else {
            continue;
        };
        let owner = TableRef {
            schema: info.schema.clone(),
            name: info.name.clone(),
        };
        for key in info.foreign_keys.as_deref().unwrap_or(&[]) {
            let referenced = TableRef {
                schema: key
                    .referenced_schema
                    .clone()
                    .or_else(|| owner.schema.clone()),
                name: key.referenced_table.clone(),
            };
            if let Some(alter) = managed.iter().find(|alter| alter.table == referenced) {
                return Err(managed_foreign_key_refusal(
                    &key.name,
                    &owner,
                    &referenced,
                    &alter.table,
                ));
            }
        }
    }

    for step in &plan.steps {
        let Some(change) = change_of_step(step, changes) else {
            continue;
        };
        for key in foreign_keys_of(&change) {
            let referenced = TableRef {
                schema: key
                    .referenced_schema
                    .clone()
                    .or_else(|| step.table.schema.clone()),
                name: key.referenced_table.clone(),
            };
            let involved = managed
                .iter()
                .find(|alter| alter.table == step.table || alter.table == referenced);
            if let Some(alter) = involved {
                return Err(managed_foreign_key_refusal(
                    &key.name,
                    &step.table,
                    &referenced,
                    &alter.table,
                ));
            }
        }
    }

    Ok(())
}

fn managed_foreign_key_refusal(
    key: &str,
    owner: &TableRef,
    referenced: &TableRef,
    managed: &TableRef,
) -> ExecutorError {
    ExecutorError::Generation(format!(
        "foreign key {key} ({} -> {}) involves {}, which a driver-managed table rebuild changes; a rebuild cannot run between foreign key changes, so apply it in a separate changeset",
        qualified(owner),
        qualified(referenced),
        qualified(managed),
    ))
}

fn step_statement_list(
    driver: &ChangesetDriver<'_>,
    step: &ApplyStep,
    changes: &[TableChange],
    creation_metadata: &[TableCreationMetadata],
) -> Result<Vec<String>, ExecutorError> {
    let rejected = |what: &str, rejection: DdlRejection| {
        ExecutorError::Generation(format!(
            "{} {what} rejected: {}",
            qualified(&step.table),
            rejection.reason
        ))
    };

    match &step.source {
        StepSource::CreateTable { table_change } => {
            let Some(TableChange::TableAdded(info)) = changes.get(*table_change) else {
                return Ok(Vec::new());
            };
            let metadata = creation_metadata
                .iter()
                .find(|metadata| metadata.schema == info.schema && metadata.table == info.name)
                .cloned();
            let action = TableLevelAction::Create(Box::new(info.clone()), metadata);
            (driver.table_action)(&action).map_err(|rejection| rejected("create", rejection))
        }
        StepSource::DropTable { .. } => {
            let action = TableLevelAction::Drop(step.table.clone());
            (driver.table_action)(&action).map_err(|rejection| rejected("drop", rejection))
        }
        _ => {
            let Some(change) = change_of_step(step, changes) else {
                return Ok(Vec::new());
            };
            match step.part {
                StepPart::Whole => {
                    build_statements_for_change(&step.table, &change, driver.code_generator)
                }
                StepPart::Drop => {
                    constraint_statements(&step.table, &change, driver.code_generator)
                        .map(|split| split.drop)
                }
                StepPart::Add => constraint_statements(&step.table, &change, driver.code_generator)
                    .map(|split| split.add),
            }
            .map_err(|rejection| match &step.source {
                StepSource::DependentForeignKey(key) if step.part == StepPart::Drop => {
                    ExecutorError::Generation(format!(
                        "{} foreign key {} (-> {}) must be dropped because this changeset drops or changes the table or column it references, but it cannot be: {}",
                        qualified(&step.table),
                        key.name,
                        key.referenced_table,
                        rejection.reason
                    ))
                }
                _ => rejected("change", rejection),
            })
        }
    }
}

#[cfg(test)]
mod tests;
