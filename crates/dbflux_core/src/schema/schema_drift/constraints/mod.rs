//! Constraint detail for the schema diff: foreign keys, unique and check
//! constraints, and the name of the primary key.

use crate::{ConstraintInfo, ConstraintKind, ForeignKeyInfo, IndexData, IndexInfo, TableInfo};

use super::{ColumnRenames, SchemaChange, SchemaRenames};

/// Snapshot of a foreign key, carried by the foreign key changes so a change
/// can be applied without going back to the introspected table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeySnapshot {
    pub name: String,
    pub columns: Vec<String>,
    pub referenced_schema: Option<String>,
    pub referenced_table: String,
    pub referenced_columns: Vec<String>,
    pub on_delete: Option<String>,
    pub on_update: Option<String>,
}

impl From<&ForeignKeyInfo> for ForeignKeySnapshot {
    fn from(fk: &ForeignKeyInfo) -> Self {
        Self {
            name: fk.name.clone(),
            columns: fk.columns.clone(),
            referenced_schema: fk.referenced_schema.clone(),
            referenced_table: fk.referenced_table.clone(),
            referenced_columns: fk.referenced_columns.clone(),
            on_delete: fk.on_delete.clone(),
            on_update: fk.on_update.clone(),
        }
    }
}

/// Snapshot of a unique constraint, identified by its name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueSnapshot {
    pub name: String,
    pub columns: Vec<String>,
}

/// Snapshot of a check constraint, identified by its name. The expression is
/// opaque text; `None` when the driver did not report one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckSnapshot {
    pub name: String,
    pub expression: Option<String>,
}

pub(super) fn is_constraint_change(change: &SchemaChange) -> bool {
    !matches!(
        change,
        SchemaChange::ColumnAdded(_)
            | SchemaChange::ColumnRemoved(_)
            | SchemaChange::ColumnRenamed { .. }
            | SchemaChange::ColumnTypeChanged { .. }
            | SchemaChange::NullabilityChanged { .. }
            | SchemaChange::DefaultChanged { .. }
            | SchemaChange::IndexAdded(_)
            | SchemaChange::IndexRemoved(_)
    )
}

/// Name of the primary key as the driver introspected it: the primary index.
pub(super) fn primary_key_name(table: &TableInfo) -> Option<String> {
    match table.indexes.as_ref() {
        Some(IndexData::Relational(indexes)) => indexes
            .iter()
            .find(|index| index.is_primary)
            .map(|index| index.name.clone()),
        _ => None,
    }
}

fn constraints_of(table: &TableInfo, kind: ConstraintKind) -> Vec<&ConstraintInfo> {
    table
        .constraints
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .filter(|constraint| constraint.kind == kind)
        .collect()
}

/// Names of the unique constraints of either snapshot. An index of one of
/// these names is the constraint's backing index, not an object of its own:
/// drivers introspect a unique constraint both as a constraint and as a unique
/// index of the same name, and a snapshot whose constraints are not loaded
/// still lists the index.
pub(super) fn unique_constraint_names(before: &TableInfo, after: &TableInfo) -> Vec<String> {
    [before, after]
        .into_iter()
        .flat_map(|table| constraints_of(table, ConstraintKind::Unique))
        .map(|constraint| constraint.name.clone())
        .collect()
}

pub(super) fn backs_unique_constraint(constraint_names: &[String], index: &IndexInfo) -> bool {
    index.is_unique && constraint_names.contains(&index.name)
}

/// Columns of the plain (non-primary) unique index called `name`, if any.
fn unique_index_columns<'a>(table: &'a TableInfo, name: &str) -> Option<&'a [String]> {
    match table.indexes.as_ref() {
        Some(IndexData::Relational(indexes)) => indexes
            .iter()
            .find(|index| index.is_unique && !index.is_primary && index.name == name)
            .map(|index| index.columns.as_slice()),
        _ => None,
    }
}

/// Foreign key and constraint comparison needs both sides loaded: a side that
/// is `None` was not loaded, which says nothing about what the table has.
fn both_loaded<T>(before: &Option<T>, after: &Option<T>) -> bool {
    before.is_some() && after.is_some()
}

/// Foreign keys are matched by relationship, not name: the columns (under
/// their post-rename names) and the referenced table, schema and columns.
type ForeignKeySignature<'a> = (Vec<&'a str>, &'a str, Option<&'a str>, Vec<&'a str>);

fn foreign_key_signature<'a>(
    fk: &'a ForeignKeyInfo,
    renames: &'a ColumnRenames,
    referenced_renames: &'a ColumnRenames,
) -> ForeignKeySignature<'a> {
    (
        fk.columns
            .iter()
            .map(|column| renames.target_of(column))
            .collect(),
        fk.referenced_table.as_str(),
        fk.referenced_schema.as_deref(),
        fk.referenced_columns
            .iter()
            .map(|column| referenced_renames.target_of(column))
            .collect(),
    )
}

/// An absent action, an empty one and `NO ACTION` all mean the engine default.
fn normalized_action(action: Option<&str>) -> String {
    match action.map(|value| value.trim().to_ascii_uppercase()) {
        Some(value) if !value.is_empty() && value != "NO ACTION" => value,
        _ => "NO ACTION".to_string(),
    }
}

fn same_actions(before: &ForeignKeyInfo, after: &ForeignKeyInfo) -> bool {
    normalized_action(before.on_delete.as_deref()) == normalized_action(after.on_delete.as_deref())
        && normalized_action(before.on_update.as_deref())
            == normalized_action(after.on_update.as_deref())
}

/// Foreign key changes between two snapshots. A key present on both sides
/// under the same relationship is unchanged, or modified when its actions
/// differ; anything left over is removed or added.
///
/// A key that references a column renamed in another table (`schema_renames`)
/// is compared against the new name, so that rename alone is not a change.
pub(super) fn diff_foreign_keys(
    before: &TableInfo,
    after: &TableInfo,
    renames: &ColumnRenames,
    schema_renames: &SchemaRenames,
) -> Vec<SchemaChange> {
    if !both_loaded(&before.foreign_keys, &after.foreign_keys) {
        return Vec::new();
    }

    let no_renames = ColumnRenames::new();
    let mut unmatched: Vec<&ForeignKeyInfo> = after
        .foreign_keys
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .collect();
    let mut changes = Vec::new();

    for before_fk in before.foreign_keys.as_deref().unwrap_or(&[]) {
        let referenced_schema = before_fk
            .referenced_schema
            .as_deref()
            .or(before.schema.as_deref());
        let referenced_renames = schema_renames
            .for_table(referenced_schema, &before_fk.referenced_table)
            .unwrap_or(&no_renames);
        let signature = foreign_key_signature(before_fk, renames, referenced_renames);
        let position = unmatched.iter().position(|after_fk| {
            foreign_key_signature(after_fk, &no_renames, &no_renames) == signature
        });

        match position.map(|index| unmatched.remove(index)) {
            None => changes.push(SchemaChange::ForeignKeyRemoved(before_fk.into())),
            Some(after_fk) if !same_actions(before_fk, after_fk) => {
                changes.push(SchemaChange::ForeignKeyModified {
                    before: before_fk.into(),
                    after: after_fk.into(),
                });
            }
            Some(_) => {}
        }
    }

    changes.extend(
        unmatched
            .into_iter()
            .map(|after_fk| SchemaChange::ForeignKeyAdded(after_fk.into())),
    );
    changes
}

fn unique_snapshot(constraint: &ConstraintInfo) -> UniqueSnapshot {
    UniqueSnapshot {
        name: constraint.name.clone(),
        columns: constraint.columns.clone(),
    }
}

/// Unique constraint changes, matched by constraint name. Column order is
/// significant, and the before columns are compared under their new names.
///
/// Constraints still unmatched after the name pass are paired by identical
/// column list (a system-generated name differs between two databases), and a
/// constraint is the same object as a plain unique index of its name and
/// columns on the other side; neither is a change.
pub(super) fn diff_unique_constraints(
    before: &TableInfo,
    after: &TableInfo,
    renames: &ColumnRenames,
) -> Vec<SchemaChange> {
    if !both_loaded(&before.constraints, &after.constraints) {
        return Vec::new();
    }

    let before_uniques = constraints_of(before, ConstraintKind::Unique);
    let after_uniques = constraints_of(after, ConstraintKind::Unique);
    let renamed = |unique: &ConstraintInfo| -> Vec<String> {
        unique
            .columns
            .iter()
            .map(|column| renames.target_of(column).to_string())
            .collect()
    };
    let mut changes = Vec::new();
    let mut unmatched_before = Vec::new();

    for before_unique in &before_uniques {
        match after_uniques
            .iter()
            .find(|candidate| candidate.name == before_unique.name)
        {
            None => unmatched_before.push(*before_unique),
            Some(after_unique) if renamed(before_unique) != after_unique.columns => {
                changes.push(SchemaChange::UniqueModified {
                    before: unique_snapshot(before_unique),
                    after: unique_snapshot(after_unique),
                });
            }
            Some(_) => {}
        }
    }

    let mut unmatched_after: Vec<&ConstraintInfo> = after_uniques
        .iter()
        .filter(|after_unique| {
            !before_uniques
                .iter()
                .any(|candidate| candidate.name == after_unique.name)
        })
        .copied()
        .collect();

    for before_unique in unmatched_before {
        let columns = renamed(before_unique);
        if let Some(position) = unmatched_after
            .iter()
            .position(|candidate| candidate.columns == columns)
        {
            unmatched_after.remove(position);
            continue;
        }
        let same_index = unique_index_columns(after, &before_unique.name);
        if same_index.is_some_and(|index_columns| index_columns == columns) {
            continue;
        }
        changes.push(SchemaChange::UniqueRemoved(unique_snapshot(before_unique)));
    }

    for after_unique in unmatched_after {
        let same_index = unique_index_columns(before, &after_unique.name).map(|index_columns| {
            index_columns
                .iter()
                .map(|column| renames.target_of(column).to_string())
                .collect::<Vec<_>>()
        });
        if same_index.is_some_and(|index_columns| index_columns == after_unique.columns) {
            continue;
        }
        changes.push(SchemaChange::UniqueAdded(unique_snapshot(after_unique)));
    }

    changes
}

fn check_snapshot(constraint: &ConstraintInfo) -> CheckSnapshot {
    CheckSnapshot {
        name: constraint.name.clone(),
        expression: constraint.check_clause.clone(),
    }
}

/// Check constraint changes, matched by constraint name. The expression is
/// compared as opaque text, and only between constraints of the same name.
/// Checks still unmatched after the name pass are paired by identical
/// expression text (a system-generated name differs between two databases) and
/// that pair is not a change.
pub(super) fn diff_check_constraints(before: &TableInfo, after: &TableInfo) -> Vec<SchemaChange> {
    if !both_loaded(&before.constraints, &after.constraints) {
        return Vec::new();
    }

    let before_checks = constraints_of(before, ConstraintKind::Check);
    let after_checks = constraints_of(after, ConstraintKind::Check);
    let mut changes = Vec::new();
    let mut unmatched_before = Vec::new();

    for before_check in &before_checks {
        match after_checks
            .iter()
            .find(|candidate| candidate.name == before_check.name)
        {
            None => unmatched_before.push(*before_check),
            Some(after_check) if after_check.check_clause != before_check.check_clause => {
                changes.push(SchemaChange::CheckModified {
                    before: check_snapshot(before_check),
                    after: check_snapshot(after_check),
                });
            }
            Some(_) => {}
        }
    }

    let mut unmatched_after: Vec<&ConstraintInfo> = after_checks
        .iter()
        .filter(|after_check| {
            !before_checks
                .iter()
                .any(|candidate| candidate.name == after_check.name)
        })
        .copied()
        .collect();

    for before_check in unmatched_before {
        let twin = unmatched_after.iter().position(|candidate| {
            before_check.check_clause.is_some()
                && candidate.check_clause == before_check.check_clause
        });
        match twin {
            Some(position) => {
                unmatched_after.remove(position);
            }
            None => changes.push(SchemaChange::CheckRemoved(check_snapshot(before_check))),
        }
    }

    changes.extend(
        unmatched_after
            .into_iter()
            .map(|after_check| SchemaChange::CheckAdded(check_snapshot(after_check))),
    );

    changes
}

#[cfg(test)]
mod tests;
