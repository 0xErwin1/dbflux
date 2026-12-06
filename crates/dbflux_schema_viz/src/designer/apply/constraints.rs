use dbflux_core::{ConstraintInfo, ConstraintKind, ForeignKeyInfo, IndexData, TableRef};

use crate::designer::error::DesignError;
use crate::designer::operation::{CheckDefinition, UniqueDefinition};
use crate::designer::state::{DesignState, DesignTable};
use crate::designer::validate::{
    normalize_action, require_columns, require_name, validate_foreign_key,
};

pub(super) fn set_primary_key(
    state: &mut DesignState,
    table: &TableRef,
    columns: Vec<String>,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    if !columns.is_empty() {
        require_columns(target, &columns, "primary key")?;
    }

    for column in &mut target.columns {
        let member = columns.contains(&column.info.name);
        column.info.is_primary_key = member;
        if member {
            column.info.nullable = false;
        }
    }
    target.primary_key = columns;
    Ok(())
}

fn normalized_foreign_key(
    target: &DesignTable,
    table: &TableRef,
    name_to_ignore: Option<&str>,
    mut foreign_key: ForeignKeyInfo,
) -> Result<ForeignKeyInfo, DesignError> {
    foreign_key.name = require_name(&foreign_key.name, "foreign key")?;
    if target.constraint_name_taken(&foreign_key.name, name_to_ignore) {
        return Err(DesignError::DuplicateConstraint {
            table: table.clone(),
            name: foreign_key.name,
        });
    }
    foreign_key.on_delete = normalize_action(foreign_key.on_delete.as_deref());
    foreign_key.on_update = normalize_action(foreign_key.on_update.as_deref());
    Ok(foreign_key)
}

pub(super) fn add_foreign_key(
    state: &mut DesignState,
    table: &TableRef,
    foreign_key: ForeignKeyInfo,
) -> Result<(), DesignError> {
    let index = state.table_index(table)?;
    let owner = state.tables.get(index).ok_or_else(|| missing(table))?;
    let foreign_key = normalized_foreign_key(owner, table, None, foreign_key)?;
    validate_foreign_key(state, owner, &foreign_key)?;

    state.table_mut(table)?.foreign_keys.push(foreign_key);
    Ok(())
}

pub(super) fn drop_foreign_key(
    state: &mut DesignState,
    table: &TableRef,
    name: &str,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    let position = foreign_key_position(target, table, name)?;
    target.foreign_keys.remove(position);
    Ok(())
}

pub(super) fn modify_foreign_key(
    state: &mut DesignState,
    table: &TableRef,
    name: &str,
    foreign_key: ForeignKeyInfo,
) -> Result<(), DesignError> {
    let index = state.table_index(table)?;
    let owner = state.tables.get(index).ok_or_else(|| missing(table))?;
    let position = foreign_key_position(owner, table, name)?;
    let foreign_key = normalized_foreign_key(owner, table, Some(name), foreign_key)?;
    validate_foreign_key(state, owner, &foreign_key)?;

    let slot = state
        .table_mut(table)?
        .foreign_keys
        .get_mut(position)
        .ok_or_else(|| missing(table))?;
    *slot = foreign_key;
    Ok(())
}

fn foreign_key_position(
    target: &DesignTable,
    table: &TableRef,
    name: &str,
) -> Result<usize, DesignError> {
    target
        .foreign_keys
        .iter()
        .position(|foreign_key| foreign_key.name == name)
        .ok_or_else(|| DesignError::ConstraintNotFound {
            table: table.clone(),
            name: name.to_string(),
        })
}

fn missing(table: &TableRef) -> DesignError {
    DesignError::TableNotFound {
        table: table.clone(),
    }
}

fn constraint_position(
    target: &DesignTable,
    table: &TableRef,
    kind: ConstraintKind,
    name: &str,
) -> Result<usize, DesignError> {
    target
        .constraint_position(kind, name)
        .ok_or_else(|| DesignError::ConstraintNotFound {
            table: table.clone(),
            name: name.to_string(),
        })
}

fn checked_unique(
    target: &DesignTable,
    table: &TableRef,
    name_to_ignore: Option<&str>,
    unique: UniqueDefinition,
) -> Result<ConstraintInfo, DesignError> {
    let name = require_name(&unique.name, "unique constraint")?;
    require_columns(target, &unique.columns, "unique constraint")?;
    if target.constraint_name_taken(&name, name_to_ignore) {
        return Err(DesignError::DuplicateConstraint {
            table: table.clone(),
            name,
        });
    }
    Ok(ConstraintInfo {
        name,
        kind: ConstraintKind::Unique,
        columns: unique.columns,
        check_clause: None,
    })
}

pub(super) fn add_unique(
    state: &mut DesignState,
    table: &TableRef,
    unique: UniqueDefinition,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    let constraint = checked_unique(target, table, None, unique)?;
    target.constraints.push(constraint);
    Ok(())
}

/// Removes the constraint and the unique index of the same name that drivers
/// report beside it, so the desired state does not keep the constraint alive
/// through its backing index.
pub(super) fn drop_unique(
    state: &mut DesignState,
    table: &TableRef,
    name: &str,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    let position = constraint_position(target, table, ConstraintKind::Unique, name)?;
    target.constraints.remove(position);
    if let Some(IndexData::Relational(indexes)) = &mut target.indexes {
        indexes.retain(|index| !(index.is_unique && !index.is_primary && index.name == name));
    }
    Ok(())
}

pub(super) fn modify_unique(
    state: &mut DesignState,
    table: &TableRef,
    name: &str,
    unique: UniqueDefinition,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    let position = constraint_position(target, table, ConstraintKind::Unique, name)?;
    let constraint = checked_unique(target, table, Some(name), unique)?;
    if let Some(IndexData::Relational(indexes)) = &mut target.indexes {
        indexes.retain(|index| !(index.is_unique && !index.is_primary && index.name == name));
    }
    let slot = target
        .constraints
        .get_mut(position)
        .ok_or_else(|| missing(table))?;
    *slot = constraint;
    Ok(())
}

fn checked_check(
    target: &DesignTable,
    table: &TableRef,
    name_to_ignore: Option<&str>,
    check: CheckDefinition,
) -> Result<ConstraintInfo, DesignError> {
    let name = require_name(&check.name, "check constraint")?;
    let expression = check.expression.trim().to_string();
    if expression.is_empty() {
        return Err(DesignError::EmptyCheckExpression { name });
    }
    if target.constraint_name_taken(&name, name_to_ignore) {
        return Err(DesignError::DuplicateConstraint {
            table: table.clone(),
            name,
        });
    }
    Ok(ConstraintInfo {
        name,
        kind: ConstraintKind::Check,
        columns: Vec::new(),
        check_clause: Some(expression),
    })
}

pub(super) fn add_check(
    state: &mut DesignState,
    table: &TableRef,
    check: CheckDefinition,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    let constraint = checked_check(target, table, None, check)?;
    target.constraints.push(constraint);
    Ok(())
}

pub(super) fn drop_check(
    state: &mut DesignState,
    table: &TableRef,
    name: &str,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    let position = constraint_position(target, table, ConstraintKind::Check, name)?;
    target.constraints.remove(position);
    Ok(())
}

pub(super) fn modify_check(
    state: &mut DesignState,
    table: &TableRef,
    name: &str,
    check: CheckDefinition,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    let position = constraint_position(target, table, ConstraintKind::Check, name)?;
    let constraint = checked_check(target, table, Some(name), check)?;
    let slot = target
        .constraints
        .get_mut(position)
        .ok_or_else(|| missing(table))?;
    *slot = constraint;
    Ok(())
}
