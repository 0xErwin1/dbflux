use std::collections::BTreeMap;

use dbflux_core::{ConstraintKind, IndexData, TableRef};

use crate::designer::error::DesignError;
use crate::designer::expression::{mentions_identifier, rewrite_identifiers};
use crate::designer::operation::NewColumn;
use crate::designer::state::{DesignColumn, DesignState, DesignTable, names_match};
use crate::designer::validate::require_name;

pub(super) fn add_column(
    state: &mut DesignState,
    table: &TableRef,
    column: NewColumn,
) -> Result<(), DesignError> {
    let name = require_name(&column.name, "column")?;
    let type_name = column.type_name.trim().to_string();
    if type_name.is_empty() {
        return Err(DesignError::EmptyColumnType { column: name });
    }
    let default_value = normalize_default(column.default_value)?;

    let target = state.table_mut(table)?;
    if target.has_column_named(&name) {
        return Err(DesignError::DuplicateColumn {
            table: table.clone(),
            column: name,
        });
    }

    target.columns.push(DesignColumn {
        original: None,
        info: dbflux_core::ColumnInfo {
            name,
            type_name,
            nullable: column.nullable,
            is_primary_key: false,
            default_value,
            enum_values: None,
        },
    });
    Ok(())
}

fn normalize_default(default_value: Option<String>) -> Result<Option<String>, DesignError> {
    match default_value {
        Some(value) if value.trim().is_empty() => Err(DesignError::EmptyDefault),
        Some(value) => Ok(Some(value.trim().to_string())),
        None => Ok(None),
    }
}

pub(super) fn drop_column(
    state: &mut DesignState,
    table: &TableRef,
    column: &str,
) -> Result<(), DesignError> {
    let table_index = state.table_index(table)?;
    if let Some(used_by) = column_usage(state, table_index, column) {
        return Err(DesignError::ColumnInUse {
            table: table.clone(),
            column: column.to_string(),
            used_by,
        });
    }

    let target = state.table_mut(table)?;
    let index = target.column_index(table, column)?;
    target.columns.remove(index);
    Ok(())
}

/// Describes what still uses `column`, so the user can remove that first.
fn column_usage(state: &DesignState, table_index: usize, column: &str) -> Option<String> {
    let owner = state.tables.get(table_index)?;
    if owner.primary_key.iter().any(|name| name == column) {
        return Some("the primary key".to_string());
    }
    if let Some(foreign_key) = owner
        .foreign_keys
        .iter()
        .find(|foreign_key| foreign_key.columns.iter().any(|name| name == column))
    {
        return Some(format!("foreign key {}", foreign_key.name));
    }
    if let Some(constraint) = owner.constraints.iter().find(|constraint| {
        constraint.columns.iter().any(|name| name == column)
            || constraint
                .check_clause
                .as_deref()
                .is_some_and(|expression| mentions_identifier(expression, column))
    }) {
        return Some(format!("constraint {}", constraint.name));
    }
    if owner
        .identity
        .as_ref()
        .is_some_and(|identity| identity.column == column)
    {
        return Some("the identity".to_string());
    }

    state.tables.iter().find_map(|other| {
        other
            .foreign_keys
            .iter()
            .find(|foreign_key| {
                references_table(state, other, foreign_key, owner)
                    && foreign_key
                        .referenced_columns
                        .iter()
                        .any(|name| name == column)
            })
            .map(|foreign_key| {
                format!(
                    "foreign key {} of table {}",
                    foreign_key.name, other.template.name
                )
            })
    })
}

fn references_table(
    state: &DesignState,
    owner_of_key: &DesignTable,
    foreign_key: &dbflux_core::ForeignKeyInfo,
    target: &DesignTable,
) -> bool {
    state
        .referenced_table(owner_of_key.template.schema.as_deref(), foreign_key)
        .is_some_and(|resolved| {
            resolved.template.name == target.template.name
                && resolved.template.schema == target.template.schema
        })
}

pub(super) fn rename_column(
    state: &mut DesignState,
    table: &TableRef,
    from: &str,
    to: &str,
) -> Result<(), DesignError> {
    let to = require_name(to, "column")?;
    let table_index = state.table_index(table)?;
    let target = state.table_mut(table)?;
    let column_index = target.column_index(table, from)?;
    let taken = target
        .columns
        .iter()
        .enumerate()
        .any(|(index, column)| index != column_index && names_match(&column.info.name, &to));
    if taken {
        return Err(DesignError::DuplicateColumn {
            table: table.clone(),
            column: to,
        });
    }
    if from == to {
        return Ok(());
    }

    rename_in_table(state, table_index, from, &to)?;

    let renames = BTreeMap::from([(from.to_string(), to.clone())]);
    let owner = state.table_mut(table)?;
    for constraint in &mut owner.constraints {
        for column in &mut constraint.columns {
            if column == from {
                column.clone_from(&to);
            }
        }
        if constraint.kind == ConstraintKind::Check
            && let Some(expression) = &constraint.check_clause
        {
            constraint.check_clause = Some(rewrite_identifiers(expression, &renames));
        }
    }
    if let Some(IndexData::Relational(indexes)) = &mut owner.indexes {
        for column in indexes
            .iter_mut()
            .flat_map(|index| index.columns.iter_mut())
        {
            if column == from {
                column.clone_from(&to);
            }
        }
    }
    Ok(())
}

/// Renames the column itself and every key, identity and foreign key (also of
/// other tables) that names it.
fn rename_in_table(
    state: &mut DesignState,
    table_index: usize,
    from: &str,
    to: &str,
) -> Result<(), DesignError> {
    let owner_snapshot = state
        .tables
        .get(table_index)
        .ok_or_else(|| DesignError::TableNotFound {
            table: TableRef::new(from),
        })?
        .clone();

    for (index, candidate) in state.tables.iter_mut().enumerate() {
        let candidate_schema = candidate.template.schema.clone();
        for foreign_key in &mut candidate.foreign_keys {
            let resolved_schema = foreign_key
                .referenced_schema
                .clone()
                .or(candidate_schema.clone());
            let targets_owner =
                names_match(&foreign_key.referenced_table, &owner_snapshot.template.name)
                    && match (
                        resolved_schema.as_deref(),
                        owner_snapshot.template.schema.as_deref(),
                    ) {
                        (Some(left), Some(right)) => names_match(left, right),
                        (None, None) => true,
                        _ => false,
                    };
            if targets_owner {
                for column in &mut foreign_key.referenced_columns {
                    if column == from {
                        *column = to.to_string();
                    }
                }
            }
            if index == table_index {
                for column in &mut foreign_key.columns {
                    if column == from {
                        *column = to.to_string();
                    }
                }
            }
        }
        if index == table_index {
            for column in &mut candidate.columns {
                if column.info.name == from {
                    column.info.name = to.to_string();
                }
            }
            for column in &mut candidate.primary_key {
                if column == from {
                    *column = to.to_string();
                }
            }
            if let Some(identity) = &mut candidate.identity
                && identity.column == from
            {
                identity.column = to.to_string();
            }
        }
    }
    Ok(())
}

fn edit_column(
    state: &mut DesignState,
    table: &TableRef,
    column: &str,
    edit: impl FnOnce(&mut DesignColumn) -> Result<(), DesignError>,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    let index = target.column_index(table, column)?;
    let slot = target
        .columns
        .get_mut(index)
        .ok_or_else(|| DesignError::ColumnNotFound {
            table: table.clone(),
            column: column.to_string(),
        })?;
    edit(slot)
}

pub(super) fn change_type(
    state: &mut DesignState,
    table: &TableRef,
    column: &str,
    type_name: &str,
) -> Result<(), DesignError> {
    let type_name = type_name.trim();
    edit_column(state, table, column, |slot| {
        if type_name.is_empty() {
            return Err(DesignError::EmptyColumnType {
                column: column.to_string(),
            });
        }
        slot.info.type_name = type_name.to_string();
        Ok(())
    })
}

pub(super) fn set_nullable(
    state: &mut DesignState,
    table: &TableRef,
    column: &str,
    nullable: bool,
) -> Result<(), DesignError> {
    let in_primary_key = state
        .table_mut(table)?
        .primary_key
        .iter()
        .any(|name| name == column);
    edit_column(state, table, column, |slot| {
        if nullable && in_primary_key {
            return Err(DesignError::PrimaryKeyColumnNullable {
                column: column.to_string(),
            });
        }
        slot.info.nullable = nullable;
        Ok(())
    })
}

pub(super) fn set_default(
    state: &mut DesignState,
    table: &TableRef,
    column: &str,
    default_value: Option<String>,
) -> Result<(), DesignError> {
    let default_value = normalize_default(default_value)?;
    edit_column(state, table, column, |slot| {
        slot.info.default_value = default_value;
        Ok(())
    })
}
