use dbflux_core::{ForeignKeyInfo, TableRef};

use super::error::{DesignError, DesignIssue};
use super::state::{DesignState, DesignTable};

/// The standard referential actions, in the order a picker lists them.
pub const REFERENTIAL_ACTIONS: [&str; 5] = [
    "NO ACTION",
    "RESTRICT",
    "CASCADE",
    "SET NULL",
    "SET DEFAULT",
];

pub(super) fn require_name(value: &str, kind: &'static str) -> Result<String, DesignError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(DesignError::EmptyName { kind });
    }
    Ok(trimmed.to_string())
}

/// Ensures `columns` is non-empty, names existing columns of `table` and lists
/// none twice.
pub(super) fn require_columns(
    table: &DesignTable,
    columns: &[String],
    kind: &'static str,
) -> Result<(), DesignError> {
    if columns.is_empty() {
        return Err(DesignError::NoColumns { kind });
    }
    let table_ref = table.table_ref();
    for (position, column) in columns.iter().enumerate() {
        table.column_index(&table_ref, column)?;
        if columns.iter().take(position).any(|seen| seen == column) {
            return Err(DesignError::DuplicateColumnReference {
                column: column.clone(),
            });
        }
    }
    Ok(())
}

/// Validates the foreign key's own shape and its target; its name is not
/// checked here.
pub(super) fn validate_foreign_key(
    state: &DesignState,
    owner: &DesignTable,
    foreign_key: &ForeignKeyInfo,
) -> Result<(), DesignError> {
    require_columns(owner, &foreign_key.columns, "foreign key")?;
    if foreign_key.columns.len() != foreign_key.referenced_columns.len() {
        return Err(DesignError::ForeignKeyColumnCountMismatch {
            local: foreign_key.columns.len(),
            referenced: foreign_key.referenced_columns.len(),
        });
    }
    for action in [&foreign_key.on_delete, &foreign_key.on_update]
        .into_iter()
        .flatten()
    {
        if !REFERENTIAL_ACTIONS.contains(&action.trim().to_uppercase().as_str()) {
            return Err(DesignError::InvalidReferentialAction {
                action: action.clone(),
            });
        }
    }

    let target = state
        .referenced_table(owner.template.schema.as_deref(), foreign_key)
        .ok_or_else(|| DesignError::ForeignKeyTableMissing {
            table: foreign_key.referenced_table.clone(),
        })?;
    let target_name = target.template.name.clone();

    for (local, referenced) in foreign_key
        .columns
        .iter()
        .zip(&foreign_key.referenced_columns)
    {
        let target_column =
            target
                .column(referenced)
                .ok_or_else(|| DesignError::ForeignKeyColumnMissing {
                    table: target_name.clone(),
                    column: referenced.clone(),
                })?;
        let local_column = owner
            .column(local)
            .ok_or_else(|| DesignError::ColumnNotFound {
                table: owner.table_ref(),
                column: local.clone(),
            })?;
        if normalized_type(&local_column.info.type_name)
            != normalized_type(&target_column.info.type_name)
        {
            return Err(DesignError::ForeignKeyTypeMismatch {
                column: local.clone(),
                column_type: local_column.info.type_name.clone(),
                referenced_column: referenced.clone(),
                referenced_type: target_column.info.type_name.clone(),
            });
        }
    }

    if !covered_by_unique(target, &foreign_key.referenced_columns) {
        return Err(DesignError::ForeignKeyTargetNotUnique {
            table: target_name,
            columns: foreign_key.referenced_columns.clone(),
        });
    }
    Ok(())
}

fn covered_by_unique(target: &DesignTable, columns: &[String]) -> bool {
    target
        .unique_column_sets()
        .iter()
        .any(|set| set.len() == columns.len() && columns.iter().all(|column| set.contains(column)))
}

fn normalized_type(type_name: &str) -> String {
    type_name
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

/// Uppercases an action and drops an empty one, so equal actions compare equal.
pub(super) fn normalize_action(action: Option<&str>) -> Option<String> {
    action
        .map(|value| value.trim().to_uppercase())
        .filter(|value| !value.is_empty())
}

/// Every foreign key of the state that no longer holds, for example after the
/// type of a column on one side changed. A key whose target table is outside
/// the designed schema cannot be judged and is not reported.
pub(super) fn foreign_key_issues(state: &DesignState) -> Vec<DesignIssue> {
    state
        .tables
        .iter()
        .flat_map(|table| {
            table.foreign_keys.iter().filter_map(|foreign_key| {
                validate_foreign_key(state, table, foreign_key)
                    .err()
                    .filter(|error| !matches!(error, DesignError::ForeignKeyTableMissing { .. }))
                    .map(|error| DesignIssue {
                        table: TableRef {
                            schema: table.template.schema.clone(),
                            name: table.template.name.clone(),
                        },
                        constraint: foreign_key.name.clone(),
                        error,
                    })
            })
        })
        .collect()
}
