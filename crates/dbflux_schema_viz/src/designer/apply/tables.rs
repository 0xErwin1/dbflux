use dbflux_core::{IdentitySpec, TableRef};

use crate::designer::error::DesignError;
use crate::designer::state::{DesignState, DesignTable, names_match};
use crate::designer::validate::require_name;

pub(super) fn add_table(
    state: &mut DesignState,
    schema: Option<String>,
    name: String,
) -> Result<(), DesignError> {
    let name = require_name(&name, "table")?;
    let schema = schema
        .map(|value| require_name(&value, "schema"))
        .transpose()?;

    let exists = state.tables.iter().any(|table| {
        names_match(&table.template.name, &name)
            && match (&table.template.schema, &schema) {
                (Some(left), Some(right)) => names_match(left, right),
                (None, None) => true,
                _ => false,
            }
    });
    if exists {
        return Err(DesignError::DuplicateTable {
            table: TableRef { schema, name },
        });
    }

    state.tables.push(DesignTable::new_table(schema, name));
    Ok(())
}

pub(super) fn drop_table(state: &mut DesignState, table: &TableRef) -> Result<(), DesignError> {
    let index = state.table_index(table)?;

    for other in &state.tables {
        let referencing = other.foreign_keys.iter().find(|foreign_key| {
            state
                .referenced_table(other.template.schema.as_deref(), foreign_key)
                .is_some_and(|target| {
                    target.template.name == table.name && target.template.schema == table.schema
                })
                && !(other.template.name == table.name && other.template.schema == table.schema)
        });
        if let Some(foreign_key) = referencing {
            return Err(DesignError::TableReferenced {
                table: table.clone(),
                by: format!(
                    "foreign key {} of table {}",
                    foreign_key.name, other.template.name
                ),
            });
        }
    }

    state.tables.remove(index);
    Ok(())
}

pub(super) fn set_identity(
    state: &mut DesignState,
    table: &TableRef,
    identity: Option<IdentitySpec>,
) -> Result<(), DesignError> {
    let target = state.table_mut(table)?;
    if target.origin.is_some() {
        return Err(DesignError::IdentityOnExistingTable);
    }
    if let Some(spec) = &identity {
        target.column_index(table, &spec.column)?;
    }
    target.identity = identity;
    Ok(())
}

pub(super) fn rename_new_table(
    state: &mut DesignState,
    table: &TableRef,
    to: String,
) -> Result<(), DesignError> {
    let to = require_name(&to, "table")?;
    let index = state.table_index(table)?;
    let owner = state
        .tables
        .get(index)
        .ok_or_else(|| DesignError::TableNotFound {
            table: table.clone(),
        })?;
    if owner.origin.is_some() {
        return Err(DesignError::ExistingTableRename {
            table: table.clone(),
        });
    }

    let schema = owner.template.schema.clone();
    let taken = state.tables.iter().enumerate().any(|(position, other)| {
        position != index
            && names_match(&other.template.name, &to)
            && match (&other.template.schema, &schema) {
                (Some(left), Some(right)) => names_match(left, right),
                (None, None) => true,
                _ => false,
            }
    });
    if taken {
        return Err(DesignError::DuplicateTable {
            table: TableRef { schema, name: to },
        });
    }

    // Which keys point at the table is decided before its name changes.
    let referencing: Vec<(usize, usize)> = state
        .tables
        .iter()
        .enumerate()
        .flat_map(|(owner_index, other)| {
            other
                .foreign_keys
                .iter()
                .enumerate()
                .filter(|(_, foreign_key)| {
                    state
                        .referenced_table(other.template.schema.as_deref(), foreign_key)
                        .is_some_and(|target| {
                            target.template.name == table.name
                                && target.template.schema == table.schema
                        })
                })
                .map(move |(key_index, _)| (owner_index, key_index))
        })
        .collect();

    for (owner_index, key_index) in referencing {
        if let Some(foreign_key) = state
            .tables
            .get_mut(owner_index)
            .and_then(|other| other.foreign_keys.get_mut(key_index))
        {
            foreign_key.referenced_table = to.clone();
        }
    }
    if let Some(renamed) = state.tables.get_mut(index) {
        renamed.template.name = to;
    }
    Ok(())
}
