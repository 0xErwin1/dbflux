mod columns;
mod constraints;
mod tables;

use super::error::DesignError;
use super::operation::DesignOperation;
use super::state::DesignState;

/// Validates `operation` and applies it to `state`. On an error `state` may be
/// partly changed; the caller applies to a copy.
pub(super) fn apply_operation(
    state: &mut DesignState,
    operation: DesignOperation,
) -> Result<(), DesignError> {
    match operation {
        DesignOperation::AddTable { schema, name } => tables::add_table(state, schema, name),
        DesignOperation::DropTable { table } => tables::drop_table(state, &table),
        DesignOperation::RenameNewTable { table, to } => {
            tables::rename_new_table(state, &table, to)
        }
        DesignOperation::SetIdentity { table, identity } => {
            tables::set_identity(state, &table, identity)
        }
        DesignOperation::AddColumn { table, column } => columns::add_column(state, &table, column),
        DesignOperation::DropColumn { table, column } => {
            columns::drop_column(state, &table, &column)
        }
        DesignOperation::RenameColumn { table, from, to } => {
            columns::rename_column(state, &table, &from, &to)
        }
        DesignOperation::ChangeColumnType {
            table,
            column,
            type_name,
        } => columns::change_type(state, &table, &column, &type_name),
        DesignOperation::SetColumnNullable {
            table,
            column,
            nullable,
        } => columns::set_nullable(state, &table, &column, nullable),
        DesignOperation::SetColumnDefault {
            table,
            column,
            default_value,
        } => columns::set_default(state, &table, &column, default_value),
        DesignOperation::SetPrimaryKey { table, columns } => {
            constraints::set_primary_key(state, &table, columns)
        }
        DesignOperation::AddForeignKey { table, foreign_key } => {
            constraints::add_foreign_key(state, &table, foreign_key)
        }
        DesignOperation::DropForeignKey { table, name } => {
            constraints::drop_foreign_key(state, &table, &name)
        }
        DesignOperation::ModifyForeignKey {
            table,
            name,
            foreign_key,
        } => constraints::modify_foreign_key(state, &table, &name, foreign_key),
        DesignOperation::AddUnique { table, unique } => {
            constraints::add_unique(state, &table, unique)
        }
        DesignOperation::DropUnique { table, name } => {
            constraints::drop_unique(state, &table, &name)
        }
        DesignOperation::ModifyUnique {
            table,
            name,
            unique,
        } => constraints::modify_unique(state, &table, &name, unique),
        DesignOperation::AddCheck { table, check } => constraints::add_check(state, &table, check),
        DesignOperation::DropCheck { table, name } => constraints::drop_check(state, &table, &name),
        DesignOperation::ModifyCheck { table, name, check } => {
            constraints::modify_check(state, &table, &name, check)
        }
    }
}
