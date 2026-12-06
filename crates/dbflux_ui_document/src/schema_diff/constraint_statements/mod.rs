//! Maps primary key, foreign key, unique and check changes onto the driver's
//! constraint generators.
//!
//! A change that replaces a constraint (`*Modified`, or a primary key that
//! changes columns) yields a drop and an add. They stay separate so the caller
//! can run every drop before column work and every add after it.

use dbflux_core::{
    AddCheckRequest, AddForeignKeyRequest, AddPrimaryKeyRequest, AddUniqueRequest, CodeGenerator,
    DdlRejection, DropForeignKeyRequest, DropNamedConstraintRequest, DropPrimaryKeyRequest,
    ForeignKeySnapshot, SchemaChange, TableRef, validated_referential_action,
};

/// Which kind of constraint a change touches; decides its place in the order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConstraintGroup {
    PrimaryKey,
    ForeignKey,
    UniqueOrCheck,
}

impl ConstraintGroup {
    /// Foreign keys go first when dropping (they depend on keys), last when adding.
    pub(super) fn drop_rank(self) -> u8 {
        match self {
            Self::ForeignKey => 0,
            Self::PrimaryKey | Self::UniqueOrCheck => 1,
        }
    }

    pub(super) fn add_rank(self) -> u8 {
        match self {
            Self::PrimaryKey => 0,
            Self::UniqueOrCheck => 1,
            Self::ForeignKey => 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ConstraintStatements {
    pub group: ConstraintGroup,
    pub drop: Vec<String>,
    pub add: Vec<String>,
}

impl ConstraintStatements {
    fn new(group: ConstraintGroup) -> Self {
        Self {
            group,
            drop: Vec::new(),
            add: Vec::new(),
        }
    }

    /// The drop statements followed by the add statements.
    pub(super) fn into_statements(self) -> Vec<String> {
        let mut statements = self.drop;
        statements.extend(self.add);
        statements
    }
}

fn rejection(reason: impl Into<String>) -> DdlRejection {
    DdlRejection {
        reason: reason.into(),
        followup: None,
    }
}

fn add_foreign_key(
    table: &TableRef,
    foreign_key: &ForeignKeySnapshot,
    generator: &dyn CodeGenerator,
) -> Result<Vec<String>, DdlRejection> {
    let on_delete = validated_referential_action(foreign_key.on_delete.as_deref(), "ON DELETE")?;
    let on_update = validated_referential_action(foreign_key.on_update.as_deref(), "ON UPDATE")?;

    generator
        .generate_add_foreign_key(&AddForeignKeyRequest {
            constraint_name: &foreign_key.name,
            table_name: &table.name,
            schema_name: table.schema.as_deref(),
            columns: &foreign_key.columns,
            ref_table: &foreign_key.referenced_table,
            ref_schema: foreign_key.referenced_schema.as_deref(),
            ref_columns: &foreign_key.referenced_columns,
            on_delete,
            on_update,
        })
        .map(|statement| vec![statement])
        .ok_or_else(|| {
            rejection(format!(
                "driver cannot generate ADD FOREIGN KEY for {}",
                foreign_key.name
            ))
        })
}

fn drop_foreign_key(
    table: &TableRef,
    foreign_key: &ForeignKeySnapshot,
    generator: &dyn CodeGenerator,
) -> Result<Vec<String>, DdlRejection> {
    generator
        .generate_drop_foreign_key(&DropForeignKeyRequest {
            constraint_name: &foreign_key.name,
            table_name: &table.name,
            schema_name: table.schema.as_deref(),
        })
        .map(|statement| vec![statement])
        .ok_or_else(|| {
            rejection(format!(
                "driver cannot generate DROP FOREIGN KEY for {}",
                foreign_key.name
            ))
        })
}

fn add_unique(
    table: &TableRef,
    name: &str,
    columns: &[String],
    generator: &dyn CodeGenerator,
) -> Result<Vec<String>, DdlRejection> {
    generator.generate_add_unique(&AddUniqueRequest {
        constraint_name: name,
        table_name: &table.name,
        schema_name: table.schema.as_deref(),
        columns,
    })
}

fn add_check(
    table: &TableRef,
    name: &str,
    expression: Option<&str>,
    generator: &dyn CodeGenerator,
) -> Result<Vec<String>, DdlRejection> {
    let expression = expression.ok_or_else(|| {
        rejection(format!(
            "check constraint {name} has no expression, so it cannot be created"
        ))
    })?;

    generator.generate_add_check(&AddCheckRequest {
        constraint_name: name,
        table_name: &table.name,
        schema_name: table.schema.as_deref(),
        expression,
    })
}

fn named<'a>(table: &'a TableRef, name: &'a str) -> DropNamedConstraintRequest<'a> {
    DropNamedConstraintRequest {
        constraint_name: name,
        table_name: &table.name,
        schema_name: table.schema.as_deref(),
    }
}

fn primary_key_statements(
    table: &TableRef,
    before: &[String],
    after: &[String],
    constraint_name: Option<&str>,
    generator: &dyn CodeGenerator,
) -> Result<ConstraintStatements, DdlRejection> {
    let mut statements = ConstraintStatements::new(ConstraintGroup::PrimaryKey);

    if !before.is_empty() {
        statements.drop = generator.generate_drop_primary_key(&DropPrimaryKeyRequest {
            table_name: &table.name,
            schema_name: table.schema.as_deref(),
            constraint_name,
        })?;
    }
    if !after.is_empty() {
        statements.add = generator.generate_add_primary_key(&AddPrimaryKeyRequest {
            table_name: &table.name,
            schema_name: table.schema.as_deref(),
            columns: after,
        })?;
    }

    Ok(statements)
}

/// Statements for one constraint change, or a rejection naming why the driver
/// cannot express it. Rejects any other kind of change.
pub(super) fn constraint_statements(
    table: &TableRef,
    change: &SchemaChange,
    generator: &dyn CodeGenerator,
) -> Result<ConstraintStatements, DdlRejection> {
    if let Some(reason) = generator.constraint_changes_rejection() {
        return Err(reason);
    }

    let mut statements;
    match change {
        SchemaChange::PrimaryKeyChanged {
            before,
            after,
            constraint_name,
        } => {
            return primary_key_statements(
                table,
                before,
                after,
                constraint_name.as_deref(),
                generator,
            );
        }
        SchemaChange::ForeignKeyAdded(fk) => {
            statements = ConstraintStatements::new(ConstraintGroup::ForeignKey);
            statements.add = add_foreign_key(table, fk, generator)?;
        }
        SchemaChange::ForeignKeyRemoved(fk) => {
            statements = ConstraintStatements::new(ConstraintGroup::ForeignKey);
            statements.drop = drop_foreign_key(table, fk, generator)?;
        }
        SchemaChange::ForeignKeyModified { before, after } => {
            statements = ConstraintStatements::new(ConstraintGroup::ForeignKey);
            statements.drop = drop_foreign_key(table, before, generator)?;
            statements.add = add_foreign_key(table, after, generator)?;
        }
        SchemaChange::UniqueAdded(unique) => {
            statements = ConstraintStatements::new(ConstraintGroup::UniqueOrCheck);
            statements.add = add_unique(table, &unique.name, &unique.columns, generator)?;
        }
        SchemaChange::UniqueRemoved(unique) => {
            statements = ConstraintStatements::new(ConstraintGroup::UniqueOrCheck);
            statements.drop = generator.generate_drop_unique(&named(table, &unique.name))?;
        }
        SchemaChange::UniqueModified { before, after } => {
            statements = ConstraintStatements::new(ConstraintGroup::UniqueOrCheck);
            statements.drop = generator.generate_drop_unique(&named(table, &before.name))?;
            statements.add = add_unique(table, &after.name, &after.columns, generator)?;
        }
        SchemaChange::CheckAdded(check) => {
            statements = ConstraintStatements::new(ConstraintGroup::UniqueOrCheck);
            statements.add = add_check(table, &check.name, check.expression.as_deref(), generator)?;
        }
        SchemaChange::CheckRemoved(check) => {
            statements = ConstraintStatements::new(ConstraintGroup::UniqueOrCheck);
            statements.drop = generator.generate_drop_check(&named(table, &check.name))?;
        }
        SchemaChange::CheckModified { before, after } => {
            statements = ConstraintStatements::new(ConstraintGroup::UniqueOrCheck);
            statements.drop = generator.generate_drop_check(&named(table, &before.name))?;
            statements.add = add_check(table, &after.name, after.expression.as_deref(), generator)?;
        }
        _ => return Err(rejection("not a constraint change")),
    }

    Ok(statements)
}

#[cfg(test)]
mod tests;
