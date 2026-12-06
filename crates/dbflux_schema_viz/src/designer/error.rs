use dbflux_core::TableRef;

/// Why an edit was refused or a desired state is invalid. The state is never
/// changed by a refused edit.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DesignError {
    #[error("table {} has no loaded columns, foreign keys or constraints", table_label(.table))]
    DetailsNotLoaded { table: TableRef },

    #[error("table {} does not exist", table_label(.table))]
    TableNotFound { table: TableRef },

    #[error("table {} no longer exists in the database", table_label(.table))]
    TableVanished { table: TableRef },

    #[error("renaming existing tables is not supported")]
    ExistingTableRename { table: TableRef },

    #[error("table {} already exists", table_label(.table))]
    DuplicateTable { table: TableRef },

    #[error("column {column} does not exist in table {}", table_label(.table))]
    ColumnNotFound { table: TableRef, column: String },

    #[error("column {column} already exists in table {}", table_label(.table))]
    DuplicateColumn { table: TableRef, column: String },

    #[error("column {column} is listed more than once")]
    DuplicateColumnReference { column: String },

    #[error("constraint {name} does not exist in table {}", table_label(.table))]
    ConstraintNotFound { table: TableRef, name: String },

    #[error("a constraint named {name} already exists in table {}", table_label(.table))]
    DuplicateConstraint { table: TableRef, name: String },

    #[error("a {kind} name must not be empty")]
    EmptyName { kind: &'static str },

    #[error("column {column} needs a type")]
    EmptyColumnType { column: String },

    #[error("a default expression must not be empty; clear the default instead")]
    EmptyDefault,

    #[error("check constraint {name} needs an expression")]
    EmptyCheckExpression { name: String },

    #[error("a {kind} needs at least one column")]
    NoColumns { kind: &'static str },

    #[error("foreign key has {local} local column(s) but references {referenced}")]
    ForeignKeyColumnCountMismatch { local: usize, referenced: usize },

    #[error("foreign key references table {table}, which does not exist")]
    ForeignKeyTableMissing { table: String },

    #[error("foreign key references column {column}, which does not exist in table {table}")]
    ForeignKeyColumnMissing { table: String, column: String },

    #[error(
        "foreign key target ({}) is not covered by a primary key or unique constraint of table {table}",
        .columns.join(", ")
    )]
    ForeignKeyTargetNotUnique { table: String, columns: Vec<String> },

    #[error(
        "foreign key column {column} is {column_type} but referenced column {referenced_column} is {referenced_type}"
    )]
    ForeignKeyTypeMismatch {
        column: String,
        column_type: String,
        referenced_column: String,
        referenced_type: String,
    },

    #[error("{action} is not a referential action")]
    InvalidReferentialAction { action: String },

    #[error("column {column} of table {} is used by {used_by}", table_label(.table))]
    ColumnInUse {
        table: TableRef,
        column: String,
        used_by: String,
    },

    #[error("table {} is referenced by {by}", table_label(.table))]
    TableReferenced { table: TableRef, by: String },

    #[error("primary key column {column} cannot be made nullable")]
    PrimaryKeyColumnNullable { column: String },

    #[error("an identity can only be declared on a table created in this changeset")]
    IdentityOnExistingTable,
}

impl DesignError {
    /// The same error with the schema left out of the tables it names, for a
    /// diagram whose tables all live in one schema: there the schema says
    /// nothing, and the canvas does not show it either.
    #[must_use]
    pub fn without_schema(mut self) -> Self {
        match &mut self {
            Self::DetailsNotLoaded { table }
            | Self::TableNotFound { table }
            | Self::TableVanished { table }
            | Self::ExistingTableRename { table }
            | Self::DuplicateTable { table }
            | Self::ColumnNotFound { table, .. }
            | Self::DuplicateColumn { table, .. }
            | Self::ConstraintNotFound { table, .. }
            | Self::DuplicateConstraint { table, .. }
            | Self::ColumnInUse { table, .. }
            | Self::TableReferenced { table, .. } => table.schema = None,
            _ => {}
        }
        self
    }
}

/// A constraint of the desired state that no longer holds, reported by
/// [`SchemaDesigner::issues`](super::SchemaDesigner::issues).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DesignIssue {
    pub table: TableRef,
    pub constraint: String,
    pub error: DesignError,
}

fn table_label(table: &TableRef) -> String {
    match &table.schema {
        Some(schema) => format!("{schema}.{}", table.name),
        None => table.name.clone(),
    }
}
