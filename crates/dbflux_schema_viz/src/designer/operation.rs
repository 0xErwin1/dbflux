use dbflux_core::{ForeignKeyInfo, IdentitySpec, TableRef};

/// A column as the user declares it when adding one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewColumn {
    pub name: String,
    pub type_name: String,
    pub nullable: bool,
    pub default_value: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueDefinition {
    pub name: String,
    pub columns: Vec<String>,
}

/// The expression is opaque text, as in the schema diff.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckDefinition {
    pub name: String,
    pub expression: String,
}

/// One user edit. Tables are addressed by their current name. Only a table
/// created in this changeset can be renamed: the diff has no table rename.
#[derive(Debug, Clone)]
pub enum DesignOperation {
    AddTable {
        schema: Option<String>,
        name: String,
    },
    DropTable {
        table: TableRef,
    },
    /// Renames a table created in this changeset, and the foreign keys of the
    /// changeset that reference it.
    RenameNewTable {
        table: TableRef,
        to: String,
    },
    AddColumn {
        table: TableRef,
        column: NewColumn,
    },
    DropColumn {
        table: TableRef,
        column: String,
    },
    /// Rewrites check expressions that mention the column; see
    /// [`SchemaDesigner`](super::SchemaDesigner).
    RenameColumn {
        table: TableRef,
        from: String,
        to: String,
    },
    ChangeColumnType {
        table: TableRef,
        column: String,
        type_name: String,
    },
    SetColumnNullable {
        table: TableRef,
        column: String,
        nullable: bool,
    },
    SetColumnDefault {
        table: TableRef,
        column: String,
        default_value: Option<String>,
    },
    /// Columns in key order; an empty list drops the primary key. Key columns
    /// become NOT NULL.
    SetPrimaryKey {
        table: TableRef,
        columns: Vec<String>,
    },
    /// Declares the identity of a table created in this changeset.
    SetIdentity {
        table: TableRef,
        identity: Option<IdentitySpec>,
    },
    AddForeignKey {
        table: TableRef,
        foreign_key: ForeignKeyInfo,
    },
    DropForeignKey {
        table: TableRef,
        name: String,
    },
    ModifyForeignKey {
        table: TableRef,
        name: String,
        foreign_key: ForeignKeyInfo,
    },
    AddUnique {
        table: TableRef,
        unique: UniqueDefinition,
    },
    DropUnique {
        table: TableRef,
        name: String,
    },
    ModifyUnique {
        table: TableRef,
        name: String,
        unique: UniqueDefinition,
    },
    AddCheck {
        table: TableRef,
        check: CheckDefinition,
    },
    DropCheck {
        table: TableRef,
        name: String,
    },
    ModifyCheck {
        table: TableRef,
        name: String,
        check: CheckDefinition,
    },
}
