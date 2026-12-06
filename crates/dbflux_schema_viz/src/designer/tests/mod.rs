#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod columns;
mod constraints;
mod outputs;
mod rebase;
mod renames;
mod table_rename;
mod validation;

use dbflux_core::{
    ColumnInfo, ConstraintInfo, ConstraintKind, ForeignKeyInfo, IndexData, IndexInfo, TableInfo,
    TableRef,
};

use super::{CheckDefinition, DesignOperation, NewColumn, SchemaDesigner, UniqueDefinition};

pub(super) fn table_ref(name: &str) -> TableRef {
    TableRef {
        schema: Some("public".to_string()),
        name: name.to_string(),
    }
}

pub(super) fn column(name: &str, type_name: &str, primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        type_name: type_name.to_string(),
        nullable: !primary_key,
        is_primary_key: primary_key,
        default_value: None,
        enum_values: None,
    }
}

pub(super) fn table_info(name: &str, columns: Vec<ColumnInfo>) -> TableInfo {
    let key: Vec<String> = columns
        .iter()
        .filter(|column| column.is_primary_key)
        .map(|column| column.name.clone())
        .collect();
    TableInfo {
        name: name.to_string(),
        schema: Some("public".to_string()),
        columns: Some(columns),
        pseudo_columns: Box::default(),
        indexes: Some(IndexData::Relational(vec![IndexInfo {
            name: format!("{name}_pkey"),
            columns: key,
            is_unique: true,
            is_primary: true,
        }])),
        foreign_keys: Some(Vec::new()),
        constraints: Some(Vec::new()),
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
    }
}

pub(super) fn foreign_key(
    name: &str,
    columns: &[&str],
    table: &str,
    target: &[&str],
) -> ForeignKeyInfo {
    ForeignKeyInfo {
        name: name.to_string(),
        columns: columns.iter().map(|c| c.to_string()).collect(),
        referenced_table: table.to_string(),
        referenced_schema: Some("public".to_string()),
        referenced_columns: target.iter().map(|c| c.to_string()).collect(),
        on_delete: None,
        on_update: None,
    }
}

pub(super) fn check_constraint(name: &str, expression: &str) -> ConstraintInfo {
    ConstraintInfo {
        name: name.to_string(),
        kind: ConstraintKind::Check,
        columns: Vec::new(),
        check_clause: Some(expression.to_string()),
    }
}

/// `users(id pk, email, total)` and `orders(id pk, user_id, subtotal, total)`
/// with the check `chk_total` and a foreign key from orders to users.
pub(super) fn before() -> Vec<TableInfo> {
    let users = table_info(
        "users",
        vec![
            column("id", "integer", true),
            column("email", "text", false),
            column("total", "integer", false),
        ],
    );
    let mut orders = table_info(
        "orders",
        vec![
            column("id", "integer", true),
            column("user_id", "integer", false),
            column("subtotal", "integer", false),
            column("total", "integer", false),
        ],
    );
    orders.foreign_keys = Some(vec![foreign_key("fk_user", &["user_id"], "users", &["id"])]);
    orders.constraints = Some(vec![check_constraint(
        "chk_total",
        "total > 0 AND subtotal >= 0",
    )]);
    vec![users, orders]
}

pub(super) fn designer() -> SchemaDesigner {
    SchemaDesigner::new(before()).unwrap()
}

pub(super) fn apply(designer: &mut SchemaDesigner, operation: DesignOperation) {
    designer.apply(operation).unwrap();
}

pub(super) fn new_column(name: &str, type_name: &str) -> NewColumn {
    NewColumn {
        name: name.to_string(),
        type_name: type_name.to_string(),
        nullable: true,
        default_value: None,
    }
}

pub(super) fn desired(designer: &SchemaDesigner, name: &str) -> TableInfo {
    designer
        .desired_tables()
        .into_iter()
        .find(|table| table.name == name)
        .unwrap()
}

pub(super) fn column_names(info: &TableInfo) -> Vec<String> {
    info.columns
        .as_ref()
        .unwrap()
        .iter()
        .map(|column| column.name.clone())
        .collect()
}

pub(super) fn unique(name: &str, columns: &[&str]) -> UniqueDefinition {
    UniqueDefinition {
        name: name.to_string(),
        columns: columns.iter().map(|c| c.to_string()).collect(),
    }
}

pub(super) fn check(name: &str, expression: &str) -> CheckDefinition {
    CheckDefinition {
        name: name.to_string(),
        expression: expression.to_string(),
    }
}
