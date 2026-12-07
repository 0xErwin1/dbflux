use dbflux_core::{
    AddColumnRequest, AddForeignKeyRequest, AddPrimaryKeyRequest, AlterColumnRequest,
    CodeGenCapabilities, CodeGenerator, ColumnInfo, ColumnSnapshot, DdlRejection,
    DropColumnRequest, DropForeignKeyRequest, DropPrimaryKeyRequest, ExecutionClassification,
    ForeignKeyInfo, RiskedChange, SchemaChange, TableChange, TableInfo, TableRef, diff_schema,
};

use super::{ChangesetDriver, ChangesetStatements, build_changeset_with};
use crate::schema_diff::apply::{ExecutorError, TableLevelAction};

struct Recording;

impl CodeGenerator for Recording {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::ADD_COLUMN
            | CodeGenCapabilities::ALTER_COLUMN
            | CodeGenCapabilities::DROP_COLUMN
            | CodeGenCapabilities::FOREIGN_KEYS
            | CodeGenCapabilities::CONSTRAINTS
    }

    fn generate_add_column(&self, request: &AddColumnRequest) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ADD COLUMN {}.{}",
            request.table_name, request.column_name
        )])
    }

    fn generate_drop_column(
        &self,
        request: &DropColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "DROP COLUMN {}.{}",
            request.table_name, request.column_name
        )])
    }

    fn generate_alter_column(
        &self,
        request: &AlterColumnRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!(
            "ALTER COLUMN {}.{}",
            request.table_name, request.column_name
        )])
    }

    fn generate_add_foreign_key(&self, request: &AddForeignKeyRequest) -> Option<String> {
        Some(format!(
            "ADD FK {} ON {} ({}) -> {} ({})",
            request.constraint_name,
            request.table_name,
            request.columns.join(","),
            request.ref_table,
            request.ref_columns.join(",")
        ))
    }

    fn generate_drop_foreign_key(&self, request: &DropForeignKeyRequest) -> Option<String> {
        Some(format!(
            "DROP FK {} ON {}",
            request.constraint_name, request.table_name
        ))
    }

    fn generate_add_primary_key(
        &self,
        request: &AddPrimaryKeyRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!("ADD PK {}", request.table_name)])
    }

    fn generate_drop_primary_key(
        &self,
        request: &DropPrimaryKeyRequest,
    ) -> Result<Vec<String>, DdlRejection> {
        Ok(vec![format!("DROP PK {}", request.table_name)])
    }
}

fn table_action(action: &TableLevelAction) -> Result<Vec<String>, DdlRejection> {
    Ok(vec![match action {
        TableLevelAction::Create(table, _) => format!("CREATE TABLE {}", table.name),
        TableLevelAction::Drop(table) => format!("DROP TABLE {}", table.name),
    }])
}

fn driver(has_table_alter_planner: bool) -> ChangesetDriver<'static> {
    ChangesetDriver {
        code_generator: &Recording,
        table_action: &table_action,
        has_table_alter_planner,
    }
}

fn foreign_key(name: &str, column: &str, target: &str, target_column: &str) -> ForeignKeyInfo {
    ForeignKeyInfo {
        name: name.to_string(),
        columns: vec![column.to_string()],
        referenced_table: target.to_string(),
        referenced_schema: Some("public".to_string()),
        referenced_columns: vec![target_column.to_string()],
        on_delete: None,
        on_update: None,
    }
}

fn table(name: &str, columns: &[&str], keys: Vec<ForeignKeyInfo>) -> TableInfo {
    TableInfo {
        name: name.to_string(),
        schema: Some("public".to_string()),
        columns: Some(
            columns
                .iter()
                .enumerate()
                .map(|(position, name)| ColumnInfo {
                    name: name.to_string(),
                    type_name: "integer".to_string(),
                    nullable: true,
                    is_primary_key: position == 0,
                    default_value: None,
                    enum_values: None,
                })
                .collect(),
        ),
        indexes: None,
        foreign_keys: Some(keys),
        constraints: Some(Vec::new()),
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

fn build(
    has_planner: bool,
    before: &[TableInfo],
    changes: &[TableChange],
) -> Result<ChangesetStatements, ExecutorError> {
    build_changeset_with(&driver(has_planner), before, changes, &[])
}

fn orders_with_key() -> TableInfo {
    table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    )
}

#[test]
fn new_tables_with_a_key_between_them_are_created_before_the_key_is_added() {
    let invoices = table("invoices", &["id"], Vec::new());
    let lines = table(
        "invoice_lines",
        &["id", "invoice_id"],
        vec![foreign_key(
            "lines_invoice_fk",
            "invoice_id",
            "invoices",
            "id",
        )],
    );
    let changes = diff_schema(&[], &[lines, invoices]);

    let built = build(false, &[], &changes).unwrap();

    assert_eq!(
        built.statements,
        [
            "CREATE TABLE invoices",
            "CREATE TABLE invoice_lines",
            "ADD FK lines_invoice_fk ON invoice_lines (invoice_id) -> invoices (id)",
        ]
    );
}

#[test]
fn dropping_a_referenced_table_drops_the_key_of_the_other_table_first() {
    let customers = table("customers", &["id"], Vec::new());
    let changes = [TableChange::TableRemoved(TableRef::with_schema(
        "public",
        "customers",
    ))];

    let built = build(false, &[customers, orders_with_key()], &changes).unwrap();

    assert_eq!(
        built.statements,
        [
            "DROP FK orders_customer_fk ON orders",
            "DROP TABLE customers"
        ]
    );
}

#[test]
fn a_modified_key_is_dropped_and_added_around_the_column_work() {
    let customers = table("customers", &["id"], Vec::new());
    let mut after = table(
        "orders",
        &["id", "customer_id", "note"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );
    if let Some(keys) = after.foreign_keys.as_mut() {
        keys[0].on_delete = Some("CASCADE".to_string());
    }
    let before = [customers.clone(), orders_with_key()];
    let changes = diff_schema(&before, &[customers, after]);

    let built = build(false, &before, &changes).unwrap();

    assert_eq!(
        built.statements,
        [
            "DROP FK orders_customer_fk ON orders",
            "ADD COLUMN orders.note",
            "ADD FK orders_customer_fk ON orders (customer_id) -> customers (id)",
        ]
    );
    assert_eq!(built.step_statements.len(), built.plan.steps.len());
}

#[test]
fn the_statements_are_the_same_on_every_run() {
    let invoices = table("invoices", &["id"], Vec::new());
    let customers = table("customers", &["id"], Vec::new());
    let changes = diff_schema(&[], &[customers, invoices]);

    let first = build(false, &[], &changes).unwrap().statements;
    let second = build(false, &[], &changes).unwrap().statements;

    assert_eq!(first, second);
}

fn retype(table_info: &mut TableInfo, column: &str) {
    if let Some(columns) = table_info.columns.as_mut() {
        for candidate in columns
            .iter_mut()
            .filter(|candidate| candidate.name == column)
        {
            candidate.type_name = "bigint".to_string();
        }
    }
}

#[test]
fn a_managed_table_that_no_key_involves_is_returned_apart() {
    let parent = table("parent", &["id", "name"], Vec::new());
    let mut parent_after = parent.clone();
    retype(&mut parent_after, "name");
    let other = table("other", &["id"], Vec::new());
    let before = [parent, other.clone()];
    let changes = diff_schema(&before, &[parent_after, other]);

    let built = build(true, &before, &changes).unwrap();

    assert!(built.statements.is_empty());
    assert_eq!(built.managed.len(), 1);
    assert_eq!(built.managed[0].table.name, "parent");
}

#[test]
fn a_managed_table_that_a_key_would_have_to_be_dropped_around_is_refused() {
    let mut customers_after = table("customers", &["id"], Vec::new());
    retype(&mut customers_after, "id");
    let before = [table("customers", &["id"], Vec::new()), orders_with_key()];
    let changes = diff_schema(&before, &[customers_after, orders_with_key()]);

    let error = build(true, &before, &changes).unwrap_err();

    assert_eq!(
        error,
        ExecutorError::Generation(
            "foreign key orders_customer_fk (public.orders -> public.customers) involves public.customers, which a driver-managed table rebuild changes; a rebuild cannot run between foreign key changes, so apply it in a separate changeset".to_string()
        )
    );
}

#[test]
fn a_new_key_to_a_managed_table_is_refused() {
    let customers_before = table("customers", &["id", "name"], Vec::new());
    let mut customers_after = customers_before.clone();
    retype(&mut customers_after, "name");
    let orders_before = table("orders", &["id", "customer_id"], Vec::new());
    let before = [customers_before, orders_before];
    let changes = diff_schema(&before, &[customers_after, orders_with_key()]);

    let error = build(true, &before, &changes).unwrap_err();

    assert!(
        matches!(&error, ExecutorError::Generation(reason) if reason.contains("orders_customer_fk") && reason.contains("separate changeset")),
        "{error:?}"
    );
}

#[test]
fn the_same_changeset_without_a_planner_is_ordered_not_refused() {
    let mut customers_after = table("customers", &["id"], Vec::new());
    retype(&mut customers_after, "id");
    let before = [table("customers", &["id"], Vec::new()), orders_with_key()];
    let changes = diff_schema(&before, &[customers_after, orders_with_key()]);

    let built = build(false, &before, &changes).unwrap();

    assert_eq!(
        built.statements,
        [
            "DROP FK orders_customer_fk ON orders",
            "ALTER COLUMN customers.id",
            "ADD FK orders_customer_fk ON orders (customer_id) -> customers (id)",
        ]
    );
}

#[test]
fn a_rejected_change_names_its_table() {
    struct Rejecting;
    impl CodeGenerator for Rejecting {
        fn capabilities(&self) -> CodeGenCapabilities {
            CodeGenCapabilities::empty()
        }
    }
    let change = TableChange::TableModified {
        table: TableRef::with_schema("public", "orders"),
        changes: vec![RiskedChange {
            change: SchemaChange::ColumnAdded(ColumnSnapshot {
                name: "note".to_string(),
                type_name: "text".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            }),
            risk: ExecutionClassification::AdminSafe,
        }],
    };
    let rejecting = ChangesetDriver {
        code_generator: &Rejecting,
        table_action: &table_action,
        has_table_alter_planner: false,
    };

    let error = build_changeset_with(&rejecting, &[], &[change], &[]).unwrap_err();

    assert!(
        matches!(&error, ExecutorError::Generation(reason) if reason.starts_with("public.orders change rejected:")),
        "{error:?}"
    );
}

struct NoForeignKeys;

impl CodeGenerator for NoForeignKeys {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::DROP_COLUMN
    }
}

struct InlineForeignKeys;

impl CodeGenerator for InlineForeignKeys {
    fn capabilities(&self) -> CodeGenCapabilities {
        CodeGenCapabilities::INLINE_FOREIGN_KEYS_ON_CREATE
    }
}

fn unqualified(mut info: TableInfo) -> TableInfo {
    info.schema = None;
    if let Some(keys) = info.foreign_keys.as_mut() {
        for key in keys {
            key.referenced_schema = None;
        }
    }
    info
}

#[test]
fn dropping_a_child_and_its_parent_needs_no_foreign_key_generator() {
    let child = unqualified(table(
        "child",
        &["id", "parent_id"],
        vec![foreign_key("child_parent_fk", "parent_id", "parent", "id")],
    ));
    let parent = unqualified(table("parent", &["id"], Vec::new()));
    let changes = [
        TableChange::TableRemoved(TableRef::new("child")),
        TableChange::TableRemoved(TableRef::new("parent")),
    ];
    let sqlite_like = ChangesetDriver {
        code_generator: &NoForeignKeys,
        table_action: &table_action,
        has_table_alter_planner: true,
    };

    let built = build_changeset_with(&sqlite_like, &[child, parent], &changes, &[]).unwrap();

    assert_eq!(built.statements, ["DROP TABLE child", "DROP TABLE parent"]);
}

#[test]
fn dropping_the_parent_first_in_the_diff_still_drops_the_child_first() {
    let child = unqualified(table(
        "child",
        &["id", "parent_id"],
        vec![foreign_key("child_parent_fk", "parent_id", "parent", "id")],
    ));
    let parent = unqualified(table("parent", &["id"], Vec::new()));
    let changes = [
        TableChange::TableRemoved(TableRef::new("parent")),
        TableChange::TableRemoved(TableRef::new("child")),
    ];
    let sqlite_like = ChangesetDriver {
        code_generator: &NoForeignKeys,
        table_action: &table_action,
        has_table_alter_planner: true,
    };

    let built = build_changeset_with(&sqlite_like, &[child, parent], &changes, &[]).unwrap();

    assert_eq!(built.statements, ["DROP TABLE child", "DROP TABLE parent"]);
}

#[test]
fn dropping_only_the_parent_without_a_foreign_key_drop_is_refused_naming_the_key() {
    let child = unqualified(table(
        "child",
        &["id", "parent_id"],
        vec![foreign_key("child_parent_fk", "parent_id", "parent", "id")],
    ));
    let parent = unqualified(table("parent", &["id"], Vec::new()));
    let changes = [TableChange::TableRemoved(TableRef::new("parent"))];
    let sqlite_like = ChangesetDriver {
        code_generator: &NoForeignKeys,
        table_action: &table_action,
        has_table_alter_planner: true,
    };

    let error = build_changeset_with(&sqlite_like, &[child, parent], &changes, &[]).unwrap_err();

    assert!(
        matches!(&error, ExecutorError::Generation(reason)
            if reason.contains("child") && reason.contains("child_parent_fk") && reason.contains("must be dropped")),
        "{error:?}"
    );
}

#[test]
fn an_inline_driver_creates_the_new_table_with_its_key_and_adds_none() {
    let invoices = table("invoices", &["id"], Vec::new());
    let lines = table(
        "invoice_lines",
        &["id", "invoice_id"],
        vec![foreign_key(
            "lines_invoice_fk",
            "invoice_id",
            "invoices",
            "id",
        )],
    );
    let changes = diff_schema(&[], &[lines, invoices]);
    let inline = ChangesetDriver {
        code_generator: &InlineForeignKeys,
        table_action: &table_action,
        has_table_alter_planner: false,
    };

    let built = build_changeset_with(&inline, &[], &changes, &[]).unwrap();

    assert_eq!(
        built.statements,
        ["CREATE TABLE invoices", "CREATE TABLE invoice_lines"]
    );
}

#[test]
fn an_inline_driver_refuses_a_cycle_among_new_tables() {
    let a = table(
        "a",
        &["id", "b_id"],
        vec![foreign_key("a_b_fk", "b_id", "b", "id")],
    );
    let b = table(
        "b",
        &["id", "a_id"],
        vec![foreign_key("b_a_fk", "a_id", "a", "id")],
    );
    let changes = diff_schema(&[], &[a, b]);
    let inline = ChangesetDriver {
        code_generator: &InlineForeignKeys,
        table_action: &table_action,
        has_table_alter_planner: false,
    };

    let error = build_changeset_with(&inline, &[], &changes, &[]).unwrap_err();

    assert!(
        matches!(&error, ExecutorError::Generation(reason) if reason.contains("cycle")),
        "{error:?}"
    );
}

#[test]
fn an_inline_key_to_a_managed_table_is_still_refused() {
    let customers_before = table("customers", &["id", "name"], Vec::new());
    let mut customers_after = customers_before.clone();
    retype(&mut customers_after, "name");
    let orders = orders_with_key();
    let before = [customers_before];
    let changes = diff_schema(&before, &[customers_after, orders]);
    let inline = ChangesetDriver {
        code_generator: &InlineForeignKeys,
        table_action: &table_action,
        has_table_alter_planner: true,
    };

    let error = build_changeset_with(&inline, &before, &changes, &[]).unwrap_err();

    assert!(
        matches!(&error, ExecutorError::Generation(reason) if reason.contains("separate changeset")),
        "{error:?}"
    );
}
