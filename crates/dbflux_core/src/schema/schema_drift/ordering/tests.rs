use crate::{
    CodeGenCapabilities, ColumnInfo, ForeignKeyInfo, RiskedChange, TableChange, TableInfo,
    TableRef, diff_schema, diff_schema_with_renames,
};

use super::super::{ColumnRenames, SchemaChange, SchemaRenames};
use super::{
    ApplyOrderError, ApplyPhase, ApplyPlan, ApplyStep, ReviewRow, StepPart, StepSource,
    plan_apply_order,
};

fn column(name: &str, is_primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        type_name: "integer".to_string(),
        nullable: true,
        is_primary_key,
        default_value: None,
        enum_values: None,
    }
}

fn foreign_key(name: &str, column_name: &str, target: &str, target_column: &str) -> ForeignKeyInfo {
    ForeignKeyInfo {
        name: name.to_string(),
        columns: vec![column_name.to_string()],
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
                .map(|(position, name)| column(name, position == 0))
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

fn table_ref(name: &str) -> TableRef {
    TableRef {
        schema: Some("public".to_string()),
        name: name.to_string(),
    }
}

fn plan(before: &[TableInfo], after: &[TableInfo]) -> ApplyPlan {
    plan_apply_order(
        before,
        &diff_schema(before, after),
        CodeGenCapabilities::empty(),
    )
    .expect("changeset can be ordered")
}

/// `phase/part table`, plus `*` for a dependent foreign key no change names.
fn labels(plan: &ApplyPlan) -> Vec<String> {
    plan.steps
        .iter()
        .map(|step| {
            let dependent = matches!(step.source, StepSource::DependentForeignKey(_));
            format!(
                "{:?}/{:?} {}{}",
                step.phase,
                step.part,
                step.table.name,
                if dependent { "*" } else { "" }
            )
        })
        .collect()
}

fn invoices() -> (TableInfo, TableInfo) {
    (
        table("invoices", &["id"], Vec::new()),
        table(
            "invoice_lines",
            &["id", "invoice_id"],
            vec![foreign_key(
                "lines_invoice_fk",
                "invoice_id",
                "invoices",
                "id",
            )],
        ),
    )
}

#[test]
fn new_tables_are_created_in_foreign_key_order_and_their_keys_added_last() {
    let (invoices, lines) = invoices();
    // The referencing table is listed first, so diff order alone would be wrong.
    let plan = plan(&[], &[lines, invoices]);

    assert_eq!(
        labels(&plan),
        [
            "CreateTables/Whole invoices",
            "CreateTables/Whole invoice_lines",
            "AddForeignKeys/Add invoice_lines",
        ]
    );
}

#[test]
fn a_cycle_between_new_tables_creates_both_before_adding_either_key() {
    let first = table(
        "alpha",
        &["id", "beta_id"],
        vec![foreign_key("alpha_beta_fk", "beta_id", "beta", "id")],
    );
    let second = table(
        "beta",
        &["id", "alpha_id"],
        vec![foreign_key("beta_alpha_fk", "alpha_id", "alpha", "id")],
    );

    let plan = plan(&[], &[first, second]);

    assert_eq!(
        labels(&plan),
        [
            "CreateTables/Whole alpha",
            "CreateTables/Whole beta",
            "AddForeignKeys/Add alpha",
            "AddForeignKeys/Add beta",
        ]
    );
}

#[test]
fn a_new_table_whose_key_points_nowhere_is_refused_with_the_reason() {
    let (_, lines) = invoices();

    let error = plan_apply_order(
        &[],
        &diff_schema(&[], &[lines]),
        CodeGenCapabilities::empty(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        ApplyOrderError::UnknownReferencedTable {
            table: table_ref("invoice_lines"),
            foreign_key: "lines_invoice_fk".to_string(),
            referenced: table_ref("invoices"),
        }
    );
    assert_eq!(
        error.to_string(),
        "foreign key lines_invoice_fk of new table public.invoice_lines references public.invoices, which does not exist and is not created by this changeset"
    );
}

#[test]
fn a_new_table_may_reference_an_existing_table() {
    let existing = table("invoices", &["id"], Vec::new());
    let (_, lines) = invoices();

    let plan = plan(std::slice::from_ref(&existing), &[existing.clone(), lines]);

    assert_eq!(
        labels(&plan),
        [
            "CreateTables/Whole invoice_lines",
            "AddForeignKeys/Add invoice_lines"
        ]
    );
}

#[test]
fn dropping_a_referenced_table_drops_the_key_of_the_other_table_first() {
    let customers = table("customers", &["id"], Vec::new());
    let orders = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );
    let before = [customers, orders];
    let changes = [TableChange::TableRemoved(table_ref("customers"))];

    let plan = plan_apply_order(&before, &changes, CodeGenCapabilities::empty()).unwrap();

    assert_eq!(
        labels(&plan),
        ["DropForeignKeys/Drop orders*", "DropTables/Whole customers"]
    );
}

#[test]
fn dropping_both_tables_of_a_key_drops_the_child_first_without_a_key_drop() {
    let customers = table("customers", &["id"], Vec::new());
    let orders = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );

    // Customers is dropped first in the diff, but orders references it.
    let plan = plan(&[customers, orders], &[]);

    assert_eq!(
        labels(&plan),
        ["DropTables/Whole orders", "DropTables/Whole customers"]
    );
}

#[test]
fn a_key_the_changes_already_drop_is_not_dropped_twice() {
    let customers = table("customers", &["id"], Vec::new());
    let orders_before = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );
    let orders_after = table("orders", &["id", "customer_id"], Vec::new());

    let plan = plan(&[customers, orders_before], &[orders_after]);

    assert_eq!(
        labels(&plan),
        ["DropForeignKeys/Drop orders", "DropTables/Whole customers"]
    );
}

#[test]
fn retyping_a_referenced_column_drops_and_re_adds_the_key_around_the_column_work() {
    let customers_before = table("customers", &["id"], Vec::new());
    let mut customers_after = customers_before.clone();
    if let Some(columns) = customers_after.columns.as_mut() {
        columns[0].type_name = "bigint".to_string();
    }
    let orders = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );

    let plan = plan(
        &[customers_before, orders.clone()],
        &[customers_after, orders],
    );

    assert_eq!(
        labels(&plan),
        [
            "DropForeignKeys/Drop orders*",
            "ColumnWork/Whole customers",
            "AddForeignKeys/Add orders*",
        ]
    );
}

#[test]
fn a_dependent_key_is_re_added_under_the_renamed_column_names() {
    let customers_before = table("customers", &["id"], Vec::new());
    let mut customers_after = table("customers", &["customer_id"], Vec::new());
    if let Some(columns) = customers_after.columns.as_mut() {
        columns[0].type_name = "bigint".to_string();
    }
    let orders = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );
    let mut renames = ColumnRenames::new();
    renames.insert("id", "customer_id");
    let mut schema_renames = SchemaRenames::new();
    schema_renames.insert(table_ref("customers"), renames);
    let mut orders_after = orders.clone();
    if let Some(keys) = orders_after.foreign_keys.as_mut() {
        keys[0].referenced_columns = vec!["customer_id".to_string()];
    }
    let before = [customers_before, orders];
    let changes =
        diff_schema_with_renames(&before, &[customers_after, orders_after], &schema_renames)
            .unwrap();

    let plan = plan_apply_order(&before, &changes, CodeGenCapabilities::empty()).unwrap();

    let restored: Vec<_> = plan
        .steps
        .iter()
        .filter_map(|step| match (&step.source, step.part) {
            (StepSource::DependentForeignKey(key), StepPart::Add) => Some(key.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0].referenced_columns, ["customer_id"]);
}

#[test]
fn a_modified_key_is_dropped_before_and_added_after_the_column_work() {
    let before = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );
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
    let customers = table("customers", &["id"], Vec::new());

    let plan = plan(&[before, customers.clone()], &[after, customers]);

    assert_eq!(
        labels(&plan),
        [
            "DropForeignKeys/Drop orders",
            "ColumnWork/Whole orders",
            "AddForeignKeys/Add orders",
        ]
    );
}

#[test]
fn a_single_table_keeps_its_constraint_drops_column_work_constraint_adds_order() {
    let before = table("orders", &["id", "qty"], Vec::new());
    let after = table("orders", &["id", "qty", "note"], Vec::new());
    let changes = vec![TableChange::TableModified {
        table: table_ref("orders"),
        changes: vec![
            risked(SchemaChange::UniqueAdded(unique("orders_qty_key", "qty"))),
            risked(SchemaChange::ColumnAdded(super::super::ColumnSnapshot {
                name: "note".to_string(),
                type_name: "text".to_string(),
                nullable: true,
                is_primary_key: false,
                default_value: None,
            })),
            risked(SchemaChange::PrimaryKeyChanged {
                before: vec!["id".to_string()],
                after: vec!["id".to_string(), "qty".to_string()],
                constraint_name: None,
            }),
            risked(SchemaChange::UniqueRemoved(unique("orders_old_key", "id"))),
            risked(SchemaChange::ForeignKeyAdded(
                (&foreign_key("orders_customer_fk", "qty", "customers", "id")).into(),
            )),
        ],
    }];
    let _ = (before, after);

    let plan = plan_apply_order(&[], &changes, CodeGenCapabilities::empty()).unwrap();

    let sources: Vec<_> = plan
        .steps
        .iter()
        .map(|step| (step.phase, step.part, change_index(step)))
        .collect();
    assert_eq!(
        sources,
        [
            // Drops in diff order (primary key, then unique), then column work,
            // then adds by rank (primary key, unique), then foreign keys.
            (ApplyPhase::DropConstraints, StepPart::Drop, 2),
            (ApplyPhase::DropConstraints, StepPart::Drop, 3),
            (ApplyPhase::ColumnWork, StepPart::Whole, 1),
            (ApplyPhase::AddConstraints, StepPart::Add, 2),
            (ApplyPhase::AddConstraints, StepPart::Add, 0),
            (ApplyPhase::AddForeignKeys, StepPart::Add, 4),
        ]
    );
}

#[test]
fn the_order_is_deterministic() {
    let (invoices, lines) = invoices();
    let customers = table("customers", &["id"], Vec::new());
    let after = [lines, customers, invoices];

    let first = plan(&[], &after);
    let second = plan(&[], &after);

    assert_eq!(first, second);
}

#[test]
fn renaming_a_referenced_column_plans_only_the_rename() {
    let customers_before = table("customers", &["id"], Vec::new());
    let customers_after = table("customers", &["customer_id"], Vec::new());
    let orders_before = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );
    let mut orders_after = orders_before.clone();
    if let Some(keys) = orders_after.foreign_keys.as_mut() {
        keys[0].referenced_columns = vec!["customer_id".to_string()];
    }
    let mut renames = ColumnRenames::new();
    renames.insert("id", "customer_id");
    let mut schema_renames = SchemaRenames::new();
    schema_renames.insert(table_ref("customers"), renames);
    let before = [customers_before, orders_before];
    let changes =
        diff_schema_with_renames(&before, &[customers_after, orders_after], &schema_renames)
            .unwrap();

    let plan = plan_apply_order(&before, &changes, CodeGenCapabilities::empty()).unwrap();

    assert_eq!(labels(&plan), ["ColumnWork/Whole customers"]);
}

#[test]
fn review_rows_follow_the_apply_order_and_fold_new_table_keys_into_the_table() {
    let (invoices, lines) = invoices();
    let customers_before = table("customers", &["id"], Vec::new());
    let customers_after = table("customers", &["id", "name"], Vec::new());
    let after = [lines, customers_after, invoices];

    let plan = plan(std::slice::from_ref(&customers_before), &after);

    // Diff order: customers modified (0), then invoice_lines (1) and invoices (2) added.
    assert_eq!(
        plan.review_rows(),
        [
            ReviewRow {
                table_change: 0,
                change: Some(0)
            },
            ReviewRow {
                table_change: 2,
                change: None
            },
            ReviewRow {
                table_change: 1,
                change: None
            },
        ]
    );
}

#[test]
fn dependent_keys_are_not_review_rows() {
    let customers = table("customers", &["id"], Vec::new());
    let orders = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );
    let changes = [TableChange::TableRemoved(table_ref("customers"))];

    let plan =
        plan_apply_order(&[customers, orders], &changes, CodeGenCapabilities::empty()).unwrap();

    assert_eq!(
        plan.review_rows(),
        [ReviewRow {
            table_change: 0,
            change: None
        }]
    );
}

fn risked(change: SchemaChange) -> RiskedChange {
    RiskedChange {
        change,
        risk: dbflux_policy::ExecutionClassification::Read,
    }
}

fn unique(name: &str, column_name: &str) -> super::super::UniqueSnapshot {
    super::super::UniqueSnapshot {
        name: name.to_string(),
        columns: vec![column_name.to_string()],
    }
}

fn change_index(step: &ApplyStep) -> usize {
    match step.source {
        StepSource::Change { change, .. } => change,
        _ => usize::MAX,
    }
}

fn inline() -> CodeGenCapabilities {
    CodeGenCapabilities::INLINE_FOREIGN_KEYS_ON_CREATE
}

#[test]
fn a_cycle_among_dropped_tables_keeps_one_key_drop() {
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

    let plan = plan(&[a, b], &[]);

    let labels = labels(&plan);
    assert_eq!(labels.len(), 3, "{labels:?}");
    assert!(labels[0].starts_with("DropForeignKeys/Drop"), "{labels:?}");
}

#[test]
fn a_dropped_child_of_a_kept_table_needs_no_key_drop() {
    let customers = table("customers", &["id"], Vec::new());
    let orders = table(
        "orders",
        &["id", "customer_id"],
        vec![foreign_key(
            "orders_customer_fk",
            "customer_id",
            "customers",
            "id",
        )],
    );

    let plan = plan(&[customers.clone(), orders], &[customers]);

    assert_eq!(labels(&plan), ["DropTables/Whole orders"]);
}

#[test]
fn an_inline_driver_creates_new_tables_with_their_keys_and_no_key_steps() {
    let (invoices, lines) = invoices();
    let changes = diff_schema(&[], &[lines, invoices]);

    let plan = plan_apply_order(&[], &changes, inline()).unwrap();

    assert_eq!(
        labels(&plan),
        [
            "CreateTables/Whole invoices",
            "CreateTables/Whole invoice_lines"
        ]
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

    let error = plan_apply_order(&[], &changes, inline()).unwrap_err();

    assert!(
        matches!(&error, ApplyOrderError::CyclicNewTables { tables } if tables.len() >= 2),
        "{error:?}"
    );
    assert!(error.to_string().contains("cycle"));
}

#[test]
fn an_inline_driver_accepts_a_self_reference() {
    let tree = table(
        "tree",
        &["id", "parent_id"],
        vec![foreign_key("tree_parent_fk", "parent_id", "tree", "id")],
    );
    let changes = diff_schema(&[], &[tree]);

    let plan = plan_apply_order(&[], &changes, inline()).unwrap();

    assert_eq!(labels(&plan), ["CreateTables/Whole tree"]);
}
