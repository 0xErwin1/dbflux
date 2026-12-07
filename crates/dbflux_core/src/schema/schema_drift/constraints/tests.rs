use crate::{
    ColumnInfo, ConstraintInfo, ConstraintKind, ForeignKeyInfo, IndexData, IndexInfo, TableChange,
    TableInfo,
};

use super::super::{
    ColumnRenames, SchemaChange, SchemaRenames, diff_schema, diff_schema_with_renames,
    diff_table_info, diff_table_info_with_renames,
};
use crate::TableRef;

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

fn table(columns: &[(&str, bool)]) -> TableInfo {
    TableInfo {
        name: "orders".to_string(),
        schema: Some("public".to_string()),
        columns: Some(columns.iter().map(|(n, pk)| column(n, *pk)).collect()),
        indexes: None,
        foreign_keys: Some(Vec::new()),
        constraints: Some(Vec::new()),
        sample_fields: None,
        presentation: Default::default(),
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

/// A snapshot whose foreign keys and constraints were never loaded.
fn unloaded(mut table: TableInfo) -> TableInfo {
    table.foreign_keys = None;
    table.constraints = None;
    table
}

fn base() -> TableInfo {
    table(&[("id", true), ("org_id", false), ("qty", false)])
}

fn fk(
    name: &str,
    columns: &[&str],
    on_delete: Option<&str>,
    on_update: Option<&str>,
) -> ForeignKeyInfo {
    ForeignKeyInfo {
        name: name.to_string(),
        columns: columns.iter().map(|c| c.to_string()).collect(),
        referenced_table: "orgs".to_string(),
        referenced_schema: Some("public".to_string()),
        referenced_columns: vec!["id".to_string()],
        on_delete: on_delete.map(str::to_string),
        on_update: on_update.map(str::to_string),
    }
}

fn with_fks(mut table: TableInfo, fks: Vec<ForeignKeyInfo>) -> TableInfo {
    table.foreign_keys = Some(fks);
    table
}

fn unique(name: &str, columns: &[&str]) -> ConstraintInfo {
    ConstraintInfo {
        name: name.to_string(),
        kind: ConstraintKind::Unique,
        columns: columns.iter().map(|c| c.to_string()).collect(),
        check_clause: None,
    }
}

fn check(name: &str, clause: &str) -> ConstraintInfo {
    ConstraintInfo {
        name: name.to_string(),
        kind: ConstraintKind::Check,
        columns: Vec::new(),
        check_clause: Some(clause.to_string()),
    }
}

fn with_constraints(mut table: TableInfo, constraints: Vec<ConstraintInfo>) -> TableInfo {
    table.constraints = Some(constraints);
    table
}

fn index(name: &str, columns: &[&str], is_unique: bool, is_primary: bool) -> IndexInfo {
    IndexInfo {
        name: name.to_string(),
        columns: columns.iter().map(|c| c.to_string()).collect(),
        is_unique,
        is_primary,
    }
}

fn with_indexes(mut table: TableInfo, indexes: Vec<IndexInfo>) -> TableInfo {
    table.indexes = Some(IndexData::Relational(indexes));
    table
}

// -- foreign keys ----------------------------------------------------------

#[test]
fn foreign_key_added_carries_its_detail() {
    let before = base();
    let after = with_fks(
        base(),
        vec![fk(
            "orders_org_fk",
            &["org_id"],
            Some("CASCADE"),
            Some("RESTRICT"),
        )],
    );

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 1, "{changes:?}");
    match &changes[0] {
        SchemaChange::ForeignKeyAdded(snapshot) => {
            assert_eq!(snapshot.name, "orders_org_fk");
            assert_eq!(snapshot.columns, vec!["org_id"]);
            assert_eq!(snapshot.referenced_schema.as_deref(), Some("public"));
            assert_eq!(snapshot.referenced_table, "orgs");
            assert_eq!(snapshot.referenced_columns, vec!["id"]);
            assert_eq!(snapshot.on_delete.as_deref(), Some("CASCADE"));
            assert_eq!(snapshot.on_update.as_deref(), Some("RESTRICT"));
        }
        other => panic!("expected ForeignKeyAdded, got {other:?}"),
    }
}

#[test]
fn foreign_key_removed_carries_its_detail() {
    let before = with_fks(base(), vec![fk("orders_org_fk", &["org_id"], None, None)]);
    let after = base();

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 1, "{changes:?}");
    assert!(matches!(
        &changes[0],
        SchemaChange::ForeignKeyRemoved(snapshot) if snapshot.name == "orders_org_fk"
    ));
}

#[test]
fn foreign_key_with_different_actions_is_one_modified_change() {
    let before = with_fks(
        base(),
        vec![fk("orders_org_fk", &["org_id"], Some("CASCADE"), None)],
    );
    let after = with_fks(
        base(),
        vec![fk(
            "orders_org_fk",
            &["org_id"],
            Some("SET NULL"),
            Some("CASCADE"),
        )],
    );

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 1, "{changes:?}");
    match &changes[0] {
        SchemaChange::ForeignKeyModified { before, after } => {
            assert_eq!(before.on_delete.as_deref(), Some("CASCADE"));
            assert_eq!(after.on_delete.as_deref(), Some("SET NULL"));
            assert_eq!(after.on_update.as_deref(), Some("CASCADE"));
        }
        other => panic!("expected ForeignKeyModified, got {other:?}"),
    }
}

#[test]
fn foreign_key_matches_by_relationship_not_by_name() {
    let before = with_fks(
        base(),
        vec![fk("fk_auto_1", &["org_id"], Some("CASCADE"), None)],
    );
    let after = with_fks(
        base(),
        vec![fk("fk_auto_2", &["org_id"], Some("CASCADE"), None)],
    );

    assert!(diff_table_info(&before, &after).is_empty());
}

#[test]
fn foreign_key_renamed_and_modified_reports_one_modified_change() {
    let before = with_fks(
        base(),
        vec![fk("old_name", &["org_id"], Some("CASCADE"), None)],
    );
    let after = with_fks(base(), vec![fk("new_name", &["org_id"], None, None)]);

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 1, "{changes:?}");
    assert!(matches!(
        &changes[0],
        SchemaChange::ForeignKeyModified { before, after }
            if before.name == "old_name" && after.name == "new_name"
    ));
}

#[test]
fn foreign_key_no_action_equals_an_absent_action() {
    let before = with_fks(base(), vec![fk("a", &["org_id"], None, None)]);
    let after = with_fks(
        base(),
        vec![fk("a", &["org_id"], Some("no action"), Some("NO ACTION"))],
    );

    assert!(diff_table_info(&before, &after).is_empty());
}

#[test]
fn foreign_key_to_other_columns_is_removed_plus_added_never_modified() {
    let before = with_fks(base(), vec![fk("a", &["org_id"], None, None)]);
    let after = with_fks(base(), vec![fk("a", &["qty"], None, None)]);

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 2, "{changes:?}");
    assert!(matches!(changes[0], SchemaChange::ForeignKeyRemoved(_)));
    assert!(matches!(changes[1], SchemaChange::ForeignKeyAdded(_)));
}

#[test]
fn foreign_key_order_does_not_matter() {
    let first = fk("a", &["org_id"], None, None);
    let second = fk("b", &["qty"], Some("CASCADE"), None);
    let before = with_fks(base(), vec![first.clone(), second.clone()]);
    let after = with_fks(base(), vec![second, first]);

    assert!(diff_table_info(&before, &after).is_empty());
}

#[test]
fn renaming_a_foreign_key_column_is_not_a_foreign_key_change() {
    let before = with_fks(base(), vec![fk("a", &["org_id"], None, None)]);
    let after = with_fks(
        table(&[("id", true), ("organization_id", false), ("qty", false)]),
        vec![fk("a", &["organization_id"], None, None)],
    );
    let mut renames = ColumnRenames::new();
    renames.insert("org_id", "organization_id");

    let changes = diff_table_info_with_renames(&before, &after, &renames).expect("valid renames");

    assert_eq!(changes.len(), 1, "{changes:?}");
    assert!(matches!(changes[0], SchemaChange::ColumnRenamed { .. }));
}

// -- unique constraints ----------------------------------------------------

#[test]
fn unique_constraint_added_removed_and_modified_are_detected_by_name() {
    let before = with_constraints(
        base(),
        vec![unique("keep_me", &["qty"]), unique("drop_me", &["org_id"])],
    );
    let after = with_constraints(
        base(),
        vec![
            unique("keep_me", &["qty", "org_id"]),
            unique("new_one", &["qty"]),
        ],
    );

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 3, "{changes:?}");
    assert!(matches!(
        &changes[0],
        SchemaChange::UniqueModified { before, after }
            if before.columns == ["qty"] && after.columns == ["qty", "org_id"]
    ));
    assert!(matches!(
        &changes[1],
        SchemaChange::UniqueRemoved(snapshot) if snapshot.name == "drop_me"
    ));
    assert!(matches!(
        &changes[2],
        SchemaChange::UniqueAdded(snapshot) if snapshot.name == "new_one" && snapshot.columns == ["qty"]
    ));
}

#[test]
fn unique_column_order_is_significant() {
    let before = with_constraints(base(), vec![unique("u", &["qty", "org_id"])]);
    let after = with_constraints(base(), vec![unique("u", &["org_id", "qty"])]);

    let changes = diff_table_info(&before, &after);

    assert!(matches!(
        changes.as_slice(),
        [SchemaChange::UniqueModified { .. }]
    ));
}

#[test]
fn renaming_a_unique_column_is_not_a_unique_change() {
    let before = with_constraints(base(), vec![unique("u", &["org_id"])]);
    let after = with_constraints(
        table(&[("id", true), ("organization_id", false), ("qty", false)]),
        vec![unique("u", &["organization_id"])],
    );
    let mut renames = ColumnRenames::new();
    renames.insert("org_id", "organization_id");

    let changes = diff_table_info_with_renames(&before, &after, &renames).expect("valid renames");

    assert!(matches!(
        changes.as_slice(),
        [SchemaChange::ColumnRenamed { .. }]
    ));
}

#[test]
fn unique_constraint_backing_index_is_not_reported_as_an_index() {
    // PostgreSQL, MySQL and SQL Server introspect a unique constraint both as
    // a constraint and as a unique index of the same name.
    let before = with_indexes(base(), vec![index("orders_pkey", &["id"], true, true)]);
    let after = with_constraints(
        with_indexes(
            base(),
            vec![
                index("orders_pkey", &["id"], true, true),
                index("orders_qty_key", &["qty"], true, false),
            ],
        ),
        vec![unique("orders_qty_key", &["qty"])],
    );

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 1, "{changes:?}");
    assert!(matches!(
        &changes[0],
        SchemaChange::UniqueAdded(snapshot) if snapshot.name == "orders_qty_key"
    ));
}

#[test]
fn unique_constraint_removal_does_not_also_report_its_index() {
    let before = with_constraints(
        with_indexes(base(), vec![index("orders_qty_key", &["qty"], true, false)]),
        vec![unique("orders_qty_key", &["qty"])],
    );
    let after = with_indexes(base(), Vec::new());

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 1, "{changes:?}");
    assert!(matches!(&changes[0], SchemaChange::UniqueRemoved(_)));
}

#[test]
fn unchanged_unique_constraint_with_backing_index_reports_nothing() {
    let table = with_constraints(
        with_indexes(base(), vec![index("orders_qty_key", &["qty"], true, false)]),
        vec![unique("orders_qty_key", &["qty"])],
    );

    assert!(diff_table_info(&table, &table.clone()).is_empty());
}

#[test]
fn a_plain_unique_index_without_a_constraint_is_still_an_index() {
    let before = base();
    let after = with_indexes(base(), vec![index("orders_qty_idx", &["qty"], true, false)]);

    let changes = diff_table_info(&before, &after);

    assert!(matches!(changes.as_slice(), [SchemaChange::IndexAdded(_)]));
}

// -- check constraints -----------------------------------------------------

#[test]
fn check_constraint_added_and_removed_are_detected_by_name() {
    let before = with_constraints(base(), vec![check("old_check", "qty > 0")]);
    let after = with_constraints(base(), vec![check("new_check", "qty > 5")]);

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 2, "{changes:?}");
    assert!(matches!(
        &changes[0],
        SchemaChange::CheckRemoved(snapshot) if snapshot.name == "old_check"
    ));
    assert!(matches!(
        &changes[1],
        SchemaChange::CheckAdded(snapshot)
            if snapshot.name == "new_check" && snapshot.expression.as_deref() == Some("qty > 5")
    ));
}

#[test]
fn check_expression_is_compared_as_opaque_text_when_names_match() {
    let before = with_constraints(base(), vec![check("qty_check", "(qty > 0)")]);
    let same = with_constraints(base(), vec![check("qty_check", "(qty > 0)")]);
    let reworded = with_constraints(base(), vec![check("qty_check", "qty>0")]);

    assert!(diff_table_info(&before, &same).is_empty());

    let changes = diff_table_info(&before, &reworded);
    assert!(matches!(
        changes.as_slice(),
        [SchemaChange::CheckModified { before, after }]
            if before.expression.as_deref() == Some("(qty > 0)")
                && after.expression.as_deref() == Some("qty>0")
    ));
}

#[test]
fn exclusion_constraints_are_not_reported() {
    let exclusion = ConstraintInfo {
        name: "no_overlap".to_string(),
        kind: ConstraintKind::Exclusion,
        columns: vec!["qty".to_string()],
        check_clause: None,
    };
    let after = with_constraints(base(), vec![exclusion]);

    assert!(diff_table_info(&base(), &after).is_empty());
}

#[test]
fn tables_without_loaded_constraints_report_nothing() {
    let mut unloaded = base();
    unloaded.foreign_keys = None;
    unloaded.constraints = None;

    assert!(diff_table_info(&unloaded, &unloaded.clone()).is_empty());
}

// -- primary key -----------------------------------------------------------

#[test]
fn primary_key_change_carries_the_introspected_constraint_name() {
    let before = with_indexes(
        table(&[("id", true), ("org_id", false)]),
        vec![index("orders_pk", &["id"], true, true)],
    );
    let after = table(&[("id", true), ("org_id", true)]);

    let changes = diff_table_info(&before, &after);

    assert_eq!(changes.len(), 1, "{changes:?}");
    match &changes[0] {
        SchemaChange::PrimaryKeyChanged {
            before,
            after,
            constraint_name,
        } => {
            assert_eq!(before, &["id"]);
            assert_eq!(after, &["id", "org_id"]);
            assert_eq!(constraint_name.as_deref(), Some("orders_pk"));
        }
        other => panic!("expected PrimaryKeyChanged, got {other:?}"),
    }
}

#[test]
fn primary_key_change_without_an_introspected_name_carries_none() {
    let before = table(&[("id", true), ("org_id", false)]);
    let after = table(&[("id", false), ("org_id", true)]);

    let changes = diff_table_info(&before, &after);

    assert!(matches!(
        changes.as_slice(),
        [SchemaChange::PrimaryKeyChanged {
            constraint_name: None,
            ..
        }]
    ));
}

// -- risk ------------------------------------------------------------------

fn risks(before: TableInfo, after: TableInfo) -> Vec<dbflux_policy::ExecutionClassification> {
    let changes = diff_schema(&[before], &[after]);
    match changes.into_iter().next() {
        Some(TableChange::TableModified { changes, .. }) => {
            changes.into_iter().map(|c| c.risk).collect()
        }
        other => panic!("expected a modified table, got {other:?}"),
    }
}

#[test]
fn constraint_risk_follows_the_add_and_drop_constraint_kinds() {
    use dbflux_policy::ExecutionClassification::{Admin, AdminDestructive};

    let plain = base();
    let with_fk = with_fks(base(), vec![fk("a", &["org_id"], None, None)]);
    let cascading = with_fks(base(), vec![fk("a", &["org_id"], Some("CASCADE"), None)]);

    assert_eq!(risks(plain.clone(), with_fk.clone()), vec![Admin]);
    assert_eq!(risks(with_fk.clone(), plain), vec![AdminDestructive]);
    assert_eq!(risks(with_fk, cascading), vec![AdminDestructive]);

    let with_check = with_constraints(base(), vec![check("c", "qty > 0")]);
    let other_check = with_constraints(base(), vec![check("c", "qty > 1")]);
    assert_eq!(risks(base(), with_check.clone()), vec![Admin]);
    assert_eq!(risks(with_check, other_check), vec![AdminDestructive]);
}

#[test]
fn primary_key_risk_depends_on_whether_a_key_is_dropped() {
    use dbflux_policy::ExecutionClassification::{Admin, AdminDestructive};

    let none = table(&[("id", false), ("org_id", false)]);
    let id = table(&[("id", true), ("org_id", false)]);
    let org = table(&[("id", false), ("org_id", true)]);

    assert_eq!(risks(none.clone(), id.clone()), vec![Admin]);
    assert_eq!(risks(id.clone(), none), vec![AdminDestructive]);
    assert_eq!(risks(id, org), vec![AdminDestructive]);
}

// -- not-loaded sides, plain-index/constraint identity, generated names ----

#[test]
fn reference_without_loaded_constraints_does_not_drop_target_constraints() {
    let before = with_indexes(
        with_fks(
            with_constraints(
                base(),
                vec![unique("u_qty", &["qty"]), check("qty_pos", "(qty > 0)")],
            ),
            vec![fk("fk_org", &["org_id"], None, None)],
        ),
        vec![index("u_qty", &["qty"], true, false)],
    );
    let mut after = unloaded(base());
    after.indexes = Some(IndexData::Relational(vec![index(
        "u_qty",
        &["qty"],
        true,
        false,
    )]));

    let changes = diff_table_info(&before, &after);

    assert!(
        !changes.iter().any(|c| matches!(
            c,
            SchemaChange::ForeignKeyRemoved(_)
                | SchemaChange::UniqueRemoved(_)
                | SchemaChange::CheckRemoved(_)
                | SchemaChange::IndexAdded(_)
                | SchemaChange::IndexRemoved(_)
        )),
        "{changes:?}"
    );
}

#[test]
fn target_without_loaded_constraints_does_not_add_reference_constraints() {
    let after = with_indexes(
        with_fks(
            with_constraints(base(), vec![unique("u_qty", &["qty"])]),
            vec![fk("fk_org", &["org_id"], None, None)],
        ),
        vec![index("u_qty", &["qty"], true, false)],
    );

    assert!(diff_table_info(&unloaded(base()), &after).is_empty());
}

#[test]
fn foreign_key_actions_compare_case_and_whitespace_insensitively() {
    let before = with_fks(
        base(),
        vec![fk("fk_org", &["org_id"], Some("cascade"), Some(""))],
    );
    let after = with_fks(
        base(),
        vec![fk("fk_org", &["org_id"], Some(" CASCADE "), None)],
    );

    assert!(diff_table_info(&before, &after).is_empty());
}

#[test]
fn restrict_is_not_folded_into_no_action_by_core() {
    let before = with_fks(base(), vec![fk("a", &["org_id"], Some("RESTRICT"), None)]);
    let after = with_fks(base(), vec![fk("a", &["org_id"], None, None)]);

    assert!(matches!(
        diff_table_info(&before, &after).as_slice(),
        [SchemaChange::ForeignKeyModified { .. }]
    ));
}

#[test]
fn plain_unique_index_and_same_named_unique_constraint_are_the_same_object() {
    let as_index = with_constraints(
        with_indexes(base(), vec![index("u_qty", &["qty"], true, false)]),
        Vec::new(),
    );
    let as_constraint = with_constraints(
        with_indexes(base(), vec![index("u_qty", &["qty"], true, false)]),
        vec![unique("u_qty", &["qty"])],
    );

    assert!(diff_table_info(&as_index, &as_constraint).is_empty());
    assert!(diff_table_info(&as_constraint, &as_index).is_empty());
}

#[test]
fn unique_constraint_over_other_columns_than_the_index_is_still_a_change() {
    let as_index = with_constraints(
        with_indexes(base(), vec![index("u_qty", &["qty"], true, false)]),
        Vec::new(),
    );
    let as_constraint = with_constraints(
        with_indexes(base(), vec![index("u_qty", &["org_id"], true, false)]),
        vec![unique("u_qty", &["org_id"])],
    );

    assert!(!diff_table_info(&as_index, &as_constraint).is_empty());
}

#[test]
fn checks_with_generated_names_and_identical_expressions_are_not_a_change() {
    let before = with_constraints(
        base(),
        vec![check("CK__orders__qty__3B75D760", "([qty]>(0))")],
    );
    let after = with_constraints(
        base(),
        vec![check("CK__orders__qty__4C86E871", "([qty]>(0))")],
    );

    assert!(diff_table_info(&before, &after).is_empty());
}

#[test]
fn checks_with_different_names_and_different_expressions_are_removed_plus_added() {
    let before = with_constraints(base(), vec![check("ck_a", "qty > 0")]);
    let after = with_constraints(base(), vec![check("ck_b", "qty > 5")]);

    let changes = diff_table_info(&before, &after);

    assert!(matches!(
        changes.as_slice(),
        [SchemaChange::CheckRemoved(_), SchemaChange::CheckAdded(_)]
    ));
}

#[test]
fn name_matches_win_before_expression_pairing() {
    let before = with_constraints(
        base(),
        vec![check("ck_a", "qty > 0"), check("ck_b", "qty > 1")],
    );
    let after = with_constraints(
        base(),
        vec![check("ck_a", "qty > 1"), check("ck_c", "qty > 0")],
    );

    let changes = diff_table_info(&before, &after);

    // ck_a matched by name and modified; ck_b/ck_c are different expressions.
    assert_eq!(changes.len(), 3, "{changes:?}");
    assert!(matches!(&changes[0], SchemaChange::CheckModified { .. }));
}

#[test]
fn uniques_with_generated_names_and_identical_columns_are_not_a_change() {
    let before = with_constraints(base(), vec![unique("UQ__orders__3B75D760", &["qty"])]);
    let after = with_constraints(base(), vec![unique("UQ__orders__4C86E871", &["qty"])]);

    assert!(diff_table_info(&before, &after).is_empty());
}

#[test]
fn uniques_with_different_names_and_different_columns_are_removed_plus_added() {
    let before = with_constraints(base(), vec![unique("uq_a", &["qty"])]);
    let after = with_constraints(base(), vec![unique("uq_b", &["org_id"])]);

    assert!(matches!(
        diff_table_info(&before, &after).as_slice(),
        [SchemaChange::UniqueRemoved(_), SchemaChange::UniqueAdded(_)]
    ));
}

// -- cross-table renames -----------------------------------------------------

fn named(mut table: TableInfo, name: &str) -> TableInfo {
    table.name = name.to_string();
    table
}

fn customer_fk(referenced_column: &str, on_delete: Option<&str>) -> ForeignKeyInfo {
    ForeignKeyInfo {
        name: "orders_customer_fk".to_string(),
        columns: vec!["customer_ref".to_string()],
        referenced_table: "customers".to_string(),
        referenced_schema: Some("public".to_string()),
        referenced_columns: vec![referenced_column.to_string()],
        on_delete: on_delete.map(str::to_string),
        on_update: None,
    }
}

fn customers_and_orders(
    customer_key: &str,
    referenced_column: &str,
    on_delete: Option<&str>,
) -> Vec<TableInfo> {
    vec![
        named(table(&[(customer_key, true)]), "customers"),
        with_fks(
            named(table(&[("id", true), ("customer_ref", false)]), "orders"),
            vec![customer_fk(referenced_column, on_delete)],
        ),
    ]
}

fn customers_rename() -> SchemaRenames {
    let mut renames = ColumnRenames::new();
    renames.insert("id", "customer_id");
    let mut schema_renames = SchemaRenames::new();
    schema_renames.insert(
        TableRef {
            schema: Some("public".to_string()),
            name: "customers".to_string(),
        },
        renames,
    );
    schema_renames
}

fn changes_of(changes: &[TableChange], table_name: &str) -> Vec<SchemaChange> {
    changes
        .iter()
        .filter_map(|change| match change {
            TableChange::TableModified { table, changes } if table.name == table_name => {
                Some(changes.iter().map(|risked| risked.change.clone()))
            }
            _ => None,
        })
        .flatten()
        .collect()
}

#[test]
fn renaming_a_referenced_column_keeps_the_foreign_key_of_another_table_stable() {
    let before = customers_and_orders("id", "id", None);
    let after = customers_and_orders("customer_id", "customer_id", None);

    let changes = diff_schema_with_renames(&before, &after, &customers_rename()).unwrap();

    assert!(matches!(
        changes_of(&changes, "customers").as_slice(),
        [SchemaChange::ColumnRenamed { from, to }] if from == "id" && to == "customer_id"
    ));
    assert!(
        changes_of(&changes, "orders").is_empty(),
        "orders must not report its foreign key as removed + added"
    );
}

#[test]
fn a_changed_action_on_a_foreign_key_to_a_renamed_column_is_one_modified_change() {
    let before = customers_and_orders("id", "id", None);
    let after = customers_and_orders("customer_id", "customer_id", Some("CASCADE"));

    let changes = diff_schema_with_renames(&before, &after, &customers_rename()).unwrap();

    assert!(matches!(
        changes_of(&changes, "orders").as_slice(),
        [SchemaChange::ForeignKeyModified { .. }]
    ));
}

#[test]
fn a_foreign_key_to_a_renamed_column_without_a_rename_map_stays_removed_plus_added() {
    let before = customers_and_orders("id", "id", None);
    let after = customers_and_orders("customer_id", "customer_id", None);

    let changes = diff_schema(&before, &after);

    assert!(matches!(
        changes_of(&changes, "orders").as_slice(),
        [
            SchemaChange::ForeignKeyRemoved(_),
            SchemaChange::ForeignKeyAdded(_)
        ]
    ));
}

#[test]
fn a_rename_only_applies_to_foreign_keys_that_reference_the_renamed_table() {
    let before = customers_and_orders("id", "id", None);
    let mut after = customers_and_orders("customer_id", "customer_id", None);
    // orders now references a column of the same name in a different table.
    if let Some(keys) = after[1].foreign_keys.as_mut() {
        keys[0].referenced_table = "suppliers".to_string();
        keys[0].referenced_columns = vec!["customer_id".to_string()];
    }

    let changes = diff_schema_with_renames(&before, &after, &customers_rename()).unwrap();

    assert!(matches!(
        changes_of(&changes, "orders").as_slice(),
        [
            SchemaChange::ForeignKeyRemoved(_),
            SchemaChange::ForeignKeyAdded(_)
        ]
    ));
}

#[test]
fn a_foreign_key_without_a_referenced_schema_resolves_in_its_own_schema() {
    let before = {
        let mut tables = customers_and_orders("id", "id", None);
        if let Some(keys) = tables[1].foreign_keys.as_mut() {
            keys[0].referenced_schema = None;
        }
        tables
    };
    let after = {
        let mut tables = customers_and_orders("customer_id", "customer_id", None);
        if let Some(keys) = tables[1].foreign_keys.as_mut() {
            keys[0].referenced_schema = None;
        }
        tables
    };

    let changes = diff_schema_with_renames(&before, &after, &customers_rename()).unwrap();

    assert!(changes_of(&changes, "orders").is_empty());
}

#[test]
fn a_renamed_referenced_table_is_still_a_removal_plus_an_addition() {
    let before = customers_and_orders("id", "id", None);
    let mut after = customers_and_orders("id", "id", None);
    after[0].name = "clients".to_string();
    if let Some(keys) = after[1].foreign_keys.as_mut() {
        keys[0].referenced_table = "clients".to_string();
    }

    let changes = diff_schema_with_renames(&before, &after, &SchemaRenames::new()).unwrap();

    assert!(matches!(
        changes_of(&changes, "orders").as_slice(),
        [
            SchemaChange::ForeignKeyRemoved(_),
            SchemaChange::ForeignKeyAdded(_)
        ]
    ));
    assert!(changes.iter().any(
        |change| matches!(change, TableChange::TableRemoved(table) if table.name == "customers")
    ));
}
