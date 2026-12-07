use super::*;
use crate::designer::expression::{mentions_identifier, rewrite_identifiers};
use dbflux_core::{SchemaChange, TableChange};
use std::collections::BTreeMap;

fn rename(designer: &mut SchemaDesigner, table: &str, from: &str, to: &str) {
    apply(
        designer,
        DesignOperation::RenameColumn {
            table: table_ref(table),
            from: from.into(),
            to: to.into(),
        },
    );
}

fn changes_of(designer: &SchemaDesigner, table: &str) -> Vec<SchemaChange> {
    designer
        .changes()
        .unwrap()
        .into_iter()
        .find_map(|change| match change {
            TableChange::TableModified { table: t, changes } if t.name == table => {
                Some(changes.into_iter().map(|risked| risked.change).collect())
            }
            _ => None,
        })
        .unwrap_or_default()
}

fn rename_pairs(designer: &SchemaDesigner, table: &TableRef) -> Vec<(String, String)> {
    // `SchemaRenames` is opaque; observe it through the diff instead.
    designer
        .changes()
        .unwrap()
        .into_iter()
        .filter_map(|change| match change {
            TableChange::TableModified { table: t, changes } if &t == table => Some(changes),
            _ => None,
        })
        .flatten()
        .filter_map(|risked| match risked.change {
            SchemaChange::ColumnRenamed { from, to } => Some((from, to)),
            _ => None,
        })
        .collect()
}

#[test]
fn rename_is_a_column_renamed_change() {
    let mut designer = designer();
    rename(&mut designer, "users", "email", "mail");

    assert_eq!(
        rename_pairs(&designer, &table_ref("users")),
        [("email".into(), "mail".into())]
    );
    assert_eq!(designer.pending_count(), 1);
}

#[test]
fn rename_chain_collapses_to_the_original_name() {
    let mut designer = designer();
    rename(&mut designer, "users", "email", "mail");
    rename(&mut designer, "users", "mail", "address");

    assert_eq!(
        rename_pairs(&designer, &table_ref("users")),
        [("email".into(), "address".into())]
    );
}

#[test]
fn renaming_back_removes_the_entry() {
    let mut designer = designer();
    rename(&mut designer, "users", "email", "mail");
    rename(&mut designer, "users", "mail", "email");

    assert_eq!(designer.renames(), dbflux_core::SchemaRenames::new());
    assert_eq!(designer.pending_count(), 0);
    assert!(designer.changes().unwrap().is_empty());
}

#[test]
fn renaming_an_added_column_creates_no_rename() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::AddColumn {
            table: table_ref("users"),
            column: new_column("age", "integer"),
        },
    );
    rename(&mut designer, "users", "age", "years");

    assert_eq!(designer.renames(), dbflux_core::SchemaRenames::new());
    let changes = changes_of(&designer, "users");
    assert!(matches!(&changes[..], [SchemaChange::ColumnAdded(column)] if column.name == "years"));
}

#[test]
fn rename_updates_keys_and_checks_of_the_table() {
    let mut designer = designer();
    rename(&mut designer, "orders", "subtotal", "net");
    rename(&mut designer, "orders", "user_id", "owner_id");
    rename(&mut designer, "orders", "id", "order_id");

    let info = desired(&designer, "orders");
    assert_eq!(info.foreign_keys.unwrap()[0].columns, ["owner_id"]);
    assert_eq!(
        info.constraints.unwrap()[0].check_clause.as_deref(),
        Some("total > 0 AND net >= 0")
    );
    assert!(info.columns.unwrap()[0].is_primary_key);
}

#[test]
fn check_rewrite_is_token_aware_and_not_a_check_change() {
    let mut designer = designer();
    rename(&mut designer, "orders", "total", "grand_total");

    let info = desired(&designer, "orders");
    assert_eq!(
        info.constraints.unwrap()[0].check_clause.as_deref(),
        Some("grand_total > 0 AND subtotal >= 0")
    );
    let changes = changes_of(&designer, "orders");
    assert!(
        matches!(&changes[..], [SchemaChange::ColumnRenamed { .. }]),
        "{changes:?}"
    );
}

#[test]
fn editing_a_check_after_a_rename_is_still_a_check_change() {
    let mut designer = designer();
    rename(&mut designer, "orders", "total", "grand_total");
    apply(
        &mut designer,
        DesignOperation::ModifyCheck {
            table: table_ref("orders"),
            name: "chk_total".into(),
            check: check("chk_total", "grand_total > 10"),
        },
    );

    let changes = changes_of(&designer, "orders");
    assert!(
        changes
            .iter()
            .any(|change| matches!(change, SchemaChange::CheckModified { .. }))
    );
}

#[test]
fn foreign_key_in_another_table_follows_the_rename() {
    let mut designer = designer();
    rename(&mut designer, "users", "id", "user_id");

    let keys = desired(&designer, "orders").foreign_keys.unwrap();
    assert_eq!(keys[0].referenced_columns, ["user_id"]);
    assert!(
        changes_of(&designer, "orders").is_empty(),
        "{:?}",
        changes_of(&designer, "orders")
    );
    assert!(matches!(
        &changes_of(&designer, "users")[..],
        [SchemaChange::ColumnRenamed { .. }]
    ));
}

#[test]
fn rewrite_does_not_touch_substrings_literals_or_functions() {
    let renames = BTreeMap::from([("total".to_string(), "sum_all".to_string())]);

    assert_eq!(
        rewrite_identifiers(
            "subtotal > 0 AND TOTAL < 9 AND \"total\" <> 'total' AND total(1) > 0 AND x1total > 2e5",
            &renames
        ),
        "subtotal > 0 AND sum_all < 9 AND \"sum_all\" <> 'total' AND total(1) > 0 AND x1total > 2e5"
    );
    assert_eq!(
        rewrite_identifiers("t.total > 0 AND 'it''s total' <> name", &renames),
        "t.sum_all > 0 AND 'it''s total' <> name"
    );
}

#[test]
fn rewrite_swaps_names_in_one_pass_and_quotes_when_needed() {
    let swap = BTreeMap::from([
        ("a".to_string(), "b".to_string()),
        ("b".to_string(), "a".to_string()),
    ]);
    assert_eq!(rewrite_identifiers("a > b", &swap), "b > a");

    let spaced = BTreeMap::from([("a".to_string(), "my col".to_string())]);
    assert_eq!(rewrite_identifiers("a > 1", &spaced), "\"my col\" > 1");
}

#[test]
fn mentions_identifier_follows_the_same_rules() {
    assert!(mentions_identifier("total > 0", "total"));
    assert!(mentions_identifier("`total` > 0", "total"));
    assert!(!mentions_identifier("subtotal > 0", "total"));
    assert!(!mentions_identifier("name = 'total'", "total"));
}
