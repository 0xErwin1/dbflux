use super::*;
use dbflux_core::SchemaChange;
use dbflux_core::TableChange;

fn modified(designer: &SchemaDesigner, table: &str) -> Vec<SchemaChange> {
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

#[test]
fn add_modify_and_drop_foreign_key() {
    let mut designer = designer();
    let orders = table_ref("orders");
    apply(
        &mut designer,
        DesignOperation::DropForeignKey {
            table: orders.clone(),
            name: "fk_user".into(),
        },
    );
    assert!(matches!(
        modified(&designer, "orders")[..],
        [SchemaChange::ForeignKeyRemoved(_)]
    ));

    apply(
        &mut designer,
        DesignOperation::AddForeignKey {
            table: orders.clone(),
            foreign_key: foreign_key("fk_user", &["user_id"], "users", &["id"]),
        },
    );
    assert!(modified(&designer, "orders").is_empty());

    let mut cascade = foreign_key("fk_owner", &["user_id"], "users", &["id"]);
    cascade.on_delete = Some("cascade".into());
    apply(
        &mut designer,
        DesignOperation::ModifyForeignKey {
            table: orders,
            name: "fk_user".into(),
            foreign_key: cascade,
        },
    );

    let keys = desired(&designer, "orders").foreign_keys.unwrap();
    assert_eq!(keys[0].name, "fk_owner");
    assert_eq!(keys[0].on_delete.as_deref(), Some("CASCADE"));
    assert!(matches!(
        modified(&designer, "orders")[..],
        [SchemaChange::ForeignKeyModified { .. }]
    ));
}

#[test]
fn add_modify_and_drop_unique() {
    let mut designer = designer();
    let users = table_ref("users");
    apply(
        &mut designer,
        DesignOperation::AddUnique {
            table: users.clone(),
            unique: unique("uq_email", &["email"]),
        },
    );
    assert!(matches!(
        modified(&designer, "users")[..],
        [SchemaChange::UniqueAdded(_)]
    ));

    apply(
        &mut designer,
        DesignOperation::ModifyUnique {
            table: users.clone(),
            name: "uq_email".into(),
            unique: unique("uq_email", &["email", "total"]),
        },
    );
    let constraints = desired(&designer, "users").constraints.unwrap();
    assert_eq!(constraints[0].columns, ["email", "total"]);

    apply(
        &mut designer,
        DesignOperation::DropUnique {
            table: users,
            name: "uq_email".into(),
        },
    );
    assert!(modified(&designer, "users").is_empty());
}

#[test]
fn add_modify_and_drop_check() {
    let mut designer = designer();
    let users = table_ref("users");
    apply(
        &mut designer,
        DesignOperation::AddCheck {
            table: users.clone(),
            check: check("chk_pos", " total > 0 "),
        },
    );
    assert_eq!(
        desired(&designer, "users").constraints.unwrap()[0]
            .check_clause
            .as_deref(),
        Some("total > 0")
    );
    assert!(matches!(
        modified(&designer, "users")[..],
        [SchemaChange::CheckAdded(_)]
    ));

    apply(
        &mut designer,
        DesignOperation::ModifyCheck {
            table: users.clone(),
            name: "chk_pos".into(),
            check: check("chk_pos", "total >= 0"),
        },
    );
    assert_eq!(
        desired(&designer, "users").constraints.unwrap()[0]
            .check_clause
            .as_deref(),
        Some("total >= 0")
    );

    apply(
        &mut designer,
        DesignOperation::DropCheck {
            table: users,
            name: "chk_pos".into(),
        },
    );
    assert!(modified(&designer, "users").is_empty());
}

#[test]
fn modifying_an_existing_check_is_a_check_change() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::ModifyCheck {
            table: table_ref("orders"),
            name: "chk_total".into(),
            check: check("chk_total", "total > 5"),
        },
    );

    assert!(matches!(
        modified(&designer, "orders")[..],
        [SchemaChange::CheckModified { .. }]
    ));
}

#[test]
fn dropping_an_existing_unique_also_drops_its_backing_index() {
    let mut tables = before();
    tables[0].constraints = Some(vec![ConstraintInfo {
        name: "uq_email".into(),
        kind: ConstraintKind::Unique,
        columns: vec!["email".into()],
        check_clause: None,
    }]);
    if let Some(IndexData::Relational(indexes)) = &mut tables[0].indexes {
        indexes.push(IndexInfo {
            name: "uq_email".into(),
            columns: vec!["email".into()],
            is_unique: true,
            is_primary: false,
        });
    }
    let mut designer = SchemaDesigner::new(tables).unwrap();
    apply(
        &mut designer,
        DesignOperation::DropUnique {
            table: table_ref("users"),
            name: "uq_email".into(),
        },
    );

    assert!(matches!(
        modified(&designer, "users")[..],
        [SchemaChange::UniqueRemoved(_)]
    ));
}
