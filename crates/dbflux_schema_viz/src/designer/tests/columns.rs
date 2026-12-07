use super::*;
use crate::designer::DesignError;

#[test]
fn add_table_appears_in_desired_tables_without_touching_before() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::AddTable {
            schema: Some("public".to_string()),
            name: "audit".to_string(),
        },
    );

    assert_eq!(designer.desired_tables().len(), 3);
    assert_eq!(designer.before().len(), 2);
    assert!(designer.is_dirty());
}

#[test]
fn drop_table_removes_it_from_desired_tables() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::DropForeignKey {
            table: table_ref("orders"),
            name: "fk_user".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::DropTable {
            table: table_ref("users"),
        },
    );

    assert_eq!(designer.desired_tables().len(), 1);
}

#[test]
fn add_column_appends_it() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::AddColumn {
            table: table_ref("users"),
            column: new_column("age", "integer"),
        },
    );

    assert_eq!(
        column_names(&desired(&designer, "users")),
        ["id", "email", "total", "age"]
    );
}

#[test]
fn drop_column_removes_it() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::DropColumn {
            table: table_ref("users"),
            column: "email".into(),
        },
    );

    assert_eq!(column_names(&desired(&designer, "users")), ["id", "total"]);
}

#[test]
fn change_type_nullability_and_default() {
    let mut designer = designer();
    let users = table_ref("users");
    apply(
        &mut designer,
        DesignOperation::ChangeColumnType {
            table: users.clone(),
            column: "email".into(),
            type_name: " varchar(200) ".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::SetColumnNullable {
            table: users.clone(),
            column: "email".into(),
            nullable: false,
        },
    );
    apply(
        &mut designer,
        DesignOperation::SetColumnDefault {
            table: users.clone(),
            column: "email".into(),
            default_value: Some("''".into()),
        },
    );

    let info = desired(&designer, "users");
    let email = &info.columns.as_ref().unwrap()[1];
    assert_eq!(email.type_name, "varchar(200)");
    assert!(!email.nullable);
    assert_eq!(email.default_value.as_deref(), Some("''"));

    apply(
        &mut designer,
        DesignOperation::SetColumnDefault {
            table: users,
            column: "email".into(),
            default_value: None,
        },
    );
    assert_eq!(
        desired(&designer, "users").columns.unwrap()[1].default_value,
        None
    );
}

#[test]
fn set_primary_key_keeps_declared_order_and_makes_columns_not_null() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::SetPrimaryKey {
            table: table_ref("users"),
            columns: vec!["email".into(), "id".into()],
        },
    );

    let info = desired(&designer, "users");
    let key: Vec<_> = info
        .columns
        .as_ref()
        .unwrap()
        .iter()
        .filter(|column| column.is_primary_key)
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(key, ["email", "id"]);
    assert!(
        !info
            .columns
            .as_ref()
            .unwrap()
            .iter()
            .any(|c| c.is_primary_key && c.nullable)
    );
}

#[test]
fn set_primary_key_empty_drops_the_key() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::SetPrimaryKey {
            table: table_ref("users"),
            columns: vec![],
        },
    );

    assert!(
        desired(&designer, "users")
            .columns
            .unwrap()
            .iter()
            .all(|c| !c.is_primary_key)
    );
}

#[test]
fn refused_edit_leaves_state_and_undo_stack_unchanged() {
    let mut designer = designer();
    let error = designer
        .apply(DesignOperation::AddColumn {
            table: table_ref("users"),
            column: new_column("EMAIL", "text"),
        })
        .unwrap_err();

    assert!(matches!(error, DesignError::DuplicateColumn { .. }));
    assert!(!designer.is_dirty());
    assert_eq!(
        column_names(&desired(&designer, "users")),
        ["id", "email", "total"]
    );
}

#[test]
fn undo_reverts_the_last_edit_and_discard_resets_everything() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::AddColumn {
            table: table_ref("users"),
            column: new_column("a", "text"),
        },
    );
    apply(
        &mut designer,
        DesignOperation::AddColumn {
            table: table_ref("users"),
            column: new_column("b", "text"),
        },
    );

    assert!(designer.undo());
    assert_eq!(
        column_names(&desired(&designer, "users")).last().unwrap(),
        "a"
    );

    apply(
        &mut designer,
        DesignOperation::AddTable {
            schema: None,
            name: "x".into(),
        },
    );
    designer.discard();
    assert_eq!(
        column_names(&desired(&designer, "users")),
        ["id", "email", "total"]
    );
    assert_eq!(designer.desired_tables().len(), 2);
    assert!(!designer.is_dirty());
    assert!(!designer.can_undo());
    assert!(!designer.undo());
    assert_eq!(designer.pending_count(), 0);
}

#[test]
fn designer_requires_loaded_details() {
    let mut tables = before();
    tables[0].constraints = None;

    assert!(matches!(
        SchemaDesigner::new(tables),
        Err(DesignError::DetailsNotLoaded { .. })
    ));
}
