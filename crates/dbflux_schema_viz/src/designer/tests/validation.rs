use super::*;
use crate::designer::DesignError;

fn refused(designer: &mut SchemaDesigner, operation: DesignOperation) -> DesignError {
    let before_count = designer.desired_tables().len();
    let error = designer.apply(operation).unwrap_err();
    assert_eq!(designer.desired_tables().len(), before_count);
    assert!(!designer.is_dirty());
    error
}

#[test]
fn table_names_must_be_unique_ignoring_case_and_not_empty() {
    let mut designer = designer();

    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::AddTable {
                schema: Some("PUBLIC".into()),
                name: "Users".into()
            }
        ),
        DesignError::DuplicateTable { .. }
    ));
    assert_eq!(
        refused(
            &mut designer,
            DesignOperation::AddTable {
                schema: None,
                name: "  ".into()
            }
        ),
        DesignError::EmptyName { kind: "table" }
    );
}

#[test]
fn column_names_and_types_must_be_valid() {
    let mut designer = designer();
    let users = table_ref("users");

    assert_eq!(
        refused(
            &mut designer,
            DesignOperation::AddColumn {
                table: users.clone(),
                column: new_column("", "text")
            }
        ),
        DesignError::EmptyName { kind: "column" }
    );
    assert_eq!(
        refused(
            &mut designer,
            DesignOperation::AddColumn {
                table: users.clone(),
                column: new_column("x", " ")
            }
        ),
        DesignError::EmptyColumnType { column: "x".into() }
    );
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::ChangeColumnType {
                table: users.clone(),
                column: "email".into(),
                type_name: "".into()
            }
        ),
        DesignError::EmptyColumnType { .. }
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::SetColumnDefault {
                table: users.clone(),
                column: "email".into(),
                default_value: Some(" ".into())
            }
        ),
        DesignError::EmptyDefault
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::ChangeColumnType {
                table: users.clone(),
                column: "nope".into(),
                type_name: "text".into()
            }
        ),
        DesignError::ColumnNotFound { .. }
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::RenameColumn {
                table: users.clone(),
                from: "email".into(),
                to: "ID".into()
            }
        ),
        DesignError::DuplicateColumn { .. }
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::AddColumn {
                table: table_ref("ghost"),
                column: new_column("x", "text")
            }
        ),
        DesignError::TableNotFound { .. }
    ));
}

#[test]
fn constraint_names_are_unique_across_kinds_and_not_empty() {
    let mut designer = designer();
    let orders = table_ref("orders");

    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::AddUnique {
                table: orders.clone(),
                unique: unique("FK_USER", &["id"])
            }
        ),
        DesignError::DuplicateConstraint { .. }
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::AddCheck {
                table: orders.clone(),
                check: check("chk_total", "id > 0")
            }
        ),
        DesignError::DuplicateConstraint { .. }
    ));
    assert_eq!(
        refused(
            &mut designer,
            DesignOperation::AddUnique {
                table: orders.clone(),
                unique: unique("", &["id"])
            }
        ),
        DesignError::EmptyName {
            kind: "unique constraint"
        }
    );
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::AddCheck {
                table: orders.clone(),
                check: check("c", " ")
            }
        ),
        DesignError::EmptyCheckExpression { .. }
    ));
    assert_eq!(
        refused(
            &mut designer,
            DesignOperation::AddUnique {
                table: orders.clone(),
                unique: unique("u", &[])
            }
        ),
        DesignError::NoColumns {
            kind: "unique constraint"
        }
    );
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::AddUnique {
                table: orders.clone(),
                unique: unique("u", &["id", "id"])
            }
        ),
        DesignError::DuplicateColumnReference { .. }
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::DropCheck {
                table: orders,
                name: "missing".into()
            }
        ),
        DesignError::ConstraintNotFound { .. }
    ));
}

fn add_foreign_key(designer: &mut SchemaDesigner, key: ForeignKeyInfo) -> Result<(), DesignError> {
    designer.apply(DesignOperation::AddForeignKey {
        table: table_ref("orders"),
        foreign_key: key,
    })
}

#[test]
fn foreign_key_shape_is_validated() {
    let mut designer = designer();

    assert_eq!(
        add_foreign_key(
            &mut designer,
            foreign_key("a", &["user_id", "id"], "users", &["id"])
        )
        .unwrap_err(),
        DesignError::ForeignKeyColumnCountMismatch {
            local: 2,
            referenced: 1
        }
    );
    assert!(matches!(
        add_foreign_key(
            &mut designer,
            foreign_key("a", &["user_id"], "ghosts", &["id"])
        )
        .unwrap_err(),
        DesignError::ForeignKeyTableMissing { .. }
    ));
    assert!(matches!(
        add_foreign_key(
            &mut designer,
            foreign_key("a", &["user_id"], "users", &["ghost"])
        )
        .unwrap_err(),
        DesignError::ForeignKeyColumnMissing { .. }
    ));
    assert!(matches!(
        add_foreign_key(&mut designer, foreign_key("a", &["nope"], "users", &["id"])).unwrap_err(),
        DesignError::ColumnNotFound { .. }
    ));
    let mut bad_action = foreign_key("a", &["user_id"], "users", &["id"]);
    bad_action.on_delete = Some("explode".into());
    assert!(matches!(
        add_foreign_key(&mut designer, bad_action).unwrap_err(),
        DesignError::InvalidReferentialAction { .. }
    ));
    assert!(!designer.is_dirty());
}

#[test]
fn foreign_key_target_must_be_a_primary_key_or_unique() {
    let mut designer = designer();
    // users.email is neither, and its type matches orders.subtotal after a change.
    apply(
        &mut designer,
        DesignOperation::ChangeColumnType {
            table: table_ref("orders"),
            column: "subtotal".into(),
            type_name: "text".into(),
        },
    );

    let error = add_foreign_key(
        &mut designer,
        foreign_key("a", &["subtotal"], "users", &["email"]),
    )
    .unwrap_err();
    assert!(matches!(
        error,
        DesignError::ForeignKeyTargetNotUnique { .. }
    ));
    assert!(
        error
            .to_string()
            .contains("not covered by a primary key or unique")
    );

    apply(
        &mut designer,
        DesignOperation::AddUnique {
            table: table_ref("users"),
            unique: unique("uq_email", &["email"]),
        },
    );
    add_foreign_key(
        &mut designer,
        foreign_key("a", &["subtotal"], "users", &["email"]),
    )
    .unwrap();
}

#[test]
fn foreign_key_column_types_are_compared_normalized() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::ChangeColumnType {
            table: table_ref("orders"),
            column: "subtotal".into(),
            type_name: "BIGINT".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::ChangeColumnType {
            table: table_ref("users"),
            column: "id".into(),
            type_name: "bigint".into(),
        },
    );
    apply(
        &mut designer,
        DesignOperation::ChangeColumnType {
            table: table_ref("orders"),
            column: "user_id".into(),
            type_name: "bigint".into(),
        },
    );

    add_foreign_key(
        &mut designer,
        foreign_key("a", &["subtotal"], "users", &["id"]),
    )
    .unwrap();

    apply(
        &mut designer,
        DesignOperation::ChangeColumnType {
            table: table_ref("orders"),
            column: "subtotal".into(),
            type_name: "integer".into(),
        },
    );
    let issues = designer.issues();
    assert_eq!(issues.len(), 1);
    assert_eq!(issues[0].constraint, "a");
    assert!(
        issues
            .iter()
            .all(|issue| matches!(issue.error, DesignError::ForeignKeyTypeMismatch { .. }))
    );
}

#[test]
fn mismatched_foreign_key_type_is_refused() {
    let mut designer = designer();
    apply(
        &mut designer,
        DesignOperation::ChangeColumnType {
            table: table_ref("orders"),
            column: "subtotal".into(),
            type_name: "text".into(),
        },
    );

    assert!(matches!(
        add_foreign_key(
            &mut designer,
            foreign_key("a", &["subtotal"], "users", &["id"])
        )
        .unwrap_err(),
        DesignError::ForeignKeyTypeMismatch { .. }
    ));
}

#[test]
fn objects_that_are_still_used_cannot_be_dropped() {
    let mut designer = designer();

    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::DropColumn {
                table: table_ref("users"),
                column: "id".into()
            }
        ),
        DesignError::ColumnInUse { .. }
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::DropColumn {
                table: table_ref("orders"),
                column: "user_id".into()
            }
        ),
        DesignError::ColumnInUse { .. }
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::DropColumn {
                table: table_ref("orders"),
                column: "subtotal".into()
            }
        ),
        DesignError::ColumnInUse { .. }
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::DropTable {
                table: table_ref("users")
            }
        ),
        DesignError::TableReferenced { .. }
    ));
    assert!(matches!(
        refused(
            &mut designer,
            DesignOperation::SetColumnNullable {
                table: table_ref("users"),
                column: "id".into(),
                nullable: true
            }
        ),
        DesignError::PrimaryKeyColumnNullable { .. }
    ));
}

#[test]
fn identity_only_on_new_tables() {
    let mut designer = designer();
    let identity = dbflux_core::IdentitySpec {
        column: "id".into(),
        seed: "1".into(),
        increment: "1".into(),
    };

    assert_eq!(
        refused(
            &mut designer,
            DesignOperation::SetIdentity {
                table: table_ref("users"),
                identity: Some(identity)
            }
        ),
        DesignError::IdentityOnExistingTable
    );
}

#[test]
fn an_error_can_leave_the_schema_out_of_the_tables_it_names() {
    let table = TableRef::with_schema("main", "orders");
    let error = DesignError::DuplicateColumn {
        table: table.clone(),
        column: "status".into(),
    };

    assert_eq!(
        error.clone().to_string(),
        "column status already exists in table main.orders"
    );
    assert_eq!(
        error.without_schema().to_string(),
        "column status already exists in table orders"
    );
    assert_eq!(
        DesignError::EmptyName { kind: "table" }
            .without_schema()
            .to_string(),
        DesignError::EmptyName { kind: "table" }.to_string(),
        "an error that names no table is unchanged"
    );
}
