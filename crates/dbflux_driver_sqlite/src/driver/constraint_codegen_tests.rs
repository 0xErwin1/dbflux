use dbflux_core::{
    AddCheckRequest, AddPrimaryKeyRequest, AddUniqueRequest, CodeGenCapabilities, CodeGenerator,
    DropNamedConstraintRequest, DropPrimaryKeyRequest,
};

use super::SqliteCodeGenerator;

fn assert_clear_refusal(reason: &str) {
    assert!(
        reason.contains("SQLite") && reason.contains("constraint"),
        "the refusal must name SQLite and constraints, got {reason:?}"
    );
}

#[test]
fn refuses_every_constraint_change_with_a_clear_reason() {
    let key_columns = vec!["id".to_string()];
    let named = DropNamedConstraintRequest {
        constraint_name: "c",
        table_name: "orders",
        schema_name: None,
    };

    let refusals = [
        SqliteCodeGenerator
            .generate_add_primary_key(&AddPrimaryKeyRequest {
                table_name: "orders",
                schema_name: None,
                columns: &key_columns,
            })
            .unwrap_err(),
        SqliteCodeGenerator
            .generate_drop_primary_key(&DropPrimaryKeyRequest {
                table_name: "orders",
                schema_name: None,
                constraint_name: Some("pk"),
            })
            .unwrap_err(),
        SqliteCodeGenerator
            .generate_add_unique(&AddUniqueRequest {
                constraint_name: "u",
                table_name: "orders",
                schema_name: None,
                columns: &key_columns,
            })
            .unwrap_err(),
        SqliteCodeGenerator
            .generate_drop_unique(&named)
            .unwrap_err(),
        SqliteCodeGenerator
            .generate_add_check(&AddCheckRequest {
                constraint_name: "c",
                table_name: "orders",
                schema_name: None,
                expression: "id > 0",
            })
            .unwrap_err(),
        SqliteCodeGenerator.generate_drop_check(&named).unwrap_err(),
    ];

    for refusal in refusals {
        assert_clear_refusal(&refusal.reason);
    }
}

#[test]
fn refuses_the_whole_driver_so_foreign_keys_get_the_same_reason() {
    let refusal = SqliteCodeGenerator
        .constraint_changes_rejection()
        .expect("SQLite refuses constraint changes as a whole");

    assert_clear_refusal(&refusal.reason);
}

#[test]
fn does_not_declare_constraint_capabilities() {
    assert!(
        !SqliteCodeGenerator
            .capabilities()
            .intersects(CodeGenCapabilities::CONSTRAINTS | CodeGenCapabilities::FOREIGN_KEYS)
    );
}
