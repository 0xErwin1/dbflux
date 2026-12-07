use dbflux_core::{
    AddCheckRequest, AddPrimaryKeyRequest, AddUniqueRequest, CodeGenCapabilities, CodeGenerator,
    DropNamedConstraintRequest, DropPrimaryKeyRequest,
};

use super::PostgresCodeGenerator;

fn columns(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

#[test]
fn declares_every_constraint_capability() {
    assert!(
        PostgresCodeGenerator
            .capabilities()
            .contains(CodeGenCapabilities::CONSTRAINTS)
    );
}

#[test]
fn adds_and_drops_a_primary_key() {
    let key_columns = columns(&["id", "org_id"]);

    let added = PostgresCodeGenerator
        .generate_add_primary_key(&AddPrimaryKeyRequest {
            table_name: "orders",
            schema_name: Some("public"),
            columns: &key_columns,
        })
        .expect("a primary key can be added");
    let dropped = PostgresCodeGenerator
        .generate_drop_primary_key(&DropPrimaryKeyRequest {
            table_name: "orders",
            schema_name: Some("public"),
            constraint_name: Some("orders_pkey"),
        })
        .expect("a named primary key can be dropped");

    assert_eq!(
        added,
        vec!["ALTER TABLE \"public\".\"orders\" ADD PRIMARY KEY (\"id\", \"org_id\");"]
    );
    assert_eq!(
        dropped,
        vec!["ALTER TABLE \"public\".\"orders\" DROP CONSTRAINT \"orders_pkey\";"]
    );
}

#[test]
fn refuses_to_drop_a_primary_key_whose_name_was_not_introspected() {
    let rejection = PostgresCodeGenerator
        .generate_drop_primary_key(&DropPrimaryKeyRequest {
            table_name: "orders",
            schema_name: None,
            constraint_name: None,
        })
        .unwrap_err();

    assert!(
        rejection.reason.contains("primary key") && rejection.reason.contains("name"),
        "{}",
        rejection.reason
    );
}

#[test]
fn refuses_a_primary_key_or_unique_constraint_without_columns() {
    let none: Vec<String> = Vec::new();

    assert!(
        PostgresCodeGenerator
            .generate_add_primary_key(&AddPrimaryKeyRequest {
                table_name: "orders",
                schema_name: None,
                columns: &none,
            })
            .is_err()
    );
    assert!(
        PostgresCodeGenerator
            .generate_add_unique(&AddUniqueRequest {
                constraint_name: "u",
                table_name: "orders",
                schema_name: None,
                columns: &none,
            })
            .is_err()
    );
}

#[test]
fn adds_and_drops_unique_and_check_constraints() {
    let unique_columns = columns(&["a", "b"]);
    let named = DropNamedConstraintRequest {
        constraint_name: "orders_qty_key",
        table_name: "orders",
        schema_name: Some("public"),
    };

    assert_eq!(
        PostgresCodeGenerator
            .generate_add_unique(&AddUniqueRequest {
                constraint_name: "orders_qty_key",
                table_name: "orders",
                schema_name: Some("public"),
                columns: &unique_columns,
            })
            .unwrap(),
        vec![
            "ALTER TABLE \"public\".\"orders\" ADD CONSTRAINT \"orders_qty_key\" UNIQUE (\"a\", \"b\");"
        ]
    );
    assert_eq!(
        PostgresCodeGenerator.generate_drop_unique(&named).unwrap(),
        vec!["ALTER TABLE \"public\".\"orders\" DROP CONSTRAINT \"orders_qty_key\";"]
    );
    assert_eq!(
        PostgresCodeGenerator
            .generate_add_check(&AddCheckRequest {
                constraint_name: "qty_positive",
                table_name: "orders",
                schema_name: Some("public"),
                expression: "(qty > 0)",
            })
            .unwrap(),
        vec![
            "ALTER TABLE \"public\".\"orders\" ADD CONSTRAINT \"qty_positive\" CHECK ((qty > 0));"
        ]
    );
    assert_eq!(
        PostgresCodeGenerator.generate_drop_check(&named).unwrap(),
        vec!["ALTER TABLE \"public\".\"orders\" DROP CONSTRAINT \"orders_qty_key\";"]
    );
}

#[test]
fn quotes_hostile_identifiers_in_every_constraint_statement() {
    let hostile_columns = columns(&["a\"b", "c; DROP TABLE x"]);

    let added = PostgresCodeGenerator
        .generate_add_unique(&AddUniqueRequest {
            constraint_name: "u\"; DROP TABLE y; --",
            table_name: "or\"ders",
            schema_name: Some("sch\"ema"),
            columns: &hostile_columns,
        })
        .unwrap();
    let dropped = PostgresCodeGenerator
        .generate_drop_check(&DropNamedConstraintRequest {
            constraint_name: "c\"x",
            table_name: "or\"ders",
            schema_name: None,
        })
        .unwrap();

    assert_eq!(
        added,
        vec![
            "ALTER TABLE \"sch\"\"ema\".\"or\"\"ders\" ADD CONSTRAINT \"u\"\"; DROP TABLE y; --\" UNIQUE (\"a\"\"b\", \"c; DROP TABLE x\");"
        ]
    );
    assert_eq!(
        dropped,
        vec!["ALTER TABLE \"or\"\"ders\" DROP CONSTRAINT \"c\"\"x\";"]
    );
}

#[test]
fn rejects_a_check_expression_that_could_smuggle_a_statement() {
    for expression in [
        "qty > 0; DROP TABLE orders",
        "qty > 0 -- trailing",
        "qty > 0 /* x",
        "qty > 0)) OR ((1=1",
        "",
    ] {
        let result = PostgresCodeGenerator.generate_add_check(&AddCheckRequest {
            constraint_name: "c",
            table_name: "orders",
            schema_name: None,
            expression,
        });

        assert!(result.is_err(), "{expression:?} must be rejected");
    }
}
