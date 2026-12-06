use dbflux_core::{
    AddCheckRequest, AddPrimaryKeyRequest, AddUniqueRequest, CodeGenCapabilities, CodeGenerator,
    DropNamedConstraintRequest, DropPrimaryKeyRequest,
};

use super::MysqlCodeGenerator;

fn columns(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

#[test]
fn declares_every_constraint_capability() {
    assert!(
        MysqlCodeGenerator
            .capabilities()
            .contains(CodeGenCapabilities::CONSTRAINTS)
    );
}

#[test]
fn adds_a_primary_key_and_drops_it_without_a_name() {
    let key_columns = columns(&["id", "org_id"]);

    let added = MysqlCodeGenerator
        .generate_add_primary_key(&AddPrimaryKeyRequest {
            table_name: "orders",
            schema_name: Some("shop"),
            columns: &key_columns,
        })
        .unwrap();

    assert_eq!(
        added,
        vec!["ALTER TABLE `shop`.`orders` ADD PRIMARY KEY (`id`, `org_id`);"]
    );
    for constraint_name in [None, Some("PRIMARY")] {
        let dropped = MysqlCodeGenerator
            .generate_drop_primary_key(&DropPrimaryKeyRequest {
                table_name: "orders",
                schema_name: Some("shop"),
                constraint_name,
            })
            .expect("MySQL drops the primary key without naming it");

        assert_eq!(
            dropped,
            vec!["ALTER TABLE `shop`.`orders` DROP PRIMARY KEY;"]
        );
    }
}

#[test]
fn refuses_a_primary_key_or_unique_constraint_without_columns() {
    let none: Vec<String> = Vec::new();

    assert!(
        MysqlCodeGenerator
            .generate_add_primary_key(&AddPrimaryKeyRequest {
                table_name: "orders",
                schema_name: None,
                columns: &none,
            })
            .is_err()
    );
    assert!(
        MysqlCodeGenerator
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
fn unique_constraints_drop_as_indexes_and_checks_as_constraints() {
    let unique_columns = columns(&["a", "b"]);
    let named = DropNamedConstraintRequest {
        constraint_name: "orders_qty_key",
        table_name: "orders",
        schema_name: Some("shop"),
    };

    assert_eq!(
        MysqlCodeGenerator
            .generate_add_unique(&AddUniqueRequest {
                constraint_name: "orders_qty_key",
                table_name: "orders",
                schema_name: Some("shop"),
                columns: &unique_columns,
            })
            .unwrap(),
        vec!["ALTER TABLE `shop`.`orders` ADD CONSTRAINT `orders_qty_key` UNIQUE (`a`, `b`);"]
    );
    assert_eq!(
        MysqlCodeGenerator.generate_drop_unique(&named).unwrap(),
        vec!["ALTER TABLE `shop`.`orders` DROP INDEX `orders_qty_key`;"]
    );
    assert_eq!(
        MysqlCodeGenerator
            .generate_add_check(&AddCheckRequest {
                constraint_name: "qty_positive",
                table_name: "orders",
                schema_name: Some("shop"),
                expression: "`qty` > 0",
            })
            .unwrap(),
        vec!["ALTER TABLE `shop`.`orders` ADD CONSTRAINT `qty_positive` CHECK (`qty` > 0);"]
    );
    assert_eq!(
        MysqlCodeGenerator.generate_drop_check(&named).unwrap(),
        vec!["ALTER TABLE `shop`.`orders` DROP CONSTRAINT `orders_qty_key`;"]
    );
}

#[test]
fn quotes_hostile_identifiers_in_every_constraint_statement() {
    let hostile_columns = columns(&["a`b"]);

    let added = MysqlCodeGenerator
        .generate_add_unique(&AddUniqueRequest {
            constraint_name: "u`; DROP TABLE y; --",
            table_name: "or`ders",
            schema_name: Some("sh`op"),
            columns: &hostile_columns,
        })
        .unwrap();
    let dropped = MysqlCodeGenerator
        .generate_drop_unique(&DropNamedConstraintRequest {
            constraint_name: "c`x",
            table_name: "or`ders",
            schema_name: None,
        })
        .unwrap();

    assert_eq!(
        added,
        vec![
            "ALTER TABLE `sh``op`.`or``ders` ADD CONSTRAINT `u``; DROP TABLE y; --` UNIQUE (`a``b`);"
        ]
    );
    assert_eq!(dropped, vec!["ALTER TABLE `or``ders` DROP INDEX `c``x`;"]);
}

#[test]
fn rejects_a_check_expression_that_could_smuggle_a_statement() {
    for expression in [
        "qty > 0; DROP TABLE orders",
        "qty > 0 -- trailing",
        "qty > 0 # trailing",
        "qty > 0)) OR ((1=1",
        "",
    ] {
        let result = MysqlCodeGenerator.generate_add_check(&AddCheckRequest {
            constraint_name: "c",
            table_name: "orders",
            schema_name: None,
            expression,
        });

        assert!(result.is_err(), "{expression:?} must be rejected");
    }
}

#[test]
fn restrict_and_no_action_both_introspect_as_the_default() {
    use super::default_referential_action_as_none as normalize;

    assert_eq!(normalize(Some("RESTRICT".to_string())), None);
    assert_eq!(normalize(Some("NO ACTION".to_string())), None);
    assert_eq!(normalize(Some("no action".to_string())), None);
    assert_eq!(normalize(None), None);
    assert_eq!(
        normalize(Some("CASCADE".to_string())),
        Some("CASCADE".to_string())
    );
    assert_eq!(
        normalize(Some("SET NULL".to_string())),
        Some("SET NULL".to_string())
    );
}
