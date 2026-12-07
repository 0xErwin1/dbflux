use dbflux_core::{
    AddCheckRequest, AddForeignKeyRequest, AddPrimaryKeyRequest, AddUniqueRequest,
    CodeGenCapabilities, CodeGenerator, DropForeignKeyRequest, DropNamedConstraintRequest,
    DropPrimaryKeyRequest, RenameColumnRequest,
};

use super::MssqlCodeGenerator;

fn columns(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| name.to_string()).collect()
}

#[test]
fn declares_rename_foreign_key_and_constraint_capabilities() {
    let capabilities = MssqlCodeGenerator.capabilities();

    assert!(capabilities.contains(CodeGenCapabilities::RENAME_COLUMN));
    assert!(capabilities.contains(CodeGenCapabilities::FOREIGN_KEYS));
    assert!(capabilities.contains(CodeGenCapabilities::CONSTRAINTS));
}

#[test]
fn renames_a_column_with_sp_rename() {
    let statements = MssqlCodeGenerator
        .generate_rename_column(&RenameColumnRequest {
            table_name: "users",
            schema_name: Some("dbo"),
            from_column: "name",
            to_column: "full_name",
        })
        .unwrap();

    assert_eq!(
        statements,
        vec!["EXEC sp_rename N'[dbo].[users].[name]', N'full_name', N'COLUMN';"]
    );
}

#[test]
fn rename_without_a_schema_names_only_table_and_column() {
    let statements = MssqlCodeGenerator
        .generate_rename_column(&RenameColumnRequest {
            table_name: "users",
            schema_name: None,
            from_column: "name",
            to_column: "full_name",
        })
        .unwrap();

    assert_eq!(
        statements,
        vec!["EXEC sp_rename N'[users].[name]', N'full_name', N'COLUMN';"]
    );
}

#[test]
fn rename_escapes_brackets_and_quotes_in_hostile_names() {
    let statements = MssqlCodeGenerator
        .generate_rename_column(&RenameColumnRequest {
            table_name: "us]ers",
            schema_name: Some("d'bo"),
            from_column: "a'b]c",
            to_column: "x', N'COLUMN'; DROP TABLE users; --",
        })
        .unwrap();

    assert_eq!(
        statements,
        vec![
            "EXEC sp_rename N'[d''bo].[us]]ers].[a''b]]c]', N'x'', N''COLUMN''; DROP TABLE users; --', N'COLUMN';"
        ]
    );
}

#[test]
fn adds_and_drops_a_primary_key() {
    let key_columns = columns(&["id", "org_id"]);

    assert_eq!(
        MssqlCodeGenerator
            .generate_add_primary_key(&AddPrimaryKeyRequest {
                table_name: "orders",
                schema_name: Some("dbo"),
                columns: &key_columns,
            })
            .unwrap(),
        vec!["ALTER TABLE [dbo].[orders] ADD PRIMARY KEY ([id], [org_id]);"]
    );
    assert_eq!(
        MssqlCodeGenerator
            .generate_drop_primary_key(&DropPrimaryKeyRequest {
                table_name: "orders",
                schema_name: Some("dbo"),
                constraint_name: Some("PK__orders__3213E83F"),
            })
            .unwrap(),
        vec!["ALTER TABLE [dbo].[orders] DROP CONSTRAINT [PK__orders__3213E83F];"]
    );
}

#[test]
fn refuses_to_drop_a_primary_key_whose_name_was_not_introspected() {
    let rejection = MssqlCodeGenerator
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
        MssqlCodeGenerator
            .generate_add_primary_key(&AddPrimaryKeyRequest {
                table_name: "orders",
                schema_name: None,
                columns: &none,
            })
            .is_err()
    );
    assert!(
        MssqlCodeGenerator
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
        constraint_name: "uq_orders",
        table_name: "orders",
        schema_name: Some("dbo"),
    };

    assert_eq!(
        MssqlCodeGenerator
            .generate_add_unique(&AddUniqueRequest {
                constraint_name: "uq_orders",
                table_name: "orders",
                schema_name: Some("dbo"),
                columns: &unique_columns,
            })
            .unwrap(),
        vec!["ALTER TABLE [dbo].[orders] ADD CONSTRAINT [uq_orders] UNIQUE ([a], [b]);"]
    );
    assert_eq!(
        MssqlCodeGenerator.generate_drop_unique(&named).unwrap(),
        vec!["ALTER TABLE [dbo].[orders] DROP CONSTRAINT [uq_orders];"]
    );
    assert_eq!(
        MssqlCodeGenerator
            .generate_add_check(&AddCheckRequest {
                constraint_name: "ck_qty",
                table_name: "orders",
                schema_name: Some("dbo"),
                expression: "([qty]>(0))",
            })
            .unwrap(),
        vec!["ALTER TABLE [dbo].[orders] ADD CONSTRAINT [ck_qty] CHECK (([qty]>(0)));"]
    );
    assert_eq!(
        MssqlCodeGenerator.generate_drop_check(&named).unwrap(),
        vec!["ALTER TABLE [dbo].[orders] DROP CONSTRAINT [uq_orders];"]
    );
}

#[test]
fn quotes_hostile_identifiers_in_every_constraint_statement() {
    let hostile_columns = columns(&["a]b"]);

    let added = MssqlCodeGenerator
        .generate_add_unique(&AddUniqueRequest {
            constraint_name: "u]; DROP TABLE y; --",
            table_name: "or]ders",
            schema_name: Some("d]bo"),
            columns: &hostile_columns,
        })
        .unwrap();

    assert_eq!(
        added,
        vec![
            "ALTER TABLE [d]]bo].[or]]ders] ADD CONSTRAINT [u]]; DROP TABLE y; --] UNIQUE ([a]]b]);"
        ]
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
        let result = MssqlCodeGenerator.generate_add_check(&AddCheckRequest {
            constraint_name: "c",
            table_name: "orders",
            schema_name: None,
            expression,
        });

        assert!(result.is_err(), "{expression:?} must be rejected");
    }
}

#[test]
fn generates_foreign_keys_with_their_actions() {
    let local = columns(&["org_id"]);
    let referenced = columns(&["id"]);

    let added = MssqlCodeGenerator
        .generate_add_foreign_key(&AddForeignKeyRequest {
            constraint_name: "fk_org",
            table_name: "orders",
            schema_name: Some("dbo"),
            columns: &local,
            ref_table: "orgs",
            ref_schema: Some("dbo"),
            ref_columns: &referenced,
            on_delete: Some("CASCADE"),
            on_update: Some("SET NULL"),
        })
        .expect("SQL Server generates foreign keys");
    let dropped = MssqlCodeGenerator
        .generate_drop_foreign_key(&DropForeignKeyRequest {
            constraint_name: "fk_org",
            table_name: "orders",
            schema_name: Some("dbo"),
        })
        .expect("SQL Server drops foreign keys");

    assert_eq!(
        added,
        "ALTER TABLE [dbo].[orders]\n    ADD CONSTRAINT [fk_org]\n    FOREIGN KEY ([org_id])\n    REFERENCES [dbo].[orgs] ([id])\n    ON DELETE CASCADE\n    ON UPDATE SET NULL;"
    );
    assert_eq!(
        dropped,
        "ALTER TABLE [dbo].[orders] DROP CONSTRAINT [fk_org];"
    );
}

#[test]
fn foreign_key_quotes_hostile_identifiers_and_refuses_unknown_actions() {
    let local = columns(&["a]b"]);
    let referenced = columns(&["c]d"]);
    let request = |on_delete| AddForeignKeyRequest {
        constraint_name: "f]k",
        table_name: "or]ders",
        schema_name: None,
        columns: &local,
        ref_table: "or]gs",
        ref_schema: None,
        ref_columns: &referenced,
        on_delete,
        on_update: None,
    };

    let sql = MssqlCodeGenerator
        .generate_add_foreign_key(&request(None))
        .unwrap();

    assert_eq!(
        sql,
        "ALTER TABLE [or]]ders]\n    ADD CONSTRAINT [f]]k]\n    FOREIGN KEY ([a]]b])\n    REFERENCES [or]]gs] ([c]]d]);"
    );
    assert_eq!(
        MssqlCodeGenerator.generate_add_foreign_key(&request(Some("CASCADE; DROP TABLE x"))),
        None
    );
}
