//! Guards that no server-provided name reaches SQL text unquoted.

const DRIVER_SOURCES: [(&str, &str); 2] = [
    ("src/driver.rs", include_str!("../driver.rs")),
    (
        "src/instance_catalog.rs",
        include_str!("../instance_catalog.rs"),
    ),
];

/// A backtick directly beside a `{}` placeholder puts a name between backticks
/// without escaping a backtick inside it, which lets the name end the quoted
/// identifier and append statements.
#[test]
fn no_identifier_is_interpolated_between_bare_backticks() {
    let mut offenders = Vec::new();

    for (path, source) in DRIVER_SOURCES {
        let production = source.split("#[cfg(test)]").next().unwrap_or(source);

        for (index, line) in production.lines().enumerate() {
            let code = line.trim_start();
            if code.starts_with("//") {
                continue;
            }

            let wrapped = line.contains("`{") || line.contains("}`");
            if wrapped {
                offenders.push(format!("{path}:{}: {}", index + 1, line.trim()));
            }
        }
    }

    assert!(
        offenders.is_empty(),
        "a name is wrapped in backticks by hand, so a backtick inside it ends the identifier \
         and starts a new statement. Quote every database, schema, table, column and routine \
         name with `mysql_quote_ident` (or `MysqlDialect::quote_identifier` / \
         `mysql_qualified_name`) instead of writing backticks around `{{}}`:\n{}",
        offenders.join("\n")
    );
}

const CRAFTED_TABLE: &str = "zz`;SET @marker:=CONCAT('tbl:',CURRENT_USER())#";
const CRAFTED_DATABASE: &str = "real`;SET @marker:=CONCAT('db:',CURRENT_USER())#";

#[test]
fn use_statement_is_one_statement_for_a_crafted_database_name() {
    let statement = super::use_database_statement(CRAFTED_DATABASE).expect("non-empty name");

    assert_eq!(
        statement,
        "USE `real``;SET @marker:=CONCAT('db:',CURRENT_USER())#`"
    );
}

#[test]
fn show_index_is_one_statement_for_crafted_names() {
    assert_eq!(
        super::show_index_statement("attic", CRAFTED_TABLE),
        "SHOW INDEX FROM `attic`.`zz``;SET @marker:=CONCAT('tbl:',CURRENT_USER())#`"
    );
    assert_eq!(
        super::show_index_statement(CRAFTED_DATABASE, "zz"),
        "SHOW INDEX FROM `real``;SET @marker:=CONCAT('db:',CURRENT_USER())#`.`zz`"
    );
}

#[test]
fn show_create_routine_quotes_both_names() {
    assert_eq!(
        super::show_create_routine_statement("FUNCTION", "shop", "total"),
        "SHOW CREATE FUNCTION `shop`.`total`"
    );
    assert_eq!(
        super::show_create_routine_statement("PROCEDURE", "shop", "total"),
        "SHOW CREATE PROCEDURE `shop`.`total`"
    );
    assert_eq!(
        super::show_create_routine_statement("FUNCTION", CRAFTED_DATABASE, CRAFTED_TABLE),
        "SHOW CREATE FUNCTION `real``;SET @marker:=CONCAT('db:',CURRENT_USER())#`.`zz``;SET @marker:=CONCAT('tbl:',CURRENT_USER())#`"
    );
}

#[test]
fn routine_note_keeps_a_crafted_name_on_one_comment_line() {
    let note = super::routine_not_found_note("shop", "f`\nDROP TABLE users; --");

    assert_eq!(
        note,
        "-- Routine `f`` DROP TABLE users; --` not found in schema `shop`.\n"
    );
}
