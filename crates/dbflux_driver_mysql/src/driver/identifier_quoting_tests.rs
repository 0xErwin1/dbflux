//! Guards that no server-provided name reaches SQL text unquoted.

const DRIVER_SOURCES: [(&str, &str); 2] = [
    ("src/driver.rs", include_str!("../driver.rs")),
    (
        "src/instance_catalog.rs",
        include_str!("../instance_catalog.rs"),
    ),
];

/// The body of `mysql_quote_ident`, the one place allowed to write backticks
/// around a placeholder, because it doubles every backtick inside the name.
const QUOTING_PRIMITIVE: &str = "format!(\"`{}`\", ident.replace('`', \"``\"))";

/// Lines of `source` outside `#[cfg(test)]` items, with their 1-based numbers.
/// An attributed item is skipped up to the line where its braces close, so
/// production code after an inline test module is still scanned.
fn production_lines(source: &str) -> Vec<(usize, &str)> {
    let mut lines = Vec::new();
    let mut skipping = false;
    let mut depth: i64 = 0;
    let mut opened = false;

    for (index, line) in source.lines().enumerate() {
        if !skipping && line.trim_start().starts_with("#[cfg(test)]") {
            skipping = true;
            depth = 0;
            opened = false;
            continue;
        }

        if skipping {
            for character in line.chars() {
                match character {
                    '{' => {
                        depth += 1;
                        opened = true;
                    }
                    '}' => depth -= 1,
                    _ => {}
                }
            }
            let item_ended = (opened && depth <= 0) || (!opened && line.trim_end().ends_with(';'));
            if item_ended {
                skipping = false;
            }
            continue;
        }

        lines.push((index + 1, line));
    }

    lines
}

/// A backtick directly beside a `{}` placeholder puts a name between backticks
/// without escaping a backtick inside it, which lets the name end the quoted
/// identifier and append statements.
#[test]
fn no_identifier_is_interpolated_between_bare_backticks() {
    let mut offenders = Vec::new();

    for (path, source) in DRIVER_SOURCES {
        for (number, line) in production_lines(source) {
            let code = line.trim();
            if code.starts_with("//") || code == QUOTING_PRIMITIVE {
                continue;
            }

            let wrapped = line.contains("`{") || line.contains("}`");
            if wrapped {
                offenders.push(format!("{path}:{number}: {code}"));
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

#[test]
fn production_lines_resume_after_an_inline_test_module() {
    let source = "fn a() {}\n#[cfg(test)]\nmod tests {\n    fn t() { let _x = 1; }\n}\nfn b() {}\n#[cfg(test)]\nmod external;\nfn c() {}\n";

    let numbers: Vec<usize> = production_lines(source)
        .into_iter()
        .map(|(number, _)| number)
        .collect();

    assert_eq!(numbers, vec![1, 6, 9]);
}
