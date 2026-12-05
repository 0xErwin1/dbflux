use super::*;

#[test]
fn accepts_legitimate_column_types() {
    for value in [
        "int",
        "BIGINT",
        "text",
        "numeric(10,2)",
        "numeric(10, 2)",
        "varchar(255)",
        "varchar(max)",
        "enum('a','b')",
        "enum('draft', 'in review')",
        "geometry(Point,4326)",
        "vector(3)",
        "double precision",
        "timestamp with time zone",
        "timestamp(3) with time zone",
        "int unsigned",
        "character varying(20)",
        "public.my_type",
        "\"MyType\"",
        "\"my schema\".\"MyType\"",
        "int[]",
        "int[3]",
        "text[][]",
        "numeric(10,2)[]",
        "  int  ",
    ] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }
}

#[test]
fn rejects_stacked_clauses_and_actions() {
    for value in [
        "int, DROP COLUMN x",
        "int,",
        "int; DROP TABLE x",
        "int -- c",
        "int /* c */",
        "text DEFAULT 'x'",
        "int NOT NULL",
        "int NULL",
        "int PRIMARY KEY",
        "int REFERENCES other(id)",
        "int CHECK (x > 0)",
        "int USING x::int",
        "int AS (1)",
        "int GENERATED ALWAYS AS IDENTITY",
        "int ADD COLUMN y int",
        "int ALTER COLUMN y",
        "int RENAME TO z",
        "int CONSTRAINT c",
        "int drop column x",
        "SELECT 1",
        "int(10",
        "int)10(",
        "numeric((10),2)",
        "numeric(10,(2))",
        "varchar(255)(1)",
        "enum('a'')",
        "enum('a\\')",
        "enum('a', DROP)",
        "enum('a;b')",
        "int[",
        "int[x]",
        "int[] int",
        "numeric()",
        "numeric(,)",
        "\"unterminated",
        "\"a\"\"b\"",
        "",
        "   ",
        "(10)",
        "int.",
        "int..x",
    ] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn rejection_names_the_field() {
    let rejection = validate_column_type("int, DROP COLUMN x", "column type").unwrap_err();
    assert!(
        rejection.reason.starts_with("column type"),
        "{}",
        rejection.reason
    );
}

#[test]
fn accepts_dialect_types_with_nested_arguments_and_modifiers() {
    for value in [
        "interval day to second",
        "interval year to month",
        "interval day(2) to second(6)",
        "varchar(10) CHARACTER SET utf8mb4",
        "varchar(10) CHARSET utf8mb4",
        "varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci",
        "text COLLATE \"C\"",
        "Array(Nullable(String))",
        "Enum8('a' = 1, 'b' = 2)",
        "Map(String, UInt64)",
        "LowCardinality(Nullable(String))",
        "DateTime64(3, 'UTC')",
        "STRUCT(a INT, b VARCHAR)",
        "STRUCT(\"a\" INT, b STRUCT(c INT[]))",
        "Tuple(Array(Map(String, Nullable(Int32))))",
    ] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }
}

#[test]
fn rejects_actions_inside_nested_arguments_and_misplaced_modifiers() {
    for value in [
        "Array(Nullable(String)",
        "Array(Nullable(String)))",
        "Array(String), DROP COLUMN x",
        "Array(String, DROP COLUMN x)",
        "STRUCT(a INT DEFAULT 1)",
        "STRUCT(a INT REFERENCES t)",
        "STRUCT(a INT; b INT)",
        "Map(String, (SELECT 1))",
        "Map(String, SELECT)",
        "Tuple(Array(Map(String, Array(Array(Int)))))",
        "Enum8('a' = 1, )",
        "int TO second",
        "day to",
        "int SET x",
        "varchar(10) CHARACTER SET",
        "varchar(10) CHARACTER SET DROP",
        "varchar(10) COLLATE",
        "varchar(10) COLLATE DROP",
        "varchar(10) COLLATE utf8, DROP COLUMN x",
        "int PARTITION BY HASH(c) PARTITIONS 4",
        "int PARTITIONS 4",
        "int REMOVE PARTITIONING",
        "int PARTITIONING",
        "Array(PARTITION)",
    ] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn check_condition_accepts_ordinary_conditions() {
    for value in [
        "price > 0 AND qty >= 1",
        "status IN ('a','b')",
        "length(name) > 2",
        "note <> 'a), b'",
        "note <> 'it''s ), x'",
        "(a > 0) OR (b > 0 AND (c < 1))",
        "\"Weird)Name\" > 0",
        "a BETWEEN 1 AND 10",
        "coalesce(a, 0) > 0",
    ] {
        assert!(
            validate_check_condition(value, "check condition", false).is_ok(),
            "expected {value:?} to be accepted"
        );
    }
}

#[test]
fn check_condition_rejects_closing_the_constraint_and_stacking_actions() {
    for value in [
        "x > 0), DROP COLUMN email, ADD CHECK (true",
        "x > 0)",
        ") (",
        "x > 0, y > 0",
        "(x > 0",
        "x > 0; DROP TABLE t",
        "x > 0 -- c",
        "x > 0 /* c */",
        "x > 'a",
        "",
        "   ",
        "x <> 'a\\' ) , DROP COLUMN y, ADD CHECK (c <> '",
        "x <> `a",
    ] {
        assert!(
            validate_check_condition(value, "check condition", false).is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn check_condition_rejection_names_the_field() {
    let rejection = validate_check_condition("x > 0)", "check condition", false).unwrap_err();
    assert!(
        rejection.reason.starts_with("check condition"),
        "{}",
        rejection.reason
    );
}

#[test]
fn check_condition_rejects_dollar_quote_smuggling() {
    for value in [
        "$$(((  $$ IS NOT NULL), DROP COLUMN x, ADD CHECK (1=1 OR $$)))$$ IS NULL",
        "$tag$ ), DROP COLUMN x, ADD CHECK (1=1 OR $tag$ IS NULL",
        "a = $1",
        "$$",
    ] {
        for brackets in [false, true] {
            assert!(
                validate_check_condition(value, "check condition", brackets).is_err(),
                "expected {value:?} to be rejected (brackets: {brackets})"
            );
        }
    }
}

#[test]
fn check_condition_allows_a_dollar_sign_inside_quoted_text() {
    for value in ["note <> 'cost $5'", "\"price$\" > 0", "`a$b` > 0"] {
        assert!(
            validate_check_condition(value, "check condition", false).is_ok(),
            "expected {value:?} to be accepted"
        );
    }
}

#[test]
fn check_condition_rejects_a_backslash_anywhere() {
    for value in [
        "(x <> 'a\\', DROP COLUMN y, ADD CHECK (c <> 'b'))",
        "x <> 'a\\'",
        "x <> \\",
        "\"a\\\" > 0",
    ] {
        let rejection = validate_check_condition(value, "check condition", false).unwrap_err();
        assert!(
            rejection.reason.contains("backslash"),
            "{value:?}: {}",
            rejection.reason
        );
    }
}

#[test]
fn check_condition_skips_bracket_identifiers_only_when_the_dialect_quotes_them() {
    for value in [
        "[qty)name] > 0",
        "[a,b] > 0",
        "[it's] > 0",
        "[a]]b)] > 0",
        "[dbo].[a)b] > 0 AND [c] < 1",
    ] {
        assert!(
            validate_check_condition(value, "check condition", true).is_ok(),
            "expected {value:?} to be accepted with bracket identifiers"
        );
    }

    for value in ["[qty)name] > 0", "[it's] > 0"] {
        assert!(
            validate_check_condition(value, "check condition", false).is_err(),
            "expected {value:?} to be rejected without bracket identifiers"
        );
    }

    assert!(validate_check_condition("a[1] > 0", "check condition", false).is_ok());
}

#[test]
fn check_condition_bracket_identifiers_cannot_hide_a_closing_parenthesis() {
    for value in [
        "[a] > 0), DROP COLUMN y, ADD CHECK (true",
        "[a > 0",
        "[a] ), DROP COLUMN y, ADD CHECK ([b]",
        "x > 0), [DROP] COLUMN y, ADD CHECK (true",
        "[a[b]] > 0",
    ] {
        assert!(
            validate_check_condition(value, "check condition", true).is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn accepts_set_types_in_type_position_only() {
    for value in ["SET('a','b')", "set('x', 'y')", "SET ('a')"] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }

    for value in [
        "int SET('a')",
        "SET DEFAULT 1",
        "SET",
        "SET NULL",
        "SET('a'), DROP COLUMN x",
        "SET('a') SET DEFAULT 1",
        "int SET DEFAULT 0",
        "a.SET('a')",
    ] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn accepts_punctuation_inside_quoted_literals() {
    for value in [
        "enum('a,b','c')",
        "enum('a (b)','c')",
        "enum('x=y','1 < 2')",
        "enum('a!','b#')",
    ] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }
}

#[test]
fn quoted_literals_still_cannot_break_out() {
    for value in [
        "enum('a\\','b')",
        "enum('a'',b')",
        "enum('a'), DROP COLUMN x, ADD y int('b')",
        "enum('a;b')",
        "enum('a -- b')",
        "enum('a\"b')",
    ] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }
}
