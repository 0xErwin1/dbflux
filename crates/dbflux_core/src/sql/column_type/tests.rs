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
        "text COLLATE \"C\"",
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
