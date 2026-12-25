use super::*;
use crate::DefaultSqlDialect;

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

struct TestDialect {
    brackets: bool,
    typeless: bool,
}

impl SqlDialect for TestDialect {
    fn quote_identifier(&self, name: &str) -> String {
        DefaultSqlDialect.quote_identifier(name)
    }

    fn qualified_table(&self, schema: Option<&str>, table: &str) -> String {
        DefaultSqlDialect.qualified_table(schema, table)
    }

    fn value_to_literal(&self, value: &crate::Value) -> String {
        DefaultSqlDialect.value_to_literal(value)
    }

    fn escape_string(&self, text: &str) -> String {
        DefaultSqlDialect.escape_string(text)
    }

    fn placeholder_style(&self) -> crate::PlaceholderStyle {
        DefaultSqlDialect.placeholder_style()
    }

    fn bracket_quoted_identifiers(&self) -> bool {
        self.brackets
    }

    fn allows_typeless_columns(&self) -> bool {
        self.typeless
    }
}

const PLAIN: TestDialect = TestDialect {
    brackets: false,
    typeless: false,
};
const BRACKETS: TestDialect = TestDialect {
    brackets: true,
    typeless: false,
};
const TYPELESS: TestDialect = TestDialect {
    brackets: false,
    typeless: true,
};

#[test]
fn check_condition_rejects_a_hash_outside_quoted_text() {
    for value in [
        "1 #\n((\n), DROP COLUMN x # )",
        "x > 0 # c",
        "a # b > 0",
        "x > 0 #",
    ] {
        for brackets in [false, true] {
            let rejection = validate_check_condition(value, "check condition", brackets)
                .expect_err(&format!(
                    "{value:?} must be rejected (brackets: {brackets})"
                ));
            assert!(rejection.reason.contains("hash"), "{}", rejection.reason);
        }
    }

    for value in ["note <> 'a#b'", "\"a#b\" > 0", "`a#b` > 0"] {
        assert!(
            validate_check_condition(value, "check condition", false).is_ok(),
            "expected {value:?} to be accepted"
        );
    }
    assert!(validate_check_condition("[a#b] > 0", "check condition", true).is_ok());
}

#[test]
fn accepts_a_union_type_only_in_type_position_with_arguments() {
    for value in [
        "UNION(num INTEGER, str VARCHAR)",
        "union (a int)",
        "UNION(a STRUCT(b INT))",
    ] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }

    for value in [
        "UNION",
        "UNION ALL",
        "UNION ALL SELECT 1",
        "UNION(SELECT 1)",
        "int UNION(a int)",
        "UNION(a int) UNION(b int)",
        "UNION(a int), DROP COLUMN x",
        "a.UNION(a int)",
        "STRUCT(a UNION(b int))",
        "UNION(a int) DROP COLUMN x",
    ] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn accepts_signed_dimensions_and_rejects_a_bare_sign() {
    for value in ["NUMERIC(+10,2)", "NUMERIC(10,+2)", "NUMERIC(-5, +5)"] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }

    for value in [
        "NUMERIC(+)",
        "NUMERIC(+,2)",
        "NUMERIC(-)",
        "NUMERIC(+a)",
        "NUMERIC(+10), DROP COLUMN x",
        "NUMERIC(+10,2) DROP COLUMN x",
    ] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn doubled_apostrophes_stay_inside_the_literal() {
    for value in [
        "ENUM('O''Brien','other')",
        "enum('a'',b')",
        "enum('''')",
        "enum('')",
        "enum('it''s', 'x')",
        "enum('a''')",
        "enum('a''), DROP COLUMN x, ADD y int(''b')",
    ] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }

    for value in [
        "enum('a''",
        "enum('O''Brien\\')",
        "enum('a''b;c')",
        "enum('a''-- b')",
        "enum('a''\"b')",
        "enum('a'), DROP COLUMN x, ADD y int('b')",
        "enum('a'''''), DROP COLUMN x",
    ] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn check_condition_accepts_commas_inside_array_constructors_only() {
    for value in [
        "ARRAY[a, b] IS NOT NULL",
        "array[1,2,3] && tags",
        "tags @> ARRAY['a','b']",
        "ARRAY[[1,2],[3,4]] IS NOT NULL",
        "f(ARRAY[a, (b), c[1]]) > 0",
        "ARRAY['a,b', 'c)'] IS NOT NULL",
        "a[1] > 0",
    ] {
        assert!(
            validate_check_condition(value, "check condition", false).is_ok(),
            "expected {value:?} to be accepted"
        );
    }

    for value in [
        "ARRAY[a, b]), DROP COLUMN x, ADD CHECK (true",
        "ARRAY[a), DROP COLUMN x, ADD CHECK (true, b] IS NULL",
        "ARRAY[a, b",
        "ARRAY[a, b)",
        "(ARRAY[a, b)] > 0",
        "ARRAY[a], b",
        "ARRAY[a] , DROP COLUMN x",
        "a[1], b > 0",
        "a[ , DROP COLUMN x ]",
        "a[1, 2], b",
        "x > 0], DROP COLUMN y",
        "[a, b",
        "ARRAY[a, b]] , DROP COLUMN x",
        "ARRAY[a, 'b], DROP COLUMN x, ADD CHECK (true",
    ] {
        assert!(
            validate_check_condition(value, "check condition", false).is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn check_condition_reads_an_interior_bracket_in_a_sql_server_identifier() {
    for value in ["[a[b] > 0", "[a[b]]c] > 0", "[dbo].[a[b] > 0 AND [c] < 1"] {
        assert!(
            validate_check_condition(value, "check condition", true).is_ok(),
            "expected {value:?} to be accepted"
        );
    }

    for value in [
        "[a[b] ), DROP COLUMN y, ADD CHECK (true",
        "[a[b > 0",
        "[a[b]] > 0",
        "x > 0), [a[b] COLUMN y, ADD CHECK (true",
    ] {
        assert!(
            validate_check_condition(value, "check condition", true).is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn bracketed_type_names_need_the_sql_server_dialect() {
    for value in [
        "[dbo].[Order Code]",
        "[Order Code]",
        "dbo.[Order Code]",
        "[dbo].[Order]]Code]",
        "[a[b]",
        "[dbo].[Order Code](10)",
    ] {
        assert!(
            validate_dialect_column_type(value, "column type", &BRACKETS).is_ok(),
            "expected {value:?} to be accepted on SQL Server"
        );
    }

    for value in ["[dbo].[Order Code]", "[Order Code]"] {
        assert!(
            validate_dialect_column_type(value, "column type", &PLAIN).is_err(),
            "expected {value:?} to be rejected without bracket identifiers"
        );
    }

    for value in [
        "[dbo].[Order Code], DROP COLUMN x",
        "[dbo].[Order Code] DROP COLUMN x",
        "[x]; DROP TABLE t",
        "[DROP COLUMN x",
        "[]",
        "[a]]",
        "[a'b]",
        "[a\"b]",
        "[a\\b]",
        "[a;b]",
        "[a--b]",
        "[a/*b]",
        "int [x]",
        "int [DROP COLUMN x]",
        "[x] PARTITION BY HASH(c)",
        "[x](a), DROP COLUMN y",
        "[x](SELECT 1)",
        "[a](b) [c]",
        "int, [x]",
        "int[x]",
    ] {
        assert!(
            validate_dialect_column_type(value, "column type", &BRACKETS).is_err(),
            "expected {value:?} to be rejected on SQL Server"
        );
    }

    assert!(validate_dialect_column_type("int[]", "column type", &BRACKETS).is_ok());
}

#[test]
fn an_empty_type_is_valid_only_where_columns_can_be_typeless() {
    assert!(validate_dialect_column_type("", "column type", &TYPELESS).is_ok());

    for dialect in [&PLAIN, &BRACKETS] {
        assert!(validate_dialect_column_type("", "column type", dialect).is_err());
    }

    for value in ["   ", " ", "\t", "\n"] {
        for dialect in [&PLAIN, &BRACKETS, &TYPELESS] {
            assert!(
                validate_dialect_column_type(value, "column type", dialect).is_err(),
                "expected {value:?} to be rejected"
            );
        }
    }

    for value in ["int, DROP COLUMN x", "text; DROP TABLE t"] {
        assert!(validate_dialect_column_type(value, "column type", &TYPELESS).is_err());
    }
    assert!(validate_dialect_column_type("text", "column type", &TYPELESS).is_ok());
}

#[test]
fn a_type_name_cannot_be_followed_by_a_second_statement() {
    for value in [
        "int SHUTDOWN",
        "int\nSHUTDOWN WITH NOWAIT",
        "int DBCC FREEPROCCACHE",
        "int KILL 55",
        "varchar(10) SHUTDOWN",
        "[int] SHUTDOWN",
        "\"int\" SHUTDOWN",
        "int \"SHUTDOWN\"",
        "int dbo.zone",
        "int WAITFOR DELAY '00:00:30'",
        "timestamp with time zone CHECKPOINT",
        "int COLLATE Latin1_General_CI_AS SHUTDOWN",
        "varchar(10) CHARACTER SET utf8mb4 RECONFIGURE",
        "interval day to SHUTDOWN",
    ] {
        assert!(
            validate_column_type(value, "column type").is_err()
                && validate_dialect_column_type(value, "column type", &BRACKETS).is_err(),
            "expected {value:?} to be rejected"
        );
    }
}

#[test]
fn accepts_the_multi_word_types_and_modifiers_of_the_supported_dialects() {
    for value in [
        "DOUBLE PRECISION",
        "bit varying(5)",
        "char varying(10)",
        "binary varying(10)",
        "national character varying(20)",
        "national char(10)",
        "national varchar(10)",
        "nchar varying(10)",
        "nchar varchar(10)",
        "native character(70)",
        "varying character(255)",
        "character large object",
        "binary large object",
        "long raw",
        "long varchar",
        "long varbinary",
        "long char varying",
        "long double",
        "long integer",
        "big int",
        "BIG INT(11)",
        "UNSIGNED BIG INT",
        "unsigned integer",
        "signed bigint",
        "int(10) unsigned zerofill",
        "double unsigned",
        "decimal(10,2) unsigned",
        "char(10) binary",
        "char(10) ascii",
        "char(10) unicode",
        "char byte",
        "char(10) char set utf8mb4",
        "timestamp without time zone",
        "timestamp(6) with local time zone",
        "time(3) with time zone[]",
        "timestamp(3) without time zone",
        "interval year(2) to month",
        "interval minute to second(3)",
        "integer array",
        "integer ARRAY[3]",
        "public.geometry(Point,4326)",
        "\"char\"",
        "nvarchar(10) COLLATE Latin1_General_CI_AS",
        "int IDENTITY(1,1)",
        "int SPARSE",
        "uniqueidentifier ROWGUIDCOL",
        "bigint unsigned AUTO_INCREMENT",
        "INTEGER AUTOINCREMENT",
        "text COLLATE pg_catalog.\"default\"",
    ] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }
}

#[test]
fn a_double_quoted_name_cannot_carry_a_backslash() {
    for value in [
        r#"enum("a\", "), DROP COLUMN x #")"#,
        r#"set("a\"b")"#,
        r#""a\b""#,
    ] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }

    assert!(validate_column_type(r#"enum("a", "b")"#, "column type").is_ok());
}

#[test]
fn a_one_word_statement_is_not_a_type_name() {
    for value in [
        "SHUTDOWN",
        "shutdown",
        "CHECKPOINT",
        "RECONFIGURE",
        "COMMIT",
        "ROLLBACK",
        "RETURN",
        "BREAK",
        "CONTINUE",
        "REVERT",
        "THROW",
        "DBCC",
        "PRINT(1)",
        "KILL",
        "BEGIN",
        "END",
    ] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }

    for value in ["\"Checkpoint\"", "dbo.Checkpoint", "int", "bit"] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }
}

#[test]
fn accepts_national_text_and_floating_point() {
    for value in ["national text", "NATIONAL TEXT", "floating point"] {
        assert!(
            validate_column_type(value, "column type").is_ok(),
            "expected {value:?} to be accepted"
        );
    }
    for value in ["int text", "int point", "national point", "floating text"] {
        assert!(
            validate_column_type(value, "column type").is_err(),
            "expected {value:?} to be rejected"
        );
    }
}
