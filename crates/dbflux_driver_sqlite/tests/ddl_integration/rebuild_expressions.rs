use super::*;

fn table_sql(connection: &dyn dbflux_core::Connection, table: &str) -> Result<Value, DbError> {
    let result = connection.execute(&QueryRequest::new(format!(
        "SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = '{table}'"
    )))?;
    Ok(result.rows[0][0].clone())
}

fn all_rows(
    connection: &dyn dbflux_core::Connection,
    query: &str,
) -> Result<Vec<Vec<Value>>, DbError> {
    Ok(connection.execute(&QueryRequest::new(query))?.rows)
}

fn drop_column(table: &str, column: &str) -> TableAlterRequest {
    TableAlterRequest {
        table: TableRef::new(table),
        operations: vec![TableAlterOperation::DropColumn {
            name: column.to_string(),
        }],
        expected_before: Vec::new(),
    }
}

fn retype_column(table: &str, column: &str, new_type: &str) -> TableAlterRequest {
    TableAlterRequest {
        table: TableRef::new(table),
        operations: vec![TableAlterOperation::AlterColumn {
            name: column.to_string(),
            new_type: Some(new_type.to_string()),
            nullable: None,
            default: None,
        }],
        expected_before: Vec::new(),
    }
}

#[test]
fn sqlite_rebuild_drops_a_column_beside_a_column_check_and_keeps_the_check() -> Result<(), DbError>
{
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total_cents INTEGER CHECK (total_cents >= 0), legacy_ref TEXT); \
         INSERT INTO orders VALUES (1, 0, 'a'), (2, 150, NULL)",
    ))?;

    let plan = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&drop_column("orders", "legacy_ref"))?;
    plan.execute()?;

    assert_eq!(
        table_sql(&*connection, "orders")?,
        Value::Text(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, total_cents INTEGER CHECK (total_cents >= 0))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(
            &*connection,
            "SELECT id, total_cents FROM orders ORDER BY id"
        )?,
        vec![
            vec![Value::Int(1), Value::Int(0)],
            vec![Value::Int(2), Value::Int(150)],
        ]
    );
    assert!(
        connection
            .execute(&QueryRequest::new("INSERT INTO orders VALUES (3, -1)"))
            .is_err(),
        "the retained CHECK must still be enforced"
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_retypes_a_column_and_copies_checks_and_default_expressions_verbatim()
-> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, \
         total_cents INTEGER CONSTRAINT non_negative CHECK (total_cents >= 0) CHECK (total_cents < 1000000), \
         created TEXT DEFAULT (strftime('%Y', 'now')), \
         status TEXT DEFAULT ( lower( 'NEW' ) ) NOT NULL, \
         legacy TEXT, \
         CONSTRAINT status_known CHECK (status IN ('new', 'paid') OR status || '' = 'void')); \
         INSERT INTO orders (id, total_cents, created, status, legacy) VALUES (1, 5, '2024', 'paid', 'x'); \
         INSERT INTO orders (id, total_cents, legacy) VALUES (2, 7, 'y')",
    ))?;
    let rows_query = "SELECT id, total_cents, created, status, legacy FROM orders ORDER BY id";
    let rows_before = all_rows(&*connection, rows_query)?;

    let plan = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&retype_column("orders", "legacy", "VARCHAR(8)"))?;
    assert_eq!(plan.preview().route, TableAlterRoute::Rebuild);
    plan.execute()?;

    assert_eq!(
        table_sql(&*connection, "orders")?,
        Value::Text(
            "CREATE TABLE \"orders\" (id INTEGER PRIMARY KEY, \
             total_cents INTEGER CONSTRAINT non_negative CHECK (total_cents >= 0) CHECK (total_cents < 1000000), \
             created TEXT DEFAULT (strftime('%Y', 'now')), \
             status TEXT DEFAULT ( lower( 'NEW' ) ) NOT NULL, \
             legacy VARCHAR(8), \
             CONSTRAINT status_known CHECK (status IN ('new', 'paid') OR status || '' = 'void'))"
                .to_string()
        )
    );
    assert_eq!(all_rows(&*connection, rows_query)?, rows_before);
    assert_eq!(
        all_rows(
            &*connection,
            "SELECT name, dflt_value FROM pragma_table_xinfo('orders') WHERE dflt_value IS NOT NULL ORDER BY cid",
        )?,
        vec![
            vec![
                Value::Text("created".to_string()),
                Value::Text("strftime('%Y', 'now')".to_string()),
            ],
            vec![
                Value::Text("status".to_string()),
                Value::Text("lower( 'NEW' )".to_string()),
            ],
        ]
    );
    assert!(
        connection
            .execute(&QueryRequest::new(
                "INSERT INTO orders (id, total_cents, status) VALUES (3, 1, 'unknown')"
            ))
            .is_err(),
        "the retained table CHECK must still be enforced"
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_retypes_a_column_beside_a_nested_parenthesized_default_expression()
-> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE totals (id INTEGER PRIMARY KEY, amount INTEGER DEFAULT ((1 + 2) * 3), obsolete TEXT); \
         INSERT INTO totals (id, obsolete) VALUES (1, 'x')",
    ))?;

    let plan = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&retype_column("totals", "obsolete", "VARCHAR(4)"))?;
    plan.execute()?;

    assert_eq!(
        table_sql(&*connection, "totals")?,
        Value::Text(
            "CREATE TABLE \"totals\" (id INTEGER PRIMARY KEY, amount INTEGER DEFAULT ((1 + 2) * 3), obsolete VARCHAR(4))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(&*connection, "SELECT id, amount, obsolete FROM totals")?,
        vec![vec![
            Value::Int(1),
            Value::Int(9),
            Value::Text("x".to_string())
        ]]
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_route_drops_a_column_beside_column_and_table_checks() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total_cents INTEGER CHECK (total_cents >= 0), legacy_ref TEXT, note TEXT, CHECK (id > 0)); \
         INSERT INTO orders VALUES (1, 0, 'a', 'n'), (2, 150, NULL, NULL)",
    ))?;

    let plan = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&TableAlterRequest {
            table: TableRef::new("orders"),
            operations: vec![
                TableAlterOperation::DropColumn {
                    name: "legacy_ref".to_string(),
                },
                TableAlterOperation::AlterColumn {
                    name: "note".to_string(),
                    new_type: Some("VARCHAR(8)".to_string()),
                    nullable: None,
                    default: None,
                },
            ],
            expected_before: Vec::new(),
        })?;
    assert_eq!(plan.preview().route, TableAlterRoute::Rebuild);
    plan.execute()?;

    assert_eq!(
        table_sql(&*connection, "orders")?,
        Value::Text(
            "CREATE TABLE \"orders\" (id INTEGER PRIMARY KEY, total_cents INTEGER CHECK (total_cents >= 0), note VARCHAR(8), CHECK (id > 0))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(
            &*connection,
            "SELECT id, total_cents, note FROM orders ORDER BY id"
        )?,
        vec![
            vec![Value::Int(1), Value::Int(0), Value::Text("n".to_string())],
            vec![Value::Int(2), Value::Int(150), Value::Null],
        ]
    );
    assert!(
        connection
            .execute(&QueryRequest::new(
                "INSERT INTO orders VALUES (3, -1, NULL)"
            ))
            .is_err(),
        "the retained column CHECK must still be enforced"
    );
    assert!(
        connection
            .execute(&QueryRequest::new(
                "INSERT INTO orders VALUES (-3, 1, NULL)"
            ))
            .is_err(),
        "the retained table CHECK must still be enforced"
    );
    Ok(())
}

fn drop_and_retype(table: &str, dropped: &str, retyped: &str) -> TableAlterRequest {
    TableAlterRequest {
        table: TableRef::new(table),
        operations: vec![
            TableAlterOperation::DropColumn {
                name: dropped.to_string(),
            },
            TableAlterOperation::AlterColumn {
                name: retyped.to_string(),
                new_type: Some("VARCHAR(8)".to_string()),
                nullable: None,
                default: None,
            },
        ],
        expected_before: Vec::new(),
    }
}

fn assert_refused_and_unchanged(
    connection: &dyn dbflux_core::Connection,
    request: &TableAlterRequest,
    expected_message: &str,
) -> Result<(), DbError> {
    let table = request.table.name.as_str();
    let sql_before = table_sql(connection, table)?;
    let rows_before = all_rows(connection, &format!("SELECT * FROM {table} ORDER BY 1"))?;

    let outcome = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(request);
    match outcome {
        Err(DbError::NotSupported(message)) => assert_eq!(message, expected_message),
        Err(other) => panic!("expected NotSupported, got {other:?}"),
        Ok(_) => panic!("the rebuild must be refused before anything runs"),
    }

    assert_eq!(table_sql(connection, table)?, sql_before);
    assert_eq!(
        all_rows(connection, &format!("SELECT * FROM {table} ORDER BY 1"))?,
        rows_before
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_refuses_to_drop_a_column_used_by_a_table_check() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total_cents INTEGER, legacy_ref TEXT, note TEXT, \
         CONSTRAINT ref_known CHECK (legacy_ref IS NULL OR total_cents >= 0)); \
         INSERT INTO orders VALUES (1, 5, 'a', 'n')",
    ))?;

    assert_refused_and_unchanged(
        &*connection,
        &drop_and_retype("orders", "legacy_ref", "note"),
        "SQLite rebuild found known dependency: table CHECK constraint CONSTRAINT ref_known CHECK (legacy_ref IS NULL OR total_cents >= 0) on main.orders uses selected column legacy_ref",
    )
}

#[test]
fn sqlite_rebuild_refuses_to_retype_a_column_named_by_its_own_check() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total_cents INTEGER CHECK (total_cents >= 0)); \
         INSERT INTO orders VALUES (1, 5)",
    ))?;

    assert_refused_and_unchanged(
        &*connection,
        &retype_column("orders", "total_cents", "BIGINT"),
        "SQLite rebuild found known dependency: CHECK constraint on main.orders.total_cents uses selected column total_cents",
    )
}

#[test]
fn sqlite_rebuild_refuses_to_retype_a_column_named_by_another_columns_check() -> Result<(), DbError>
{
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE ranges (id INTEGER PRIMARY KEY, low INTEGER, high INTEGER CHECK (high >= LOW)); \
         INSERT INTO ranges VALUES (1, 1, 2)",
    ))?;

    assert_refused_and_unchanged(
        &*connection,
        &retype_column("ranges", "low", "BIGINT"),
        "SQLite rebuild found known dependency: CHECK constraint on main.ranges.high uses selected column low",
    )
}

#[test]
fn sqlite_rebuild_drops_a_column_whose_only_check_is_its_own() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, legacy_ref TEXT CHECK (legacy_ref <> ''), note TEXT); \
         INSERT INTO orders VALUES (1, 'a', 'n')",
    ))?;

    let plan = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&drop_and_retype("orders", "legacy_ref", "note"))?;
    assert_eq!(plan.preview().route, TableAlterRoute::Rebuild);
    plan.execute()?;

    assert_eq!(
        table_sql(&*connection, "orders")?,
        Value::Text(
            "CREATE TABLE \"orders\" (id INTEGER PRIMARY KEY, note VARCHAR(8))".to_string()
        )
    );
    assert_eq!(
        all_rows(&*connection, "SELECT id, note FROM orders")?,
        vec![vec![Value::Int(1), Value::Text("n".to_string())]]
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_ignores_a_string_literal_that_spells_a_dropped_column() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT CHECK (status <> 'legacy_ref'), legacy_ref TEXT, note TEXT); \
         INSERT INTO orders VALUES (1, 'new', 'a', 'n')",
    ))?;

    let plan = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&drop_and_retype("orders", "legacy_ref", "note"))?;
    plan.execute()?;

    assert_eq!(
        all_rows(&*connection, "SELECT id, status, note FROM orders")?,
        vec![vec![
            Value::Int(1),
            Value::Text("new".to_string()),
            Value::Text("n".to_string())
        ]]
    );
    Ok(())
}

fn drop_and_retype_pad(table: &str, dropped: &str) -> TableAlterRequest {
    TableAlterRequest {
        table: TableRef::new(table),
        operations: vec![
            TableAlterOperation::DropColumn {
                name: dropped.to_string(),
            },
            TableAlterOperation::AlterColumn {
                name: "pad".to_string(),
                new_type: Some("VARCHAR(8)".to_string()),
                nullable: None,
                default: None,
            },
        ],
        expected_before: Vec::new(),
    }
}

#[test]
fn sqlite_rebuild_keeps_tricky_check_and_default_spans_verbatim() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, \
         j TEXT CONSTRAINT \"my check\" CHECK (j->'$.k'>0 OR j->>'$.k'<>')') NOT NULL DEFAULT (lower('A)') || ')('), \
         junk TEXT, pad TEXT, CONSTRAINT junk CHECK (id IN (1, 2)))",
    ))?;
    connection.execute(&QueryRequest::new(
        "INSERT INTO t VALUES (1, '{\"k\":2}', 'x', 'p')",
    ))?;
    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&drop_and_retype_pad("t", "junk"))?
        .execute()?;

    assert_eq!(
        table_sql(&*connection, "t")?,
        Value::Text(
            "CREATE TABLE \"t\" (id INTEGER PRIMARY KEY, \
             j TEXT CONSTRAINT \"my check\" CHECK (j->'$.k'>0 OR j->>'$.k'<>')') NOT NULL DEFAULT (lower('A)') || ')('), \
             pad VARCHAR(8), CONSTRAINT junk CHECK (id IN (1, 2)))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(&*connection, "SELECT id, j, pad FROM t")?,
        vec![vec![
            Value::Int(1),
            Value::Text("{\"k\":2}".to_string()),
            Value::Text("p".to_string()),
        ]]
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_refuses_schema_qualified_bracketed_check_references() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER CHECK (main.t.[legacy] IS NULL OR a > 0), legacy TEXT, pad TEXT); \
         INSERT INTO t VALUES (1, 1, NULL, 'p')",
    ))?;
    assert_refused_and_unchanged(
        &*connection,
        &drop_and_retype_pad("t", "legacy"),
        "SQLite rebuild cannot safely reconstruct main.t: cannot carry a CHECK constraint that qualifies a column with a table name: CHECK (main.t.[legacy] IS NULL OR a > 0)",
    )
}

#[test]
fn sqlite_rebuild_refuses_unqualified_bracketed_check_references() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER CHECK ([legacy] IS NULL OR a > 0), legacy TEXT, pad TEXT); \
         INSERT INTO t VALUES (1, 1, NULL, 'p')",
    ))?;
    assert_refused_and_unchanged(
        &*connection,
        &drop_and_retype_pad("t", "legacy"),
        "SQLite rebuild found known dependency: CHECK constraint on main.t.a uses selected column legacy",
    )
}

#[test]
fn sqlite_rebuild_refuses_a_check_that_qualifies_its_own_column() -> Result<(), DbError> {
    for (clause, table) in [("main.t.a > 0", "t"), ("t.a > 0", "t")] {
        let (connection, _, _db_path) = connect_sqlite()?;
        connection.execute(&QueryRequest::new(format!(
            "CREATE TABLE {table} (a INTEGER CHECK ({clause}), b TEXT); INSERT INTO {table} VALUES (1, 'x')"
        )))?;
        assert_refused_and_unchanged(
            &*connection,
            &retype_column(table, "b", "VARCHAR(8)"),
            &format!(
                "SQLite rebuild cannot safely reconstruct main.t: cannot carry a CHECK constraint that qualifies a column with a table name: CHECK ({clause})"
            ),
        )?;
    }
    Ok(())
}

#[test]
fn sqlite_rebuild_carries_a_check_with_decimal_and_exponent_literals() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE t (a REAL CHECK (a > 1.5 AND a < .5e3), b TEXT); INSERT INTO t VALUES (2.0, 'x')",
    ))?;
    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&retype_column("t", "b", "VARCHAR(8)"))?
        .execute()?;
    assert_eq!(
        table_sql(&*connection, "t")?,
        Value::Text(
            "CREATE TABLE \"t\" (a REAL CHECK (a > 1.5 AND a < .5e3), b VARCHAR(8))".to_string()
        )
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_sets_a_literal_over_a_named_expression_default() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, d INTEGER CONSTRAINT dd DEFAULT ((1 + 2) * 3) CHECK (a < 100)); \
         INSERT INTO t VALUES (1, 1, 3)",
    ))?;
    let request = TableAlterRequest {
        table: TableRef::new("t"),
        operations: vec![TableAlterOperation::AlterColumn {
            name: "d".to_string(),
            new_type: None,
            nullable: None,
            default: Some(OwnedDefaultSpec::Set("7".to_string())),
        }],
        expected_before: Vec::new(),
    };
    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&request)?
        .execute()?;

    assert_eq!(
        table_sql(&*connection, "t")?,
        Value::Text(
            "CREATE TABLE \"t\" (id INTEGER PRIMARY KEY, a INTEGER, d INTEGER CONSTRAINT dd DEFAULT 7 CHECK (a < 100))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(&*connection, "SELECT * FROM t")?,
        vec![vec![Value::Int(1), Value::Int(1), Value::Int(3)]]
    );
    Ok(())
}

fn set_default(table: &str, column: &str, value: &str) -> TableAlterRequest {
    TableAlterRequest {
        table: TableRef::new(table),
        operations: vec![TableAlterOperation::AlterColumn {
            name: column.to_string(),
            new_type: None,
            nullable: None,
            default: Some(OwnedDefaultSpec::Set(value.to_string())),
        }],
        expected_before: Vec::new(),
    }
}

#[test]
fn sqlite_rebuild_refuses_a_default_change_set_to_an_expression() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, d INTEGER DEFAULT 3); \
         INSERT INTO t VALUES (1, 3)",
    ))?;

    for expression in ["(1 + 2)", "abs(-1)", "random()"] {
        assert_refused_and_unchanged(
            &*connection,
            &set_default("t", "d", expression),
            &format!(
                "SQLite rebuild cannot reconstruct main.t: a DEFAULT change must be a single literal value (number, string, blob, NULL, TRUE, FALSE, CURRENT_TIME, CURRENT_DATE or CURRENT_TIMESTAMP), not an expression: {expression}"
            ),
        )?;
    }
    Ok(())
}

#[test]
fn sqlite_rebuild_still_sets_a_parenthesized_null_default() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, d INTEGER DEFAULT 3); \
         INSERT INTO t VALUES (1, 3)",
    ))?;
    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&set_default("t", "d", "(NULL)"))?
        .execute()?;

    assert_eq!(
        table_sql(&*connection, "t")?,
        Value::Text(
            "CREATE TABLE \"t\" (id INTEGER PRIMARY KEY, d INTEGER DEFAULT (NULL))".to_string()
        )
    );
    assert_eq!(
        all_rows(&*connection, "SELECT * FROM t")?,
        vec![vec![Value::Int(1), Value::Int(3)]]
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_names_the_check_that_existing_rows_violate() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE named (id INTEGER PRIMARY KEY, qty INTEGER, note TEXT, \
         CONSTRAINT qty_positive CHECK (qty > 0)); \
         CREATE TABLE unnamed (id INTEGER PRIMARY KEY, qty INTEGER CHECK (qty > 0), note TEXT); \
         PRAGMA ignore_check_constraints = ON; \
         INSERT INTO named VALUES (1, -5, 'a'); \
         INSERT INTO unnamed VALUES (1, -5, 'a'); \
         PRAGMA ignore_check_constraints = OFF",
    ))?;

    for (table, constraint) in [("named", "qty_positive"), ("unnamed", "qty > 0")] {
        let sql_before = table_sql(&*connection, table)?;
        let rows_before = all_rows(&*connection, &format!("SELECT * FROM {table}"))?;
        let plan = connection
            .table_alter_planner()
            .expect("SQLite must opt into table alteration planning")
            .prepare(&retype_column(table, "note", "VARCHAR(8)"))?;

        let error = match plan.execute() {
            Err(DbError::QueryFailed(error)) => error,
            Err(other) => panic!("expected QueryFailed for {table}, got {other:?}"),
            Ok(_) => panic!("{table}: the copy must fail on the violating row"),
        };

        assert_eq!(
            error.message,
            format!(
                "SQLite rebuild cannot copy existing rows: they violate CHECK constraint {constraint}"
            )
        );
        assert_eq!(
            error.hint.as_deref(),
            Some("Fix or remove the rows that violate the CHECK constraint, then retry")
        );
        assert_eq!(error.code.as_deref(), Some("275"));
        let location = error.location.expect("the error must carry a location");
        assert_eq!(location.schema.as_deref(), Some("main"));
        assert_eq!(location.table.as_deref(), Some(table));
        assert_eq!(location.constraint.as_deref(), Some(constraint));
        assert!(!error.retriable);

        assert_eq!(table_sql(&*connection, table)?, sql_before);
        assert_eq!(
            all_rows(&*connection, &format!("SELECT * FROM {table}"))?,
            rows_before
        );
        assert_eq!(
            all_rows(
                &*connection,
                "SELECT name FROM sqlite_master WHERE name LIKE '__dbflux_rebuild_%'"
            )?,
            Vec::<Vec<Value>>::new()
        );
    }
    Ok(())
}

#[test]
fn sqlite_rebuild_accepts_default_expressions_padded_inside_their_parentheses()
-> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, d INTEGER DEFAULT ( (1) ), s TEXT DEFAULT ( ')' || '(' ), pad TEXT, junk TEXT); \
         INSERT INTO t (id, pad, junk) VALUES (1, 'p', 'x')",
    ))?;
    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&drop_and_retype_pad("t", "junk"))?
        .execute()?;

    assert_eq!(
        table_sql(&*connection, "t")?,
        Value::Text(
            "CREATE TABLE \"t\" (id INTEGER PRIMARY KEY, d INTEGER DEFAULT ( (1) ), s TEXT DEFAULT ( ')' || '(' ), pad VARCHAR(8))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(&*connection, "SELECT id, d, s, pad FROM t")?,
        vec![vec![
            Value::Int(1),
            Value::Int(1),
            Value::Text(")(".to_string()),
            Value::Text("p".to_string()),
        ]]
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_drops_a_column_named_like_a_quoted_cast_type() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, \"text\" TEXT, r TEXT, CHECK (CAST(a AS \"text\") <> '')); \
         INSERT INTO t VALUES (1, 'a', 'b', 'c')",
    ))?;

    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&drop_and_retype("t", "text", "r"))?
        .execute()?;

    assert_eq!(
        table_sql(&*connection, "t")?,
        Value::Text(
            "CREATE TABLE \"t\" (id INTEGER PRIMARY KEY, a TEXT, r VARCHAR(8), CHECK (CAST(a AS \"text\") <> ''))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(&*connection, "SELECT id, a, r FROM t")?,
        vec![vec![
            Value::Int(1),
            Value::Text("a".to_string()),
            Value::Text("c".to_string()),
        ]]
    );
    Ok(())
}
