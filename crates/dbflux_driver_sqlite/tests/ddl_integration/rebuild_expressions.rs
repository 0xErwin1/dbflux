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
