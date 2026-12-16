use super::*;

const GENERATED_TABLE: &str = "CREATE TABLE items (id INTEGER PRIMARY KEY, price INTEGER, quantity INTEGER, \
     total INTEGER GENERATED ALWAYS AS (price * quantity) STORED, label TEXT AS (upper(note)), note TEXT, extra TEXT)";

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

fn alter_type(name: &str) -> TableAlterOperation {
    TableAlterOperation::AlterColumn {
        name: name.to_string(),
        new_type: Some("VARCHAR(8)".to_string()),
        nullable: None,
        default: None,
    }
}

fn request(operations: Vec<TableAlterOperation>) -> TableAlterRequest {
    TableAlterRequest {
        table: TableRef::new("items"),
        operations,
        expected_before: Vec::new(),
    }
}

fn create_items(connection: &dyn dbflux_core::Connection) -> Result<(), DbError> {
    connection.execute(&QueryRequest::new(format!(
        "{GENERATED_TABLE}; INSERT INTO items (id, price, quantity, note, extra) VALUES (1, 3, 2, 'a', 'x'), (2, 5, NULL, NULL, NULL)"
    )))?;
    Ok(())
}

fn assert_refused_and_unchanged(
    connection: &dyn dbflux_core::Connection,
    request: &TableAlterRequest,
    expected_message: &str,
) -> Result<(), DbError> {
    let sql_before = table_sql(connection, "items")?;
    let rows_before = all_rows(connection, "SELECT * FROM items ORDER BY 1")?;

    let outcome = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(request);
    match outcome {
        Err(DbError::NotSupported(message)) => assert_eq!(message, expected_message),
        Err(other) => panic!("expected NotSupported, got {other:?}"),
        Ok(_) => panic!("the rebuild must be refused before anything runs"),
    }

    assert_eq!(table_sql(connection, "items")?, sql_before);
    assert_eq!(
        all_rows(connection, "SELECT * FROM items ORDER BY 1")?,
        rows_before
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_keeps_stored_and_virtual_generated_columns_verbatim() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    create_items(&*connection)?;

    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&request(vec![alter_type("extra")]))?
        .execute()?;

    assert_eq!(
        table_sql(&*connection, "items")?,
        Value::Text(
            "CREATE TABLE \"items\" (id INTEGER PRIMARY KEY, price INTEGER, quantity INTEGER, \
             total INTEGER GENERATED ALWAYS AS (price * quantity) STORED, label TEXT AS (upper(note)), note TEXT, extra VARCHAR(8))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(&*connection, "SELECT * FROM items ORDER BY id")?,
        vec![
            vec![
                Value::Int(1),
                Value::Int(3),
                Value::Int(2),
                Value::Int(6),
                Value::Text("A".to_string()),
                Value::Text("a".to_string()),
                Value::Text("x".to_string()),
            ],
            vec![
                Value::Int(2),
                Value::Int(5),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ]
    );
    connection.execute(&QueryRequest::new(
        "INSERT INTO items (id, price, quantity, note) VALUES (3, 4, 4, 'b')",
    ))?;
    assert_eq!(
        all_rows(&*connection, "SELECT total, label FROM items WHERE id = 3")?,
        vec![vec![Value::Int(16), Value::Text("B".to_string())]],
        "the generated columns must still be computed after the rebuild"
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_drops_a_generated_column_beside_another_change() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    create_items(&*connection)?;

    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&request(vec![
            TableAlterOperation::DropColumn {
                name: "total".to_string(),
            },
            alter_type("extra"),
        ]))?
        .execute()?;

    assert_eq!(
        table_sql(&*connection, "items")?,
        Value::Text(
            "CREATE TABLE \"items\" (id INTEGER PRIMARY KEY, price INTEGER, quantity INTEGER, \
             label TEXT AS (upper(note)), note TEXT, extra VARCHAR(8))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(&*connection, "SELECT * FROM items ORDER BY id")?,
        vec![
            vec![
                Value::Int(1),
                Value::Int(3),
                Value::Int(2),
                Value::Text("A".to_string()),
                Value::Text("a".to_string()),
                Value::Text("x".to_string()),
            ],
            vec![
                Value::Int(2),
                Value::Int(5),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Null,
            ],
        ]
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_refuses_to_drop_a_column_a_generated_column_uses() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    create_items(&*connection)?;

    assert_refused_and_unchanged(
        &*connection,
        &request(vec![
            TableAlterOperation::DropColumn {
                name: "quantity".to_string(),
            },
            alter_type("extra"),
        ]),
        "SQLite rebuild found known dependency: generated column main.items.total uses selected column quantity",
    )
}

#[test]
fn sqlite_rebuild_refuses_to_retype_a_column_a_generated_column_uses() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    create_items(&*connection)?;

    assert_refused_and_unchanged(
        &*connection,
        &request(vec![alter_type("price")]),
        "SQLite rebuild found known dependency: generated column main.items.total uses selected column price",
    )
}

#[test]
fn sqlite_rebuild_drops_a_generated_column_with_the_column_it_uses() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    create_items(&*connection)?;

    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&request(vec![
            TableAlterOperation::DropColumn {
                name: "total".to_string(),
            },
            TableAlterOperation::DropColumn {
                name: "quantity".to_string(),
            },
            alter_type("extra"),
        ]))?
        .execute()?;

    assert_eq!(
        table_sql(&*connection, "items")?,
        Value::Text(
            "CREATE TABLE \"items\" (id INTEGER PRIMARY KEY, price INTEGER, \
             label TEXT AS (upper(note)), note TEXT, extra VARCHAR(8))"
                .to_string()
        )
    );
    assert_eq!(
        all_rows(
            &*connection,
            "SELECT id, price, note FROM items ORDER BY id"
        )?,
        vec![
            vec![Value::Int(1), Value::Int(3), Value::Text("a".to_string())],
            vec![Value::Int(2), Value::Int(5), Value::Null],
        ]
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_refuses_to_alter_a_generated_column() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    create_items(&*connection)?;

    assert_refused_and_unchanged(
        &*connection,
        &request(vec![alter_type("label")]),
        "SQLite rebuild cannot alter generated column main.items.label",
    )
}

#[test]
fn sqlite_rebuild_keeps_copied_values_and_types_around_generated_columns() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, a TEXT, g TEXT AS (a || 'x'), b, c TEXT, h AS (c), extra TEXT, e); \
         INSERT INTO items (id, a, b, c, extra, e) VALUES (1, 'a', 1.5, 'c', 'd1', X'01'), (2, NULL, '7', NULL, NULL, 2.5)",
    ))?;

    connection
        .table_alter_planner()
        .expect("planner")
        .prepare(&request(vec![
            alter_type("extra"),
            TableAlterOperation::DropColumn {
                name: "b".to_string(),
            },
        ]))?
        .execute()?;

    assert_eq!(
        table_sql(&*connection, "items")?,
        Value::Text(
            "CREATE TABLE \"items\" (id INTEGER PRIMARY KEY, a TEXT, g TEXT AS (a || 'x'), c TEXT, h AS (c), extra VARCHAR(8), e)".to_string()
        )
    );
    assert_eq!(
        all_rows(
            &*connection,
            "SELECT typeof(a), g, typeof(e), quote(e), (SELECT group_concat(hidden) FROM pragma_table_xinfo('items')) FROM items ORDER BY id"
        )?,
        vec![
            vec![
                Value::Text("text".into()),
                Value::Text("ax".into()),
                Value::Text("blob".into()),
                Value::Text("X'01'".into()),
                Value::Text("0,0,2,0,2,0,0".into())
            ],
            vec![
                Value::Text("null".into()),
                Value::Null,
                Value::Text("real".into()),
                Value::Text("2.5".into()),
                Value::Text("0,0,2,0,2,0,0".into())
            ],
        ]
    );
    Ok(())
}

#[test]
fn sqlite_rebuild_refuses_to_drop_a_generated_column_another_generated_column_uses()
-> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER AS (a + 1), c INTEGER AS (b * 2) STORED, extra TEXT); \
         INSERT INTO items (id, a) VALUES (1, 1)",
    ))?;

    assert_refused_and_unchanged(
        &*connection,
        &request(vec![
            TableAlterOperation::DropColumn {
                name: "b".to_string(),
            },
            alter_type("extra"),
        ]),
        "SQLite rebuild found known dependency: generated column main.items.c uses selected column b",
    )
}

#[test]
fn sqlite_rebuild_refuses_nullability_change_on_a_generated_column() -> Result<(), DbError> {
    let (connection, _, _db_path) = connect_sqlite()?;
    create_items(&*connection)?;

    assert_refused_and_unchanged(
        &*connection,
        &request(vec![TableAlterOperation::AlterColumn {
            name: "TOTAL".to_string(),
            new_type: None,
            nullable: Some(false),
            default: None,
        }]),
        "SQLite rebuild cannot alter generated column main.items.TOTAL",
    )
}

#[test]
fn sqlite_rebuild_drops_a_generated_column_that_shadows_a_rowid_alias() -> Result<(), DbError> {
    for shadowed in ["rowid", "_rowid_"] {
        let (connection, _, _db_path) = connect_sqlite()?;
        connection.execute(&QueryRequest::new(format!(
            "CREATE TABLE items (a INTEGER, {shadowed} INTEGER AS (a + 1), extra TEXT); \
             INSERT INTO items (oid, a, extra) VALUES (10, 1, 'x'), (20, 2, NULL)"
        )))?;

        connection
            .table_alter_planner()
            .expect("SQLite must opt into table alteration planning")
            .prepare(&request(vec![
                TableAlterOperation::DropColumn {
                    name: shadowed.to_string(),
                },
                alter_type("extra"),
            ]))?
            .execute()?;

        assert_eq!(
            table_sql(&*connection, "items")?,
            Value::Text("CREATE TABLE \"items\" (a INTEGER, extra VARCHAR(8))".to_string()),
            "{shadowed}"
        );
        assert_eq!(
            all_rows(
                &*connection,
                "SELECT rowid, a, extra FROM items ORDER BY rowid"
            )?,
            vec![
                vec![Value::Int(10), Value::Int(1), Value::Text("x".to_string())],
                vec![Value::Int(20), Value::Int(2), Value::Null],
            ],
            "{shadowed}: the physical rowid must be preserved"
        );
    }
    Ok(())
}

#[test]
fn sqlite_rebuild_refuses_to_replace_stored_generated_values_written_by_another_writer()
-> Result<(), DbError> {
    let (connection, _, db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, a INTEGER, \
         doubled INTEGER GENERATED ALWAYS AS (a * 2) STORED, extra TEXT); \
         INSERT INTO items (id, a, extra) VALUES (1, 3, 'x'), (2, 5, NULL)",
    ))?;

    // Another writer's stored values: change the expression text only, so the
    // rows keep the values the old expression produced.
    {
        let other = rusqlite::Connection::open(&db_path)
            .map_err(|error| DbError::query_failed(format!("open second connection: {error}")))?;
        other
            .set_db_config(rusqlite::config::DbConfig::SQLITE_DBCONFIG_DEFENSIVE, false)
            .map_err(|error| DbError::query_failed(format!("disable defensive: {error}")))?;
        other
            .execute_batch(
                "PRAGMA writable_schema = ON; \
                 UPDATE sqlite_master SET sql = replace(sql, 'a * 2', 'a * 3') WHERE name = 'items'; \
                 PRAGMA schema_version = 1000; \
                 PRAGMA writable_schema = OFF;",
            )
            .map_err(|error| DbError::query_failed(format!("rewrite schema: {error}")))?;
    }

    let sql_before = table_sql(&*connection, "items")?;
    assert!(matches!(&sql_before, Value::Text(sql) if sql.contains("a * 3")));
    let rows_before = all_rows(&*connection, "SELECT * FROM items ORDER BY id")?;
    assert_eq!(
        rows_before[0][2],
        Value::Int(6),
        "stored value is the old a * 2"
    );

    let prepared = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&request(vec![alter_type("extra")]))?;
    match prepared.execute() {
        Err(DbError::QueryFailed(error)) => assert_eq!(
            error.to_string(),
            "SQLite rebuild execution failed. Detail: SQLite rebuild exact copy comparison differed at row 0, column 3"
        ),
        other => panic!("expected the exact comparison to fail, got {other:?}"),
    }

    assert_eq!(table_sql(&*connection, "items")?, sql_before);
    assert_eq!(
        all_rows(&*connection, "SELECT * FROM items ORDER BY id")?,
        rows_before
    );
    assert_eq!(
        all_rows(
            &*connection,
            "SELECT name FROM sqlite_master WHERE name LIKE '\\_\\_dbflux\\_rebuild\\_%' ESCAPE '\\'"
        )?,
        Vec::<Vec<Value>>::new()
    );
    Ok(())
}
