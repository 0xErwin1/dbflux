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
