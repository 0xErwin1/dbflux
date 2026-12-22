use super::*;

// ---------------------------------------------------------------------------
// Error scenario tests
// ---------------------------------------------------------------------------

#[test]
fn sqlite_ddl_error_constraint_violation() -> Result<(), DbError> {
    let (connection, _, db_path) = connect_sqlite()?;
    cleanup_test_tables(&*connection);

    let table = SqliteFixtures::table_with_check();
    connection.execute(&QueryRequest::new(&table.create_sql))?;

    let result = connection.execute(&QueryRequest::new(
        "INSERT INTO products (name, price, stock) VALUES ('bad', -5, 10)",
    ));
    assert!(result.is_err());

    cleanup_test_tables(&*connection);
    drop(connection);
    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(db_path);
    Ok(())
}

#[test]
fn sqlite_ddl_error_fk_violation() -> Result<(), DbError> {
    let (connection, _, db_path) = connect_sqlite()?;
    cleanup_test_tables(&*connection);

    connection.execute(&QueryRequest::new("PRAGMA foreign_keys = ON"))?;

    let parent_table = SqliteFixtures::table_integer_pk();
    connection.execute(&QueryRequest::new(&parent_table.create_sql))?;

    let child_table = SqliteFixtures::table_with_fk();
    connection.execute(&QueryRequest::new(&child_table.create_sql))?;

    let result = connection.execute(&QueryRequest::new(
        "INSERT INTO orders (user_id, total, status) VALUES (9999, 100.00, 'pending')",
    ));
    assert!(result.is_err());

    cleanup_test_tables(&*connection);
    drop(connection);
    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(db_path);
    Ok(())
}

#[test]
fn sqlite_ddl_error_drop_with_dependents() -> Result<(), DbError> {
    let (connection, _, db_path) = connect_sqlite()?;
    cleanup_test_tables(&*connection);

    connection.execute(&QueryRequest::new("PRAGMA foreign_keys = ON"))?;

    // Create parent table
    let parent_table = SqliteFixtures::table_integer_pk();
    connection.execute(&QueryRequest::new(&parent_table.create_sql))?;

    // Create child table WITHOUT CASCADE - this tests FK enforcement properly
    // Note: Using a direct CREATE TABLE instead of fixture because the fixture has CASCADE
    connection.execute(&QueryRequest::new(
        "CREATE TABLE orders (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL REFERENCES users(id),
            total REAL NOT NULL,
            status TEXT DEFAULT 'pending'
        )",
    ))?;

    // Insert a user first
    connection.execute(&QueryRequest::new(
        "INSERT INTO users (username, email) VALUES ('test', 'test@test.com')",
    ))?;

    // Insert a dependent row into the child table
    connection.execute(&QueryRequest::new(
        "INSERT INTO orders (user_id, total, status) VALUES (1, 100.0, 'pending')",
    ))?;

    // Now DROP TABLE should fail because orders has a dependent row
    let result = connection.execute(&QueryRequest::new("DROP TABLE users"));
    assert!(result.is_err(), "should fail to drop table with dependents");

    connection.execute(&QueryRequest::new("PRAGMA foreign_keys = OFF"))?;
    // With FK checks off, should be able to drop
    let drop_result = connection.execute(&QueryRequest::new("DROP TABLE users"));
    assert!(drop_result.is_ok(), "should succeed with FK checks off");

    cleanup_test_tables(&*connection);
    drop(connection);
    #[expect(
        clippy::let_underscore_must_use,
        reason = "legacy discard; handle the Result with ?, log_err or report_error"
    )]
    let _ = std::fs::remove_file(db_path);
    Ok(())
}

#[test]
fn sqlite_native_drop_prepare_is_read_only_for_special_shapes_and_attached_catalogs()
-> Result<(), DbError> {
    let (connection, _, db_path) = connect_sqlite()?;
    for statement in [
        "CREATE TABLE people (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            retained TEXT NOT NULL,
            obsolete TEXT,
            CHECK (length(retained) > 0)
        )",
        "INSERT INTO people (retained, obsolete) VALUES ('kept', 'removed')",
        "CREATE VIEW retained_people AS SELECT id, retained FROM people",
        "ATTACH DATABASE ':memory:' AS auxiliary",
    ] {
        connection.execute(&QueryRequest::new(statement))?;
    }
    rusqlite::Connection::open(&db_path)
        .and_then(|raw| {
            raw.execute_batch(
                "CREATE TRIGGER people_after_insert AFTER INSERT ON people
                 BEGIN INSERT INTO people (retained) VALUES ('triggered'); END",
            )
        })
        .map_err(|error| {
            DbError::query_failed(format!("could not create fixture trigger: {error}"))
        })?;
    let schema_before = connection.execute(&QueryRequest::new(
        "SELECT type, name, sql FROM main.sqlite_master ORDER BY type, name",
    ))?;
    let rows_before = connection.execute(&QueryRequest::new(
        "SELECT id, retained, obsolete FROM main.people ORDER BY id",
    ))?;
    let foreign_keys_before = connection.execute(&QueryRequest::new("PRAGMA foreign_keys"))?;

    let plan = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&TableAlterRequest {
            table: TableRef::new("people"),
            operations: vec![TableAlterOperation::DropColumn {
                name: "obsolete".to_string(),
            }],
            expected_before: Vec::new(),
        })?;

    assert_eq!(plan.preview().route, TableAlterRoute::Native);
    assert_eq!(
        schema_before.rows,
        connection
            .execute(&QueryRequest::new(
                "SELECT type, name, sql FROM main.sqlite_master ORDER BY type, name",
            ))?
            .rows,
        "preparing native DROP must not alter the catalog"
    );
    assert_eq!(
        rows_before.rows,
        connection
            .execute(&QueryRequest::new(
                "SELECT id, retained, obsolete FROM main.people ORDER BY id",
            ))?
            .rows,
        "preparing native DROP must not alter table data"
    );
    assert_eq!(
        foreign_keys_before.rows,
        connection
            .execute(&QueryRequest::new("PRAGMA foreign_keys"))?
            .rows,
        "preparing native DROP must not change connection settings"
    );

    plan.execute()?;
    let retained = connection.execute(&QueryRequest::new(
        "SELECT id, retained FROM main.people ORDER BY id",
    ))?;
    assert_eq!(retained.rows.len(), 1);
    assert_eq!(
        connection
            .execute(&QueryRequest::new("SELECT retained FROM retained_people"))?
            .rows
            .len(),
        1,
        "an unrelated retained-column view must keep working"
    );

    drop(connection);
    std::fs::remove_file(&db_path).map_err(|error| {
        DbError::query_failed(format!("failed to remove the test database: {error}"))
    })?;

    Ok(())
}

#[test]
fn sqlite_native_drop_rejects_unsafe_connection_settings_without_mutation() -> Result<(), DbError> {
    let (connection, _, db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE people (id INTEGER PRIMARY KEY, obsolete TEXT, retained TEXT);
         INSERT INTO people VALUES (1, 'remove', 'keep');
         PRAGMA writable_schema = ON",
    ))?;
    let schema_before = connection.execute(&QueryRequest::new(
        "SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = 'people'",
    ))?;
    let rows_before = connection.execute(&QueryRequest::new("SELECT * FROM main.people"))?;

    let error = connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&TableAlterRequest {
            table: TableRef::new("people"),
            operations: vec![TableAlterOperation::DropColumn {
                name: "obsolete".to_string(),
            }],
            expected_before: Vec::new(),
        })
        .err()
        .expect("unsafe connection settings must reject planning");
    assert!(
        error.to_string().contains("writable_schema"),
        "the rejection must name the unsafe setting: {error}"
    );
    assert_eq!(
        schema_before.rows,
        connection
            .execute(&QueryRequest::new(
                "SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = 'people'",
            ))?
            .rows
    );
    assert_eq!(
        rows_before.rows,
        connection
            .execute(&QueryRequest::new("SELECT * FROM main.people"))?
            .rows
    );
    connection.execute(&QueryRequest::new("PRAGMA writable_schema = OFF"))?;

    drop(connection);
    std::fs::remove_file(&db_path).map_err(|error| {
        DbError::query_failed(format!("failed to remove the test database: {error}"))
    })?;

    Ok(())
}

#[test]
fn sqlite_native_drop_preflights_index_and_foreign_key_dependencies() -> Result<(), DbError> {
    let (connection, _, db_path) = connect_sqlite()?;
    for statement in [
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE indexed (id INTEGER PRIMARY KEY, obsolete TEXT, retained TEXT)",
        "CREATE INDEX indexed_obsolete ON indexed(obsolete)",
        "CREATE TABLE parent (id INTEGER PRIMARY KEY, obsolete TEXT, retained TEXT)",
        "CREATE TABLE child (id INTEGER PRIMARY KEY, parent_obsolete TEXT REFERENCES parent(obsolete))",
    ] {
        connection.execute(&QueryRequest::new(statement))?;
    }

    for (table, column, dependency) in [
        ("indexed", "obsolete", "index"),
        ("indexed", "id", "primary key"),
        ("parent", "obsolete", "foreign key"),
    ] {
        let error = connection
            .table_alter_planner()
            .expect("SQLite must opt into table alteration planning")
            .prepare(&TableAlterRequest {
                table: TableRef::new(table),
                operations: vec![TableAlterOperation::DropColumn {
                    name: column.to_string(),
                }],
                expected_before: Vec::new(),
            })
            .err()
            .expect("known selected-column dependencies must reject planning");
        assert!(
            error
                .to_string()
                .contains(&format!("known dependency: {dependency}")),
            "the driver must identify the {dependency} before execution: {error}"
        );
    }

    assert_eq!(
        connection
            .execute(&QueryRequest::new(
                "SELECT COUNT(*) FROM pragma_table_info('indexed') WHERE name = 'obsolete'",
            ))?
            .rows[0][0],
        Value::Int(1)
    );
    assert_eq!(
        connection
            .execute(&QueryRequest::new(
                "SELECT COUNT(*) FROM pragma_table_info('parent') WHERE name = 'obsolete'",
            ))?
            .rows[0][0],
        Value::Int(1)
    );
    assert_eq!(
        connection
            .execute(&QueryRequest::new(
                "SELECT COUNT(*) FROM pragma_table_info('indexed') WHERE name = 'id'",
            ))?
            .rows[0][0],
        Value::Int(1)
    );

    drop(connection);
    std::fs::remove_file(&db_path).map_err(|error| {
        DbError::query_failed(format!("failed to remove the test database: {error}"))
    })?;

    Ok(())
}

fn native_drop_request(table: &str, column: &str) -> TableAlterRequest {
    TableAlterRequest {
        table: TableRef::new(table),
        operations: vec![TableAlterOperation::DropColumn {
            name: column.to_string(),
        }],
        expected_before: Vec::new(),
    }
}

type TableState = (Vec<Vec<Value>>, Vec<Vec<Value>>);

fn native_drop_table_state(
    connection: &dyn dbflux_core::Connection,
    table: &str,
) -> Result<TableState, DbError> {
    let sql = connection
        .execute(&QueryRequest::new(format!(
            "SELECT sql FROM main.sqlite_master WHERE type = 'table' AND name = '{table}'"
        )))?
        .rows;
    let rows = connection
        .execute(&QueryRequest::new(format!(
            "SELECT * FROM {table} ORDER BY 1"
        )))?
        .rows;
    Ok((sql, rows))
}

#[test]
fn sqlite_native_drop_refuses_a_column_used_by_a_retained_check_at_prepare() -> Result<(), DbError>
{
    let (connection, _, db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE col_check (id INTEGER PRIMARY KEY, low INTEGER, high INTEGER CHECK (high > low)); \
         INSERT INTO col_check VALUES (1, 1, 5); \
         CREATE TABLE tab_check (id INTEGER PRIMARY KEY, low INTEGER, high INTEGER, \
         CONSTRAINT ordered CHECK (high > low)); \
         INSERT INTO tab_check VALUES (1, 1, 5)",
    ))?;

    for (table, expected) in [
        (
            "col_check",
            "SQLite native DROP found known dependency: CHECK constraint on main.col_check.high uses selected column low",
        ),
        (
            "tab_check",
            "SQLite native DROP found known dependency: table CHECK constraint CONSTRAINT ordered CHECK (high > low) on main.tab_check uses selected column low",
        ),
    ] {
        let before = native_drop_table_state(&*connection, table)?;
        let outcome = connection
            .table_alter_planner()
            .expect("SQLite must opt into table alteration planning")
            .prepare(&native_drop_request(table, "low"));
        match outcome {
            Err(DbError::NotSupported(message)) => assert_eq!(message, expected),
            Err(other) => panic!("expected NotSupported for {table}, got {other:?}"),
            Ok(_) => panic!("{table}: the native drop must be refused at prepare time"),
        }
        assert_eq!(native_drop_table_state(&*connection, table)?, before);
    }

    drop(connection);
    std::fs::remove_file(&db_path).map_err(|error| {
        DbError::query_failed(format!("failed to remove the test database: {error}"))
    })?;
    Ok(())
}

#[test]
fn sqlite_native_drop_keeps_dropping_a_column_whose_only_check_is_its_own() -> Result<(), DbError> {
    let (connection, _, db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE own_check (id INTEGER PRIMARY KEY, qty INTEGER CHECK (qty > 0), note TEXT); \
         INSERT INTO own_check VALUES (1, 3, 'a')",
    ))?;

    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&native_drop_request("own_check", "qty"))?
        .execute()?;

    assert_eq!(
        native_drop_table_state(&*connection, "own_check")?,
        (
            vec![vec![Value::Text(
                "CREATE TABLE own_check (id INTEGER PRIMARY KEY, note TEXT)".to_string()
            )]],
            vec![vec![Value::Int(1), Value::Text("a".to_string())]],
        )
    );

    drop(connection);
    std::fs::remove_file(&db_path).map_err(|error| {
        DbError::query_failed(format!("failed to remove the test database: {error}"))
    })?;
    Ok(())
}

#[test]
fn sqlite_native_drop_outside_the_rebuild_grammar_still_runs_natively() -> Result<(), DbError> {
    let (connection, _, db_path) = connect_sqlite()?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE outside (id INTEGER PRIMARY KEY AUTOINCREMENT, qty INTEGER CHECK (qty > 0), note TEXT); \
         INSERT INTO outside (qty, note) VALUES (3, 'a')",
    ))?;

    connection
        .table_alter_planner()
        .expect("SQLite must opt into table alteration planning")
        .prepare(&native_drop_request("outside", "note"))?
        .execute()?;

    assert_eq!(
        native_drop_table_state(&*connection, "outside")?,
        (
            vec![vec![Value::Text(
                "CREATE TABLE outside (id INTEGER PRIMARY KEY AUTOINCREMENT, qty INTEGER CHECK (qty > 0))"
                    .to_string()
            )]],
            vec![vec![Value::Int(1), Value::Int(3)]],
        )
    );

    drop(connection);
    std::fs::remove_file(&db_path).map_err(|error| {
        DbError::query_failed(format!("failed to remove the test database: {error}"))
    })?;
    Ok(())
}

#[test]
fn sqlite_native_drop_ignores_function_names_and_keywords_in_retained_checks() -> Result<(), DbError>
{
    for (setup, column, expected_sql) in [
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, date TEXT, created TEXT CHECK (date(created) IS NOT NULL)); INSERT INTO t VALUES (1, 'd', '2024-01-01')",
            "date",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, created TEXT CHECK (date(created) IS NOT NULL))",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, length INTEGER, name TEXT, CHECK (length(name) > 0)); INSERT INTO t VALUES (1, 3, 'abc')",
            "length",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT, CHECK (length(name) > 0))",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, abs INTEGER, x INTEGER CHECK (abs(x) < 10)); INSERT INTO t VALUES (1, 3, 5)",
            "abs",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER CHECK (abs(x) < 10))",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, text TEXT, x INTEGER CHECK (CAST(x AS text) <> '')); INSERT INTO t VALUES (1, 'a', 5)",
            "text",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER CHECK (CAST(x AS text) <> ''))",
        ),
    ] {
        let (connection, _, db_path) = connect_sqlite()?;
        connection.execute(&QueryRequest::new(setup))?;
        connection
            .table_alter_planner()
            .expect("planner")
            .prepare(&native_drop_request("t", column))?
            .execute()?;
        let (sql, rows) = native_drop_table_state(&*connection, "t")?;
        assert_eq!(sql, vec![vec![Value::Text(expected_sql.to_string())]]);
        assert_eq!(rows.len(), 1);
        drop(connection);
        std::fs::remove_file(&db_path).map_err(|error| {
            DbError::query_failed(format!("failed to remove the test database: {error}"))
        })?;
    }
    Ok(())
}

#[test]
fn sqlite_native_drop_ignores_quoted_cast_types_collations_and_function_names()
-> Result<(), DbError> {
    for (setup, column, expected_sql) in [
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, \"text\" INTEGER, CHECK (CAST(a AS \"text\") <> '')); INSERT INTO t VALUES (1, 1, 2)",
            "text",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, CHECK (CAST(a AS \"text\") <> ''))",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, \"text\" INTEGER, CHECK (CAST(a AS [text]) <> '')); INSERT INTO t VALUES (1, 1, 2)",
            "text",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, CHECK (CAST(a AS [text]) <> ''))",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, \"nocase\" INTEGER, CHECK (a COLLATE \"nocase\" <> '')); INSERT INTO t VALUES (1, 'q', 2)",
            "nocase",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, CHECK (a COLLATE \"nocase\" <> ''))",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, \"abs\" INTEGER, e INTEGER CHECK (\"abs\"(e) >= 0)); INSERT INTO t VALUES (1, 1, 2)",
            "abs",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, e INTEGER CHECK (\"abs\"(e) >= 0))",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, \"abs\" INTEGER, e INTEGER CHECK ([abs](e) >= 0)); INSERT INTO t VALUES (1, 1, 2)",
            "abs",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, e INTEGER CHECK ([abs](e) >= 0))",
        ),
    ] {
        let (connection, _, db_path) = connect_sqlite()?;
        connection.execute(&QueryRequest::new(setup))?;
        connection
            .table_alter_planner()
            .expect("SQLite must opt into table alteration planning")
            .prepare(&native_drop_request("t", column))?
            .execute()?;
        let (sql, rows) = native_drop_table_state(&*connection, "t")?;
        assert_eq!(
            sql,
            vec![vec![Value::Text(expected_sql.to_string())]],
            "{column}"
        );
        assert_eq!(rows.len(), 1, "{column}");
        remove_test_database(connection, db_path);
    }
    Ok(())
}

#[test]
fn sqlite_native_drop_still_refuses_quoted_references_beside_casts_and_collations()
-> Result<(), DbError> {
    for check in [
        "CAST(a AS \"text\") || \"x\" <> ''",
        "CAST(a AS [text])||[x] <> ''",
        "CAST(a AS \"long\" \"text\") || \"x\" <> ''",
        "CAST(\"x\" AS \"text\") <> ''",
        "\"x\" COLLATE \"nocase\" <> ''",
        "a COLLATE \"nocase\" <> \"x\"",
        "\"length\"([x]) > 0",
    ] {
        let (connection, _, db_path) = connect_sqlite()?;
        connection.execute(&QueryRequest::new(format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x TEXT, CHECK ({check})); INSERT INTO t VALUES (1, '5', 'q')"
        )))?;
        let before = native_drop_table_state(&*connection, "t")?;
        match connection
            .table_alter_planner()
            .expect("SQLite must opt into table alteration planning")
            .prepare(&native_drop_request("t", "x"))
        {
            Err(DbError::NotSupported(message)) => {
                assert!(
                    message.ends_with("uses selected column x"),
                    "{check}: {message}"
                )
            }
            Err(other) => panic!("{check}: expected NotSupported, got {other:?}"),
            Ok(_) => panic!("{check} must be refused at prepare"),
        }
        assert_eq!(
            native_drop_table_state(&*connection, "t")?,
            before,
            "{check}"
        );
        remove_test_database(connection, db_path);
    }
    Ok(())
}

fn remove_test_database(connection: Box<dyn dbflux_core::Connection>, db_path: std::path::PathBuf) {
    drop(connection);
    if let Err(error) = std::fs::remove_file(&db_path) {
        eprintln!("failed to remove the test database: {error}");
    }
}

#[test]
fn sqlite_native_drop_ignores_blob_literal_prefix_and_hex_tail_in_retained_checks()
-> Result<(), DbError> {
    for (setup, column, expected_sql) in [
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT, a BLOB CHECK (a <> X'00')); INSERT INTO t VALUES (1, 'x', X'01')",
            "x",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a BLOB CHECK (a <> X'00'))",
        ),
        (
            "CREATE TABLE t (id INTEGER PRIMARY KEY, x1F TEXT, a INTEGER CHECK (a < 0x1F)); INSERT INTO t VALUES (1, 'x', 1)",
            "x1F",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER CHECK (a < 0x1F))",
        ),
    ] {
        let (connection, _, db_path) = connect_sqlite()?;
        connection.execute(&QueryRequest::new(setup))?;
        connection
            .table_alter_planner()
            .expect("planner")
            .prepare(&native_drop_request("t", column))?
            .execute()?;
        let (sql, rows) = native_drop_table_state(&*connection, "t")?;
        assert_eq!(sql, vec![vec![Value::Text(expected_sql.to_string())]]);
        assert_eq!(rows.len(), 1);
        remove_test_database(connection, db_path);
    }
    Ok(())
}

#[test]
fn sqlite_refuses_changes_to_keyword_named_columns_a_check_uses() -> Result<(), DbError> {
    for column in ["end", "match", "like", "glob", "regexp"] {
        let (connection, _, db_path) = connect_sqlite()?;
        connection.execute(&QueryRequest::new(format!(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, start TEXT, \"{column}\" TEXT, CHECK (start < {column})); INSERT INTO t VALUES (1, 'a', 'b')"
        )))?;
        let expected = format!(
            "table CHECK constraint CHECK (start < {column}) on main.t uses selected column {column}"
        );
        let before = native_drop_table_state(&*connection, "t")?;
        let retype = TableAlterRequest {
            table: TableRef::new("t"),
            operations: vec![TableAlterOperation::AlterColumn {
                name: column.into(),
                new_type: Some("VARCHAR(8)".into()),
                nullable: None,
                default: None,
            }],
            expected_before: Vec::new(),
        };
        for request in [native_drop_request("t", column), retype] {
            match connection
                .table_alter_planner()
                .expect("planner")
                .prepare(&request)
            {
                Err(DbError::NotSupported(message)) => {
                    assert!(message.ends_with(&expected), "{column}: {message}")
                }
                Err(other) => panic!("{column}: {other:?}"),
                Ok(_) => panic!("{column}: must be refused at prepare"),
            }
            assert_eq!(native_drop_table_state(&*connection, "t")?, before);
        }
        remove_test_database(connection, db_path);
    }
    Ok(())
}
