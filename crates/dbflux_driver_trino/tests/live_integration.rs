#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::result_large_err
)]

//! Docker-backed Trino tests. Each test starts an isolated single-node server
//! through testcontainers; the image ships the `tpch` catalog for reads and
//! the `memory` catalog for writes. Run them with:
//!
//! ```text
//! cargo test -p dbflux_driver_trino --test live_integration -- --ignored --test-threads=1
//! ```

use dbflux_core::{
    ColumnKind, Connection, ConnectionProfile, DbConfig, DbDriver, DbError, ExecutionContext,
    FormValues, Pagination, QueryRequest, ReadOnlyEnforcement, TableBrowseRequest,
    TableCountRequest, TableRef, Value,
};
use dbflux_driver_trino::TrinoDriver;
use dbflux_test_support::containers::{self, TrinoConfig};
use std::time::{Duration, Instant};

fn connect(config: &TrinoConfig) -> Result<Box<dyn Connection>, DbError> {
    let profile = ConnectionProfile::new(
        "live-trino",
        DbConfig::Trino {
            url: config.endpoint.clone(),
            user: config.user.clone(),
            catalog: None,
            schema: None,
            request_timeout_seconds: Some(60),
        },
    );

    containers::retry_db_operation(Duration::from_secs(30), || {
        let connection = TrinoDriver::new().connect_with_secrets(&profile, None, None)?;
        connection.ping()?;
        Ok(connection)
    })
}

fn text_column(result: &dbflux_core::QueryResult, index: usize) -> Vec<String> {
    result
        .rows
        .iter()
        .filter_map(|row| match row.get(index) {
            Some(Value::Text(text)) => Some(text.clone()),
            _ => None,
        })
        .collect()
}

struct TableCleanup<'a> {
    connection: &'a dyn Connection,
    table: &'static str,
}

impl Drop for TableCleanup<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.connection.execute(&QueryRequest::new(format!(
            "DROP TABLE IF EXISTS {}",
            self.table
        ))) {
            eprintln!("failed to clean up Trino table {}: {error}", self.table);
        }
    }
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_lists_catalogs_over_the_rest_protocol() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;

        let catalogs = connection.execute(&QueryRequest::new("SHOW CATALOGS"))?;
        let names = text_column(&catalogs, 0);
        assert!(names.contains(&"tpch".to_string()), "{names:?}");
        assert!(names.contains(&"memory".to_string()), "{names:?}");

        let databases = connection.list_databases()?;
        assert!(databases.iter().any(|database| database.name == "tpch"));
        assert!(databases.iter().any(|database| database.name == "memory"));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_browses_schemas_tables_and_columns() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;

        let schema = connection.schema_for_database("tpch")?;
        assert!(
            schema
                .tables
                .iter()
                .any(|table| table.name == "nation" && table.schema.as_deref() == Some("tiny")),
            "tpch.tiny.nation must be listed: {:?}",
            schema
                .tables
                .iter()
                .map(|table| (&table.schema, &table.name))
                .collect::<Vec<_>>()
        );
        assert!(
            schema
                .tables
                .iter()
                .all(|table| table.schema.as_deref() != Some("information_schema")),
            "information_schema is not browsable content"
        );

        let details = connection.table_details("tpch", Some("tiny"), "nation")?;
        let columns = details.columns.expect("columns are loaded");
        let names: Vec<&str> = columns.iter().map(|column| column.name.as_str()).collect();
        assert_eq!(names, ["nationkey", "name", "regionkey", "comment"]);
        assert_eq!(columns[0].type_name, "bigint");
        assert!(columns[1].type_name.starts_with("varchar"));

        let missing = connection.table_details("tpch", Some("tiny"), "no_such_table");
        assert!(matches!(missing, Err(DbError::ObjectNotFound(_))));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_results_carry_column_kinds_and_typed_values() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;

        let result = connection.execute(&QueryRequest::new(
            "SELECT orderkey, totalprice, orderdate, orderstatus FROM tpch.tiny.orders \
             ORDER BY orderkey LIMIT 3",
        ))?;

        let kinds: Vec<ColumnKind> = result.columns.iter().map(|column| column.kind).collect();
        assert_eq!(kinds[0], ColumnKind::Integer);
        assert_eq!(kinds[1], ColumnKind::Float);
        assert_eq!(kinds[2], ColumnKind::Timestamp);
        assert_eq!(kinds[3], ColumnKind::Text);
        assert_eq!(result.rows.len(), 3);
        assert!(matches!(result.rows[0][0], Value::Int(1)));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_follows_next_uri_across_result_pages() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;

        let result = connection.execute(&QueryRequest::new(
            "SELECT * FROM tpch.tiny.lineitem LIMIT 5000",
        ))?;

        assert_eq!(result.rows.len(), 5000);
        assert!(!result.rows_truncated());
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_request_limit_truncates_and_flags_the_result() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;

        let result = connection
            .execute(&QueryRequest::new("SELECT * FROM tpch.tiny.lineitem").with_limit(100))?;

        assert_eq!(result.rows.len(), 100);
        assert!(result.rows_truncated());

        let small = connection
            .execute(&QueryRequest::new("SELECT * FROM tpch.tiny.nation").with_limit(100))?;
        assert_eq!(small.rows.len(), 25);
        assert!(!small.rows_truncated());
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_cancel_from_another_thread_stops_a_running_query() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;
        let handle = connection.cancel_handle();

        let canceller = std::thread::spawn({
            let handle = handle.clone();
            move || {
                std::thread::sleep(Duration::from_secs(3));
                handle.cancel()
            }
        });

        let started = Instant::now();
        let outcome = connection.execute(&QueryRequest::new(
            "SELECT count(*) FROM tpch.sf100.lineitem",
        ));
        let elapsed = started.elapsed();

        canceller.join().expect("cancel thread panicked")?;
        assert!(
            matches!(outcome, Err(DbError::Cancelled)),
            "expected Cancelled, got {outcome:?}"
        );
        assert!(
            elapsed < Duration::from_secs(30),
            "cancellation took {elapsed:?}"
        );
        assert!(handle.is_cancelled());

        let after = connection.execute(&QueryRequest::new("SELECT 1"))?;
        assert_eq!(after.rows, vec![vec![Value::Int(1)]]);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_syntax_error_reports_message_code_and_location() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;

        let error = connection
            .execute(&QueryRequest::new("SELEC 1"))
            .expect_err("a syntax error must fail");

        let DbError::SyntaxError(formatted) = error else {
            panic!("expected SyntaxError, got {error:?}");
        };
        assert_eq!(formatted.code.as_deref(), Some("SYNTAX_ERROR"));
        assert!(
            formatted.message.contains("mismatched input"),
            "{formatted:?}"
        );
        let detail = formatted.detail.expect("detail carries the location");
        assert!(detail.contains("Line 1, column 1"), "{detail}");

        let missing = connection.execute(&QueryRequest::new("SELECT * FROM tpch.tiny.nope"));
        assert!(matches!(missing, Err(DbError::ObjectNotFound(_))));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_writes_run_against_the_memory_connector() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE memory.default.dbflux_live_write (id integer, name varchar)",
        ))?;
        let _cleanup = TableCleanup {
            connection: connection.as_ref(),
            table: "memory.default.dbflux_live_write",
        };

        connection.execute(&QueryRequest::new(
            "INSERT INTO memory.default.dbflux_live_write VALUES (1, 'a'), (2, 'b')",
        ))?;

        let rows = connection.execute(&QueryRequest::new(
            "SELECT id, name FROM memory.default.dbflux_live_write ORDER BY id",
        ))?;
        assert_eq!(
            rows.rows,
            vec![
                vec![Value::Int(1), Value::Text("a".to_string())],
                vec![Value::Int(2), Value::Text("b".to_string())],
            ]
        );

        connection.execute(&QueryRequest::new(
            "DROP TABLE memory.default.dbflux_live_write",
        ))?;
        let gone = connection.execute(&QueryRequest::new(
            "SELECT id FROM memory.default.dbflux_live_write",
        ));
        assert!(matches!(gone, Err(DbError::ObjectNotFound(_))));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_refuses_every_required_read_only_request_before_running_it() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE memory.default.dbflux_live_readonly (id integer)",
        ))?;
        let _cleanup = TableCleanup {
            connection: connection.as_ref(),
            table: "memory.default.dbflux_live_readonly",
        };

        let refused = connection.execute(
            &QueryRequest::new("INSERT INTO memory.default.dbflux_live_readonly VALUES (1)")
                .with_read_only(ReadOnlyEnforcement::Required),
        );
        assert!(
            matches!(refused, Err(DbError::NotSupported(_))),
            "expected NotSupported, got {refused:?}"
        );

        let count = connection.execute(&QueryRequest::new(
            "SELECT count(*) FROM memory.default.dbflux_live_readonly",
        ))?;
        assert_eq!(count.rows, vec![vec![Value::Int(0)]]);

        // Trino cannot enforce read-only, so even a read is refused rather than
        // trusted on its text.
        let read = connection.execute(
            &QueryRequest::new("SELECT count(*) FROM memory.default.dbflux_live_readonly")
                .with_read_only(ReadOnlyEnforcement::Required),
        );
        assert!(
            matches!(read, Err(DbError::NotSupported(_))),
            "expected NotSupported, got {read:?}"
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_use_statement_changes_the_session_for_following_requests() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;
        assert_eq!(connection.active_database(), None);

        connection.execute(&QueryRequest::new("USE memory.default"))?;

        let session =
            connection.execute(&QueryRequest::new("SELECT current_catalog, current_schema"))?;
        assert_eq!(
            session.rows,
            vec![vec![
                Value::Text("memory".to_string()),
                Value::Text("default".to_string())
            ]]
        );
        assert_eq!(connection.active_database().as_deref(), Some("memory"));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_browses_and_counts_a_table_in_another_catalog() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;
        let table = TableRef::with_schema("tiny", "nation");

        let page = connection.browse_table(
            &TableBrowseRequest::new(table.clone())
                .with_database(Some("tpch".to_string()))
                .with_order_by(vec![dbflux_core::OrderByColumn::asc("nationkey")])
                .with_pagination(Pagination::Offset {
                    limit: 3,
                    offset: 5,
                }),
        )?;
        let keys: Vec<_> = page.rows.iter().map(|row| row[0].clone()).collect();
        assert_eq!(keys, vec![Value::Int(5), Value::Int(6), Value::Int(7)]);

        let filtered = connection.browse_table(
            &TableBrowseRequest::new(table.clone())
                .with_database(Some("tpch".to_string()))
                .with_filter("regionkey = 1")
                .with_pagination(Pagination::Offset {
                    limit: 2,
                    offset: 1,
                }),
        )?;
        assert_eq!(filtered.rows.len(), 2);

        let count = connection
            .count_table(&TableCountRequest::new(table).with_database(Some("tpch".to_string())))?;
        assert_eq!(count, 25);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_schema_snapshot_feeds_the_schema_selector_for_the_session_catalog() -> Result<(), DbError>
{
    containers::with_trino(|config| {
        let connection = connect(&config)?;
        connection.set_active_database(Some("tpch"))?;

        let snapshot = connection.schema()?;

        let names: Vec<_> = snapshot
            .schemas()
            .iter()
            .map(|schema| schema.name.as_str())
            .collect();
        assert!(names.contains(&"tiny"), "{names:?}");
        assert!(names.contains(&"sf1"), "{names:?}");
        assert!(!names.contains(&"information_schema"), "{names:?}");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_keeps_sub_millisecond_time_and_timestamp_precision() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;

        let result = connection.execute(&QueryRequest::new(
            "SELECT TIMESTAMP '2024-01-02 03:04:05.123456', TIME '01:02:03.123456'",
        ))?;

        assert_eq!(result.columns[0].type_name, "timestamp(6)");
        assert_eq!(result.columns[1].type_name, "time(6)");
        assert_eq!(result.columns[1].kind, ColumnKind::Unknown);
        let Value::DateTime(timestamp) = &result.rows[0][0] else {
            panic!("expected a timestamp, got {:?}", result.rows[0][0]);
        };
        assert_eq!(timestamp.timestamp_subsec_micros(), 123_456);
        let Value::Time(time) = &result.rows[0][1] else {
            panic!("expected a time, got {:?}", result.rows[0][1]);
        };
        assert_eq!(chrono::Timelike::nanosecond(time), 123_456_000);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_starts_and_ends_a_transaction_typed_in_the_editor() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;

        connection.execute(&QueryRequest::new("START TRANSACTION"))?;
        let inside = connection.execute(&QueryRequest::new("SELECT 1"))?;
        assert_eq!(inside.rows, vec![vec![Value::Int(1)]]);
        connection.execute(&QueryRequest::new("ROLLBACK"))?;

        let after = connection.execute(&QueryRequest::new("SELECT 2"))?;
        assert_eq!(after.rows, vec![vec![Value::Int(2)]]);
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_use_changes_the_session_default_but_the_request_catalog_wins() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;
        let in_tpch = |sql: &str| QueryRequest::new(sql).with_database(Some("tpch".to_string()));
        let current = "SELECT current_catalog, current_schema";
        let text = |value: &str| Value::Text(value.to_string());

        connection.execute(&in_tpch("USE memory.default"))?;

        let without_catalog = connection.execute(&QueryRequest::new(current))?;
        assert_eq!(
            without_catalog.rows,
            vec![vec![text("memory"), text("default")]]
        );

        let with_catalog = connection.execute(&in_tpch(current))?;
        assert_eq!(with_catalog.rows[0][0], text("tpch"));

        let table = TableRef::new("nation");
        let count = connection
            .count_table(&TableCountRequest::new(table).with_database(Some("tpch".to_string())));
        assert!(count.is_err(), "a schema-less table has no schema in tpch");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn trino_runs_a_statement_in_the_schema_the_editor_selected() -> Result<(), DbError> {
    containers::with_trino(|config| {
        let connection = connect(&config)?;
        let context = ExecutionContext {
            database: Some("tpch".to_string()),
            schema: Some("sf1".to_string()),
            ..ExecutionContext::default()
        };

        let result = connection.execute(
            &QueryRequest::new("SELECT current_catalog, current_schema")
                .with_database(Some("tpch".to_string()))
                .with_execution_context(Some(context)),
        )?;

        assert_eq!(
            result.rows,
            vec![vec![
                Value::Text("tpch".to_string()),
                Value::Text("sf1".to_string())
            ]]
        );
        Ok(())
    })
}

#[test]
fn trino_refuses_a_password_over_plain_http() {
    let values = FormValues::from([
        ("url".to_string(), "http://localhost:8080".to_string()),
        ("user".to_string(), "alice".to_string()),
        ("password".to_string(), "secret".to_string()),
    ]);

    let error = TrinoDriver::new()
        .build_config(&values)
        .expect_err("a password over http must be refused");

    let DbError::InvalidProfile(message) = error else {
        panic!("expected InvalidProfile, got {error:?}");
    };
    assert!(message.contains("https"), "{message}");

    let with_https = FormValues::from([
        ("url".to_string(), "https://trino.example.com".to_string()),
        ("user".to_string(), "alice".to_string()),
        ("password".to_string(), "secret".to_string()),
    ]);
    assert!(TrinoDriver::new().build_config(&with_https).is_ok());
}
