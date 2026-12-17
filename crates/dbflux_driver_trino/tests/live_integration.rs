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
    ColumnKind, Connection, ConnectionProfile, DbConfig, DbDriver, DbError, FormValues,
    QueryRequest, ReadOnlyEnforcement, Value,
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
fn trino_read_only_request_refuses_a_write_before_running_it() -> Result<(), DbError> {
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

        let read = connection.execute(
            &QueryRequest::new("SELECT count(*) FROM memory.default.dbflux_live_readonly")
                .with_read_only(ReadOnlyEnforcement::Required),
        )?;
        assert_eq!(read.rows, vec![vec![Value::Int(0)]]);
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
