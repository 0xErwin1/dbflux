#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::result_large_err
)]

//! Docker-backed end-to-end Export (T18) and Import (T20-T24) tests: a real
//! PostgreSQL table is created and populated, then round-tripped through
//! `run_export` -> folder bundle -> `run_import` into a second table, and the
//! resulting CSV + manifest.json / target row values are verified against
//! the source (R2's "roundtrip" scenario).
//!
//! `#[ignore]`d like every other live/testcontainers test in this repo — run
//! with `cargo nextest run -p dbflux_transfer --run-ignored all` against a
//! Docker daemon.

use std::sync::Arc;

use dbflux_core::{
    CancelToken, ColumnInfo, Connection, ConnectionProfile, DbConfig, DbDriver, DbError,
    QueryRequest, TransferColumn,
};
use dbflux_driver_postgres::PostgresDriver;
use dbflux_test_support::containers;
use dbflux_transfer::FileFormat;
use dbflux_transfer::TableMappingMode;
use dbflux_transfer::export::{ExportOptions, ExportTable, run_export};
use dbflux_transfer::import::{ImportOptions, ImportTablePlan, run_import};
use dbflux_transfer::import_file::{ImportFile, run_file_import};
use dbflux_transfer::migration::{
    MigrationOptions, MigrationOutcome, MigrationTablePlan, run_migration,
};
use std::time::Duration;

fn connect_postgres(uri: String) -> Result<Box<dyn Connection>, DbError> {
    let driver = PostgresDriver::new();
    let profile = ConnectionProfile::new(
        "live-postgres-export",
        DbConfig::Postgres {
            use_uri: true,
            uri: Some(uri),
            host: String::new(),
            port: 5432,
            user: String::new(),
            database: "postgres".to_string(),
            ssl_mode: Some("prefer".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );

    containers::retry_db_operation(Duration::from_secs(30), || -> Result<_, DbError> {
        let connection = driver.connect(&profile)?;
        connection.ping()?;
        Ok(connection)
    })
}

fn transfer_column(col: &ColumnInfo) -> TransferColumn {
    TransferColumn {
        name: col.name.clone(),
        type_name: Some(col.type_name.clone()),
        nullable: col.nullable,
        is_primary_key: col.is_primary_key,
        kind: dbflux_core::ColumnKind::Unknown,
    }
}

#[test]
#[ignore = "requires Docker daemon"]
fn postgres_export_streams_table_to_csv_and_manifest() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let boxed_connection = connect_postgres(uri)?;
        boxed_connection.execute(&QueryRequest::new(
            "CREATE TABLE export_users (id INT PRIMARY KEY, email TEXT NOT NULL)",
        ))?;
        for i in 1..=5 {
            boxed_connection.execute(&QueryRequest::new(format!(
                "INSERT INTO export_users (id, email) VALUES ({i}, 'user{i}@example.com')"
            )))?;
        }

        let table_info =
            boxed_connection.table_details("postgres", Some("public"), "export_users")?;
        let columns: Vec<TransferColumn> = table_info
            .columns
            .expect("table_details must populate columns")
            .iter()
            .map(transfer_column)
            .collect();
        assert_eq!(columns.len(), 2);

        let connection: Arc<dyn Connection> = Arc::from(boxed_connection);
        let tables = vec![ExportTable {
            schema: Some("public".to_string()),
            name: "export_users".to_string(),
            columns,
            estimated_total: None,
        }];

        let dir = std::env::temp_dir().join(format!(
            "dbflux_transfer_live_export_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp export dir");
        let cancel = CancelToken::new();
        let options = ExportOptions {
            driver_id: "postgres",
            database: "postgres",
            format: FileFormat::Csv,
            segment_size: 2,
            format_options: Default::default(),
        };

        let outcome = run_export(&connection, &tables, &dir, &options, &cancel, |_, _, _| {})
            .expect("run_export must succeed against a live Postgres table");

        assert!(!outcome.cancelled);
        assert_eq!(outcome.tables.len(), 1);

        let manifest = outcome.manifest.expect("manifest must be written");
        assert_eq!(manifest.tables.len(), 1);
        assert_eq!(manifest.tables[0].row_count, 5);

        let csv_path = dir.join("public.export_users.csv");
        assert!(csv_path.exists(), "export file must exist");
        let csv_contents = std::fs::read_to_string(&csv_path).expect("read export csv");
        let data_lines = csv_contents.lines().count();
        assert_eq!(
            data_lines, 6,
            "1 header row + 5 data rows, got: {csv_contents}"
        );
        assert!(csv_contents.contains("user3@example.com"));

        let manifest_json =
            std::fs::read_to_string(dir.join("manifest.json")).expect("manifest.json exists");
        assert!(manifest_json.contains("export_users"));

        std::fs::remove_dir_all(&dir).ok();

        Ok(())
    })
}

/// Exports `table` as a SQL script, recreates it with the `create` statements and replays the
/// script into the empty copy, returning the script text.
#[expect(
    clippy::unwrap_in_result,
    reason = "export and scratch-file failures are test-infrastructure failures that must abort the test, distinct from the database errors this helper returns"
)]
fn replay_sql_export(
    connection: &Arc<dyn Connection>,
    table: &str,
    create: &[&str],
) -> Result<String, DbError> {
    let table_info = connection.table_details("postgres", Some("public"), table)?;
    let columns: Vec<TransferColumn> = table_info
        .columns
        .expect("table_details must populate columns")
        .iter()
        .map(transfer_column)
        .collect();
    let tables = vec![ExportTable {
        schema: Some("public".to_string()),
        name: table.to_string(),
        columns,
        estimated_total: None,
    }];
    let dir = std::env::temp_dir().join(format!(
        "dbflux_transfer_live_sql_{table}_{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("create temp export dir");
    let options = ExportOptions {
        driver_id: "postgres",
        database: "postgres",
        format: FileFormat::Sql,
        segment_size: 10,
        format_options: dbflux_export::FormatOptions::default(),
    };
    run_export(
        connection,
        &tables,
        &dir,
        &options,
        &CancelToken::new(),
        |_, _, _| {},
    )
    .expect("run_export must succeed");
    let script =
        std::fs::read_to_string(dir.join(format!("public.{table}.sql"))).expect("read script");
    std::fs::remove_dir_all(&dir).ok();

    connection.execute(&QueryRequest::new(format!("DROP TABLE {table}")))?;
    for statement in create {
        connection.execute(&QueryRequest::new(*statement))?;
    }
    for statement in script.lines() {
        connection.execute(&QueryRequest::new(statement))?;
    }
    Ok(script)
}

/// The next default value after replaying `table`, as text.
fn next_default(connection: &Arc<dyn Connection>, table: &str) -> Result<String, DbError> {
    let next = connection.execute(&QueryRequest::new(format!(
        "INSERT INTO {table} DEFAULT VALUES RETURNING id::text"
    )))?;
    match next.rows.as_slice() {
        [row] => match row.as_slice() {
            [dbflux_core::Value::Text(id)] => Ok(id.clone()),
            other => panic!("unexpected row {other:?}"),
        },
        other => panic!("unexpected rows {other:?}"),
    }
}

/// Restored ids outside a sequence's near bound, and a sequence owned by a
/// `numeric` column, still replay and leave a valid next value.
#[test]
#[ignore = "requires Docker daemon"]
fn postgres_sql_export_resyncs_sequences_at_their_bounds() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection: Arc<dyn Connection> = Arc::from(connect_postgres(uri)?);
        let cases: [(&str, &[&str], &str, &str); 3] = [
            (
                "sql_zero",
                &["CREATE TABLE sql_zero (id SERIAL PRIMARY KEY)"],
                "INSERT INTO sql_zero (id) VALUES (0)",
                "1",
            ),
            (
                "sql_above",
                &[
                    "CREATE TABLE sql_above (id INT GENERATED BY DEFAULT AS IDENTITY (INCREMENT BY -1 START WITH -1 MAXVALUE -1) PRIMARY KEY)",
                ],
                "INSERT INTO sql_above (id) VALUES (3)",
                "-1",
            ),
            (
                "sql_numeric",
                &[
                    "CREATE SEQUENCE sql_numeric_seq",
                    "CREATE TABLE sql_numeric (id NUMERIC PRIMARY KEY DEFAULT nextval('sql_numeric_seq'))",
                    "ALTER SEQUENCE sql_numeric_seq OWNED BY sql_numeric.id",
                ],
                "INSERT INTO sql_numeric (id) VALUES (7)",
                "8",
            ),
        ];

        for (table, create, insert, expected) in cases {
            for statement in create {
                connection.execute(&QueryRequest::new(*statement))?;
            }
            connection.execute(&QueryRequest::new(insert))?;
            let script = replay_sql_export(&connection, table, create)?;
            assert!(script.contains("setval("), "{table}: {script}");
            assert_eq!(next_default(&connection, table)?, expected, "{table}");
        }
        Ok(())
    })
}

/// A descending identity sequence continues below the smallest replayed id.
#[test]
#[ignore = "requires Docker daemon"]
fn postgres_sql_export_resyncs_a_descending_sequence() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let boxed_connection = connect_postgres(uri)?;
        let create = "CREATE TABLE sql_countdown (id INT GENERATED BY DEFAULT AS IDENTITY (INCREMENT BY -1 START WITH -1 MAXVALUE -1) PRIMARY KEY, label TEXT NOT NULL)";
        boxed_connection.execute(&QueryRequest::new(create))?;
        boxed_connection.execute(&QueryRequest::new(
            "INSERT INTO sql_countdown (label) VALUES ('a'), ('b'), ('c')",
        ))?;

        let table_info =
            boxed_connection.table_details("postgres", Some("public"), "sql_countdown")?;
        let columns: Vec<TransferColumn> = table_info
            .columns
            .expect("table_details must populate columns")
            .iter()
            .map(transfer_column)
            .collect();
        let connection: Arc<dyn Connection> = Arc::from(boxed_connection);
        let tables = vec![ExportTable {
            schema: Some("public".to_string()),
            name: "sql_countdown".to_string(),
            columns,
            estimated_total: None,
        }];
        let dir = std::env::temp_dir().join(format!(
            "dbflux_transfer_live_sql_countdown_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp export dir");
        let options = ExportOptions {
            driver_id: "postgres",
            database: "postgres",
            format: FileFormat::Sql,
            segment_size: 10,
            format_options: dbflux_export::FormatOptions::default(),
        };
        run_export(
            &connection,
            &tables,
            &dir,
            &options,
            &CancelToken::new(),
            |_, _, _| {},
        )
        .expect("run_export must succeed");
        let script =
            std::fs::read_to_string(dir.join("public.sql_countdown.sql")).expect("read script");

        connection.execute(&QueryRequest::new("DROP TABLE sql_countdown"))?;
        connection.execute(&QueryRequest::new(create))?;
        for statement in script.lines() {
            connection.execute(&QueryRequest::new(statement))?;
        }

        let next = connection.execute(&QueryRequest::new(
            "INSERT INTO sql_countdown (label) VALUES ('next') RETURNING id::text",
        ))?;
        assert_eq!(
            next.rows,
            vec![vec![dbflux_core::Value::Text("-4".to_string())]],
            "a descending sequence must continue below the replayed ids"
        );

        std::fs::remove_dir_all(&dir).ok();
        Ok(())
    })
}

/// A SQL export of a `GENERATED ALWAYS AS IDENTITY` table replays into an
/// empty copy of the table with the original ids, and leaves its identity and
/// serial sequences past the replayed values.
#[test]
#[ignore = "requires Docker daemon"]
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn postgres_sql_export_replays_generated_always_identity_ids() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let boxed_connection = connect_postgres(uri)?;
        let create = "CREATE TABLE sql_identity (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, label TEXT NOT NULL, doubled INT GENERATED ALWAYS AS (id * 2) STORED, ticket SERIAL)";
        boxed_connection.execute(&QueryRequest::new(create))?;
        boxed_connection.execute(&QueryRequest::new(
            "INSERT INTO sql_identity (id, label, ticket) OVERRIDING SYSTEM VALUE VALUES (10, 'ten', 100), (20, 'it''s twenty', 200), (30, 'thirty', 300)",
        ))?;

        assert_eq!(
            boxed_connection.identity_columns(Some("public"), "sql_identity")?,
            vec!["id".to_string()]
        );
        assert_eq!(
            boxed_connection.sequence_columns(Some("public"), "sql_identity")?,
            vec!["id".to_string(), "ticket".to_string()]
        );
        assert_eq!(
            boxed_connection.generated_columns(None, "sql_identity")?,
            vec!["doubled".to_string()]
        );

        let table_info =
            boxed_connection.table_details("postgres", Some("public"), "sql_identity")?;
        let columns: Vec<TransferColumn> = table_info
            .columns
            .expect("table_details must populate columns")
            .iter()
            .map(transfer_column)
            .collect();

        let connection: Arc<dyn Connection> = Arc::from(boxed_connection);
        let tables = vec![ExportTable {
            schema: Some("public".to_string()),
            name: "sql_identity".to_string(),
            columns,
            estimated_total: None,
        }];
        let dir = std::env::temp_dir().join(format!(
            "dbflux_transfer_live_sql_identity_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp export dir");
        let options = ExportOptions {
            driver_id: "postgres",
            database: "postgres",
            format: FileFormat::Sql,
            segment_size: 2,
            format_options: dbflux_export::FormatOptions {
                sql_batch_size: 2,
                ..Default::default()
            },
        };
        let outcome = run_export(
            &connection,
            &tables,
            &dir,
            &options,
            &CancelToken::new(),
            |_, _, _| {},
        )
        .expect("run_export must succeed");
        assert!(outcome.manifest.is_some());

        let script =
            std::fs::read_to_string(dir.join("public.sql_identity.sql")).expect("read script");
        assert!(script.contains("OVERRIDING SYSTEM VALUE"), "{script}");
        assert!(!script.contains("doubled"), "{script}");
        assert!(script.contains("setval("), "{script}");

        connection.execute(&QueryRequest::new("DROP TABLE sql_identity"))?;
        connection.execute(&QueryRequest::new(create))?;
        for statement in script.lines() {
            connection.execute(&QueryRequest::new(statement))?;
        }

        let replayed = connection.execute(&QueryRequest::new(
            "SELECT id::text, label || ':' || doubled::text FROM sql_identity ORDER BY id",
        ))?;
        let rows: Vec<(String, String)> = replayed
            .rows
            .iter()
            .map(|row| match row.as_slice() {
                [
                    dbflux_core::Value::Text(id),
                    dbflux_core::Value::Text(label),
                ] => (id.clone(), label.clone()),
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        assert_eq!(
            rows,
            vec![
                ("10".to_string(), "ten:20".to_string()),
                ("20".to_string(), "it's twenty:40".to_string()),
                ("30".to_string(), "thirty:60".to_string()),
            ]
        );

        let next = connection.execute(&QueryRequest::new(
            "INSERT INTO sql_identity (label) VALUES ('next') RETURNING id::text, ticket::text",
        ))?;
        assert_eq!(
            next.rows,
            vec![vec![
                dbflux_core::Value::Text("31".to_string()),
                dbflux_core::Value::Text("301".to_string()),
            ]],
            "a default insert after replay must continue past the replayed values"
        );

        std::fs::remove_dir_all(&dir).ok();
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn postgres_export_then_import_round_trips_row_values() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let boxed_connection = connect_postgres(uri)?;
        boxed_connection.execute(&QueryRequest::new(
            "CREATE TABLE roundtrip_users (id INT PRIMARY KEY, email TEXT NOT NULL)",
        ))?;
        for i in 1..=5 {
            boxed_connection.execute(&QueryRequest::new(format!(
                "INSERT INTO roundtrip_users (id, email) VALUES ({i}, 'user{i}@example.com')"
            )))?;
        }

        let table_info =
            boxed_connection.table_details("postgres", Some("public"), "roundtrip_users")?;
        let columns: Vec<TransferColumn> = table_info
            .columns
            .expect("table_details must populate columns")
            .iter()
            .map(transfer_column)
            .collect();

        let connection: Arc<dyn Connection> = Arc::from(boxed_connection);
        let tables = vec![ExportTable {
            schema: Some("public".to_string()),
            name: "roundtrip_users".to_string(),
            columns,
            estimated_total: None,
        }];

        let dir = std::env::temp_dir().join(format!(
            "dbflux_transfer_live_roundtrip_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp export dir");
        let cancel = CancelToken::new();
        let export_options = ExportOptions {
            driver_id: "postgres",
            database: "postgres",
            format: FileFormat::Csv,
            segment_size: 2,
            format_options: Default::default(),
        };

        run_export(
            &connection,
            &tables,
            &dir,
            &export_options,
            &cancel,
            |_, _, _| {},
        )
        .expect("run_export must succeed against a live Postgres table");

        connection
            .execute(&QueryRequest::new(
                "CREATE TABLE roundtrip_users_imported (id INT PRIMARY KEY, email TEXT NOT NULL)",
            ))
            .expect("create the import target table");

        let plans = vec![ImportTablePlan {
            source_table: "roundtrip_users".to_string(),
            target_schema: Some("public".to_string()),
            target_table: "roundtrip_users_imported".to_string(),
            mapping_mode: dbflux_transfer::TableMappingMode::Existing,
            column_overrides: None,
        }];
        let import_options = ImportOptions {
            segment_size: 2,
            target_database: "postgres".to_string(),
            destructive_confirmed: false,
        };

        let outcome = run_import(
            &connection,
            &dir,
            &plans,
            &import_options,
            &cancel,
            |_, _, _| {},
        )
        .expect("run_import must succeed against a live Postgres target");

        assert!(!outcome.cancelled);
        assert_eq!(outcome.tables.len(), 1);
        assert_eq!(
            outcome.tables[0].status,
            dbflux_transfer::TableTransferStatus::Completed { rows: 5 }
        );

        let imported_rows = connection
            .execute(&QueryRequest::new(
                "SELECT id, email FROM roundtrip_users_imported ORDER BY id",
            ))
            .expect("read back the imported rows");
        assert_eq!(imported_rows.rows.len(), 5);

        std::fs::remove_dir_all(&dir).ok();

        Ok(())
    })
}

/// Migration (T25/T26, R6): two separate connections to the same live
/// Postgres instance stand in for source and target. `child_orders`
/// references `parent_accounts` on BOTH sides, so if `run_migration` failed
/// to order parent-before-child, the target's own FK constraint would reject
/// the child insert — this is a real end-to-end proof of the ordering, not
/// just an assertion on row counts.
#[test]
#[ignore = "requires Docker daemon"]
fn postgres_migration_orders_parent_before_child_via_real_fk_constraint() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let source_boxed = connect_postgres(uri.clone())?;
        let target_boxed = connect_postgres(uri)?;

        source_boxed.execute(&QueryRequest::new(
            "CREATE TABLE parent_accounts (id INT PRIMARY KEY, name TEXT NOT NULL)",
        ))?;
        source_boxed.execute(&QueryRequest::new(
            "CREATE TABLE child_orders (id INT PRIMARY KEY, account_id INT NOT NULL \
             REFERENCES parent_accounts(id), amount INT NOT NULL)",
        ))?;
        for i in 1..=3 {
            source_boxed.execute(&QueryRequest::new(format!(
                "INSERT INTO parent_accounts (id, name) VALUES ({i}, 'account{i}')"
            )))?;
            source_boxed.execute(&QueryRequest::new(format!(
                "INSERT INTO child_orders (id, account_id, amount) VALUES ({i}, {i}, {})",
                i * 100
            )))?;
        }

        target_boxed.execute(&QueryRequest::new(
            "CREATE TABLE parent_accounts (id INT PRIMARY KEY, name TEXT NOT NULL)",
        ))?;
        target_boxed.execute(&QueryRequest::new(
            "CREATE TABLE child_orders (id INT PRIMARY KEY, account_id INT NOT NULL \
             REFERENCES parent_accounts(id), amount INT NOT NULL)",
        ))?;

        let parent_columns: Vec<TransferColumn> = source_boxed
            .table_details("postgres", Some("public"), "parent_accounts")?
            .columns
            .expect("table_details must populate columns")
            .iter()
            .map(transfer_column)
            .collect();
        let child_columns: Vec<TransferColumn> = source_boxed
            .table_details("postgres", Some("public"), "child_orders")?
            .columns
            .expect("table_details must populate columns")
            .iter()
            .map(transfer_column)
            .collect();

        let source_connection: Arc<dyn Connection> = Arc::from(source_boxed);
        let target_connection: Arc<dyn Connection> = Arc::from(target_boxed);

        // Deliberately listed child-before-parent: `run_migration` must
        // reorder via the FK topological sort, not the caller's order.
        let plans = vec![
            MigrationTablePlan {
                source_table: dbflux_core::TableRef::with_schema("public", "child_orders"),
                source_columns: child_columns,
                target_schema: Some("public".to_string()),
                target_table: "child_orders".to_string(),
                mapping_mode: dbflux_transfer::TableMappingMode::Existing,
                column_overrides: None,
                estimated_total: None,
            },
            MigrationTablePlan {
                source_table: dbflux_core::TableRef::with_schema("public", "parent_accounts"),
                source_columns: parent_columns,
                target_schema: Some("public".to_string()),
                target_table: "parent_accounts".to_string(),
                mapping_mode: dbflux_transfer::TableMappingMode::Existing,
                column_overrides: None,
                estimated_total: None,
            },
        ];
        let options = MigrationOptions {
            segment_size: 100,
            source_database: "postgres".to_string(),
            target_database: "postgres".to_string(),
            destructive_confirmed: false,
            disable_referential_integrity: false,
            manual_order: None,
        };
        let cancel = CancelToken::new();

        let outcome = run_migration(
            &source_connection,
            &target_connection,
            &plans,
            &options,
            &cancel,
            |_, _, _| {},
        )
        .expect("run_migration must succeed against live Postgres connections");

        let MigrationOutcome::Completed(run) = outcome else {
            panic!("no FK cycle in this fixture — expected Completed");
        };
        assert!(!run.cancelled);
        assert_eq!(run.tables.len(), 2);
        assert_eq!(
            run.tables[0].source_table, "parent_accounts",
            "parent must be migrated first despite being listed second"
        );
        assert_eq!(run.tables[1].source_table, "child_orders");

        let child_rows = target_connection
            .execute(&QueryRequest::new(
                "SELECT id, account_id, amount FROM child_orders ORDER BY id",
            ))
            .expect("read back the migrated child rows");
        assert_eq!(child_rows.rows.len(), 3);

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn postgres_loose_csv_file_loads_into_a_new_table() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection: Arc<dyn Connection> = Arc::from(connect_postgres(uri)?);

        let dir = std::env::temp_dir().join(format!(
            "dbflux_transfer_live_import_file_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let path = dir.join("loose_events.csv");
        std::fs::write(&path, "id,label\n1,start\n2,stop\n").expect("write csv");

        let file = ImportFile::inspect(&path, FileFormat::Csv, Default::default())
            .expect("inspect the csv");
        let plan = ImportTablePlan {
            source_table: file.table_name(),
            target_schema: Some("public".to_string()),
            target_table: "loose_events".to_string(),
            mapping_mode: TableMappingMode::Create,
            column_overrides: None,
        };
        let options = ImportOptions {
            segment_size: 500,
            target_database: "postgres".to_string(),
            destructive_confirmed: false,
        };

        let outcome = run_file_import(
            &connection,
            &file,
            &plan,
            &options,
            &CancelToken::new(),
            |_, _| {},
        )
        .expect("the import runs");
        std::fs::remove_dir_all(&dir).ok();

        assert_eq!(
            outcome.tables[0].status,
            dbflux_transfer::TableTransferStatus::Completed { rows: 2 },
            "{:?}",
            outcome.tables[0].status
        );
        let stored = connection.execute(&QueryRequest::new(
            "SELECT id, label FROM public.loose_events ORDER BY id",
        ))?;
        assert_eq!(stored.rows.len(), 2);
        assert_eq!(stored.rows[1][1].as_display_string(), "stop");

        Ok(())
    })
}
