#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::result_large_err
)]

use dbflux_core::{
    ConnectionProfile, ConstraintKind, DbConfig, DbDriver, DbError, DbKind, DescribeRequest,
    DiagnosticProbe, ExplainRequest, OrderByColumn, Pagination, QueryRequest, ReadOnlyEnforcement,
    RecordIdentity, RowDelete, RowInsert, RowPatch, SchemaLoadingStrategy, TableBrowseRequest,
    TableCountRequest, TableRef, TransactionStateNote, Value, WritePrivilege,
};
use dbflux_driver_mysql::MysqlDriver;
use dbflux_test_support::containers;
use mysql::prelude::Queryable;
use std::time::Duration;

fn connect_mysql(uri: String) -> Result<(Box<dyn dbflux_core::Connection>, MysqlDriver), DbError> {
    let driver = MysqlDriver::new(DbKind::MySQL);
    let profile = ConnectionProfile::new(
        "live-mysql",
        DbConfig::MySQL {
            use_uri: true,
            uri: Some(uri),
            host: String::new(),
            port: 3306,
            user: String::new(),
            database: None,
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );

    let connection =
        containers::retry_db_operation(Duration::from_secs(30), || -> Result<_, DbError> {
            let connection = driver.connect(&profile)?;
            connection.ping()?;
            Ok(connection)
        })?;

    Ok((connection, driver))
}

// ---------------------------------------------------------------------------
// Basic connectivity
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_live_diagnostic_probes_report_tls_and_privileges() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        match connection.diagnose_tls()? {
            DiagnosticProbe::Supported(tls) => {
                if tls.encrypted {
                    assert!(tls.version.is_some());
                }
            }
            DiagnosticProbe::NotSupported => panic!("TLS probe must be supported"),
        }

        match connection.diagnose_privileges()? {
            DiagnosticProbe::Supported(privileges) => {
                assert!(
                    privileges
                        .user
                        .as_deref()
                        .is_some_and(|user| !user.is_empty())
                );
                assert_eq!(privileges.write, WritePrivilege::Writable);
            }
            DiagnosticProbe::NotSupported => panic!("privilege probe must be supported"),
        }

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_live_connect_ping_query_and_schema() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        let result = connection.execute(&QueryRequest::new("SELECT 1 AS one"))?;
        assert_eq!(result.rows.len(), 1);

        assert_eq!(
            connection.schema_loading_strategy(),
            SchemaLoadingStrategy::LazyPerDatabase
        );

        let databases = connection.list_databases()?;
        assert!(!databases.is_empty());

        let schema = connection.schema()?;
        assert!(schema.is_relational());
        let _ = schema.databases();

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Schema introspection
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_fetch_dependents_lists_views_and_foreign_key_children() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;

        for statement in [
            "CREATE TABLE dep_parent (id INT PRIMARY KEY)",
            "CREATE TABLE dep_child (id INT, parent_id INT, FOREIGN KEY (parent_id) REFERENCES dep_parent(id))",
            "CREATE VIEW dep_parent_view AS SELECT id FROM dep_parent",
        ] {
            connection.execute(&QueryRequest::new(statement))?;
        }

        let dependents = connection.fetch_dependents("testdb", None, "dep_parent")?;

        assert_eq!(
            dependents,
            vec![
                dbflux_core::RelationRef {
                    kind: dbflux_core::RelationKind::View,
                    qualified_name: "testdb.dep_parent_view".to_string(),
                },
                dbflux_core::RelationRef {
                    kind: dbflux_core::RelationKind::ForeignKeyChild,
                    qualified_name: "testdb.dep_child".to_string(),
                },
            ]
        );
        Ok(())
    })
}

/// A database or table named like an injected statement is only a name: browsing
/// its indexes and switching to it must not run the statement planted in it.
#[test]
#[ignore = "requires Docker daemon"]
fn mysql_crafted_database_and_table_names_do_not_run_sql() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri.clone())?;

        let crafted_table = "zz`;CREATE TABLE testdb.injected_tbl (id INT)#";
        let crafted_database = "real`;CREATE TABLE testdb.injected_db (id INT)#";

        let mut setup =
            mysql::Conn::new(uri.as_str()).map_err(|e| DbError::query_failed(e.to_string()))?;
        for statement in [
            format!(
                "CREATE TABLE testdb.`{}` (id INT, KEY idx_id (id))",
                crafted_table.replace('`', "``")
            ),
            format!("CREATE DATABASE `{}`", crafted_database.replace('`', "``")),
        ] {
            setup
                .query_drop(statement)
                .map_err(|e| DbError::query_failed(e.to_string()))?;
        }

        let details = connection.table_details("testdb", None, crafted_table)?;
        assert_eq!(details.name, crafted_table);
        connection.set_active_database(Some(crafted_database))?;

        let injected: Vec<String> = setup
            .query("SHOW TABLES FROM testdb LIKE 'injected%'")
            .map_err(|e| DbError::query_failed(e.to_string()))?;
        assert!(injected.is_empty(), "planted statement ran: {injected:?}");
        Ok(())
    })
}

/// The text type MySQL uses for an untyped column holds a value longer than
/// `TEXT`'s 65,535-byte limit, in strict mode.
#[test]
#[ignore = "requires Docker daemon"]
fn mysql_text_column_type_holds_values_longer_than_text() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;
        let text_type = connection.dialect().text_column_type();
        connection.execute(&QueryRequest::new(
            "SET SESSION sql_mode = 'STRICT_ALL_TABLES'",
        ))?;
        connection.execute(&QueryRequest::new(format!(
            "CREATE TABLE long_text (v {text_type})"
        )))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO long_text (v) VALUES (REPEAT('x', 65536))",
        ))?;

        let length =
            connection.execute(&QueryRequest::new("SELECT CHAR_LENGTH(v) FROM long_text"))?;
        assert_eq!(length.rows, vec![vec![dbflux_core::Value::Int(65536)]]);
        Ok(())
    })
}

/// `generated_columns` names the stored and virtual generated columns, leaves
/// out expression defaults (`DEFAULT_GENERATED`), and an `INSERT` that omits
/// the generated columns replays.
#[test]
#[ignore = "requires Docker daemon"]
fn mysql_generated_columns_exclude_defaults_and_replay() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE gen_cols (
                id INT PRIMARY KEY,
                price INT NOT NULL,
                doubled INT GENERATED ALWAYS AS (price * 2) STORED,
                tripled INT GENERATED ALWAYS AS (price * 3) VIRTUAL,
                `123` INT GENERATED ALWAYS AS (price + 1) STORED,
                `0123` INT GENERATED ALWAYS AS (price + 2) STORED,
                label VARCHAR(40) DEFAULT (CONCAT('n', 1))
            )",
        ))?;

        let expected = vec![
            "doubled".to_string(),
            "tripled".to_string(),
            "123".to_string(),
            "0123".to_string(),
        ];
        assert_eq!(connection.generated_columns(None, "gen_cols")?, expected);
        assert_eq!(
            connection.generated_columns(Some("testdb"), "gen_cols")?,
            expected
        );

        connection.execute(&QueryRequest::new(
            "INSERT INTO gen_cols (id, price) VALUES (1, 5)",
        ))?;
        let replayed = connection.execute(&QueryRequest::new(
            "SELECT doubled, tripled, `123`, `0123` FROM gen_cols",
        ))?;
        assert_eq!(
            replayed.rows,
            vec![vec![
                Value::Int(10),
                Value::Int(15),
                Value::Int(6),
                Value::Int(7)
            ]]
        );

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_schema_introspection() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE test_users (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                email VARCHAR(255) UNIQUE,
                age INT DEFAULT 0
            )",
        ))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE test_orders (
                id INT AUTO_INCREMENT PRIMARY KEY,
                user_id INT NOT NULL,
                amount DECIMAL(10, 2) NOT NULL,
                FOREIGN KEY (user_id) REFERENCES test_users(id) ON DELETE CASCADE
            )",
        ))?;

        connection.execute(&QueryRequest::new(
            "CREATE INDEX idx_orders_user_id ON test_orders(user_id)",
        ))?;

        connection.execute(&QueryRequest::new(
            "CREATE VIEW test_user_view AS SELECT id, name FROM test_users",
        ))?;

        let db_schema = connection.schema_for_database("testdb")?;
        assert!(!db_schema.tables.is_empty());
        assert!(db_schema.tables.iter().any(|t| t.name == "test_users"));
        assert!(!db_schema.views.is_empty());
        assert!(db_schema.views.iter().any(|v| v.name == "test_user_view"));

        let table = connection.table_details("testdb", None, "test_users")?;
        assert_eq!(table.name, "test_users");

        let columns = table.columns.as_ref().expect("columns should be loaded");
        assert!(columns.len() >= 4);

        let id_col = columns.iter().find(|c| c.name == "id").expect("id column");
        assert!(id_col.is_primary_key);

        let name_col = columns
            .iter()
            .find(|c| c.name == "name")
            .expect("name column");
        assert!(!name_col.nullable);

        let indexes = table.indexes.as_ref().expect("indexes should be loaded");
        let idx_data = match indexes {
            dbflux_core::IndexData::Relational(v) => v,
            _ => panic!("expected relational index data"),
        };
        assert!(idx_data.iter().any(|i| i.is_primary));

        let view = connection.view_details("testdb", None, "test_user_view")?;
        assert_eq!(view.name, "test_user_view");

        let orders = connection.table_details("testdb", None, "test_orders")?;
        let fks = orders
            .foreign_keys
            .as_ref()
            .expect("foreign keys should be loaded");
        assert!(!fks.is_empty());
        assert_eq!(fks[0].referenced_table, "test_users");

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_57_table_details_load_without_check_constraints_table() -> Result<(), DbError> {
    containers::with_mysql_57_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE legacy_users (
                id INT AUTO_INCREMENT PRIMARY KEY,
                email VARCHAR(255) NOT NULL,
                age INT,
                CONSTRAINT uq_legacy_users_email UNIQUE (email),
                CONSTRAINT ck_legacy_users_age CHECK (age >= 0)
            )",
        ))?;

        let table = connection.table_details("testdb", None, "legacy_users")?;

        let columns = table.columns.as_ref().expect("columns should be loaded");
        assert_eq!(columns.len(), 3);

        let constraints = table
            .constraints
            .as_ref()
            .expect("constraints should be loaded");
        let unique = constraints
            .iter()
            .find(|constraint| constraint.name == "uq_legacy_users_email")
            .expect("unique constraint");
        assert_eq!(unique.kind, ConstraintKind::Unique);
        assert_eq!(unique.columns, vec!["email".to_string()]);
        assert_eq!(unique.check_clause, None);

        // MySQL 5.7 parses CHECK constraints but never stores them.
        assert!(
            constraints
                .iter()
                .all(|constraint| constraint.kind != ConstraintKind::Check)
        );

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_table_details_lists_functional_index_with_its_expression() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE functional_index_users (
                id INT AUTO_INCREMENT PRIMARY KEY,
                email VARCHAR(255) NOT NULL,
                INDEX idx_email_lower ((LOWER(email)))
            )",
        ))?;

        let table = connection.table_details("testdb", None, "functional_index_users")?;

        let indexes = table.indexes.as_ref().expect("indexes should be loaded");
        let index_data = match indexes {
            dbflux_core::IndexData::Relational(v) => v,
            _ => panic!("expected relational index data"),
        };

        let functional_index = index_data
            .iter()
            .find(|index| index.name == "idx_email_lower")
            .expect("functional index should be listed");

        assert_eq!(functional_index.columns.len(), 1);
        assert!(
            functional_index.columns[0].starts_with('(')
                && functional_index.columns[0].ends_with(')')
                && functional_index.columns[0].to_lowercase().contains("lower")
                && functional_index.columns[0].contains("email"),
            "expected parenthesised LOWER(email) expression, got {:?}",
            functional_index.columns[0]
        );

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// CRUD operations
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_crud_operations() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE crud_test (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                value INT DEFAULT 0
            )",
        ))?;

        let insert_result = connection.insert_row(&RowInsert::new(
            "crud_test".to_string(),
            None,
            vec!["name".to_string(), "value".to_string()],
            vec![Value::Text("alice".to_string()), Value::Int(42)],
        ))?;
        assert_eq!(insert_result.affected_rows, 1);

        let rows = connection
            .execute(&QueryRequest::new(
                "SELECT * FROM crud_test WHERE name = 'alice'",
            ))?
            .rows;
        assert_eq!(rows.len(), 1);

        let update_result = connection.update_row(&RowPatch::new(
            RecordIdentity::composite(
                vec!["name".to_string()],
                vec![Value::Text("alice".to_string())],
            ),
            "crud_test".to_string(),
            None,
            vec![("value".to_string(), Value::Int(99))],
        ))?;
        assert_eq!(update_result.affected_rows, 1);

        let rows = connection
            .execute(&QueryRequest::new(
                "SELECT value FROM crud_test WHERE name = 'alice'",
            ))?
            .rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], Value::Int(99));

        let delete_result = connection.delete_row(&RowDelete::new(
            RecordIdentity::composite(
                vec!["name".to_string()],
                vec![Value::Text("alice".to_string())],
            ),
            "crud_test".to_string(),
            None,
        ))?;
        assert_eq!(delete_result.affected_rows, 1);

        let rows = connection
            .execute(&QueryRequest::new("SELECT * FROM crud_test"))?
            .rows;
        assert!(rows.is_empty());

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Browse and count
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_browse_and_count() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE browse_test (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(50) NOT NULL
            )",
        ))?;

        for i in 1..=25 {
            connection.execute(&QueryRequest::new(format!(
                "INSERT INTO browse_test (name) VALUES ('item_{}')",
                i
            )))?;
        }

        let table_ref = TableRef::new("browse_test");

        let count = connection.count_table(&TableCountRequest::new(table_ref.clone()))?;
        assert_eq!(count, 25);

        let filtered_count = connection.count_table(
            &TableCountRequest::new(table_ref.clone()).with_filter("name LIKE 'item_1%'"),
        )?;
        assert!(filtered_count > 0);
        assert!(filtered_count < 25);

        let page1 = connection.browse_table(
            &TableBrowseRequest::new(table_ref.clone())
                .with_pagination(Pagination::Offset {
                    limit: 10,
                    offset: 0,
                })
                .with_order_by(vec![OrderByColumn::asc("id")]),
        )?;
        assert_eq!(page1.rows.len(), 10);

        let page2 = connection.browse_table(
            &TableBrowseRequest::new(table_ref.clone())
                .with_pagination(Pagination::Offset {
                    limit: 10,
                    offset: 10,
                })
                .with_order_by(vec![OrderByColumn::asc("id")]),
        )?;
        assert_eq!(page2.rows.len(), 10);
        assert_ne!(page1.rows[0], page2.rows[0]);

        let filtered = connection.browse_table(
            &TableBrowseRequest::new(table_ref)
                .with_filter("name = 'item_5'")
                .with_pagination(Pagination::Offset {
                    limit: 100,
                    offset: 0,
                }),
        )?;
        assert_eq!(filtered.rows.len(), 1);

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Explain and describe
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_explain() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE explain_test (id INT PRIMARY KEY, name TEXT)",
        ))?;

        let table_ref = TableRef::new("explain_test");
        let result = connection.explain(&ExplainRequest::new(table_ref))?;
        assert!(!result.rows.is_empty() || result.text_body.is_some());

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_explain_refuses_a_second_statement_and_a_write_under_required_read_only()
-> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE explain_guard (id INT PRIMARY KEY)",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO explain_guard VALUES (1), (2)",
        ))?;
        let rows_left = || -> Result<Value, DbError> {
            Ok(connection
                .execute(&QueryRequest::new("SELECT COUNT(*) FROM explain_guard"))?
                .rows[0][0]
                .clone())
        };

        for read_only in [
            dbflux_core::ReadOnlyEnforcement::None,
            dbflux_core::ReadOnlyEnforcement::Required,
        ] {
            let stacked = connection.explain(
                &ExplainRequest::new(TableRef::new("explain_guard"))
                    .with_query("SELECT 1; DELETE FROM explain_guard")
                    .with_read_only(read_only),
            );
            assert!(stacked.is_err(), "{read_only:?}: {stacked:?}");
            assert_eq!(rows_left()?, Value::Int(2));
        }

        let write = connection.explain(
            &ExplainRequest::new(TableRef::new("explain_guard"))
                .with_query("DELETE FROM explain_guard")
                .with_read_only(dbflux_core::ReadOnlyEnforcement::Required),
        );
        assert!(
            write.is_err(),
            "a write is not explained under required read-only: {write:?}"
        );
        assert_eq!(rows_left()?, Value::Int(2));

        let read = connection.explain(
            &ExplainRequest::new(TableRef::new("explain_guard"))
                .with_query("SELECT id FROM explain_guard")
                .with_read_only(dbflux_core::ReadOnlyEnforcement::Required),
        )?;
        assert!(!read.rows.is_empty() || read.text_body.is_some());
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_plan_is_structured_and_never_runs_the_statement() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE plan_test (id INT PRIMARY KEY, name VARCHAR(20), KEY idx_name (name))",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO plan_test (id, name) VALUES (1, 'kept')",
        ))?;

        let plan = connection.query_plan(&dbflux_core::QueryPlanRequest::new(
            "SELECT * FROM plan_test WHERE name = 'kept'",
        ))?;
        assert_eq!(plan.raw_format, dbflux_core::PlanFormat::Json);
        assert_eq!(plan.roots.len(), 1);
        let table = &plan.roots[0].children[0];
        assert_eq!(table.relation.as_deref(), Some("plan_test"));
        assert_eq!(table.index.as_deref(), Some("idx_name"));
        assert!(plan.roots[0].estimated_total_cost.is_some());

        connection.query_plan(&dbflux_core::QueryPlanRequest::new(
            "DELETE FROM plan_test WHERE id = 1",
        ))?;
        let remaining = connection.execute(&QueryRequest::new("SELECT count(*) FROM plan_test"))?;
        assert_eq!(remaining.rows[0][0], Value::Int(1));

        let multiple =
            connection.query_plan(&dbflux_core::QueryPlanRequest::new("SELECT 1; SELECT 2"));
        assert!(multiple.is_err());

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_plan_never_runs_a_writing_stored_function() -> Result<(), DbError> {
    // MySQL 5.7 runs a stored function found in a derived table while explaining.
    containers::with_mysql_57_url(|uri| {
        let (connection, _) = connect_mysql(uri.clone())?;
        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new("CREATE TABLE fn_t1 (a INT)"))?;
        connection.execute(&QueryRequest::new("CREATE TABLE fn_t2 (b INT)"))?;
        connection.execute(&QueryRequest::new("INSERT INTO fn_t1 VALUES (1)"))?;

        // The driver's statement splitter cannot create a function with a body.
        let setup_opts = mysql::Opts::from_url(&uri)
            .map_err(|e| DbError::query_failed(format!("setup options invalid: {e}")))?;
        let mut setup = mysql::Conn::new(setup_opts)
            .map_err(|e| DbError::query_failed(format!("setup connect failed: {e}")))?;
        setup
            .query_drop("SET GLOBAL log_bin_trust_function_creators = 1")
            .map_err(|e| DbError::query_failed(format!("setup failed: {e}")))?;
        setup
            .query_drop("USE testdb")
            .map_err(|e| DbError::query_failed(format!("setup failed: {e}")))?;
        setup
            .query_drop(
                "CREATE FUNCTION fn_writer(i INT) RETURNS INT DETERMINISTIC MODIFIES SQL DATA \
                 BEGIN INSERT INTO fn_t2 VALUES (i); RETURN i; END",
            )
            .map_err(|e| DbError::query_failed(format!("function setup failed: {e}")))?;

        let outcome = connection.query_plan(&dbflux_core::QueryPlanRequest::new(
            "SELECT * FROM fn_t1 AS a1, (SELECT fn_writer(5)) AS a2",
        ));
        let written = connection.execute(&QueryRequest::new("SELECT COUNT(*) FROM fn_t2"))?;
        assert_eq!(written.rows[0][0], Value::Int(0), "the function ran");
        assert!(
            outcome.is_err(),
            "a plan that would run a writing function must be refused, got {outcome:?}"
        );

        let plan = connection.query_plan(&dbflux_core::QueryPlanRequest::new(
            "INSERT INTO fn_t1 VALUES (2)",
        ))?;
        assert!(!plan.roots.is_empty());
        let rows = connection.execute(&QueryRequest::new("SELECT COUNT(*) FROM fn_t1"))?;
        assert_eq!(rows.rows[0][0], Value::Int(1));

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_plan_works_when_the_session_uses_json_format_version_2() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE plan_v2 (id INT PRIMARY KEY, name VARCHAR(20))",
        ))?;
        connection.execute(&QueryRequest::new(
            "SET SESSION explain_json_format_version = 2",
        ))?;

        let plan = connection.query_plan(&dbflux_core::QueryPlanRequest::new(
            "SELECT * FROM plan_v2 WHERE id = 1",
        ))?;
        assert!(!plan.roots.is_empty());
        assert!(plan.raw.contains("query_block"), "{}", plan.raw);

        let version = connection.execute(&QueryRequest::new(
            "SELECT CAST(@@session.explain_json_format_version AS CHAR)",
        ))?;
        assert_eq!(version.rows[0][0], Value::Int(2));

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_analyzed_plan_reports_actuals() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE analyze_test (id INT PRIMARY KEY, name VARCHAR(20), KEY idx_name (name))",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO analyze_test VALUES (1, 'a'), (2, 'b'), (3, 'b'), (4, 'c')",
        ))?;

        let plan = connection.query_plan(&dbflux_core::QueryPlanRequest::analyzed(
            "SELECT * FROM analyze_test WHERE name = 'b'",
        ))?;

        assert_eq!(plan.raw_format, dbflux_core::PlanFormat::Text);
        assert!(plan.execution_time.is_some());

        let lookup = plan
            .roots
            .iter()
            .find_map(|root| find_node(root, "analyze_test"))
            .expect("a node reads analyze_test");
        assert_eq!(lookup.actual_rows, Some(2.0));
        assert_eq!(lookup.actual_loops, Some(1));
        assert!(lookup.actual_startup_time.is_some());
        assert!(lookup.actual_total_time.is_some());
        assert!(lookup.estimated_rows.is_some());
        assert_eq!(lookup.index.as_deref(), Some("idx_name"));

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_analyze_ignores_a_json_session_explain_format() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE analyze_format (id INT PRIMARY KEY)",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO analyze_format VALUES (1), (2)",
        ))?;
        connection.execute(&QueryRequest::new("SET SESSION explain_format = JSON"))?;

        let plan = connection.query_plan(&dbflux_core::QueryPlanRequest::analyzed(
            "SELECT * FROM analyze_format",
        ))?;

        let scan = plan
            .roots
            .iter()
            .find_map(|root| find_node(root, "analyze_format"))
            .expect("a node reads analyze_format");
        assert_eq!(scan.actual_rows, Some(2.0));
        assert!(scan.estimated_total_cost.is_some());

        Ok(())
    })
}

fn find_node<'plan>(
    node: &'plan dbflux_core::PlanNode,
    relation: &str,
) -> Option<&'plan dbflux_core::PlanNode> {
    if node.relation.as_deref() == Some(relation) {
        return Some(node);
    }

    node.children
        .iter()
        .find_map(|child| find_node(child, relation))
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_analyze_refuses_a_write_and_leaves_the_row_unchanged() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE analyze_guard (id INT PRIMARY KEY, name VARCHAR(20))",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO analyze_guard VALUES (1, 'kept')",
        ))?;

        for statement in [
            "UPDATE analyze_guard SET name = 'changed' WHERE id = 1",
            "DELETE FROM analyze_guard",
            "WITH gone AS (SELECT 1) DELETE FROM analyze_guard",
        ] {
            let error = connection
                .query_plan(&dbflux_core::QueryPlanRequest::analyzed(statement))
                .expect_err("a write is refused");
            assert_eq!(
                error.to_string(),
                "Analyze is only available for read statements; this statement is not a plain read, so only the estimate can run.",
                "{statement}"
            );
        }

        let rows = connection.execute(&QueryRequest::new("SELECT name FROM analyze_guard"))?;
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(rows.rows[0][0], Value::Text("kept".to_string()));

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_analyze_cannot_leave_a_write_behind_through_a_stored_function() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri.clone())?;

        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE side_effects (n INT) ENGINE=InnoDB",
        ))?;
        // The driver's statement splitter cannot create a compound-body
        // function, so setup uses the text protocol.
        let setup_opts = mysql::Opts::from_url(&uri)
            .map_err(|e| DbError::query_failed(format!("setup options invalid: {e}")))?;
        let mut setup = mysql::Conn::new(setup_opts)
            .map_err(|e| DbError::query_failed(format!("setup connect failed: {e}")))?;
        setup
            .query_drop("SET GLOBAL log_bin_trust_function_creators = 1")
            .map_err(|e| DbError::query_failed(format!("setup failed: {e}")))?;
        setup
            .query_drop(
                "CREATE FUNCTION write_side_effect() RETURNS INT NOT DETERMINISTIC MODIFIES SQL DATA \
                 BEGIN INSERT INTO side_effects VALUES (1); RETURN 1; END",
            )
            .map_err(|e| DbError::query_failed(format!("function setup failed: {e}")))?;

        // Control: the classifier sees a plain SELECT, and without the
        // read-only transaction the function does write.
        connection.execute(&QueryRequest::new("SELECT write_side_effect()"))?;
        let control =
            connection.execute(&QueryRequest::new("SELECT count(*) FROM side_effects"))?;
        assert_eq!(control.rows[0][0], Value::Int(1));
        connection.execute(&QueryRequest::new("DELETE FROM side_effects"))?;

        let outcome = connection.query_plan(&dbflux_core::QueryPlanRequest::analyzed(
            "SELECT write_side_effect()",
        ));
        let error = outcome.expect_err("the server refuses the write");
        assert!(
            error.to_string().to_lowercase().contains("read only"),
            "refused by the read-only transaction: {error}"
        );

        let after = connection.execute(&QueryRequest::new("SELECT count(*) FROM side_effects"))?;
        assert_eq!(after.rows[0][0], Value::Int(0));

        connection.execute(&QueryRequest::new("INSERT INTO side_effects VALUES (2)"))?;

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_analyze_inside_an_open_transaction_is_refused_and_keeps_it() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE analyze_tx (n INT) ENGINE=InnoDB",
        ))?;
        connection.execute(&QueryRequest::new("START TRANSACTION"))?;
        connection.execute(&QueryRequest::new("INSERT INTO analyze_tx VALUES (1)"))?;

        let error = connection
            .query_plan(&dbflux_core::QueryPlanRequest::analyzed(
                "SELECT * FROM analyze_tx",
            ))
            .expect_err("analyze is refused inside an open transaction");
        assert!(
            error
                .to_string()
                .contains("cannot run inside an open transaction"),
            "{error}"
        );

        let own = connection.execute(&QueryRequest::new("SELECT count(*) FROM analyze_tx"))?;
        assert_eq!(
            own.rows[0][0],
            Value::Int(1),
            "the open transaction survived"
        );

        connection.execute(&QueryRequest::new("ROLLBACK"))?;
        let after = connection.execute(&QueryRequest::new("SELECT count(*) FROM analyze_tx"))?;
        assert_eq!(after.rows[0][0], Value::Int(0));

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_describe_table() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE describe_test (
                id INT PRIMARY KEY,
                name VARCHAR(100) NOT NULL,
                active BOOLEAN DEFAULT TRUE
            )",
        ))?;

        let table_ref = TableRef::new("describe_test");
        let result = connection.describe_table(&DescribeRequest::new(table_ref))?;
        assert!(result.rows.len() >= 3);

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Active database switching
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_set_active_database() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;
        let active = connection.active_database();
        assert_eq!(active.as_deref(), Some("testdb"));

        connection.execute(&QueryRequest::new("CREATE DATABASE IF NOT EXISTS testdb2"))?;
        connection.set_active_database(Some("testdb2"))?;
        let active = connection.active_database();
        assert_eq!(active.as_deref(), Some("testdb2"));

        connection.set_active_database(Some("testdb"))?;
        let active = connection.active_database();
        assert_eq!(active.as_deref(), Some("testdb"));

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Query cancellation
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_cancel_query() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        let cancel_handle = connection.cancel_handle();
        let cancel_result = cancel_handle.cancel();
        assert!(cancel_result.is_ok());

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Code generators
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_code_generators() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE codegen_test (
                id INT AUTO_INCREMENT PRIMARY KEY,
                name VARCHAR(100) NOT NULL
            )",
        ))?;

        let generators = connection.code_generators();
        assert!(!generators.is_empty());

        let table = connection.table_details("testdb", None, "codegen_test")?;

        for generator in generators {
            let code = connection.generate_code(&generator.id, &table)?;
            assert!(
                !code.is_empty(),
                "generator '{}' returned empty code",
                generator.id
            );
        }

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Referential integrity toggle (data-transfer engine)
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_set_referential_integrity_disables_and_restores_fk_checks() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE parent_ri (id INT PRIMARY KEY)",
        ))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE child_ri (id INT PRIMARY KEY, parent_id INT, \
             FOREIGN KEY (parent_id) REFERENCES parent_ri(id))",
        ))?;

        let violates =
            connection.execute(&QueryRequest::new("INSERT INTO child_ri VALUES (1, 999)"));
        assert!(violates.is_err(), "FK violation must fail with RI enabled");

        connection.set_referential_integrity(false)?;
        connection.execute(&QueryRequest::new("INSERT INTO child_ri VALUES (1, 999)"))?;

        connection.set_referential_integrity(true)?;
        let still_violates =
            connection.execute(&QueryRequest::new("INSERT INTO child_ri VALUES (2, 998)"));
        assert!(
            still_violates.is_err(),
            "FK violation must fail again after RI is restored"
        );

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Transaction state after a failed execution
//
// MySQL rejects `START TRANSACTION` and `BEGIN` in the prepared-statement
// protocol the editor path uses (error 1295), so these tests open their
// transactions by turning `autocommit` off, which MySQL and MariaDB both accept
// there.
// ---------------------------------------------------------------------------

fn assert_transaction_note(error: &DbError, note: TransactionStateNote) {
    let hint = error
        .formatted()
        .and_then(|formatted| formatted.hint.as_deref());

    assert!(
        hint.is_some_and(|hint| hint.contains(note.message())),
        "expected {note:?} in the error hint, got {error:?}"
    );
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_failed_transaction_script_rolls_back_the_transaction_it_opened() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE tx_failed_script (id INT PRIMARY KEY)",
        ))?;

        let Err(error) = connection.execute(&QueryRequest::new(
            "SET autocommit = 0; \
             INSERT INTO tx_failed_script VALUES (1); \
             INSERT INTO tx_failed_script VALUES (1); \
             COMMIT;",
        )) else {
            panic!("the duplicate key must fail the script");
        };
        assert_transaction_note(&error, TransactionStateNote::RolledBack);

        let rows = connection
            .execute(&QueryRequest::new("SELECT id FROM tx_failed_script"))?
            .rows;
        assert!(rows.is_empty(), "the partial insert must be rolled back");

        connection.execute(&QueryRequest::new(
            "SET autocommit = 1; INSERT INTO tx_failed_script VALUES (2);",
        ))?;

        let rows = connection
            .execute(&QueryRequest::new("SELECT id FROM tx_failed_script"))?
            .rows;
        assert_eq!(rows, vec![vec![Value::Int(2)]]);

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_failed_statement_leaves_an_earlier_transaction_open() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE tx_earlier (id INT PRIMARY KEY)",
        ))?;

        connection.execute(&QueryRequest::new("SET autocommit = 0"))?;
        connection.execute(&QueryRequest::new("INSERT INTO tx_earlier VALUES (1)"))?;

        let Err(error) =
            connection.execute(&QueryRequest::new("INSERT INTO tx_earlier VALUES (1)"))
        else {
            panic!("the duplicate key must fail the statement");
        };
        assert_transaction_note(&error, TransactionStateNote::StillOpen);

        let rows = connection
            .execute(&QueryRequest::new("SELECT id FROM tx_earlier"))?
            .rows;
        assert_eq!(rows.len(), 1, "the earlier insert must still be visible");

        connection.execute(&QueryRequest::new("ROLLBACK"))?;

        let rows = connection
            .execute(&QueryRequest::new("SELECT id FROM tx_earlier"))?
            .rows;
        assert!(
            rows.is_empty(),
            "ROLLBACK must discard the earlier insert, proving the transaction stayed open"
        );

        Ok(())
    })
}

fn assert_explicit_transaction_statement_opens_a_transaction(
    connection: &dyn dbflux_core::Connection,
    statement: &str,
    table: &str,
) -> Result<(), DbError> {
    connection.execute(&QueryRequest::new(format!(
        "CREATE TABLE {table} (id INT PRIMARY KEY)"
    )))?;

    connection.execute(&QueryRequest::new(statement))?;
    connection.execute(&QueryRequest::new(format!(
        "INSERT INTO {table} VALUES (1)"
    )))?;
    connection.execute(&QueryRequest::new("ROLLBACK"))?;

    let rows = connection
        .execute(&QueryRequest::new(format!("SELECT id FROM {table}")))?
        .rows;
    assert!(
        rows.is_empty(),
        "ROLLBACK must discard the insert, proving `{statement}` opened a transaction"
    );

    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_start_transaction_statement_opens_a_transaction() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;

        assert_explicit_transaction_statement_opens_a_transaction(
            connection.as_ref(),
            "START TRANSACTION",
            "tx_start_transaction",
        )
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_begin_statement_opens_a_transaction() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;

        assert_explicit_transaction_statement_opens_a_transaction(
            connection.as_ref(),
            "BEGIN",
            "tx_begin",
        )
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_script_starting_with_start_transaction_rolls_back_and_commits() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE tx_script (id INT PRIMARY KEY)",
        ))?;

        connection.execute(&QueryRequest::new(
            "START TRANSACTION; INSERT INTO tx_script VALUES (1); ROLLBACK;",
        ))?;
        let rows = connection
            .execute(&QueryRequest::new("SELECT id FROM tx_script"))?
            .rows;
        assert!(rows.is_empty(), "the rolled-back script must leave no row");

        connection.execute(&QueryRequest::new(
            "START TRANSACTION; INSERT INTO tx_script VALUES (2); COMMIT;",
        ))?;
        let rows = connection
            .execute(&QueryRequest::new("SELECT id FROM tx_script"))?
            .rows;
        assert_eq!(rows, vec![vec![Value::Int(2)]]);

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_bounded_script_starting_with_start_transaction_succeeds() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE tx_bounded_script (id INT PRIMARY KEY)",
        ))?;

        let result = connection.execute(
            &QueryRequest::new(
                "START TRANSACTION; INSERT INTO tx_bounded_script VALUES (1), (2); \
                 SELECT id FROM tx_bounded_script ORDER BY id; ROLLBACK;",
            )
            .with_limit(1),
        )?;
        assert_eq!(result.additional_results.len(), 3);
        assert_eq!(result.additional_results[0].affected_rows, Some(2));
        assert_eq!(result.additional_results[1].rows, vec![vec![Value::Int(1)]]);
        assert!(result.additional_results[1].rows_truncated());

        let rows = connection
            .execute(&QueryRequest::new("SELECT id FROM tx_bounded_script"))?
            .rows;
        assert!(
            rows.is_empty(),
            "the bounded script's ROLLBACK must discard its rows"
        );

        connection.execute(&QueryRequest::new("BEGIN").with_limit(1))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO tx_bounded_script VALUES (3)",
        ))?;
        connection.execute(&QueryRequest::new("ROLLBACK"))?;
        let rows = connection
            .execute(&QueryRequest::new("SELECT id FROM tx_bounded_script"))?
            .rows;
        assert!(rows.is_empty(), "a bounded BEGIN must open a transaction");

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_failed_script_rolls_back_the_transaction_start_transaction_opened() -> Result<(), DbError>
{
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE tx_failed_start (id INT PRIMARY KEY)",
        ))?;

        let Err(error) = connection.execute(&QueryRequest::new(
            "START TRANSACTION; \
             INSERT INTO tx_failed_start VALUES (1); \
             INSERT INTO tx_failed_start VALUES (1); \
             COMMIT;",
        )) else {
            panic!("the duplicate key must fail the script");
        };
        assert_transaction_note(&error, TransactionStateNote::RolledBack);

        let rows = connection
            .execute(&QueryRequest::new("SELECT id FROM tx_failed_start"))?
            .rows;
        assert!(rows.is_empty(), "the partial insert must be rolled back");

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_invalid_statement_still_returns_the_query_error() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        for request in [
            QueryRequest::new("SELEC 1"),
            QueryRequest::new("SELEC 1").with_limit(1),
        ] {
            let Err(error) = connection.execute(&request) else {
                panic!("an invalid statement must fail");
            };
            let DbError::QueryFailed(formatted) = &error else {
                panic!("expected a query error, got {error:?}");
            };
            assert_eq!(
                formatted.code.as_deref(),
                Some("1064"),
                "expected the server's syntax error, got {error:?}"
            );
        }

        Ok(())
    })
}

fn assert_no_truncation(result: &dbflux_core::QueryResult, expected_rows: usize) {
    assert_eq!(result.rows.len(), expected_rows);
    assert!(!result.rows_truncated());
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_safety_limit_below_exact_and_over_retains_and_flags() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE mysql_safety_limit (id INT PRIMARY KEY)",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO mysql_safety_limit (id) VALUES (1), (2), (3), (4), (5)",
        ))?;
        let query = "SELECT id FROM mysql_safety_limit ORDER BY id";
        assert_no_truncation(
            &connection.execute(&QueryRequest::new(query).with_limit(8))?,
            5,
        );
        assert_no_truncation(
            &connection.execute(&QueryRequest::new(query).with_limit(5))?,
            5,
        );
        let capped = connection.execute(&QueryRequest::new(query).with_limit(3))?;
        assert_eq!(capped.rows.len(), 3);
        assert_eq!(capped.rows[0][0], Value::Int(1));
        assert_eq!(capped.rows[2][0], Value::Int(3));
        assert!(capped.rows_truncated());
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_safety_zero_limit_retains_nothing_only_when_rows_exist() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE mysql_safety_zero (id INT PRIMARY KEY)",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO mysql_safety_zero (id) VALUES (1), (2), (3)",
        ))?;
        let nonempty = connection
            .execute(&QueryRequest::new("SELECT id FROM mysql_safety_zero").with_limit(0))?;
        assert!(nonempty.rows.is_empty());
        assert!(nonempty.rows_truncated());
        let empty = connection.execute(
            &QueryRequest::new("SELECT id FROM mysql_safety_zero WHERE id > 100").with_limit(0),
        )?;
        assert!(empty.rows.is_empty());
        assert!(!empty.rows_truncated());
        let insert = connection.execute(
            &QueryRequest::new("INSERT INTO mysql_safety_zero (id) VALUES (4)").with_limit(0),
        )?;
        assert_eq!(insert.affected_rows, Some(1));
        assert!(!insert.rows_truncated());
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_safety_explicit_none_limit_keeps_uncapped_behavior() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE mysql_safety_uncapped (id INT PRIMARY KEY)",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO mysql_safety_uncapped (id) VALUES (1), (2), (3), (4), (5), (6), (7)",
        ))?;

        let mut request = QueryRequest::new("SELECT id FROM mysql_safety_uncapped");
        request.limit = None;
        let result = connection.execute(&request)?;
        assert_no_truncation(&result, 7);

        let batch = connection.execute(&QueryRequest::new(
            "INSERT INTO mysql_safety_uncapped (id) VALUES (8); SELECT id FROM mysql_safety_uncapped",
        ))?;
        assert_eq!(batch.additional_results.len(), 1);
        assert_no_truncation(&batch.additional_results[0], 8);

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_safety_budget_spans_batch_and_later_mutations_execute() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE mysql_safety_batch (n INT PRIMARY KEY)",
        ))?;
        let result = connection.execute(&QueryRequest::new(
            "SELECT n FROM mysql_safety_batch; INSERT INTO mysql_safety_batch (n) VALUES (1), (2), (3), (4); SELECT n FROM mysql_safety_batch ORDER BY n; INSERT INTO mysql_safety_batch (n) VALUES (5); SELECT n FROM mysql_safety_batch ORDER BY n"
        ).with_limit(2))?;
        assert_no_truncation(&result, 0);
        assert_eq!(result.additional_results.len(), 4);
        assert_eq!(result.additional_results[0].affected_rows, Some(4));
        assert_eq!(result.additional_results[1].rows.len(), 2);
        assert!(result.additional_results[1].rows_truncated());
        assert_eq!(result.additional_results[2].affected_rows, Some(1));
        assert!(result.additional_results[3].rows.is_empty());
        assert!(result.additional_results[3].rows_truncated());
        let count = connection.execute(&QueryRequest::new(
            "SELECT COUNT(*) FROM mysql_safety_batch",
        ))?;
        assert_eq!(count.rows[0][0], Value::Int(5));
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_safety_call_server_result_sets_share_budget() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri.clone())?;

        connection.execute(&QueryRequest::new(
            "CREATE TABLE mysql_safety_call (n INT PRIMARY KEY)",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO mysql_safety_call (n) VALUES (1), (2), (3), (4), (5)",
        ))?;

        // The driver's statement splitter cannot create a multi-SELECT procedure;
        // setup and cleanup use the text protocol, while CALL uses the request API.
        let setup_opts = mysql::Opts::from_url(&uri)
            .map_err(|e| DbError::query_failed(format!("setup options invalid: {e}")))?;
        let mut setup = mysql::Conn::new(setup_opts)
            .map_err(|e| DbError::query_failed(format!("setup connect failed: {e}")))?;
        setup
            .query_drop(
                "CREATE PROCEDURE dbflux_safety_proc() \
                 BEGIN \
                 SELECT n FROM mysql_safety_call ORDER BY n; \
                 SELECT n + 100 FROM mysql_safety_call ORDER BY n; \
                 END",
            )
            .map_err(|e| DbError::query_failed(format!("procedure setup failed: {e}")))?;

        let call =
            connection.execute(&QueryRequest::new("CALL dbflux_safety_proc()").with_limit(3))?;
        assert_eq!(call.rows.len(), 3);
        assert_eq!(call.rows[2][0], Value::Int(3));
        assert!(call.rows_truncated());

        assert_eq!(call.additional_results.len(), 2);
        let second_set = &call.additional_results[0];
        assert!(second_set.rows.is_empty());
        assert!(
            second_set.rows_truncated(),
            "the second set's rows were omitted"
        );
        let completion = &call.additional_results[1];
        assert!(completion.columns.is_empty());
        assert_eq!(completion.affected_rows, Some(0));
        assert!(!completion.rows_truncated());

        setup
            .query_drop("DROP PROCEDURE dbflux_safety_proc")
            .map_err(|e| DbError::query_failed(format!("procedure cleanup failed: {e}")))?;

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_safety_late_stream_error_propagates_after_cap_reached() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE mysql_safety_late (g INT PRIMARY KEY)",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO mysql_safety_late (g) VALUES (1), (2), (3), (4), (5)",
        ))?;
        let result = connection.execute(&QueryRequest::new(
            "SELECT g, CAST(CASE WHEN g = 3 THEN 'not-json' ELSE '[]' END AS JSON) AS j FROM mysql_safety_late ORDER BY g"
        ).with_limit(2));
        match result {
            Err(DbError::QueryFailed(formatted)) => assert!(
                formatted
                    .to_display_string()
                    .to_lowercase()
                    .contains("json")
            ),
            Err(other) => panic!("unexpected error kind: {other:?}"),
            Ok(result) => panic!("the cap must not hide the late stream error, got {result:?}"),
        }
        assert_eq!(
            connection
                .execute(&QueryRequest::new("SELECT 1"))?
                .rows
                .len(),
            1
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_query_safety_statement_timeout_rejected_before_execution() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE mysql_safety_timeout (n INT PRIMARY KEY)",
        ))?;
        let mut request = QueryRequest::new("INSERT INTO mysql_safety_timeout (n) VALUES (1)");
        request.statement_timeout = Some(Duration::from_secs(5));
        match connection.execute(&request) {
            Err(DbError::NotSupported(reason)) => {
                assert!(reason.to_lowercase().contains("timeout"))
            }
            Err(other) => panic!("unexpected error kind: {other:?}"),
            Ok(result) => panic!("requested deadline must be rejected, got {result:?}"),
        }
        let count = connection.execute(&QueryRequest::new(
            "SELECT COUNT(*) FROM mysql_safety_timeout",
        ))?;
        assert_eq!(count.rows[0][0], Value::Int(0));
        assert_eq!(
            connection
                .execute(&QueryRequest::new("SELECT 1"))?
                .rows
                .len(),
            1
        );
        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Read-only enforcement
// ---------------------------------------------------------------------------

fn read_only_request(sql: &str) -> QueryRequest {
    QueryRequest::new(sql).with_read_only(ReadOnlyEnforcement::Required)
}

fn read_only_fixture(connection: &dyn dbflux_core::Connection) -> Result<(), DbError> {
    connection.execute(&QueryRequest::new(
        "CREATE DATABASE IF NOT EXISTS read_only_db",
    ))?;
    connection.execute(&QueryRequest::new("USE read_only_db"))?;
    connection.execute(&QueryRequest::new("DROP TABLE IF EXISTS read_only_items"))?;
    connection.execute(&QueryRequest::new(
        "CREATE TABLE read_only_items (id INT PRIMARY KEY)",
    ))?;
    connection.execute(&QueryRequest::new("INSERT INTO read_only_items VALUES (1)"))?;
    Ok(())
}

fn read_only_item_count(connection: &dyn dbflux_core::Connection) -> Result<usize, DbError> {
    let result = connection.execute(&QueryRequest::new("SELECT id FROM read_only_items"))?;
    Ok(result.rows.len())
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_read_only_requests_cannot_write() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        read_only_fixture(connection.as_ref())?;

        for sql in [
            "WITH doomed AS (SELECT id FROM read_only_items) \
             DELETE FROM read_only_items WHERE id IN (SELECT id FROM doomed)",
            "EXPLAIN ANALYZE DELETE FROM read_only_items",
            "SELECT 1; DELETE FROM read_only_items",
        ] {
            let outcome = connection.execute(&read_only_request(sql));
            assert!(outcome.is_err(), "{sql} must fail, got {outcome:?}");
            assert_eq!(read_only_item_count(connection.as_ref())?, 1, "{sql}");
        }

        let error = connection
            .execute(&read_only_request("DELETE FROM read_only_items"))
            .expect_err("a plain DELETE is refused before it reaches the transaction");
        assert!(matches!(error, DbError::NotSupported(_)), "{error}");

        let error = connection
            .execute(&read_only_request(
                "WITH doomed AS (SELECT id FROM read_only_items) \
                 DELETE FROM read_only_items WHERE id IN (SELECT id FROM doomed)",
            ))
            .expect_err("a CTE DELETE fails inside the read-only transaction");
        assert!(
            error.to_string().contains("READ ONLY transaction"),
            "expected the server's read-only error, got {error}"
        );

        let hidden = connection.execute(&read_only_request(
            "/*!CREATE TABLE read_only_stolen AS*/ SELECT * FROM read_only_items",
        ));
        assert!(
            matches!(hidden, Err(DbError::NotSupported(_))),
            "{hidden:?}"
        );
        let stolen = connection.execute(&QueryRequest::new(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = 'read_only_stolen'",
        ))?;
        assert_eq!(
            stolen.rows[0][0],
            Value::Int(0),
            "the hidden DDL must not run"
        );

        let refused = connection.execute(&read_only_request("COMMIT; DELETE FROM read_only_items"));
        assert!(
            matches!(refused, Err(DbError::NotSupported(_))),
            "{refused:?}"
        );
        assert_eq!(read_only_item_count(connection.as_ref())?, 1);

        let read = connection.execute(&read_only_request(
            "SELECT id FROM read_only_items; SELECT 2 AS two",
        ))?;
        assert_eq!(read.rows.len(), 1);
        assert_eq!(read.additional_results.len(), 1);

        connection.execute(&QueryRequest::new("DELETE FROM read_only_items"))?;
        assert_eq!(read_only_item_count(connection.as_ref())?, 0);

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_read_only_requests_are_refused_inside_an_open_transaction() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        read_only_fixture(connection.as_ref())?;

        connection.execute(&QueryRequest::new("START TRANSACTION"))?;
        connection.execute(&QueryRequest::new("DELETE FROM read_only_items"))?;

        let refused = connection.execute(&read_only_request("SELECT 1"));
        assert!(
            matches!(refused, Err(DbError::NotSupported(_))),
            "{refused:?}"
        );

        connection.execute(&QueryRequest::new("ROLLBACK"))?;
        assert_eq!(read_only_item_count(connection.as_ref())?, 1);

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_read_only_requests_are_refused_when_transaction_instrumentation_is_off()
-> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        read_only_fixture(connection.as_ref())?;
        connection.execute(&QueryRequest::new(
            "UPDATE performance_schema.setup_consumers SET ENABLED = 'NO' \
             WHERE NAME = 'events_transactions_current'",
        ))?;

        connection.execute(&QueryRequest::new("START TRANSACTION"))?;
        connection.execute(&QueryRequest::new("DELETE FROM read_only_items"))?;

        let refused = connection.execute(&read_only_request("SELECT 1"));
        assert!(
            matches!(refused, Err(DbError::NotSupported(_))),
            "{refused:?}"
        );

        connection.execute(&QueryRequest::new("ROLLBACK"))?;
        assert_eq!(
            read_only_item_count(connection.as_ref())?,
            1,
            "the user's transaction must not have been committed"
        );

        connection.execute(&QueryRequest::new("SET autocommit = 0"))?;
        connection.execute(&QueryRequest::new("DELETE FROM read_only_items"))?;
        let refused = connection.execute(&read_only_request("SELECT 1"));
        assert!(
            matches!(refused, Err(DbError::NotSupported(_))),
            "{refused:?}"
        );
        connection.execute(&QueryRequest::new("ROLLBACK"))?;
        connection.execute(&QueryRequest::new("SET autocommit = 1"))?;
        assert_eq!(
            read_only_item_count(connection.as_ref())?,
            1,
            "an implicit autocommit = 0 transaction must not have been committed"
        );

        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_read_only_requests_are_refused_while_table_locks_may_be_held() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        read_only_fixture(connection.as_ref())?;
        connection.execute(&QueryRequest::new(
            "CREATE TABLE read_only_other (id INT PRIMARY KEY)",
        ))?;

        connection.execute(&QueryRequest::new("LOCK TABLES read_only_items READ"))?;

        let refused = connection.execute(&read_only_request("SELECT id FROM read_only_items"));
        assert!(
            matches!(refused, Err(DbError::NotSupported(_))),
            "{refused:?}"
        );

        let outside_lock = connection.execute(&QueryRequest::new("SELECT id FROM read_only_other"));
        assert!(
            outside_lock.is_err(),
            "LOCK TABLES must still be in effect, got {outside_lock:?}"
        );

        connection.execute(&QueryRequest::new("UNLOCK TABLES"))?;
        let read = connection.execute(&read_only_request("SELECT id FROM read_only_items"))?;
        assert_eq!(read.rows.len(), 1);

        Ok(())
    })
}

// ---------------------------------------------------------------------------
// Exact numeric precision
// ---------------------------------------------------------------------------

#[test]
#[ignore = "requires Docker daemon"]
fn mysql_decimal_values_keep_exact_precision() -> Result<(), DbError> {
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;

        let result = connection.execute(&QueryRequest::new(
            "SELECT CAST('12345678901234567.89' AS DECIMAL(20,2)) AS money, \
                    CAST('99999999999999999999' AS DECIMAL(20,0)) AS wide_integer, \
                    CAST('1123.40' AS DECIMAL(10,2)) AS trailing_zero, \
                    CAST('0.0001' AS DECIMAL(10,4)) AS small",
        ))?;

        let row = &result.rows[0];
        assert_eq!(row[0], Value::Decimal("12345678901234567.89".to_string()));
        assert_eq!(row[1], Value::Decimal("99999999999999999999".to_string()));
        assert_eq!(row[2], Value::Decimal("1123.40".to_string()));
        assert_eq!(row[3], Value::Decimal("0.0001".to_string()));

        Ok(())
    })
}

/// A DDL `DEFAULT` rendered by the dialect for a non-ASCII text that also
/// needs the hex path (it holds a quote and a backslash) is stored exactly,
/// in a `latin1` column as well as a `utf8mb4` one.
#[test]
#[ignore = "requires Docker daemon"]
fn mysql_ddl_default_with_hex_literal_round_trips_through_latin1_and_utf8mb4() -> Result<(), DbError>
{
    containers::with_mysql_url(|uri| {
        let (connection, _) = connect_mysql(uri)?;
        connection.set_active_database(Some("testdb"))?;

        let input = "é'\\ü";
        let literal = connection
            .dialect()
            .value_to_literal(&Value::Text(input.to_string()));
        assert!(
            literal.starts_with("_utf8mb4 X'"),
            "the input must take the hex branch, got {literal}"
        );

        connection.execute(&QueryRequest::new(format!(
            "CREATE TABLE hex_default_roundtrip (\
             id INT PRIMARY KEY, \
             latin1_value VARCHAR(32) CHARACTER SET latin1 DEFAULT ({literal}), \
             utf8_value VARCHAR(32) CHARACTER SET utf8mb4 DEFAULT ({literal}))"
        )))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO hex_default_roundtrip (id) VALUES (1)",
        ))?;

        // HEX() of the UTF-8 conversion avoids any client-side charset decoding.
        let result = connection.execute(&QueryRequest::new(
            "SELECT HEX(CONVERT(latin1_value USING utf8mb4)), HEX(utf8_value) \
             FROM hex_default_roundtrip WHERE id = 1",
        ))?;
        let expected_hex = hex::encode(input.as_bytes()).to_uppercase();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], Value::Text(expected_hex.clone()));
        assert_eq!(result.rows[0][1], Value::Text(expected_hex));

        let values = connection.execute(&QueryRequest::new(
            "SELECT latin1_value, utf8_value FROM hex_default_roundtrip WHERE id = 1",
        ))?;
        assert_eq!(values.rows[0][0], Value::Text(input.to_string()));
        assert_eq!(values.rows[0][1], Value::Text(input.to_string()));

        Ok(())
    })
}
