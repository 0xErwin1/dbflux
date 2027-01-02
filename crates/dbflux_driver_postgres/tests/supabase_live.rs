#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::result_large_err
)]

//! The Supabase identity against a running Supabase stack, over the direct
//! connection and over Supavisor in session mode.
//!
//! No container image provides both endpoints, so CI does not run this suite.
//! Start a local stack with the Supabase CLI (`[db.pooler]` enabled, with
//! `pool_mode = "session"`), then set both variables and run the ignored tests:
//!
//! - `DBFLUX_SUPABASE_DIRECT_URL`: the database, for example
//!   `postgresql://postgres:<password>@127.0.0.1:54322/postgres?sslmode=disable`
//! - `DBFLUX_SUPABASE_SESSION_URL`: the session pooler, for example
//!   `postgresql://postgres.pooler-dev:<password>@127.0.0.1:54329/postgres?sslmode=disable`
//!
//! A local stack serves no TLS, so the URLs declare `sslmode=disable`.

use dbflux_core::{
    Connection, ConnectionProfile, DbConfig, DbDriver, DbError, ExecutionContext, QueryRequest,
    Value,
};
use dbflux_driver_postgres::driver::SupabaseDriver;

const ENDPOINTS: [(&str, &str); 2] = [
    ("direct", "DBFLUX_SUPABASE_DIRECT_URL"),
    ("session", "DBFLUX_SUPABASE_SESSION_URL"),
];

fn endpoint_url(variable: &str) -> String {
    std::env::var(variable)
        .unwrap_or_else(|_| panic!("set {variable} to run the live Supabase suite"))
}

fn profile(uri: String) -> ConnectionProfile {
    ConnectionProfile::new(
        "live-supabase",
        DbConfig::Postgres {
            use_uri: true,
            uri: Some(uri),
            host: String::new(),
            port: 5432,
            user: String::new(),
            database: String::new(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    )
}

fn connect(uri: String) -> Result<Box<dyn Connection>, DbError> {
    SupabaseDriver::new().connect(&profile(uri))
}

fn scalar(connection: &dyn Connection, sql: &str) -> Result<Value, DbError> {
    let result = connection.execute(&QueryRequest::new(sql))?;
    Ok(result.rows[0][0].clone())
}

/// Runs `body` over each endpoint with a schema of its own, dropped again
/// whether or not the body succeeds.
fn with_each_endpoint(
    test: &str,
    body: impl Fn(&str, &dyn Connection, &str) -> Result<(), DbError>,
) -> Result<(), DbError> {
    for (endpoint, variable) in ENDPOINTS {
        let connection = connect(endpoint_url(variable))?;
        assert_eq!(connection.metadata().id, "supabase", "{endpoint}");
        let schema = format!("dbflux_live_{test}_{endpoint}_{}", std::process::id());

        connection.execute(&QueryRequest::new(format!("CREATE SCHEMA {schema}")))?;
        let outcome = body(endpoint, &*connection, &schema);
        connection.execute(&QueryRequest::new(format!("DROP SCHEMA {schema} CASCADE")))?;
        outcome?;
    }

    Ok(())
}

#[test]
#[ignore = "requires a running Supabase stack"]
fn supabase_live_runs_sql() -> Result<(), DbError> {
    with_each_endpoint("sql", |endpoint, connection, schema| {
        connection.ping()?;

        connection.execute(&QueryRequest::new(format!(
            "CREATE TABLE {schema}.notes (id int PRIMARY KEY, body text NOT NULL)"
        )))?;
        connection.execute(&QueryRequest::new(format!(
            "INSERT INTO {schema}.notes VALUES (1, 'first'), (2, 'second')"
        )))?;

        let result = connection.execute(&QueryRequest::new(format!(
            "SELECT body FROM {schema}.notes ORDER BY id"
        )))?;
        let bodies: Vec<_> = result.rows.iter().map(|row| row[0].clone()).collect();
        assert_eq!(
            bodies,
            [
                Value::Text("first".to_string()),
                Value::Text("second".to_string())
            ],
            "{endpoint}"
        );

        Ok(())
    })
}

#[test]
#[ignore = "requires a running Supabase stack"]
fn supabase_live_discovers_the_schema() -> Result<(), DbError> {
    with_each_endpoint("schema", |endpoint, connection, schema| {
        connection.execute(&QueryRequest::new(format!(
            "CREATE TABLE {schema}.notes (id int PRIMARY KEY, body text NOT NULL)"
        )))?;

        let snapshot = connection.schema()?;
        let relational = snapshot.as_relational().expect("a relational schema");
        let discovered = relational
            .schemas
            .iter()
            .find(|candidate| candidate.name == schema)
            .unwrap_or_else(|| panic!("{endpoint}: {schema} is listed"));
        assert!(
            discovered.tables.iter().any(|table| table.name == "notes"),
            "{endpoint}: the table is listed under its schema"
        );

        let table = connection.table_details("postgres", Some(schema), "notes")?;
        let columns = table.columns.as_ref().expect("columns are loaded");
        let shape: Vec<_> = columns
            .iter()
            .map(|column| (column.name.as_str(), column.is_primary_key))
            .collect();
        assert_eq!(shape, [("id", true), ("body", false)], "{endpoint}");

        Ok(())
    })
}

#[test]
#[ignore = "requires a running Supabase stack"]
fn supabase_live_keeps_session_state_between_requests() -> Result<(), DbError> {
    with_each_endpoint("session", |endpoint, connection, schema| {
        let backend = scalar(connection, "SELECT pg_backend_pid()")?;

        connection.execute(&QueryRequest::new(
            "CREATE TEMPORARY TABLE session_notes (body text)",
        ))?;
        connection.execute(&QueryRequest::new(
            "INSERT INTO session_notes VALUES ('kept')",
        ))?;
        assert_eq!(
            scalar(connection, "SELECT body FROM session_notes")?,
            Value::Text("kept".to_string()),
            "{endpoint}: a temporary table outlives its request"
        );

        connection.execute(&QueryRequest::new(
            "PREPARE kept_statement AS SELECT 'prepared'::text",
        ))?;
        assert_eq!(
            scalar(connection, "EXECUTE kept_statement")?,
            Value::Text("prepared".to_string()),
            "{endpoint}: a prepared statement outlives its request"
        );

        let selected = QueryRequest::new("SELECT current_schema()::text").with_execution_context(
            Some(ExecutionContext {
                schema: Some(schema.to_string()),
                ..Default::default()
            }),
        );
        assert_eq!(
            connection.execute(&selected)?.rows[0][0],
            Value::Text(schema.to_string()),
            "{endpoint}: the selected schema applies"
        );

        assert_eq!(
            scalar(connection, "SELECT pg_backend_pid()")?,
            backend,
            "{endpoint}: one server connection serves the whole session"
        );

        Ok(())
    })
}

#[test]
#[ignore = "requires a running Supabase stack"]
fn supabase_live_default_refuses_a_server_without_tls() {
    for (endpoint, variable) in ENDPOINTS {
        let url = endpoint_url(variable);
        let (without_sslmode, _) = url
            .split_once("?sslmode=disable")
            .expect("the local URL declares sslmode=disable and nothing else");

        let Err(error) = connect(without_sslmode.to_string()) else {
            panic!("{endpoint}: verify-full must not fall back to plaintext");
        };
        assert!(
            error.to_string().to_lowercase().contains("tls"),
            "{endpoint}: the refusal is about TLS: {error}"
        );
    }
}

#[test]
#[ignore = "requires a running Supabase stack"]
fn supabase_live_opens_another_database_of_a_uri() -> Result<(), DbError> {
    let driver = SupabaseDriver::new();

    for (endpoint, variable) in ENDPOINTS {
        let mut profile = profile(endpoint_url(variable));
        profile.config = driver
            .with_database(&profile.config, "template1")
            .expect("another database of the server");

        let connection = driver.connect(&profile)?;
        assert_eq!(
            scalar(&*connection, "SELECT current_database()::text")?,
            Value::Text("template1".to_string()),
            "{endpoint}"
        );
    }

    Ok(())
}
