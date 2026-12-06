#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::result_large_err
)]

//! The schema picked in the editor's context bar reaches the driver through
//! `QueryRequest::execution_context`. These tests pin that PostgreSQL resolves
//! unqualified names against it on every execution path, and that it behaves
//! like `USE` on MySQL: the schema is put first on the shared session's
//! `search_path` before each request that carries one, and is never restored.

use dbflux_core::{
    Connection, ConnectionProfile, DbConfig, DbDriver, DbError, ExecutionContext, QueryRequest,
    ReadOnlyEnforcement, Value,
};
use dbflux_driver_postgres::PostgresDriver;
use dbflux_test_support::containers;
use std::time::Duration;

fn connect_postgres(uri: String) -> Result<Box<dyn Connection>, DbError> {
    let driver = PostgresDriver::new();
    let profile = ConnectionProfile::new(
        "live-postgres-selected-schema",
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

fn in_schema(sql: &str, schema: &str) -> QueryRequest {
    QueryRequest::new(sql).with_execution_context(Some(ExecutionContext {
        schema: Some(schema.to_string()),
        ..ExecutionContext::default()
    }))
}

fn single_text(connection: &dyn Connection, request: &QueryRequest) -> Result<String, DbError> {
    let result = connection.execute(request)?;
    match result.rows.first().and_then(|row| row.first()) {
        Some(Value::Text(text)) => Ok(text.clone()),
        other => panic!("expected one text cell, got {other:?}"),
    }
}

fn session_search_path(connection: &dyn Connection) -> Result<String, DbError> {
    single_text(connection, &QueryRequest::new("SHOW search_path"))
}

fn create_fixture(connection: &dyn Connection) -> Result<(), DbError> {
    connection.execute(&QueryRequest::new(
        "CREATE SCHEMA app;
         CREATE TABLE app.widgets (name text);
         INSERT INTO app.widgets VALUES ('from app');
         CREATE TABLE public.widgets (name text);
         INSERT INTO public.widgets VALUES ('from public');
         CREATE SCHEMA \"Odd\"\"Schema\";
         CREATE TABLE \"Odd\"\"Schema\".widgets (name text);
         INSERT INTO \"Odd\"\"Schema\".widgets VALUES ('from odd');",
    ))?;
    Ok(())
}

#[test]
#[ignore = "requires Docker daemon"]
fn selected_schema_resolves_unqualified_names_on_every_execution_path() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection = connect_postgres(uri)?;
        create_fixture(connection.as_ref())?;

        let prepared = in_schema("SELECT name FROM widgets", "app");
        assert_eq!(single_text(connection.as_ref(), &prepared)?, "from app");

        let bounded = in_schema("SELECT name FROM widgets", "app").with_limit(10);
        assert_eq!(single_text(connection.as_ref(), &bounded)?, "from app");

        let read_only = in_schema("SELECT name FROM widgets", "app")
            .with_read_only(ReadOnlyEnforcement::Required);
        assert_eq!(single_text(connection.as_ref(), &read_only)?, "from app");

        let batch = connection.execute(&in_schema("SELECT 1; SELECT name FROM widgets", "app"))?;
        assert_eq!(
            batch
                .additional_results
                .last()
                .map(|result| result.rows.clone()),
            Some(vec![vec![Value::Text("from app".to_string())]]),
        );

        let quoted = in_schema("SELECT name FROM widgets", "Odd\"Schema");
        assert_eq!(single_text(connection.as_ref(), &quoted)?, "from odd");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn repeated_and_switched_selections_do_not_accumulate_on_the_path() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection = connect_postgres(uri)?;
        create_fixture(connection.as_ref())?;
        let base = session_search_path(connection.as_ref())?;

        connection.execute(&in_schema("SELECT 1", "app"))?;
        connection.execute(&in_schema("SELECT 1", "app"))?;
        assert_eq!(
            session_search_path(connection.as_ref())?,
            format!("app, {base}")
        );

        connection.execute(&in_schema("SELECT 1", "Odd\"Schema"))?;
        assert_eq!(
            session_search_path(connection.as_ref())?,
            format!("\"Odd\"\"Schema\", {base}")
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn a_request_without_a_schema_sends_nothing_extra() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection = connect_postgres(uri)?;
        create_fixture(connection.as_ref())?;

        connection.execute(&QueryRequest::new("SET search_path TO public"))?;

        assert_eq!(session_search_path(connection.as_ref())?, "public");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn a_search_path_set_by_the_script_applies_within_its_request() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection = connect_postgres(uri)?;
        create_fixture(connection.as_ref())?;

        let request = in_schema("SET search_path TO public; SELECT name FROM widgets", "app");
        let result = connection.execute(&request)?;
        let rows = result
            .additional_results
            .last()
            .map(|result| result.rows.clone())
            .unwrap_or_else(|| result.rows.clone());
        assert_eq!(rows, vec![vec![Value::Text("from public".to_string())]]);

        assert_eq!(session_search_path(connection.as_ref())?, "public");
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn a_selected_schema_does_not_block_a_later_isolation_level_change() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection = connect_postgres(uri)?;
        create_fixture(connection.as_ref())?;

        connection.execute(&in_schema("BEGIN", "app"))?;
        connection.execute(&in_schema(
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
            "app",
        ))?;
        connection.execute(&in_schema("COMMIT", "app"))?;
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn a_selected_schema_replaces_a_transaction_local_path_once_the_block_commits()
-> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection = connect_postgres(uri)?;
        create_fixture(connection.as_ref())?;
        let base = session_search_path(connection.as_ref())?;

        connection.execute(&QueryRequest::new("CREATE SCHEMA tenant"))?;
        // No request has selected a schema yet: the transaction-local path
        // must not be taken for the session's own path.
        connection.execute(&QueryRequest::new("BEGIN"))?;
        connection.execute(&QueryRequest::new("SET LOCAL search_path TO tenant"))?;
        connection.execute(&in_schema("SELECT 1", "app"))?;
        connection.execute(&QueryRequest::new("COMMIT"))?;

        assert_eq!(
            session_search_path(connection.as_ref())?,
            format!("app, {base}")
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn an_aborted_user_transaction_can_still_be_rolled_back_under_a_selected_schema()
-> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection = connect_postgres(uri)?;
        create_fixture(connection.as_ref())?;

        connection.execute(&in_schema("BEGIN", "app"))?;
        assert!(
            connection
                .execute(&in_schema("SELECT missing_column FROM widgets", "app"))
                .is_err()
        );
        connection.execute(&in_schema("ROLLBACK", "app"))?;

        assert_eq!(
            single_text(
                connection.as_ref(),
                &in_schema("SELECT name FROM widgets", "app")
            )?,
            "from app"
        );
        Ok(())
    })
}

#[test]
#[ignore = "requires Docker daemon"]
fn a_recovering_batch_does_not_run_without_its_selected_schema() -> Result<(), DbError> {
    containers::with_postgres_url(|uri| {
        let connection = connect_postgres(uri)?;
        create_fixture(connection.as_ref())?;

        connection.execute(&QueryRequest::new("BEGIN"))?;
        assert!(
            connection
                .execute(&QueryRequest::new("SELECT missing_column FROM widgets"))
                .is_err()
        );

        let batch = connection.execute(&in_schema(
            "ROLLBACK; UPDATE widgets SET name = 'changed'",
            "app",
        ));
        assert!(
            batch.is_err(),
            "a batch must not run once its schema could not be selected"
        );

        connection.execute(&QueryRequest::new("ROLLBACK"))?;
        assert_eq!(
            single_text(
                connection.as_ref(),
                &QueryRequest::new("SELECT name FROM public.widgets")
            )?,
            "from public"
        );
        assert_eq!(
            single_text(
                connection.as_ref(),
                &QueryRequest::new("SELECT name FROM app.widgets")
            )?,
            "from app"
        );
        Ok(())
    })
}
