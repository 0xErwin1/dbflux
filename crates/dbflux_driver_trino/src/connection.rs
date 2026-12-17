use std::sync::Arc;
use std::time::{Duration, Instant};

use dbflux_core::{
    ActiveQuery, ColumnMeta, Connection, ConnectionExt, DatabaseInfo, DbError, DbKind,
    DbSchemaInfo, DocumentConnection, DriverMetadata, ExecutionClassification, FormattedError,
    KeyValueConnection, QueryCancelHandle, QueryGenerator, QueryHandle, QueryLanguage,
    QueryRequest, QueryResult, RelationalConnection, RelationalSchema, Row, SchemaLoadingStrategy,
    SchemaSnapshot, SqlDialect, TableInfo, Value,
};

use crate::dialect::TRINO_DIALECT;
use crate::driver::{METADATA, READ_ONLY_GENERATOR};
use crate::error_formatter::TrinoErrorFormatter;
use crate::introspection;
use crate::protocol::{
    CancelHandle, ProtocolClient, ProtocolError, StatementOptions, StatementResult,
};
use crate::types::{json_to_value, parse_trino_type, trino_type_to_column_kind};

const STATEMENT_TIMEOUT_PROPERTY: &str = "query_max_run_time";

pub struct TrinoConnection {
    client: Arc<ProtocolClient>,
}

impl TrinoConnection {
    pub(crate) fn new(client: ProtocolClient) -> Self {
        Self {
            client: Arc::new(client),
        }
    }

    pub(crate) fn validate_connection(&self) -> Result<(), ProtocolError> {
        self.client
            .execute("SELECT 1", &StatementOptions::default())
            .map(|_| ())
    }

    /// Runs `sql` and maps the outcome to a `QueryResult`. `catalog` applies to
    /// this statement only.
    ///
    /// This is for internal statements: nothing registers it, so user cancels
    /// never reach it.
    pub(crate) fn execute_sql(
        &self,
        sql: &str,
        options: StatementOptions,
    ) -> Result<QueryResult, DbError> {
        let started = Instant::now();
        let statement = self
            .client
            .execute(sql, &options)
            .map_err(|error| TrinoErrorFormatter::into_query_error(&error))?;
        Ok(query_result(statement, started.elapsed()))
    }

    /// Runs a user statement that cancels can reach, identified by `handle`.
    fn execute_user_sql(
        &self,
        sql: &str,
        options: StatementOptions,
        handle: &QueryHandle,
    ) -> Result<QueryResult, DbError> {
        let started = Instant::now();
        let statement = self
            .client
            .execute_tracked(sql, &options, handle)
            .map_err(|error| TrinoErrorFormatter::into_query_error(&error))?;
        Ok(query_result(statement, started.elapsed()))
    }

    fn execute_request(
        &self,
        request: &QueryRequest,
        handle: &QueryHandle,
    ) -> Result<QueryResult, DbError> {
        if !request.params.is_empty() {
            return Err(DbError::NotSupported(
                "Trino statements sent through the REST protocol do not support QueryRequest parameters"
                    .to_string(),
            ));
        }
        if request.read_only.is_required() {
            require_read_only_statement(&request.sql)?;
        }

        let options = StatementOptions {
            catalog: request.database.clone(),
            row_limit: request.limit.map(|limit| limit as usize),
            session_properties: request
                .statement_timeout
                .map(timeout_session_property)
                .into_iter()
                .collect(),
        };
        self.execute_user_sql(&request.sql, options, handle)
    }
}

/// Seconds the server may run a statement, rounded up to a whole second.
fn timeout_session_property(timeout: Duration) -> (String, String) {
    let seconds = timeout
        .as_secs()
        .saturating_add(u64::from(timeout.subsec_nanos() != 0))
        .max(1);
    (
        STATEMENT_TIMEOUT_PROPERTY.to_string(),
        format!("{seconds}s"),
    )
}

/// Trino has no per-request read-only switch, so a request that requires one
/// only runs when the shared SQL classifier rates the text as a read.
fn require_read_only_statement(sql: &str) -> Result<(), DbError> {
    let classification = dbflux_core::classify_query_for_language(&QueryLanguage::Sql, sql);
    if matches!(
        classification,
        ExecutionClassification::Metadata | ExecutionClassification::Read
    ) {
        return Ok(());
    }
    Err(DbError::NotSupported(
        "Trino cannot enforce read-only execution for this statement: it has no per-request \
         read-only mode and the statement is not a read. Nothing was sent to the server."
            .to_string(),
    ))
}

fn protocol_cancel_error(error: &ProtocolError) -> DbError {
    DbError::QueryFailed(TrinoErrorFormatter::format_protocol_error(error))
}

struct TrinoCancelHandle(CancelHandle);

impl QueryCancelHandle for TrinoCancelHandle {
    fn cancel(&self) -> Result<(), DbError> {
        self.0
            .cancel()
            .map_err(|error| protocol_cancel_error(&error))
    }

    fn is_cancelled(&self) -> bool {
        self.0.is_cancelled()
    }
}

impl Connection for TrinoConnection {
    fn metadata(&self) -> &DriverMetadata {
        &METADATA
    }

    fn ping(&self) -> Result<(), DbError> {
        self.validate_connection()
            .map_err(|error| TrinoErrorFormatter::into_connection_error(&error))
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    fn execute(&self, request: &QueryRequest) -> Result<QueryResult, DbError> {
        self.execute_request(request, &QueryHandle::new())
    }

    fn execute_with_handle(
        &self,
        request: &QueryRequest,
    ) -> Result<(QueryHandle, QueryResult), DbError> {
        let handle = QueryHandle::new();
        let result = self.execute_request(request, &handle)?;
        Ok((handle, result))
    }

    fn cancel(&self, handle: &QueryHandle) -> Result<(), DbError> {
        let was_running = self
            .client
            .cancel_statement(handle)
            .map_err(|error| protocol_cancel_error(&error))?;
        if was_running {
            Ok(())
        } else {
            Err(DbError::QueryFailed(
                "No matching active query to cancel".to_string().into(),
            ))
        }
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        TrinoCancelHandle(self.client.cancel_handle()).cancel()
    }

    fn active_query(&self) -> ActiveQuery {
        match self.client.latest_statement() {
            Some(handle) => ActiveQuery::Running(handle),
            None => ActiveQuery::Idle,
        }
    }

    fn cancel_if_running(&self, query: &QueryHandle) -> Result<(), DbError> {
        self.client
            .cancel_statement(query)
            .map(|_| ())
            .map_err(|error| protocol_cancel_error(&error))
    }

    fn cancel_handle(&self) -> Arc<dyn QueryCancelHandle> {
        Arc::new(TrinoCancelHandle(self.client.cancel_handle()))
    }

    fn schema_snapshot_authority(&self) -> dbflux_core::SchemaSnapshotAuthority {
        dbflux_core::SchemaSnapshotAuthority::EnumerationOnly
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        let databases = introspection::list_catalogs(self)?;
        Ok(SchemaSnapshot::relational(RelationalSchema {
            databases,
            current_database: self.client.catalog(),
            schemas: Vec::new(),
            tables: Vec::new(),
            views: Vec::new(),
        }))
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        introspection::list_catalogs(self)
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        introspection::schema_for_catalog(self, database)
    }

    fn table_details(
        &self,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        let schema = schema
            .map(str::to_string)
            .or_else(|| self.client.session().schema)
            .ok_or_else(|| {
                DbError::QueryFailed(FormattedError::new(
                    "Trino needs a schema to describe a table; none was given and the session has none",
                ))
            })?;
        introspection::table_details(self, database, &schema, table)
    }

    fn set_active_database(&self, database: Option<&str>) -> Result<(), DbError> {
        if let Some(catalog) = database {
            self.client.set_catalog(Some(catalog.to_string()));
        }
        Ok(())
    }

    fn active_database(&self) -> Option<String> {
        self.client.catalog()
    }

    fn kind(&self) -> DbKind {
        DbKind::Trino
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::LazyPerDatabase
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &TRINO_DIALECT
    }

    fn query_generator(&self) -> Option<&dyn QueryGenerator> {
        Some(&READ_ONLY_GENERATOR)
    }
}

impl RelationalConnection for TrinoConnection {}

impl ConnectionExt for TrinoConnection {
    fn as_relational(&self) -> Option<&dyn RelationalConnection> {
        Some(self)
    }

    fn as_document(&self) -> Option<&dyn DocumentConnection> {
        None
    }

    fn as_keyvalue(&self) -> Option<&dyn KeyValueConnection> {
        None
    }
}

/// Builds the result of a finished statement. A statement without columns
/// (`CREATE`, `USE`, ...) becomes an empty table carrying `updateCount`.
pub(crate) fn query_result(statement: StatementResult, execution_time: Duration) -> QueryResult {
    let parsed_types: Vec<_> = statement
        .columns
        .iter()
        .map(|column| parse_trino_type(&column.type_name))
        .collect();
    let columns = statement
        .columns
        .iter()
        .zip(&parsed_types)
        .map(|(column, data_type)| ColumnMeta {
            name: column.name.clone(),
            type_name: column.type_name.clone(),
            kind: trino_type_to_column_kind(data_type),
            nullable: true,
            is_primary_key: false,
        })
        .collect();
    let rows = statement
        .rows
        .iter()
        .map(|row| {
            parsed_types
                .iter()
                .enumerate()
                .map(|(index, data_type)| {
                    row.get(index)
                        .map(|value| json_to_value(value, data_type))
                        .unwrap_or(Value::Null)
                })
                .collect::<Row>()
        })
        .collect();
    let mut result = QueryResult::table(columns, rows, statement.update_count, execution_time);
    result.set_rows_truncated(statement.truncated);
    result
}

#[cfg(test)]
mod tests {
    use super::{query_result, require_read_only_statement, timeout_session_property};
    use crate::protocol::{ResultColumn, StatementResult};
    use dbflux_core::{ColumnKind, DbError, Value};
    use serde_json::json;
    use std::time::Duration;

    fn column(name: &str, type_name: &str) -> ResultColumn {
        ResultColumn {
            name: name.to_string(),
            type_name: type_name.to_string(),
        }
    }

    #[test]
    fn result_carries_column_kinds_and_typed_values() {
        let result = query_result(
            StatementResult {
                columns: vec![column("id", "bigint"), column("name", "varchar(10)")],
                rows: vec![vec![json!(1), json!("a")], vec![json!(2), json!(null)]],
                update_count: None,
                truncated: false,
            },
            Duration::from_millis(5),
        );

        assert_eq!(result.columns[0].kind, ColumnKind::Integer);
        assert_eq!(result.columns[1].kind, ColumnKind::Text);
        assert_eq!(
            result.rows[0],
            vec![Value::Int(1), Value::Text("a".to_string())]
        );
        assert_eq!(result.rows[1][1], Value::Null);
        assert!(!result.rows_truncated());
    }

    #[test]
    fn short_rows_are_padded_with_null() {
        let result = query_result(
            StatementResult {
                columns: vec![column("a", "integer"), column("b", "integer")],
                rows: vec![vec![json!(1)]],
                ..StatementResult::default()
            },
            Duration::ZERO,
        );

        assert_eq!(result.rows[0], vec![Value::Int(1), Value::Null]);
    }

    #[test]
    fn statement_without_columns_reports_the_update_count() {
        let result = query_result(
            StatementResult {
                update_count: Some(3),
                ..StatementResult::default()
            },
            Duration::ZERO,
        );

        assert!(result.columns.is_empty());
        assert!(result.rows.is_empty());
        assert_eq!(result.affected_rows, Some(3));
    }

    #[test]
    fn truncation_is_flagged_on_the_result() {
        let result = query_result(
            StatementResult {
                columns: vec![column("a", "integer")],
                rows: vec![vec![json!(1)]],
                truncated: true,
                ..StatementResult::default()
            },
            Duration::ZERO,
        );

        assert!(result.rows_truncated());
    }

    #[test]
    fn read_only_requests_only_pass_reads() {
        assert!(require_read_only_statement("SELECT 1").is_ok());
        assert!(require_read_only_statement("SHOW CATALOGS").is_ok());
        for sql in [
            "INSERT INTO t VALUES (1)",
            "DELETE FROM t",
            "DROP TABLE t",
            "CREATE TABLE t (a integer)",
        ] {
            assert!(
                matches!(
                    require_read_only_statement(sql),
                    Err(DbError::NotSupported(_))
                ),
                "{sql}"
            );
        }
    }

    #[test]
    fn statement_timeout_becomes_a_whole_second_session_property() {
        assert_eq!(
            timeout_session_property(Duration::from_secs(30)),
            ("query_max_run_time".to_string(), "30s".to_string())
        );
        assert_eq!(
            timeout_session_property(Duration::from_millis(1500)).1,
            "2s"
        );
        assert_eq!(timeout_session_property(Duration::from_millis(1)).1, "1s");
    }
}
