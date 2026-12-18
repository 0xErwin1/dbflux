use std::sync::Arc;
use std::time::{Duration, Instant};

use dbflux_core::{
    ActiveQuery, ColumnMeta, Connection, ConnectionExt, DatabaseInfo, DbError, DbKind,
    DbSchemaInfo, DocumentConnection, DriverMetadata, ExecutionClassification, FormattedError,
    KeyValueConnection, QueryCancelHandle, QueryGenerator, QueryHandle, QueryLanguage,
    QueryRequest, QueryResult, RelationalConnection, RelationalSchema, Row, SchemaLoadingStrategy,
    SchemaSnapshot, SqlDialect, TableBrowseRequest, TableCountRequest, TableInfo, Value,
};

use crate::browse::{browse_sql, count_sql, unqualified_catalog};
use crate::dialect::TRINO_DIALECT;
use crate::driver::READ_ONLY_GENERATOR;
use crate::error_formatter::CoordinatorErrors;
use crate::introspection;
use crate::product::{Product, mentions_offset};
use crate::protocol::{
    CancelHandle, ProtocolClient, ProtocolError, StatementOptions, StatementResult,
};
use crate::types::{json_to_value, parse_trino_type, trino_type_to_column_kind};

const STATEMENT_TIMEOUT_PROPERTY: &str = "query_max_run_time";

/// A connection to a coordinator of one [`Product`]. The Trino driver and the
/// drivers built on it share it; the product supplies the few differences.
pub struct CoordinatorConnection {
    client: Arc<ProtocolClient>,
    product: &'static Product,
}

/// The connection of the Trino driver.
pub type TrinoConnection = CoordinatorConnection;

impl CoordinatorConnection {
    pub(crate) fn new(client: ProtocolClient, product: &'static Product) -> Self {
        Self {
            client: Arc::new(client),
            product,
        }
    }

    pub(crate) fn product_name(&self) -> &'static str {
        self.product.name
    }

    fn errors(&self) -> CoordinatorErrors {
        CoordinatorErrors::new(self.product)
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
            .map_err(|error| self.errors().into_query_error(&error))?;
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
            .map_err(|error| self.errors().into_query_error(&error))?;
        Ok(query_result(statement, started.elapsed()))
    }

    fn execute_request(
        &self,
        request: &QueryRequest,
        handle: &QueryHandle,
    ) -> Result<QueryResult, DbError> {
        if !request.params.is_empty() {
            return Err(DbError::NotSupported(format!(
                "{} statements sent through the REST protocol do not support QueryRequest parameters",
                self.product.name
            )));
        }
        // The server has no per-request read-only mode and matching the
        // statement text is not enforcement, so a request that requires it is
        // refused.
        request.refuse_read_only_enforcement(self.product.name)?;

        // The document's own catalog and schema win for this statement; a
        // `USE` only moves the session defaults of requests that carry none.
        let options = StatementOptions {
            catalog: request.database.clone(),
            schema: request
                .execution_context
                .as_ref()
                .and_then(|context| context.schema.clone()),
            row_limit: request.limit.map(|limit| limit as usize),
            stop_at_row_limit: is_read(&request.sql),
            session_properties: request
                .statement_timeout
                .map(timeout_session_property)
                .into_iter()
                .chain(self.offset_session_property(&request.sql))
                .collect(),
        };
        self.execute_user_sql(&request.sql, options, handle)
    }

    /// The session property some servers need before they accept `OFFSET`,
    /// unless the session already carries it.
    fn offset_session_property(&self, sql: &str) -> Option<(String, String)> {
        let property = self.product.offset_session_property?;
        if !mentions_offset(sql) || self.client.session().properties.contains_key(property) {
            return None;
        }
        Some((property.to_string(), "true".to_string()))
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

/// Whether the shared SQL classifier rates `sql` as a read. Only used to
/// decide that the rest of a statement may be abandoned once its row cap is
/// reached; it is never taken as read-only enforcement.
fn is_read(sql: &str) -> bool {
    matches!(
        dbflux_core::classify_query_for_language(&QueryLanguage::Sql, sql),
        ExecutionClassification::Metadata | ExecutionClassification::Read
    )
}

fn protocol_cancel_error(errors: CoordinatorErrors, error: &ProtocolError) -> DbError {
    DbError::QueryFailed(errors.format_protocol_error(error))
}

struct CoordinatorCancelHandle {
    handle: CancelHandle,
    errors: CoordinatorErrors,
}

impl QueryCancelHandle for CoordinatorCancelHandle {
    fn cancel(&self) -> Result<(), DbError> {
        self.handle
            .cancel()
            .map_err(|error| protocol_cancel_error(self.errors, &error))
    }

    fn is_cancelled(&self) -> bool {
        self.handle.is_cancelled()
    }
}

impl Connection for CoordinatorConnection {
    fn metadata(&self) -> &DriverMetadata {
        (self.product.metadata)()
    }

    fn ping(&self) -> Result<(), DbError> {
        self.validate_connection()
            .map_err(|error| self.errors().into_connection_error(&error))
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
            .map_err(|error| protocol_cancel_error(self.errors(), &error))?;
        if was_running {
            Ok(())
        } else {
            Err(DbError::QueryFailed(
                "No matching active query to cancel".to_string().into(),
            ))
        }
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        self.cancel_handle().cancel()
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
            .map_err(|error| protocol_cancel_error(self.errors(), &error))
    }

    fn cancel_handle(&self) -> Arc<dyn QueryCancelHandle> {
        Arc::new(CoordinatorCancelHandle {
            handle: self.client.cancel_handle(),
            errors: self.errors(),
        })
    }

    fn schema_snapshot_authority(&self) -> dbflux_core::SchemaSnapshotAuthority {
        dbflux_core::SchemaSnapshotAuthority::EnumerationOnly
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        let databases = introspection::list_catalogs(self)?;
        let current_database = self.client.catalog();
        // The Schema selector reads this snapshot, so a connection scoped to a
        // catalog lists that catalog's schemas here. Their tables stay in the
        // lazily loaded `schema_for_database` result.
        let schemas = match current_database.as_deref() {
            Some(catalog) => introspection::list_schemas(self, catalog)?,
            None => Vec::new(),
        };
        Ok(SchemaSnapshot::relational(RelationalSchema {
            databases,
            current_database,
            schemas,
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
                DbError::QueryFailed(FormattedError::new(format!(
                    "{} needs a schema to describe a table; none was given and the session has none",
                    self.product.name
                )))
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
        self.product.kind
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

    fn browse_table(&self, request: &TableBrowseRequest) -> Result<QueryResult, DbError> {
        let sql = browse_sql(request)?;
        let database =
            unqualified_catalog(request.database.as_deref(), request.table.schema.as_deref());
        self.execute(&QueryRequest::new(sql).with_database(database))
    }

    fn count_table(&self, request: &TableCountRequest) -> Result<u64, DbError> {
        let sql = count_sql(request)?;
        let database =
            unqualified_catalog(request.database.as_deref(), request.table.schema.as_deref());
        let result = self.execute(&QueryRequest::new(sql).with_database(database))?;
        Ok(match result.rows.first().and_then(|row| row.first()) {
            Some(Value::Int(count)) => u64::try_from(*count).unwrap_or(0),
            _ => 0,
        })
    }
}

impl RelationalConnection for CoordinatorConnection {}

impl ConnectionExt for CoordinatorConnection {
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
    use super::{CoordinatorConnection, is_read, query_result, timeout_session_property};
    use crate::product::{Product, TRINO};
    use crate::protocol::ProtocolFlavor;
    use crate::protocol::tests::stub::{Reply, StubServer};
    use crate::protocol::tests::{client_with, page};
    use crate::protocol::{ResultColumn, StatementResult};
    use dbflux_core::{
        ColumnKind, Connection, DbError, ExecutionContext, QueryRequest, ReadOnlyEnforcement,
        TableBrowseRequest, TableCountRequest, TableRef, Value,
    };
    use serde_json::json;
    use std::time::Duration;

    fn trino_connection(client: crate::protocol::ProtocolClient) -> CoordinatorConnection {
        CoordinatorConnection::new(client, &TRINO)
    }

    /// A product that needs every workaround a Presto-like server asks for.
    const OFFSET_GATED: Product = Product {
        name: "Gated",
        kind: dbflux_core::DbKind::Presto,
        flavor: ProtocolFlavor::PRESTO,
        metadata: crate::driver::trino_metadata,
        offset_session_property: Some("offset_clause_enabled"),
        missing_objects_are_syntax_errors: true,
        password_over_http_reason: "unused",
    };

    fn gated_connection_to(server: &StubServer) -> CoordinatorConnection {
        CoordinatorConnection::new(
            crate::protocol::tests::client_for_flavor(server.base(), ProtocolFlavor::PRESTO),
            &OFFSET_GATED,
        )
    }

    fn connection_to(server: &StubServer, catalog: Option<&str>) -> CoordinatorConnection {
        trino_connection(client_with(server.base(), catalog, None))
    }

    fn in_catalog(sql: &str, catalog: &str) -> QueryRequest {
        QueryRequest::new(sql).with_database(Some(catalog.to_string()))
    }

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

    #[test]
    fn a_required_read_only_request_is_refused_before_anything_is_sent() {
        let server = StubServer::start(|_, _| page(None, json!({})));
        let connection = connection_to(&server, Some("tpch"));
        let request = QueryRequest::new("SELECT 1").with_read_only(ReadOnlyEnforcement::Required);

        let outcome = connection.execute(&request);

        assert!(
            matches!(&outcome, Err(DbError::NotSupported(message)) if message.starts_with("Trino")),
            "{outcome:?}"
        );
        assert!(server.requests().is_empty());
    }

    #[test]
    fn a_request_without_read_only_enforcement_still_runs() {
        let server = StubServer::start(|_, _| page(None, json!({})));
        let connection = connection_to(&server, Some("tpch"));

        connection.execute(&QueryRequest::new("SELECT 1")).unwrap();

        assert_eq!(server.count("POST"), 1);
    }

    fn use_server() -> StubServer {
        StubServer::start(|request, _| {
            if request.body.starts_with("USE") {
                page(None, json!({}))
                    .with_header("X-Trino-Set-Catalog", "second")
                    .with_header("X-Trino-Set-Schema", "tiny")
            } else {
                page(None, json!({}))
            }
        })
    }

    #[test]
    fn a_use_changes_the_session_default_for_requests_that_carry_no_catalog() {
        let server = use_server();
        let connection = connection_to(&server, Some("first"));

        connection
            .execute(&in_catalog("USE second.tiny", "first"))
            .unwrap();
        connection.execute(&QueryRequest::new("SELECT 1")).unwrap();

        let next = &server.requests()[1];
        assert_eq!(next.header("X-Trino-Catalog"), Some("second"));
        assert_eq!(next.header("X-Trino-Schema"), Some("tiny"));
    }

    #[test]
    fn the_catalog_the_request_carries_wins_after_a_use() {
        let server = use_server();
        let connection = connection_to(&server, Some("first"));

        connection
            .execute(&in_catalog("USE second.tiny", "first"))
            .unwrap();
        connection
            .execute(&in_catalog("SELECT 1", "first"))
            .unwrap();
        connection
            .execute(&in_catalog("SELECT 2", "third"))
            .unwrap();

        let requests = server.requests();
        assert_eq!(requests[1].header("X-Trino-Catalog"), Some("first"));
        assert_eq!(requests[1].header("X-Trino-Schema"), None);
        assert_eq!(requests[2].header("X-Trino-Catalog"), Some("third"));
        assert_eq!(connection.active_database().as_deref(), Some("second"));
    }

    #[test]
    fn a_use_in_one_document_does_not_move_another_document_on_the_same_connection() {
        let server = use_server();
        let connection = connection_to(&server, Some("first"));

        connection
            .execute(&in_catalog("USE second.tiny", "first"))
            .unwrap();
        connection
            .execute(&in_catalog("SELECT 1", "first"))
            .unwrap();

        assert_eq!(
            server.requests()[1].header("X-Trino-Catalog"),
            Some("first")
        );
    }

    #[test]
    fn the_schema_the_editor_selected_is_sent_with_the_statement() {
        let server = use_server();
        let connection = connection_to(&server, Some("tpch"));
        let context = ExecutionContext {
            database: Some("tpch".to_string()),
            schema: Some("sf1".to_string()),
            ..ExecutionContext::default()
        };

        connection
            .execute(
                &in_catalog("SELECT count(*) FROM orders", "tpch")
                    .with_execution_context(Some(context)),
            )
            .unwrap();
        connection.execute(&QueryRequest::new("SELECT 1")).unwrap();

        let requests = server.requests();
        assert_eq!(requests[0].header("X-Trino-Catalog"), Some("tpch"));
        assert_eq!(requests[0].header("X-Trino-Schema"), Some("sf1"));
        assert_eq!(requests[1].header("X-Trino-Schema"), None);
    }

    #[test]
    fn without_an_editor_schema_the_session_schema_still_applies() {
        let server = use_server();
        let connection = trino_connection(client_with(server.base(), Some("tpch"), Some("tiny")));

        connection.execute(&in_catalog("SELECT 1", "tpch")).unwrap();

        assert_eq!(server.requests()[0].header("X-Trino-Schema"), Some("tiny"));
    }

    #[test]
    fn without_a_use_the_request_catalog_is_applied_to_every_statement() {
        let server = use_server();
        let connection = connection_to(&server, None);

        for sql in ["SELECT 1", "SELECT 2"] {
            connection.execute(&in_catalog(sql, "tpch")).unwrap();
        }

        for request in server.requests() {
            assert_eq!(request.header("X-Trino-Catalog"), Some("tpch"));
        }
    }

    #[test]
    fn a_failed_use_does_not_pin_the_session() {
        let server = StubServer::start(|request, _| {
            if request.body.starts_with("USE") {
                page(
                    None,
                    json!({ "error": { "message": "Catalog 'nope' not found" } }),
                )
            } else {
                page(None, json!({}))
            }
        });
        let connection = connection_to(&server, Some("first"));

        assert!(
            connection
                .execute(&in_catalog("USE nope.tiny", "first"))
                .is_err()
        );
        connection
            .execute(&in_catalog("SELECT 1", "other"))
            .unwrap();

        assert_eq!(
            server.requests()[1].header("X-Trino-Catalog"),
            Some("other")
        );
    }

    #[test]
    fn the_schema_snapshot_lists_the_schemas_of_the_session_catalog() {
        let server = StubServer::start(|request, _| {
            let (column, rows) = if request.body.contains("information_schema.schemata") {
                ("schema_name", json!([["tiny"], ["sf1"]]))
            } else {
                ("Catalog", json!([["first"], ["second"]]))
            };
            page(
                None,
                json!({ "columns": [{ "name": column, "type": "varchar" }], "data": rows }),
            )
        });

        let snapshot = connection_to(&server, Some("first")).schema().unwrap();

        let names: Vec<_> = snapshot.schemas().iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["tiny", "sf1"]);
        assert_eq!(snapshot.databases().len(), 2);
        assert!(server.requests().iter().any(|request| {
            request
                .body
                .contains("\"first\".information_schema.schemata")
        }));
    }

    #[test]
    fn the_schema_snapshot_without_a_catalog_lists_no_schemas() {
        let server = StubServer::start(|_, _| {
            page(
                None,
                json!({ "columns": [{ "name": "Catalog", "type": "varchar" }], "data": [["first"]] }),
            )
        });

        let snapshot = connection_to(&server, None).schema().unwrap();

        assert!(snapshot.schemas().is_empty());
        assert_eq!(server.count("POST"), 1);
    }

    #[test]
    fn browsing_a_table_names_the_catalog_and_does_not_send_the_schema_as_one() {
        let server = StubServer::start(|_, _| page(None, json!({})));
        let connection = connection_to(&server, Some("session"));
        let request = TableBrowseRequest::new(TableRef::with_schema("tiny", "nation"))
            .with_database(Some("tpch".to_string()))
            .with_pagination(dbflux_core::Pagination::Offset {
                limit: 10,
                offset: 5,
            });

        connection.browse_table(&request).unwrap();

        let post = &server.requests()[0];
        assert_eq!(
            post.body,
            "SELECT * FROM \"tpch\".\"tiny\".\"nation\" OFFSET 5 LIMIT 10"
        );
        assert_eq!(post.header("X-Trino-Catalog"), Some("session"));
    }

    #[test]
    fn counting_a_table_names_the_catalog_and_reads_the_count() {
        let server = StubServer::start(|_, _| {
            page(
                None,
                json!({ "columns": [{ "name": "_col0", "type": "bigint" }], "data": [[25]] }),
            )
        });
        let connection = connection_to(&server, Some("session"));
        let request = TableCountRequest::new(TableRef::with_schema("tiny", "nation"))
            .with_database(Some("tpch".to_string()));

        assert_eq!(connection.count_table(&request).unwrap(), 25);
        assert_eq!(
            server.requests()[0].body,
            "SELECT COUNT(*) FROM \"tpch\".\"tiny\".\"nation\""
        );
    }

    fn paged_server() -> StubServer {
        StubServer::start(|request, base| match request.method.as_str() {
            "POST" => page(
                Some(format!("{base}/v1/statement/q1/1")),
                json!({ "columns": [{ "name": "n", "type": "bigint" }], "data": [[1], [2]] }),
            ),
            "GET" => page(None, json!({ "data": [[3]] })),
            _ => Reply::status(204),
        })
    }

    #[test]
    fn a_read_stops_at_its_row_limit_and_a_write_keeps_running() {
        let server = paged_server();
        let connection = connection_to(&server, Some("tpch"));
        let mut read = QueryRequest::new("SELECT n FROM t");
        read.limit = Some(1);
        let mut write = QueryRequest::new("INSERT INTO t SELECT n FROM s");
        write.limit = Some(1);

        let read_result = connection.execute(&read).unwrap();
        assert!(read_result.rows_truncated());
        assert_eq!(server.count("DELETE"), 1);
        assert_eq!(server.count("GET"), 0);

        let write_result = connection.execute(&write).unwrap();
        assert!(write_result.rows_truncated());
        assert_eq!(server.count("DELETE"), 1);
        assert_eq!(server.count("GET"), 1);
    }

    #[test]
    fn only_reads_and_metadata_statements_may_be_cut_short() {
        assert!(is_read("SELECT 1"));
        assert!(is_read("SHOW CATALOGS"));
        for sql in [
            "INSERT INTO t VALUES (1)",
            "DELETE FROM t",
            "DROP TABLE t",
            "CREATE TABLE t (a integer)",
        ] {
            assert!(!is_read(sql), "{sql}");
        }
    }

    #[test]
    fn a_statement_using_offset_enables_it_for_a_product_that_needs_it() {
        let server = StubServer::start(|_, _| page(None, json!({})));
        let connection = gated_connection_to(&server);

        connection
            .execute(&QueryRequest::new("SELECT 1 OFFSET 2 LIMIT 3"))
            .unwrap();
        connection.execute(&QueryRequest::new("SELECT 1")).unwrap();

        let requests = server.requests();
        assert_eq!(
            requests[0].header_all("X-Presto-Session"),
            vec!["offset_clause_enabled=true"]
        );
        assert!(requests[1].header_all("X-Presto-Session").is_empty());
    }

    #[test]
    fn browsing_a_page_enables_offset_and_keeps_the_statement_timeout() {
        let server = StubServer::start(|_, _| page(None, json!({})));
        let connection = gated_connection_to(&server);
        let request = TableBrowseRequest::new(TableRef::with_schema("tiny", "nation"))
            .with_database(Some("tpch".to_string()))
            .with_pagination(dbflux_core::Pagination::Offset {
                limit: 10,
                offset: 5,
            });

        connection.browse_table(&request).unwrap();
        connection
            .execute(&{
                let mut timed = QueryRequest::new("SELECT 1 OFFSET 1");
                timed.statement_timeout = Some(Duration::from_secs(9));
                timed
            })
            .unwrap();

        let requests = server.requests();
        assert_eq!(
            requests[0].header_all("X-Presto-Session"),
            vec!["offset_clause_enabled=true"]
        );
        let mut both = requests[1].header_all("X-Presto-Session");
        both.sort_unstable();
        assert_eq!(
            both,
            vec!["offset_clause_enabled=true", "query_max_run_time=9s"]
        );
    }

    #[test]
    fn offset_is_not_enabled_twice_when_the_session_already_did() {
        let server = StubServer::start(|request, _| {
            if request.body.starts_with("SET SESSION") {
                Reply::json(json!({ "id": "q1" }))
                    .with_header("X-Presto-Set-Session", "offset_clause_enabled=true")
            } else {
                page(None, json!({}))
            }
        });
        let connection = gated_connection_to(&server);

        connection
            .execute(&QueryRequest::new(
                "SET SESSION offset_clause_enabled = true",
            ))
            .unwrap();
        connection
            .execute(&QueryRequest::new("SELECT 1 OFFSET 1"))
            .unwrap();

        assert_eq!(
            server.requests()[1].header_all("X-Presto-Session"),
            vec!["offset_clause_enabled=true"]
        );
    }

    #[test]
    fn a_product_without_the_gate_never_sends_the_offset_property() {
        let server = StubServer::start(|_, _| page(None, json!({})));
        let connection = connection_to(&server, Some("tpch"));

        connection
            .execute(&QueryRequest::new("SELECT 1 OFFSET 2"))
            .unwrap();

        assert!(
            server.requests()[0]
                .header_all("X-Trino-Session")
                .is_empty()
        );
    }

    #[test]
    fn the_product_names_the_connection_and_its_refusals() {
        let server = StubServer::start(|_, _| page(None, json!({})));
        let connection = gated_connection_to(&server);

        assert_eq!(connection.kind(), dbflux_core::DbKind::Presto);
        let refused = connection
            .execute(&QueryRequest::new("SELECT 1").with_read_only(ReadOnlyEnforcement::Required));
        assert!(
            matches!(&refused, Err(DbError::NotSupported(message)) if message.starts_with("Gated")),
            "{refused:?}"
        );
        let mut parameterised = QueryRequest::new("SELECT ?");
        parameterised.params = vec![Value::Int(1)];
        let with_params = connection.execute(&parameterised);
        assert!(
            matches!(&with_params, Err(DbError::NotSupported(message)) if message.starts_with("Gated")),
            "{with_params:?}"
        );
        assert!(server.requests().is_empty());
    }

    #[test]
    fn a_missing_object_is_reported_as_not_found_for_a_product_that_hides_it_in_syntax_errors() {
        let server = StubServer::start(|_, _| {
            page(
                None,
                json!({ "error": {
                    "message": "Table tpch.tiny.nope does not exist",
                    "errorCode": 1,
                    "errorName": "SYNTAX_ERROR",
                    "errorType": "USER_ERROR"
                } }),
            )
        });

        let gated = gated_connection_to(&server).execute(&QueryRequest::new("SELECT * FROM nope"));
        let plain = connection_to(&server, None).execute(&QueryRequest::new("SELECT * FROM nope"));

        assert!(
            matches!(gated, Err(DbError::ObjectNotFound(_))),
            "{gated:?}"
        );
        assert!(matches!(plain, Err(DbError::SyntaxError(_))), "{plain:?}");
    }
}
