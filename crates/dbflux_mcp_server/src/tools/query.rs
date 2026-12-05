use std::sync::Arc;

use dbflux_core::{
    Connection, ExplainRequest, SemanticRequest, TableRef, classify_query_for_governance,
};
use rmcp::{
    ErrorData, handler::server::wrapper::Parameters, model::CallToolResult, schemars::JsonSchema,
    tool, tool_router,
};
use serde::Deserialize;

use crate::{
    helper::{IntoErrorData, *},
    server::DbFluxServer,
    state::ServerState,
};

#[derive(Debug, Deserialize, JsonSchema)]
pub struct PreviewMutationParams {
    #[schemars(description = "Connection ID")]
    pub connection_id: String,

    #[schemars(description = "SQL mutation query to preview (INSERT, UPDATE, DELETE, etc.)")]
    pub sql: String,

    #[schemars(description = "Optional database/schema name")]
    pub database: Option<String>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[allow(dead_code)] // Used by explain_query tool via #[tool] macro
pub(crate) struct ExplainQueryParams {
    #[schemars(description = "Connection ID")]
    pub connection_id: String,

    #[schemars(description = "SQL query to explain (optional, requires table if not provided)")]
    pub sql: Option<String>,

    #[schemars(description = "Table name to explain (optional, requires sql if not provided)")]
    pub table: Option<String>,

    #[schemars(description = "Optional database/schema name")]
    pub database: Option<String>,
}

#[tool_router(router = query_router, vis = "pub")]
impl DbFluxServer {
    #[tool(description = "Explain query execution plan or table access strategy")]
    async fn explain_query(
        &self,
        Parameters(params): Parameters<ExplainQueryParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let state = self.state.clone();
        let sql = params.sql.clone();
        let table = params.table.clone();
        let database = params.database.clone();
        let connection_id = params.connection_id.clone();

        self.governance
            .authorize_and_execute_audited(
                "explain_query",
                Some(&params.connection_id),
                ExecutionClassification::Read,
                move || async move {
                    use crate::governance::AuditDetails;

                    let audit_sql = sql.clone();
                    let result = Self::explain_query_impl(
                        state,
                        &connection_id,
                        sql.as_deref(),
                        table.as_deref(),
                        database.as_deref(),
                    )
                    .await
                    .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails { query: audit_sql },
                    ))
                },
            )
            .await
    }

    #[tool(description = "Preview the execution plan for a mutation query without executing it")]
    async fn preview_mutation(
        &self,
        Parameters(params): Parameters<PreviewMutationParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use dbflux_policy::ExecutionClassification;

        let state = self.state.clone();
        let sql = params.sql.clone();
        let database = params.database.clone();
        let connection_id = params.connection_id.clone();

        self.governance
            .authorize_and_execute_audited(
                "preview_mutation",
                Some(&params.connection_id),
                ExecutionClassification::Read,
                move || async move {
                    use crate::governance::AuditDetails;

                    let audit_sql = sql.clone();
                    let result = Self::preview_mutation_impl(
                        state,
                        &connection_id,
                        &sql,
                        database.as_deref(),
                    )
                    .await
                    .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails {
                            query: Some(audit_sql),
                        },
                    ))
                },
            )
            .await
    }

    async fn explain_query_impl(
        state: ServerState,
        connection_id: &str,
        sql: Option<&str>,
        table: Option<&str>,
        database: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        let connection =
            Self::query_connection_for_database(state, connection_id, database).await?;
        let request = Self::build_explain_request(&connection, sql, table)?;
        let result = Self::run_explain_request(connection, request, "Explain").await?;

        Ok(serialize_query_result(&result))
    }

    async fn preview_mutation_impl(
        state: ServerState,
        connection_id: &str,
        sql: &str,
        database: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        let connection =
            Self::query_connection_for_database(state, connection_id, database).await?;
        let request = Self::build_explain_request(&connection, Some(sql), None)?;
        let result = Self::run_explain_request(connection, request, "Preview").await?;

        Ok(serialize_query_result(&result))
    }

    async fn query_connection_for_database(
        state: ServerState,
        connection_id: &str,
        database: Option<&str>,
    ) -> Result<Arc<dyn Connection>, String> {
        if let Some(target_db) = database {
            let current_db = Self::get_current_database(&state, connection_id).await?;

            if target_db != current_db.as_deref().unwrap_or("") {
                Self::connect_with_database(state, connection_id, target_db).await
            } else {
                Self::get_or_connect(state, connection_id).await
            }
        } else {
            Self::get_or_connect(state, connection_id).await
        }
    }

    fn build_explain_request(
        connection: &Arc<dyn Connection>,
        sql: Option<&str>,
        table: Option<&str>,
    ) -> Result<ExplainRequest, String> {
        if sql.is_none() && table.is_none() {
            return Err("Either 'sql' or 'table' parameter is required".to_string());
        }

        let table_ref = table
            .map(|table| Self::query_table_ref_for_connection(connection, table))
            .unwrap_or_else(|| TableRef::new("__dbflux_explain__"));

        let mut request = ExplainRequest::new(table_ref);

        if let Some(query) = sql {
            request = request.with_query(query);
        }

        Ok(request)
    }

    async fn run_explain_request(
        connection: Arc<dyn Connection>,
        request: ExplainRequest,
        error_prefix: &'static str,
    ) -> Result<dbflux_core::QueryResult, String> {
        crate::execution::run_driver_work(
            crate::execution::CancelTarget::shared(connection.clone()),
            crate::execution::DriverWork::Cancellable,
            move || match connection
                .plan_semantic_request(&SemanticRequest::Explain(request.clone()))
            {
                Ok(plan) => {
                    let planned_query = plan.primary_query().cloned().ok_or_else(|| {
                        format!(
                            "{} planning error: driver returned no executable query",
                            error_prefix
                        )
                    })?;

                    let classification = classify_query_for_governance(
                        &planned_query.language,
                        &planned_query.text,
                        Some(connection.language_service()),
                    );
                    if !matches!(
                        classification,
                        dbflux_policy::ExecutionClassification::Metadata
                            | dbflux_policy::ExecutionClassification::Read
                    ) {
                        return Err(format!(
                            "{} planning error: driver generated a non-read-only preview query",
                            error_prefix
                        ));
                    }

                    connection
                        .execute(&planned_query.into_query_request())
                        .map_err(|e| format!("{} error: {}", error_prefix, e))
                }
                Err(dbflux_core::DbError::NotSupported(_)) => {
                    // `explain` runs the text a driver cannot plan, and with
                    // `ANALYZE` that executes it, so it is classified first.
                    if let Some(text) = request.query.as_deref()
                        && !fallback_explain_is_safe(connection.as_ref(), text)
                    {
                        return Err(format!(
                            "{} planning error: non-read-only preview query rejected",
                            error_prefix
                        ));
                    }

                    connection
                        .explain(&request)
                        .map_err(|e| format!("{} error: {}", error_prefix, e))
                }
                Err(e) => Err(format!("{} planning error: {}", error_prefix, e)),
            },
        )
        .await?
    }

    fn query_table_ref_for_connection(connection: &Arc<dyn Connection>, table: &str) -> TableRef {
        let default_schema = connection
            .metadata()
            .syntax
            .as_ref()
            .filter(|syntax| syntax.supports_schemas && !table.contains('.'))
            .and_then(|syntax| syntax.default_schema.clone());

        if let Some(schema) = default_schema {
            TableRef::with_schema(schema, table)
        } else {
            TableRef::from_qualified(table)
        }
    }
}

/// Decides whether a query a driver cannot plan may go to `Connection::explain`,
/// which prefixes it with the dialect's plan statement. A plain mutation is
/// allowed, because explaining it without `ANALYZE` only plans it. Rejected:
/// anything that makes the plan statement execute (`ANALYZE` options, a nested
/// `EXPLAIN`, a second statement after the first) and Admin-class text such
/// as dynamic SQL or file writes.
fn fallback_explain_is_safe(connection: &dyn Connection, text: &str) -> bool {
    use dbflux_policy::ExecutionClassification as Class;

    let language = &connection.metadata().query_language;
    let classify = |query: &str| {
        classify_query_for_governance(language, query, Some(connection.language_service()))
    };

    // Text with no statement after its comments has nothing to plan, and an
    // unterminated comment may hide a statement from this reading only.
    let Some(head_word) = skip_leading_comments(text)
        .split(|character: char| !character.is_ascii_alphanumeric())
        .find(|word| !word.is_empty())
    else {
        return false;
    };

    let starts_with_plan_keyword = ["EXPLAIN", "ANALYZE", "ANALYSE", "DESC", "DESCRIBE"]
        .iter()
        .any(|keyword| head_word.eq_ignore_ascii_case(keyword));

    if starts_with_plan_keyword {
        return false;
    }

    if matches!(
        classify(text),
        Class::Admin | Class::AdminSafe | Class::AdminDestructive
    ) {
        return false;
    }

    matches!(
        classify(&format!("EXPLAIN {text}")),
        Class::Metadata | Class::Read
    )
}

/// Returns `text` without the whitespace, `--` line comments and `/* */`
/// block comments before its first token. Block comments nest, as in
/// PostgreSQL; an unterminated one swallows the rest of the text.
fn skip_leading_comments(text: &str) -> &str {
    let mut rest = text;

    loop {
        rest = rest.trim_start();

        if let Some(comment) = rest.strip_prefix("--") {
            rest = comment.find('\n').map_or("", |end| &comment[end..]);
        } else if let Some(comment) = rest.strip_prefix("/*") {
            rest = skip_block_comment_body(comment);
        } else {
            return rest;
        }
    }
}

/// `text` follows an opening `/*`; returns what follows its matching `*/`.
fn skip_block_comment_body(text: &str) -> &str {
    let mut depth = 1_usize;
    let mut rest = text;

    while depth > 0 {
        let Some(position) = rest.find(['*', '/']) else {
            return "";
        };

        let tail = &rest[position..];

        if let Some(after) = tail.strip_prefix("*/") {
            depth -= 1;
            rest = after;
        } else if let Some(after) = tail.strip_prefix("/*") {
            depth += 1;
            rest = after;
        } else {
            rest = &tail[1..];
        }
    }

    rest
}

#[cfg(test)]
mod tests {
    use super::*;

    use dbflux_core::{
        DangerousQueryKind, DbError, DbKind, DefaultSqlDialect, DriverCapabilities, DriverMetadata,
        ExplainRequest, LanguageService, MutationCapabilities, PlaceholderStyle, QueryCapabilities,
        QueryHandle, QueryLanguage, QueryResult, SchemaLoadingStrategy, SchemaSnapshot,
        SemanticPlan, SemanticPlanKind, SqlLanguageService, SyntaxInfo, TransactionCapabilities,
        ValidationResult,
    };
    use std::sync::LazyLock;

    static TEST_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
        id: "test".into(),
        display_name: "Test".into(),
        description: "Test driver".into(),
        category: dbflux_core::DatabaseCategory::Relational,
        transfer_family: dbflux_core::TransferFamily::Sql,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::empty(),
        default_port: None,
        uri_scheme: "test".into(),
        icon: dbflux_core::Icon::Database,
        syntax: Some(SyntaxInfo {
            identifier_quote: '"',
            string_quote: '\'',
            placeholder_style: PlaceholderStyle::QuestionMark,
            supports_schemas: true,
            default_schema: Some("public".into()),
            case_sensitive_identifiers: true,
            misreads_unknown_quoted_identifiers: false,
        }),
        query: Some(QueryCapabilities::default()),
        mutation: Some(MutationCapabilities::default()),
        ddl: None,
        transactions: Some(TransactionCapabilities::default()),
        limits: None,
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

    struct DestructiveOverrideLanguageService;

    impl LanguageService for DestructiveOverrideLanguageService {
        fn validate(&self, _query: &str) -> ValidationResult {
            ValidationResult::Valid
        }

        fn detect_dangerous(&self, _query: &str) -> Option<DangerousQueryKind> {
            None
        }

        fn classify_execution(
            &self,
            _query: &str,
        ) -> Option<dbflux_policy::ExecutionClassification> {
            Some(dbflux_policy::ExecutionClassification::Destructive)
        }
    }

    struct TestConnection {
        plan: Option<SemanticPlan>,
        planner_supported: bool,
        explain_result: QueryResult,
        execute_result: QueryResult,
        executed_queries: std::sync::Mutex<Vec<String>>,
        explain_queries: std::sync::Mutex<Vec<Option<String>>>,
        language_service_override: bool,
    }

    impl TestConnection {
        fn new(plan: Option<SemanticPlan>, planner_supported: bool) -> Self {
            Self {
                plan,
                planner_supported,
                explain_result: QueryResult::empty(),
                execute_result: QueryResult::empty(),
                executed_queries: std::sync::Mutex::new(Vec::new()),
                explain_queries: std::sync::Mutex::new(Vec::new()),
                language_service_override: false,
            }
        }

        fn with_destructive_language_service(mut self) -> Self {
            self.language_service_override = true;
            self
        }
    }

    impl Connection for TestConnection {
        fn metadata(&self) -> &DriverMetadata {
            &TEST_METADATA
        }

        fn ping(&self) -> Result<(), DbError> {
            Ok(())
        }

        fn close(&mut self) -> Result<(), DbError> {
            Ok(())
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test connection double: mutex poisoning makes the fixture's recorded \
                state untrustworthy, so aborting the test is intentional"
        )]
        fn execute(&self, req: &dbflux_core::QueryRequest) -> Result<QueryResult, DbError> {
            self.executed_queries
                .lock()
                .expect("executed queries mutex poisoned")
                .push(req.sql.clone());
            Ok(self.execute_result.clone())
        }

        fn cancel(&self, _handle: &QueryHandle) -> Result<(), DbError> {
            Ok(())
        }

        fn schema(&self) -> Result<SchemaSnapshot, DbError> {
            Ok(SchemaSnapshot::default())
        }

        fn kind(&self) -> DbKind {
            DbKind::Postgres
        }

        fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
            SchemaLoadingStrategy::ConnectionPerDatabase
        }

        fn dialect(&self) -> &dyn dbflux_core::SqlDialect {
            &DefaultSqlDialect
        }

        fn language_service(&self) -> &dyn LanguageService {
            if self.language_service_override {
                &DestructiveOverrideLanguageService
            } else {
                &SqlLanguageService
            }
        }

        #[expect(
            clippy::unwrap_in_result,
            reason = "test connection double: mutex poisoning makes the fixture's recorded \
                state untrustworthy, so aborting the test is intentional"
        )]
        fn explain(&self, request: &ExplainRequest) -> Result<QueryResult, DbError> {
            self.explain_queries
                .lock()
                .expect("explain queries mutex poisoned")
                .push(request.query.clone());
            Ok(self.explain_result.clone())
        }

        fn plan_semantic_request(
            &self,
            _request: &SemanticRequest,
        ) -> Result<SemanticPlan, DbError> {
            if self.planner_supported {
                self.plan.clone().ok_or_else(|| {
                    DbError::NotSupported("planner returned no semantic plan".into())
                })
            } else {
                Err(DbError::NotSupported("no plan".into()))
            }
        }
    }

    #[test]
    fn build_explain_request_uses_default_schema_for_tables() {
        let connection: Arc<dyn Connection> = Arc::new(TestConnection::new(None, false));

        let request =
            DbFluxServer::build_explain_request(&connection, None, Some("users")).unwrap();

        assert_eq!(request.table.schema.as_deref(), Some("public"));
        assert_eq!(request.table.name, "users");
        assert!(request.query.is_none());
    }

    #[tokio::test]
    async fn run_explain_request_executes_driver_plan_when_available() {
        let connection = Arc::new(TestConnection::new(
            Some(SemanticPlan::single_query(
                SemanticPlanKind::Query,
                dbflux_core::PlannedQuery::new(QueryLanguage::Sql, "EXPLAIN SELECT 1"),
            )),
            true,
        ));

        DbFluxServer::run_explain_request(
            connection.clone(),
            ExplainRequest::new(TableRef::new("users")).with_query("SELECT 1"),
            "Explain",
        )
        .await
        .unwrap();

        assert_eq!(
            connection
                .executed_queries
                .lock()
                .expect("executed queries mutex poisoned")
                .as_slice(),
            ["EXPLAIN SELECT 1"]
        );
        assert!(
            connection
                .explain_queries
                .lock()
                .expect("explain queries mutex poisoned")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn run_explain_request_falls_back_to_legacy_explain_when_planning_is_unsupported() {
        let connection = Arc::new(TestConnection::new(None, false));
        let request = ExplainRequest::new(TableRef::new("users"))
            .with_query("UPDATE users SET active = true");

        DbFluxServer::run_explain_request(connection.clone(), request, "Preview")
            .await
            .unwrap();

        assert!(
            connection
                .executed_queries
                .lock()
                .expect("executed queries mutex poisoned")
                .is_empty()
        );
        assert_eq!(
            connection
                .explain_queries
                .lock()
                .expect("explain queries mutex poisoned")
                .as_slice(),
            [Some("UPDATE users SET active = true".to_string())]
        );
    }

    #[tokio::test]
    async fn run_explain_request_rejects_non_read_only_queries_when_planning_is_unsupported() {
        for query in [
            "ANALYZE DELETE FROM users",
            "(ANALYZE) DELETE FROM users",
            "SELECT 1; DELETE FROM users",
            "EXEC xp_cmdshell 'whoami'",
            "COPY users TO '/tmp/users.csv'",
            "EXPLAIN ANALYZE DELETE FROM users",
            "DO $$ BEGIN DELETE FROM users; END $$",
        ] {
            let connection = Arc::new(TestConnection::new(None, false));
            let request = ExplainRequest::new(TableRef::new("users")).with_query(query);

            let error = DbFluxServer::run_explain_request(connection.clone(), request, "Preview")
                .await
                .expect_err(query);

            assert!(
                error.contains("non-read-only preview query"),
                "{query}: {error}"
            );
            assert!(
                connection
                    .explain_queries
                    .lock()
                    .expect("explain queries mutex poisoned")
                    .is_empty(),
                "{query}"
            );
            assert!(
                connection
                    .executed_queries
                    .lock()
                    .expect("executed queries mutex poisoned")
                    .is_empty(),
                "{query}"
            );
        }
    }

    #[tokio::test]
    async fn run_explain_request_ignores_comments_before_the_statement_head() {
        for query in [
            "/* ANALYZE */ SELECT * FROM users",
            "-- ANALYZE\nSELECT * FROM users",
            "  /* a /* nested */ ANALYZE */ SELECT * FROM users",
        ] {
            let connection = Arc::new(TestConnection::new(None, false));
            let request = ExplainRequest::new(TableRef::new("users")).with_query(query);

            DbFluxServer::run_explain_request(connection.clone(), request, "Preview")
                .await
                .unwrap_or_else(|error| panic!("{query}: {error}"));

            assert_eq!(
                connection
                    .explain_queries
                    .lock()
                    .expect("explain queries mutex poisoned")
                    .as_slice(),
                [Some(query.to_string())],
                "{query}"
            );
        }
    }

    #[tokio::test]
    async fn run_explain_request_rejects_plan_statements_behind_comments() {
        for query in [
            "/* x */ ANALYZE DELETE FROM users",
            "-- c\nEXPLAIN ANALYZE DELETE FROM users",
            "/* a /* b */ c */ ANALYZE DELETE FROM users",
            "/* x */ /* y */ (ANALYZE) DELETE FROM users",
            "/* unterminated ANALYZE DELETE FROM users",
        ] {
            let connection = Arc::new(TestConnection::new(None, false));
            let request = ExplainRequest::new(TableRef::new("users")).with_query(query);

            DbFluxServer::run_explain_request(connection.clone(), request, "Preview")
                .await
                .expect_err(query);

            assert!(
                connection
                    .explain_queries
                    .lock()
                    .expect("explain queries mutex poisoned")
                    .is_empty(),
                "{query}"
            );
        }
    }

    #[tokio::test]
    async fn run_explain_request_rejects_non_read_only_plans() {
        let connection = Arc::new(TestConnection::new(
            Some(SemanticPlan::single_query(
                SemanticPlanKind::Query,
                dbflux_core::PlannedQuery::new(
                    QueryLanguage::Sql,
                    "UPDATE users SET active = true",
                ),
            )),
            true,
        ));

        let error = DbFluxServer::run_explain_request(
            connection.clone(),
            ExplainRequest::new(TableRef::new("users")).with_query("SELECT 1"),
            "Preview",
        )
        .await
        .expect_err("non-read-only preview plans must be rejected");

        assert!(error.contains("non-read-only preview query"));
        assert!(
            connection
                .executed_queries
                .lock()
                .expect("executed queries mutex poisoned")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn run_explain_request_consults_the_connections_language_service() {
        // `OpenSearchPpl` falls back to `Read` (and executes) with no driver
        // service; a driver service overriding `classify_execution` to
        // `Destructive` must be consulted and reject the preview instead.
        let plan = Some(SemanticPlan::single_query(
            SemanticPlanKind::Query,
            dbflux_core::PlannedQuery::new(QueryLanguage::OpenSearchPpl, "source=logs | head 1"),
        ));

        let connection_without_override = Arc::new(TestConnection::new(plan.clone(), true));
        DbFluxServer::run_explain_request(
            connection_without_override.clone(),
            ExplainRequest::new(TableRef::new("logs")).with_query("source=logs | head 1"),
            "Preview",
        )
        .await
        .expect("fallback classification allows a read-only preview");

        let connection_with_override =
            Arc::new(TestConnection::new(plan, true).with_destructive_language_service());
        let error = DbFluxServer::run_explain_request(
            connection_with_override,
            ExplainRequest::new(TableRef::new("logs")).with_query("source=logs | head 1"),
            "Preview",
        )
        .await
        .expect_err("driver language service must be consulted and reject the preview");

        assert!(error.contains("non-read-only preview query"));
    }
}
