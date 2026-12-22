//! Destructive operation tools (DELETE, TRUNCATE).
//!
//! These tools require special validation and authorization due to their
//! destructive nature. All operations are classified as `Destructive` and
//! may require human approval.

use crate::{
    DbFluxServer,
    helper::{IntoErrorData, *},
    state::ServerState,
    tools::{DropDatabaseParams, DropTableParams},
};
use dbflux_core::{
    DatabaseCategory, DocumentDelete, DocumentFilter, MutationRequest, QueryRequest,
    SemanticRequest, SqlDeleteRequest, SqlDialect, TableRef, parse_semantic_filter_json,
};
use rmcp::{
    ErrorData, handler::server::wrapper::Parameters, model::CallToolResult, schemars::JsonSchema,
    tool, tool_router,
};
use serde::Deserialize;

#[derive(Debug, Deserialize, JsonSchema)]
pub struct DeleteRecordsParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(description = "Table or collection name")]
    pub table: String,

    #[schemars(description = crate::tools::REQUIRED_WHERE_FILTER_DESCRIPTION)]
    pub r#where: serde_json::Value,

    #[schemars(description = "Columns to return from deleted records")]
    pub returning: Option<Vec<String>>,
}

#[derive(Debug, Deserialize, JsonSchema)]
pub struct TruncateTableParams {
    #[schemars(description = "Connection ID from DBFlux configuration")]
    pub connection_id: String,

    #[schemars(description = "Table name to truncate")]
    pub table: String,

    #[schemars(description = "Confirmation string - must match table name exactly")]
    pub confirm: String,
}

pub const DELETE_WHERE_REQUIRED_ERROR: &str =
    "DELETE requires a WHERE clause to prevent accidental full table deletion";

pub const TRUNCATE_CONFIRMATION_ERROR: &str = "Confirmation string must match table name exactly";

pub fn validate_delete_params(params: &DeleteRecordsParams) -> Result<(), String> {
    if params.r#where.is_null()
        || (params.r#where.is_object() && params.r#where.as_object().is_none_or(|o| o.is_empty()))
        || (params.r#where.is_array() && params.r#where.as_array().is_none_or(|a| a.is_empty()))
        || (params.r#where.is_string()
            && params.r#where.as_str().is_none_or(|s| s.trim().is_empty()))
    {
        return Err(DELETE_WHERE_REQUIRED_ERROR.to_string());
    }
    Ok(())
}

pub fn validate_truncate_params(params: &TruncateTableParams) -> Result<(), String> {
    if params.confirm != params.table {
        return Err(TRUNCATE_CONFIRMATION_ERROR.to_string());
    }
    Ok(())
}

#[tool_router(router = destructive_router, vis = "pub")]
impl DbFluxServer {
    #[tool(description = "Delete records matching a filter (requires WHERE clause)")]
    async fn delete_records(
        &self,
        Parameters(params): Parameters<DeleteRecordsParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use crate::tools::validate_delete_params;
        use dbflux_policy::ExecutionClassification;

        // Validate WHERE clause is present and not empty
        validate_delete_params(&params).map_err(|e| ErrorData::invalid_params(e, None))?;

        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let table = params.table.clone();
        let filter = params.r#where.clone();
        let returning = params.returning.clone();

        self.governance
            .authorize_and_execute_audited(
                "delete_records",
                Some(&params.connection_id),
                ExecutionClassification::Destructive,
                move || async move {
                    use crate::governance::AuditDetails;

                    let (result, sql_text) = Self::delete_records_impl(
                        state,
                        &connection_id,
                        &table,
                        &filter,
                        returning.as_deref(),
                    )
                    .await
                    .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails { query: sql_text },
                    ))
                },
            )
            .await
    }

    #[tool(description = "Truncate a table (remove all records, requires confirmation)")]
    async fn truncate_table(
        &self,
        Parameters(params): Parameters<TruncateTableParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use crate::tools::validate_truncate_params;
        use dbflux_policy::ExecutionClassification;

        // Validate confirmation matches table name
        validate_truncate_params(&params).map_err(|e| ErrorData::invalid_params(e, None))?;

        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let table = params.table.clone();

        self.governance
            .authorize_and_execute_audited(
                "truncate_table",
                Some(&params.connection_id),
                ExecutionClassification::Destructive,
                move || async move {
                    use crate::governance::AuditDetails;

                    let (result, sql) = Self::truncate_table_impl(state, &connection_id, &table)
                        .await
                        .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails { query: Some(sql) },
                    ))
                },
            )
            .await
    }

    #[tool(description = "Drop a table (requires confirmation matching table name)")]
    async fn drop_table(
        &self,
        Parameters(params): Parameters<DropTableParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use crate::tools::validate_drop_table_params;
        use dbflux_policy::ExecutionClassification;

        // Validate confirmation matches table name
        validate_drop_table_params(&params)?;

        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let table = params.table.clone();
        let cascade = params.cascade.unwrap_or(false);
        let if_exists = params.if_exists.unwrap_or(true);

        self.governance
            .authorize_and_execute_audited(
                "drop_table",
                Some(&params.connection_id),
                ExecutionClassification::AdminDestructive,
                move || async move {
                    use crate::governance::AuditDetails;

                    let (result, sql) =
                        Self::drop_table_impl(state, &connection_id, &table, cascade, if_exists)
                            .await
                            .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails { query: Some(sql) },
                    ))
                },
            )
            .await
    }

    #[tool(description = "Drop a database (requires confirmation matching database name)")]
    async fn drop_database(
        &self,
        Parameters(params): Parameters<DropDatabaseParams>,
    ) -> Result<CallToolResult, ErrorData> {
        use crate::tools::validate_drop_database_params;
        use dbflux_policy::ExecutionClassification;

        // Validate confirmation matches database name
        validate_drop_database_params(&params)?;

        let state = self.state.clone();
        let connection_id = params.connection_id.clone();
        let database = params.database.clone();
        let if_exists = params.if_exists.unwrap_or(true);

        self.governance
            .authorize_and_execute_audited(
                "drop_database",
                Some(&params.connection_id),
                ExecutionClassification::AdminDestructive,
                move || async move {
                    use crate::governance::AuditDetails;

                    let (result, sql) =
                        Self::drop_database_impl(state, &connection_id, &database, if_exists)
                            .await
                            .map_err(|e| e.into_error_data())?;

                    Ok((
                        CallToolResult::success(vec![to_json_content(&result)?]),
                        AuditDetails { query: Some(sql) },
                    ))
                },
            )
            .await
    }

    async fn delete_records_impl(
        state: ServerState,
        connection_id: &str,
        table: &str,
        filter: &serde_json::Value,
        returning: Option<&[String]>,
    ) -> Result<(serde_json::Value, Option<String>), String> {
        let connection = Self::get_or_connect(state, connection_id).await?;

        if connection.metadata().category == DatabaseCategory::Document {
            let delete =
                DocumentDelete::new(table.to_string(), DocumentFilter::new(filter.clone())).many();
            let result = Self::execute_connection_blocking(
                connection.clone(),
                crate::execution::DriverWork::PointOfNoReturn,
                move |connection| {
                    connection
                        .delete_document(&delete)
                        .map_err(|e| format!("Delete error: {}", e))
                },
            )
            .await?;

            return Ok((serde_json::json!({ "deleted": result.affected_rows }), None));
        }

        let mutation = Self::build_relational_delete_mutation(table, filter, returning)?;
        let semantic_request = SemanticRequest::Mutation(mutation);

        let result = Self::execute_connection_blocking(
            connection.clone(),
            crate::execution::DriverWork::PointOfNoReturn,
            move |c| {
                let plan = c
                    .plan_semantic_request(&semantic_request)
                    .map_err(|e| format!("Delete planning error: {}", e))?;
                let sql_text = plan.primary_query().map(|q| q.text.clone());
                let planned_query = plan
                    .primary_query()
                    .cloned()
                    .ok_or_else(|| "driver returned no executable query".to_string())?;
                let request = planned_query.into_query_request();
                let result = c
                    .execute(&request)
                    .map_err(|e| format!("Delete error: {}", e))?;
                Ok((result, sql_text))
            },
        )
        .await?;

        let (query_result, sql_text) = result;
        Ok((
            serialize_mutation_result(&query_result, "deleted", returning.is_some()),
            sql_text,
        ))
    }

    fn build_relational_delete_mutation(
        table: &str,
        filter: &serde_json::Value,
        returning: Option<&[String]>,
    ) -> Result<MutationRequest, String> {
        let semantic_filter = parse_semantic_filter_json(filter)?
            .ok_or_else(|| DELETE_WHERE_REQUIRED_ERROR.to_string())?;

        let table_ref = TableRef::from_qualified(table);

        let mut delete = SqlDeleteRequest::new(table_ref.name, table_ref.schema, semantic_filter);

        if let Some(returning) = returning
            && !returning.is_empty()
        {
            delete = delete.with_returning(returning.to_vec());
        }

        Ok(MutationRequest::sql_delete_many(delete))
    }

    async fn truncate_table_impl(
        state: ServerState,
        connection_id: &str,
        table: &str,
    ) -> Result<(serde_json::Value, String), String> {
        let connection = Self::get_or_connect(state, connection_id).await?;

        let sql = connection.build_truncate_sql(table).map_err(|error| {
            format!(
                "Truncate is not supported by the {:?} driver: {error}",
                connection.kind()
            )
        })?;
        let sql_for_audit = sql.clone();

        let request = QueryRequest::new(&sql);
        Self::execute_connection_blocking(
            connection.clone(),
            crate::execution::DriverWork::PointOfNoReturn,
            move |connection| {
                connection
                    .execute(&request)
                    .map_err(|e| format!("Truncate error: {}", e))
                    .map(|result| {
                        #[cfg(feature = "telemetry")]
                        crate::helper::observe_query_result(&result);
                        drop(result);
                    })
            },
        )
        .await?;

        Ok((
            serde_json::json!({
                "truncated": true,
                "table": table,
            }),
            sql_for_audit,
        ))
    }

    /// Builds the `DROP TABLE` statement through the connection's dialect, the
    /// same builder the UI drop uses. A `cascade` request on a database
    /// without `DROP TABLE ... CASCADE` is an error rather than invalid SQL.
    fn build_drop_table_sql(
        dialect: &dyn SqlDialect,
        table: &str,
        if_exists: bool,
        cascade: bool,
    ) -> Result<String, String> {
        let table_ref = TableRef::from_qualified(table);

        dialect
            .drop_table_statement(
                table_ref.schema.as_deref(),
                &table_ref.name,
                if_exists,
                cascade,
            )
            .map_err(|error| format!("Drop table error: {}", error))
    }

    async fn drop_table_impl(
        state: ServerState,
        connection_id: &str,
        table: &str,
        cascade: bool,
        if_exists: bool,
    ) -> Result<(serde_json::Value, String), String> {
        let connection = Self::get_or_connect(state, connection_id).await?;
        let sql = Self::build_drop_table_sql(connection.dialect(), table, if_exists, cascade)?;
        let sql_for_audit = sql.clone();

        let request = QueryRequest::new(&sql);
        Self::execute_connection_blocking(
            connection.clone(),
            crate::execution::DriverWork::PointOfNoReturn,
            move |connection| {
                connection
                    .execute(&request)
                    .map_err(|e| format!("Drop table error: {}", e))
                    .map(|result| {
                        #[cfg(feature = "telemetry")]
                        crate::helper::observe_query_result(&result);
                        drop(result);
                    })
            },
        )
        .await?;

        Ok((
            serde_json::json!({
                "dropped": true,
                "table": table,
            }),
            sql_for_audit,
        ))
    }

    async fn drop_database_impl(
        state: ServerState,
        connection_id: &str,
        database: &str,
        if_exists: bool,
    ) -> Result<(serde_json::Value, String), String> {
        let connection = Self::get_or_connect(state, connection_id).await?;
        let dialect = connection.dialect();

        let if_exists_clause = if if_exists { "IF EXISTS " } else { "" };
        let db_quoted = dialect.quote_identifier(database);

        let sql = format!("DROP DATABASE {}{}", if_exists_clause, db_quoted);
        let sql_for_audit = sql.clone();

        let request = QueryRequest::new(&sql);
        Self::execute_connection_blocking(
            connection.clone(),
            crate::execution::DriverWork::PointOfNoReturn,
            move |connection| {
                connection
                    .execute(&request)
                    .map_err(|e| format!("Drop database error: {}", e))
                    .map(|result| {
                        #[cfg(feature = "telemetry")]
                        crate::helper::observe_query_result(&result);
                        drop(result);
                    })
            },
        )
        .await?;

        Ok((
            serde_json::json!({
                "dropped": true,
                "database": database,
            }),
            sql_for_audit,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "telemetry")]
    #[test]
    fn telemetry_discarded_destructive_results_reject_semantic_failure() {
        // A workspace build unifies features, and with telemetry enabled this
        // fixture's future is large enough to overflow the default test stack.
        // Its own thread makes the headroom explicit instead of depending on
        // what else the build enabled.
        std::thread::Builder::new()
            .name("destructive-telemetry".to_string())
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("runtime")
                    .block_on(telemetry_discarded_destructive_results_body())
            })
            .expect("test thread")
            .join()
            .expect("test thread");
    }

    #[cfg(feature = "telemetry")]
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    async fn telemetry_discarded_destructive_results_body() {
        use crate::{
            connection_cache::CachedConnection,
            governance::tests::{create_test_state, mcp_tool_credits, with_usage_owner},
            telemetry_usage::scope_call,
        };
        use dbflux_core::{ConnectionProfile, DbConfig, DbKind, QueryResult};
        use dbflux_test_support::fake_driver::FakeDriver;
        struct DestructiveFixture(std::sync::Arc<dyn dbflux_core::Connection>);
        impl dbflux_core::Connection for DestructiveFixture {
            fn metadata(&self) -> &dbflux_core::DriverMetadata {
                self.0.metadata()
            }
            fn dialect(&self) -> &dyn dbflux_core::SqlDialect {
                self.0.dialect()
            }
            fn kind(&self) -> dbflux_core::DbKind {
                self.0.kind()
            }
            fn execute(&self, request: &QueryRequest) -> Result<QueryResult, dbflux_core::DbError> {
                self.0.execute(request)
            }
            fn ping(&self) -> Result<(), dbflux_core::DbError> {
                self.0.ping()
            }
            fn close(&mut self) -> Result<(), dbflux_core::DbError> {
                Ok(())
            }
            fn cancel(
                &self,
                handle: &dbflux_core::QueryHandle,
            ) -> Result<(), dbflux_core::DbError> {
                self.0.cancel(handle)
            }
            fn schema(&self) -> Result<dbflux_core::SchemaSnapshot, dbflux_core::DbError> {
                self.0.schema()
            }
            fn schema_loading_strategy(&self) -> dbflux_core::SchemaLoadingStrategy {
                self.0.schema_loading_strategy()
            }
            fn build_truncate_sql(&self, _table: &str) -> Result<String, dbflux_core::DbError> {
                Ok("TRUNCATE private_fake_table".into())
            }
        }
        let state = create_test_state();
        let mut policy = dbflux_mcp::builtin_policies()
            .into_iter()
            .find(|policy| policy.id == "builtin/admin")
            .expect("policy");
        policy.allowed_classes.append(&mut policy.approval_classes);
        state
            .runtime
            .write()
            .await
            .upsert_policy_mut(policy)
            .expect("allow destructive");
        let (responses, finishes, counts, leases) =
            with_usage_owner(state, |middleware| async move {
                let mut responses = Vec::new();
                for tool in ["truncate_table", "drop_table", "drop_database"] {
                    for failure in [true, false] {
                        let mut query = QueryResult::empty();
                        if failure {
                            query.metadata_extra = Some(std::collections::HashMap::from([(
                                "script_failure".into(),
                                serde_json::json!(true),
                            )]));
                        }
                        let driver = FakeDriver::new(DbKind::SQLite).with_default_result(query);
                        let profile = ConnectionProfile::new(
                            "private",
                            DbConfig::SQLite {
                                path: std::path::PathBuf::from("unused-private-fake"),
                                connection_id: None,
                            },
                        );
                        let connection: std::sync::Arc<dyn dbflux_core::Connection> =
                            std::sync::Arc::new(DestructiveFixture(
                                driver
                                    .connect_arc(&profile)
                                    .expect("fake connection, no I/O"),
                            ));
                        middleware.state.connection_cache.write().await.insert(
                            "private-connection".into(),
                            std::sync::Arc::new(CachedConnection::new(connection, None)),
                        );
                        let result = scope_call(middleware.authorize_and_execute(
                            tool,
                            None,
                            dbflux_policy::ExecutionClassification::AdminDestructive,
                            || async {
                                let state = middleware.state.clone();
                                let (value, _sql) = match tool {
                                    "truncate_table" => {
                                        DbFluxServer::truncate_table_impl(
                                            state,
                                            "private-connection",
                                            "items",
                                        )
                                        .await
                                    }
                                    "drop_table" => {
                                        DbFluxServer::drop_table_impl(
                                            state,
                                            "private-connection",
                                            "items",
                                            false,
                                            true,
                                        )
                                        .await
                                    }
                                    "drop_database" => {
                                        DbFluxServer::drop_database_impl(
                                            state,
                                            "private-connection",
                                            "private_database",
                                            true,
                                        )
                                        .await
                                    }
                                    _ => unreachable!(),
                                }
                                .map_err(|error| rmcp::ErrorData::internal_error(error, None))?;
                                Ok(CallToolResult::success(vec![to_json_content(&value)?]))
                            },
                        ))
                        .await
                        .expect("unchanged successful response");
                        responses.push(result);
                    }
                }
                responses
            })
            .await;
        for [first, second] in responses.as_chunks::<2>().0 {
            assert_eq!(
                serde_json::to_value(first).expect("serialize"),
                serde_json::to_value(second).expect("serialize")
            );
        }
        assert_eq!(finishes, [false, true, false, true, false, true]);
        assert_eq!(counts, mcp_tool_credits(3));
        assert_eq!(leases, 0);
    }

    #[test]
    fn test_build_relational_delete_mutation_uses_semantic_filter_and_returning() {
        let mutation = DbFluxServer::build_relational_delete_mutation(
            "public.users",
            &serde_json::json!({"status": "inactive"}),
            Some(&["id".to_string()]),
        )
        .expect("relational delete mutation should build");

        let MutationRequest::SqlDeleteMany(delete) = mutation else {
            panic!("expected a sql delete-many mutation");
        };

        assert_eq!(delete.table, "users");
        assert_eq!(delete.schema.as_deref(), Some("public"));
        assert_eq!(delete.returning.as_deref(), Some(&["id".to_string()][..]));
    }

    #[test]
    fn build_drop_table_sql_uses_the_dialect_builder() {
        let sql = DbFluxServer::build_drop_table_sql(
            &dbflux_core::DefaultSqlDialect,
            "public.orders",
            true,
            false,
        )
        .expect("a plain drop builds");

        assert_eq!(sql, "DROP TABLE IF EXISTS \"public\".\"orders\"");
    }

    #[test]
    fn build_drop_table_sql_rejects_cascade_the_dialect_does_not_support() {
        let error = DbFluxServer::build_drop_table_sql(
            &dbflux_core::DefaultSqlDialect,
            "public.orders",
            true,
            true,
        )
        .expect_err("cascade is not supported by the default dialect");

        assert!(error.contains("CASCADE"), "unexpected error: {error}");
    }
}
