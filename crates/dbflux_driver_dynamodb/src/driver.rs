use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

#[cfg(test)]
use aws_config::{BehaviorVersion, Region};
use aws_sdk_dynamodb::config::{Builder as DynamoConfigBuilder, Credentials};
use aws_sdk_dynamodb::error::ProvideErrorMetadata;
use aws_sdk_dynamodb::operation::batch_write_item::BatchWriteItemError;
use aws_sdk_dynamodb::operation::delete_item::DeleteItemError;
use aws_sdk_dynamodb::operation::delete_table::DeleteTableError;
use aws_sdk_dynamodb::operation::describe_table::DescribeTableError;
use aws_sdk_dynamodb::operation::execute_statement::ExecuteStatementError;
use aws_sdk_dynamodb::operation::list_tables::ListTablesError;
use aws_sdk_dynamodb::operation::put_item::PutItemError;
use aws_sdk_dynamodb::operation::query::QueryError;
use aws_sdk_dynamodb::operation::scan::ScanError;
use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, KeySchemaElement, KeyType, PutRequest,
    ScalarAttributeType, Select, WriteRequest,
};
use aws_sdk_dynamodb::{Client, types::TableDescription};
use dbflux_aws::egress::AwsEgress;
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    CollectionBrowseRequest, CollectionCountRequest, CollectionIndexInfo, CollectionInfo,
    CollectionRef, ColumnKind, ColumnMeta, Connection, ConnectionErrorFormatter, ConnectionExt,
    ConnectionProfile, DangerousQueryKind, DatabaseCategory, DatabaseInfo, DbConfig, DbDriver,
    DbError, DbKind, DbSchemaInfo, DdlCapabilities, DeploymentClass, DiagnosticSeverity,
    DocumentConnection, DocumentDelete, DocumentInsert, DocumentSchema, DocumentUpdate,
    DriverCapabilities, DriverFormDef, DriverLimits, DriverMetadata, EditorDiagnostic,
    EditorLanguageProfile, ExecutionClassification, FieldInfo, FormFieldKind, FormSection, FormTab,
    FormValues, FormattedError, Icon, IndexData, IndexDirection, KeyValueConnection,
    LanguageService, LocalAccess, MutationCapabilities, Pagination, PaginationStyle,
    QueryCapabilities, QueryErrorFormatter, QueryGenerator, QueryLanguage, QueryRequest,
    QueryResult, RelationalConnection, SchemaDropTarget, SchemaLoadingStrategy, SchemaObjectKind,
    SchemaSnapshot, SemanticFieldRef, SemanticFilter, SemanticPlan, SemanticPlanKind,
    SemanticRequest, SqlDialect, TableInfo, TextPosition, TextPositionRange,
    TransactionCapabilities, TransferFamily, ValidationResult, Value, WhereOperator, field,
    field_required,
};

use crate::query_generator::DynamoQueryGenerator;
use crate::query_parser::{
    DynamoCommandEnvelope, DynamoFilterFallback, DynamoReadOptions, parse_command_envelope,
};

pub static DYNAMODB_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![
            FormSection {
                title: "AWS".into(),
                icon: Some(dbflux_core::FormSectionIcon::Cloud),
                fields: vec![
                    field_required("region", "Region", FormFieldKind::Text, "us-east-1"),
                    field(
                        "profile",
                        "Profile",
                        FormFieldKind::AuthProfileRef { provider_id: None },
                        "",
                    ),
                ],
            },
            FormSection {
                title: "Target".into(),
                icon: Some(dbflux_core::FormSectionIcon::Database),
                fields: vec![
                    field(
                        "endpoint",
                        "Endpoint Override",
                        FormFieldKind::Text,
                        "http://localhost:8000",
                    ),
                    field("table", "Default Table", FormFieldKind::Text, "optional"),
                ],
            },
        ],
    }],
});

const DYNAMODB_DEFAULT_DATABASE: &str = "dynamodb";
const DYNAMODB_BATCH_WRITE_WINDOW: usize = 25;
const DYNAMODB_BATCH_WRITE_MAX_ATTEMPTS: u32 = 5;
const DYNAMODB_BATCH_WRITE_BASE_BACKOFF_MS: u64 = 50;

fn dynamo_filter_json_from_request(
    legacy_filter: Option<&serde_json::Value>,
    semantic_filter: Option<&SemanticFilter>,
) -> Result<Option<serde_json::Value>, DbError> {
    match semantic_filter {
        Some(filter) => Ok(Some(dynamo_filter_json_from_semantic(filter)?)),
        None => Ok(legacy_filter.cloned()),
    }
}

fn dynamo_filter_json_from_semantic(filter: &SemanticFilter) -> Result<serde_json::Value, DbError> {
    match filter {
        SemanticFilter::Predicate(predicate) => {
            let field_name = dynamo_filter_field_name(&predicate.field)?;
            let filter_value = match predicate.operator {
                WhereOperator::Eq => predicate
                    .value
                    .as_ref()
                    .map(Value::to_serde_json)
                    .ok_or_else(|| {
                        DbError::query_failed("DynamoDB semantic filter requires a value")
                    })?,
                WhereOperator::Null => serde_json::Value::Null,
                WhereOperator::Ne => dynamo_operator_filter("$ne", predicate.value.as_ref())?,
                WhereOperator::Gt => dynamo_operator_filter("$gt", predicate.value.as_ref())?,
                WhereOperator::Gte => dynamo_operator_filter("$gte", predicate.value.as_ref())?,
                WhereOperator::Lt => dynamo_operator_filter("$lt", predicate.value.as_ref())?,
                WhereOperator::Lte => dynamo_operator_filter("$lte", predicate.value.as_ref())?,
                unsupported => {
                    return Err(DbError::NotSupported(format!(
                        "DynamoDB semantic filters do not support operator {:?}",
                        unsupported
                    )));
                }
            };

            let mut object = serde_json::Map::new();
            object.insert(field_name, filter_value);
            Ok(serde_json::Value::Object(object))
        }
        SemanticFilter::And(filters) => dynamo_logical_filter_json("$and", filters),
        SemanticFilter::Or(filters) => dynamo_logical_filter_json("$or", filters),
        SemanticFilter::Not(_) => Err(DbError::NotSupported(
            "DynamoDB semantic filters do not support NOT expressions".into(),
        )),
    }
}

fn dynamo_logical_filter_json(
    operator: &str,
    filters: &[SemanticFilter],
) -> Result<serde_json::Value, DbError> {
    if filters.is_empty() {
        return Err(DbError::query_failed(format!(
            "DynamoDB semantic filter '{}' requires at least one child expression",
            operator
        )));
    }

    let mut object = serde_json::Map::new();
    object.insert(
        operator.to_string(),
        serde_json::Value::Array(
            filters
                .iter()
                .map(dynamo_filter_json_from_semantic)
                .collect::<Result<Vec<_>, _>>()?,
        ),
    );
    Ok(serde_json::Value::Object(object))
}

fn dynamo_operator_filter(
    operator: &str,
    value: Option<&Value>,
) -> Result<serde_json::Value, DbError> {
    let value =
        value.ok_or_else(|| DbError::query_failed("DynamoDB semantic filter requires a value"))?;

    let mut object = serde_json::Map::new();
    object.insert(operator.to_string(), Value::to_serde_json(value));
    Ok(serde_json::Value::Object(object))
}

fn dynamo_filter_field_name(field: &SemanticFieldRef) -> Result<String, DbError> {
    match field {
        SemanticFieldRef::Column(column) => Ok(column.qualified_name()),
        SemanticFieldRef::Path(segments) => {
            if segments.is_empty() {
                return Err(DbError::query_failed(
                    "DynamoDB semantic filter path must contain at least one segment",
                ));
            }

            Ok(segments.join("."))
        }
    }
}

fn dynamo_preview_text(value: &serde_json::Value) -> Result<String, DbError> {
    serde_json::to_string_pretty(value).map_err(|error| {
        DbError::query_failed(format!("Failed to render DynamoDB preview: {error}"))
    })
}

fn plan_dynamo_collection_browse(
    request: &CollectionBrowseRequest,
) -> Result<SemanticPlan, DbError> {
    let filter =
        dynamo_filter_json_from_request(request.filter.as_ref(), request.semantic_filter.as_ref())?;

    let mut envelope = serde_json::Map::new();
    envelope.insert("op".into(), serde_json::Value::String("scan".into()));
    envelope.insert(
        "database".into(),
        serde_json::Value::String(request.collection.database.clone()),
    );
    envelope.insert(
        "table".into(),
        serde_json::Value::String(request.collection.name.clone()),
    );
    envelope.insert(
        "limit".into(),
        serde_json::Value::from(request.pagination.limit()),
    );
    envelope.insert(
        "offset".into(),
        serde_json::Value::from(request.pagination.offset()),
    );

    if let Some(filter) = filter {
        envelope.insert("filter".into(), filter);
    }

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(
            QueryLanguage::Custom("DynamoDB".into()),
            dynamo_preview_text(&serde_json::Value::Object(envelope))?,
        )
        .with_database(Some(request.collection.database.clone())),
    ))
}

fn plan_dynamo_collection_count(request: &CollectionCountRequest) -> Result<SemanticPlan, DbError> {
    let filter =
        dynamo_filter_json_from_request(request.filter.as_ref(), request.semantic_filter.as_ref())?;

    let mut envelope = serde_json::Map::new();
    envelope.insert("op".into(), serde_json::Value::String("scan".into()));
    envelope.insert(
        "database".into(),
        serde_json::Value::String(request.collection.database.clone()),
    );
    envelope.insert(
        "table".into(),
        serde_json::Value::String(request.collection.name.clone()),
    );
    envelope.insert("select".into(), serde_json::Value::String("COUNT".into()));

    if let Some(filter) = filter {
        envelope.insert("filter".into(), filter);
    }

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(
            QueryLanguage::Custom("DynamoDB".into()),
            dynamo_preview_text(&serde_json::Value::Object(envelope))?,
        )
        .with_database(Some(request.collection.database.clone())),
    )
    .with_warning("Preview uses a scan-shaped envelope; execution may optimize to Query when the filter matches the table key schema."))
}

fn plan_dynamo_mutation(mutation: &dbflux_core::MutationRequest) -> Result<SemanticPlan, DbError> {
    static GENERATOR: DynamoQueryGenerator = DynamoQueryGenerator;

    GENERATOR.plan_mutation(mutation).ok_or_else(|| {
        DbError::NotSupported("DynamoDB semantic planning does not support this mutation".into())
    })
}

fn plan_dynamo_semantic_request(request: &SemanticRequest) -> Result<SemanticPlan, DbError> {
    match request {
        SemanticRequest::CollectionBrowse(request) => plan_dynamo_collection_browse(request),
        SemanticRequest::CollectionCount(request) => plan_dynamo_collection_count(request),
        SemanticRequest::Aggregate(_) => Err(DbError::NotSupported(
            "DynamoDB semantic planning does not support aggregate requests".into(),
        )),
        SemanticRequest::Mutation(mutation) => plan_dynamo_mutation(mutation),
        _ => Err(DbError::NotSupported(
            "DynamoDB semantic planning does not support this request".into(),
        )),
    }
}

pub static DYNAMODB_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "dynamodb".into(),
    display_name: "DynamoDB".into(),
    description: "AWS managed NoSQL key-value and document database".into(),
    category: DatabaseCategory::Document,
    transfer_family: TransferFamily::Incompatible,
    deployment_class: Some(DeploymentClass::CloudManaged),
    query_language: QueryLanguage::Custom("DynamoDB".into()),
    capabilities: DriverCapabilities::from_bits_truncate(
        DriverCapabilities::AUTHENTICATION.bits()
            | DriverCapabilities::PAGINATION.bits()
            | DriverCapabilities::FILTERING.bits()
            | DriverCapabilities::INSERT.bits()
            | DriverCapabilities::UPDATE.bits()
            | DriverCapabilities::DELETE.bits()
            | DriverCapabilities::NESTED_DOCUMENTS.bits()
            | DriverCapabilities::ARRAYS.bits()
            | DriverCapabilities::REQUEST_ROW_LIMIT.bits()
            | DriverCapabilities::PROVIDED_STREAM.bits(),
    ),
    default_port: None,
    uri_scheme: "dynamodb".into(),
    icon: Icon::Dynamodb,
    syntax: None,
    query: Some(QueryCapabilities {
        pagination: vec![PaginationStyle::PageToken],
        where_operators: vec![
            WhereOperator::Eq,
            WhereOperator::Ne,
            WhereOperator::Gt,
            WhereOperator::Gte,
            WhereOperator::Lt,
            WhereOperator::Lte,
            WhereOperator::In,
            WhereOperator::NotIn,
            WhereOperator::And,
            WhereOperator::Or,
            WhereOperator::Not,
        ],
        supports_order_by: true,
        order_by_mode: dbflux_core::OrderByMode::SortKeyOnly,
        supports_group_by: false,
        supports_having: false,
        supports_distinct: false,
        supports_limit: true,
        supports_offset: false,
        supports_joins: false,
        supports_subqueries: false,
        supports_union: false,
        supports_intersect: false,
        supports_except: false,
        supports_case_expressions: false,
        supports_window_functions: false,
        supports_ctes: false,
        supports_explain: false,
        supports_explain_analyze: false,
        max_query_parameters: 0,
        max_order_by_columns: 1,
        max_group_by_columns: 0,
    }),
    mutation: Some(MutationCapabilities {
        supports_insert: true,
        supports_update: true,
        supports_delete: true,
        // Single-item upsert is supported (PutItem is an upsert). The execution
        // path rejects only `many && upsert`; see `update_many_with_upsert`.
        supports_upsert: true,
        supports_returning: false,
        supports_batch: true,
        supports_bulk_update: false,
        supports_bulk_delete: false,
        max_insert_values: 25,
    }),
    ddl: Some(DdlCapabilities {
        supports_create_database: false,
        supports_drop_database: false,
        supports_create_table: false,
        supports_drop_table: true,
        supports_alter_table: false,
        supports_create_index: false,
        supports_drop_index: false,
        supports_create_view: false,
        supports_drop_view: false,
        supports_create_trigger: false,
        supports_drop_trigger: false,
        transactional_ddl: false,
        supports_add_column: false,
        supports_drop_column: false,
        supports_rename_column: false,
        supports_alter_column: false,
        supports_add_constraint: false,
        supports_drop_constraint: false,
    }),
    transactions: Some(TransactionCapabilities {
        supports_transactions: false,
        supported_isolation_levels: vec![],
        default_isolation_level: None,
        supports_savepoints: false,
        supports_nested_transactions: false,
        supports_read_only: false,
        supports_deferrable: false,
    }),
    limits: Some(DriverLimits {
        max_query_length: 0,
        max_parameters: 0,
        max_result_rows: 0,
        max_connections: 0,
        max_nested_subqueries: 0,
        max_identifier_length: 0,
        max_columns: 0,
        max_indexes_per_table: 0,
        max_bulk_insert_rows: 0,
    }),
    ssl_modes: None,
    ssl_cert_fields: None,
    classification_override: None,
    default_chunk_size: None,
    supports_lock_timeout: false,
    editor_profile: Some(EditorLanguageProfile {
        editor_mode: "sql".to_string(),
        supports_connection_context: true,
        placeholder: "-- SELECT * FROM \"table\" WHERE pk = '...'".to_string(),
        comment_prefix: "--".to_string(),
    }),
});

pub const DYNAMODB_MVP_SUPPORTED_FLOWS: &[&str] = &[
    "connect",
    "test_connection",
    "list_tables",
    "table_details",
    "browse_collection_scan",
    "browse_collection_query_when_key_predicate_is_valid",
    "count_collection",
    "insert_document_single_item_put",
    "update_document_single_item_update",
    "delete_document_single_item_delete",
    "execute_scan",
    "execute_query",
    "execute_put",
    "execute_update",
    "execute_delete",
];

pub const DYNAMODB_MVP_UNSUPPORTED_FLOWS: &[&str] = &[
    "multi_item_transactions",
    "advanced_partiql_workflows",
    "streams_changefeeds",
    "dax",
    "global_tables_controls",
    "bulk_many_update",
    "bulk_many_delete",
    "specialized_dynamodb_ui_panels",
];

pub struct DynamoDriver;

impl DynamoDriver {
    pub fn new() -> Self {
        Self
    }
}

impl Default for DynamoDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl DbDriver for DynamoDriver {
    fn daemon_egress_refusal(
        &self,
        profile: &ConnectionProfile,
        mode: dbflux_core::DaemonEgressMode,
    ) -> Option<String> {
        dbflux_core::daemon_egress::gated_refusal(self, profile, mode, |hardened| {
            let config = profile_config(&hardened.config)?;
            AwsEgress::strict().check_endpoint(config.endpoint.as_deref())
        })
    }

    fn kind(&self) -> DbKind {
        DbKind::DynamoDB
    }

    fn metadata(&self) -> &DriverMetadata {
        &DYNAMODB_METADATA
    }

    fn picker_hint(&self) -> String {
        "AWS".to_string()
    }

    fn picker_rank(&self) -> u16 {
        1
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        "builtin:dynamodb".into()
    }

    fn form_definition(&self) -> &DriverFormDef {
        &DYNAMODB_FORM
    }

    fn imported_local_access(&self, values: &FormValues) -> Vec<(&'static str, LocalAccess)> {
        values
            .get("endpoint")
            .filter(|endpoint| !endpoint.trim().is_empty())
            .map(|_| ("endpoint", LocalAccess::CustomEndpoint))
            .into_iter()
            .collect()
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let region = values
            .get("region")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| DbError::InvalidProfile("AWS Region is required".to_string()))?
            .to_string();

        let profile = values
            .get("profile")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(|value| value.to_string());

        let endpoint = values
            .get("endpoint")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(|value| value.to_string());

        let table = values
            .get("table")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(|value| value.to_string());

        Ok(DbConfig::DynamoDB {
            region,
            profile,
            endpoint,
            table,
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        let DbConfig::DynamoDB {
            region,
            profile,
            endpoint,
            table,
        } = config
        else {
            return HashMap::new();
        };

        let mut values = HashMap::new();
        values.insert("region".to_string(), region.clone());
        values.insert("profile".to_string(), profile.clone().unwrap_or_default());
        values.insert("endpoint".to_string(), endpoint.clone().unwrap_or_default());
        values.insert("table".to_string(), table.clone().unwrap_or_default());

        values
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        _password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        connect(profile, &AwsEgress::from_profile(profile)?)
    }

    fn connect_with_transport(
        &self,
        profile: &ConnectionProfile,
        _password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
        transport: Arc<dyn dbflux_core::StreamDialer>,
    ) -> Result<Box<dyn Connection>, DbError> {
        connect(profile, &AwsEgress::through(transport))
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        let config = profile_config(&profile.config)?;
        let client = build_client(&config, &AwsEgress::from_profile(profile)?)?;

        probe_connection(&client, &config)
    }
}

fn connect(
    profile: &ConnectionProfile,
    egress: &AwsEgress,
) -> Result<Box<dyn Connection>, DbError> {
    let config = profile_config(&profile.config)?;
    let client = build_client(&config, egress)?;

    probe_connection(&client, &config)?;

    Ok(Box::new(DynamoConnection {
        client,
        default_region: config.region,
        default_table: config.table,
    }))
}

struct DynamoConnection {
    client: Client,
    default_region: String,
    default_table: Option<String>,
}

impl Connection for DynamoConnection {
    /// Every table holds items, shown as documents or as a grid.
    fn collection_facets(
        &self,
        _collection: &dbflux_core::CollectionRef,
    ) -> Vec<dbflux_core::ObjectFacet> {
        vec![
            dbflux_core::ObjectFacet::Document,
            dbflux_core::ObjectFacet::Tabular,
        ]
    }

    fn metadata(&self) -> &DriverMetadata {
        &DYNAMODB_METADATA
    }

    fn ping(&self) -> Result<(), DbError> {
        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        probe_connection(&self.client, &config)
    }

    fn close(&mut self) -> Result<(), DbError> {
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn execute(&self, req: &QueryRequest) -> Result<QueryResult, DbError> {
        let started = std::time::Instant::now();

        if req.statement_timeout.is_some() {
            return Err(DbError::NotSupported(
                "DynamoDB query execution does not support statement timeouts".to_string(),
            ));
        }
        req.refuse_read_only_enforcement("DynamoDB")?;

        if partiql_verb(&req.sql).is_some() {
            let mut result = self.execute_partiql(req)?;
            result.execution_time = started.elapsed();
            return Ok(result);
        }

        let envelope = parse_command_envelope(&req.sql)?;

        let mut result = match envelope {
            DynamoCommandEnvelope::Scan {
                database,
                table,
                filter,
                limit,
                offset,
                read_options,
            }
            | DynamoCommandEnvelope::Query {
                database,
                table,
                filter,
                limit,
                offset,
                read_options,
            } => {
                let resolved_database = database
                    .or_else(|| req.database.clone())
                    .unwrap_or_else(|| DYNAMODB_DEFAULT_DATABASE.to_string());

                let pagination = Pagination::Offset {
                    limit: envelope_read_limit(limit, req.limit),
                    offset: offset.or(req.offset.map(u64::from)).unwrap_or(0),
                };

                let request = CollectionBrowseRequest {
                    collection: CollectionRef::new(resolved_database, table),
                    pagination,
                    filter,
                    semantic_filter: None,
                    projection: None,
                    sort: None,
                };

                self.browse_collection_with_read_options(&request, &read_options, req.limit)?
            }
            DynamoCommandEnvelope::Put {
                database,
                table,
                items,
            } => {
                let insert = DocumentInsert {
                    collection: table,
                    database: Some(
                        database
                            .or_else(|| req.database.clone())
                            .unwrap_or_else(|| DYNAMODB_DEFAULT_DATABASE.to_string()),
                    ),
                    documents: items,
                };

                crud_result_to_query_result(self.insert_document(&insert)?)
            }
            DynamoCommandEnvelope::Update {
                database,
                table,
                key,
                update,
                many,
                upsert,
            } => {
                let update_request = DocumentUpdate {
                    collection: table,
                    database: Some(
                        database
                            .or_else(|| req.database.clone())
                            .unwrap_or_else(|| DYNAMODB_DEFAULT_DATABASE.to_string()),
                    ),
                    filter: dbflux_core::DocumentFilter { filter: key },
                    update,
                    many,
                    upsert,
                };

                crud_result_to_query_result(self.update_document(&update_request)?)
            }
            DynamoCommandEnvelope::Delete {
                database,
                table,
                key,
                many,
            } => {
                let delete_request = DocumentDelete {
                    collection: table,
                    database: Some(
                        database
                            .or_else(|| req.database.clone())
                            .unwrap_or_else(|| DYNAMODB_DEFAULT_DATABASE.to_string()),
                    ),
                    filter: dbflux_core::DocumentFilter { filter: key },
                    many,
                };

                crud_result_to_query_result(self.delete_document(&delete_request)?)
            }
        };

        result.execution_time = started.elapsed();
        Ok(result)
    }

    fn cancel(&self, _handle: &dbflux_core::QueryHandle) -> Result<(), DbError> {
        Err(DbError::NotSupported(
            "Query cancellation is not supported for DynamoDB".to_string(),
        ))
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        let table_names = self.fetch_table_names()?;
        let collections = table_names
            .iter()
            .map(|table_name| CollectionInfo {
                name: table_name.clone(),
                database: Some(DYNAMODB_DEFAULT_DATABASE.to_string()),
                document_count: None,
                avg_document_size: None,
                sample_fields: None,
                indexes: None,
                validator: None,
                is_capped: false,
                presentation: dbflux_core::CollectionPresentation::DataGrid,
                child_items: None,
            })
            .collect();

        Ok(SchemaSnapshot::document(DocumentSchema {
            databases: vec![DatabaseInfo {
                name: DYNAMODB_DEFAULT_DATABASE.to_string(),
                is_current: true,
            }],
            current_database: Some(DYNAMODB_DEFAULT_DATABASE.to_string()),
            collections,
        }))
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        Ok(vec![DatabaseInfo {
            name: DYNAMODB_DEFAULT_DATABASE.to_string(),
            is_current: true,
        }])
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        if database != DYNAMODB_DEFAULT_DATABASE {
            return Err(DbError::object_not_found(format!(
                "Database '{}' is not available for DynamoDB",
                database
            )));
        }

        let table_names = self.fetch_table_names()?;
        let tables = table_names
            .into_iter()
            .map(|name| TableInfo {
                name,
                schema: Some(DYNAMODB_DEFAULT_DATABASE.to_string()),
                columns: None,
                indexes: None,
                foreign_keys: None,
                constraints: None,
                sample_fields: None,
                presentation: dbflux_core::CollectionPresentation::DataGrid,
                child_items: None,
                storage_hints: None,
                pseudo_columns: Box::default(),
            })
            .collect();

        Ok(DbSchemaInfo {
            name: DYNAMODB_DEFAULT_DATABASE.to_string(),
            tables,
            views: Vec::new(),
            custom_types: None,
        })
    }

    fn drop_schema_object(
        &self,
        target: &SchemaDropTarget,
        _cascade: bool,
        if_exists: bool,
    ) -> Result<(), DbError> {
        let table_name = match target.kind {
            SchemaObjectKind::Table | SchemaObjectKind::Collection => target.name.as_str(),
            unsupported_kind => {
                return Err(DbError::NotSupported(format!(
                    "DynamoDB drop_schema_object only supports tables, got {:?}",
                    unsupported_kind
                )));
            }
        };

        if let Some(database) = target.database.as_deref()
            && database != DYNAMODB_DEFAULT_DATABASE
        {
            return Err(DbError::object_not_found(format!(
                "Database '{}' is not available for DynamoDB",
                database
            )));
        }

        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: Some(table_name.to_string()),
        };

        let runtime = runtime();
        let request = self.client.delete_table().table_name(table_name);

        match runtime.block_on(request.send()) {
            Ok(_) => Ok(()),
            Err(error) => {
                let formatted = DYNAMO_ERROR_FORMATTER.format_delete_table_error(&error, &config);

                if if_exists && formatted.code.as_deref() == Some("ResourceNotFoundException") {
                    return Ok(());
                }

                Err(classify_query_error(formatted))
            }
        }
    }

    fn table_details(
        &self,
        database: &str,
        _schema: Option<&str>,
        table: &str,
    ) -> Result<TableInfo, DbError> {
        if database != DYNAMODB_DEFAULT_DATABASE {
            return Err(DbError::object_not_found(format!(
                "Database '{}' is not available for DynamoDB",
                database
            )));
        }

        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        let runtime = runtime();
        let output = runtime
            .block_on(self.client.describe_table().table_name(table).send())
            .map_err(|error| {
                let formatted = DYNAMO_ERROR_FORMATTER.format_describe_error(&error, &config);
                classify_connection_error(formatted)
            })?;

        let description = output
            .table()
            .ok_or_else(|| DbError::object_not_found(format!("Table '{}' was not found", table)))?;

        Ok(build_table_info_from_description(
            table,
            DYNAMODB_DEFAULT_DATABASE,
            description,
        ))
    }

    fn browse_collection(&self, request: &CollectionBrowseRequest) -> Result<QueryResult, DbError> {
        let read_options = DynamoReadOptions::default();
        let mut request = request.clone();
        request.filter = dynamo_filter_json_from_request(
            request.filter.as_ref(),
            request.semantic_filter.as_ref(),
        )?;

        self.browse_collection_with_read_options(&request, &read_options, None)
    }

    fn count_collection(&self, request: &CollectionCountRequest) -> Result<u64, DbError> {
        let read_options = DynamoReadOptions::default();
        let mut request = request.clone();
        request.filter = dynamo_filter_json_from_request(
            request.filter.as_ref(),
            request.semantic_filter.as_ref(),
        )?;

        self.count_collection_with_read_options(&request, &read_options)
    }

    fn insert_document(&self, insert: &DocumentInsert) -> Result<dbflux_core::CrudResult, DbError> {
        let plan = self.plan_insert_operation(insert)?;

        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        let runtime = runtime();

        if plan.total_items == 0 {
            return Err(DbError::query_failed("Document payload is required"));
        }

        if plan.total_items == 1 {
            let item_map = plan
                .item_batches
                .first()
                .and_then(|batch| batch.first())
                .cloned()
                .ok_or_else(|| DbError::query_failed("Document payload is required"))?;

            runtime
                .block_on(
                    self.client
                        .put_item()
                        .table_name(&plan.table)
                        .set_item(Some(item_map))
                        .send(),
                )
                .map_err(|error| {
                    let formatted = DYNAMO_ERROR_FORMATTER.format_put_error(&error, &config);
                    classify_query_error(formatted)
                })?;

            return Ok(crud_result_with_affected_rows(plan.total_items));
        }

        for item_batch in &plan.item_batches {
            let write_requests = build_batch_put_write_requests(item_batch)?;
            execute_batch_write_with_retries(
                &self.client,
                &plan.table,
                write_requests,
                runtime,
                &config,
            )?;
        }

        Ok(crud_result_with_affected_rows(plan.total_items))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn update_document(&self, update: &DocumentUpdate) -> Result<dbflux_core::CrudResult, DbError> {
        if update.many && update.upsert {
            return Err(unsupported_operation(
                "update_many_with_upsert",
                "DynamoDB upsert is supported only for single-item updates.",
            ));
        }

        if update.upsert {
            let plan = self.plan_upsert_operation(update)?;

            let config = DynamoProfileConfig {
                region: self.default_region.clone(),
                profile: None,
                endpoint: None,
                table: self.default_table.clone(),
            };

            let runtime = runtime();

            let mut condition_attribute_names = HashMap::new();
            condition_attribute_names.insert("#ck0".to_string(), plan.partition_key_name.clone());

            let mut condition_expression = "attribute_exists(#ck0)".to_string();
            if let Some(sort_key_name) = plan.sort_key_name.as_ref() {
                condition_attribute_names.insert("#ck1".to_string(), sort_key_name.clone());
                condition_expression.push_str(" AND attribute_exists(#ck1)");
            }

            let mut update_names = plan.expression_attribute_names.clone();
            for (token, key_name) in condition_attribute_names {
                update_names.entry(token).or_insert(key_name);
            }

            let update_result = runtime.block_on(
                self.client
                    .update_item()
                    .table_name(&plan.table)
                    .set_key(Some(plan.key_map.clone()))
                    .update_expression(plan.update_expression)
                    .condition_expression(condition_expression)
                    .set_expression_attribute_names(Some(update_names))
                    .set_expression_attribute_values(Some(plan.expression_attribute_values.clone()))
                    .send(),
            );

            match update_result {
                Ok(_) => return Ok(crud_result_with_affected_rows(1)),
                Err(error) => {
                    let is_conditional_miss = error
                        .as_service_error()
                        .and_then(|service_error| service_error.code())
                        .is_some_and(|code| code == "ConditionalCheckFailedException");

                    if is_conditional_miss {
                        let upsert_item =
                            build_upsert_item_map(&plan.key_map, &plan.insert_attributes);

                        runtime
                            .block_on(
                                self.client
                                    .put_item()
                                    .table_name(&plan.table)
                                    .set_item(Some(upsert_item))
                                    .send(),
                            )
                            .map_err(|put_error| {
                                let formatted =
                                    DYNAMO_ERROR_FORMATTER.format_put_error(&put_error, &config);
                                classify_query_error(formatted)
                            })?;

                        return Ok(crud_result_with_affected_rows(1));
                    }

                    let formatted = DYNAMO_ERROR_FORMATTER.format_update_error(&error, &config);
                    return Err(classify_query_error(formatted));
                }
            }
        }

        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        if update.many {
            let many_plan = self.plan_update_many_operation(update)?;
            let runtime = runtime();

            let mut updated_count: usize = 0;

            for key_map in many_plan.key_maps {
                runtime
                    .block_on(
                        self.client
                            .update_item()
                            .table_name(&many_plan.table)
                            .set_key(Some(key_map))
                            .update_expression(many_plan.update_expression.clone())
                            .set_expression_attribute_names(Some(
                                many_plan.expression_attribute_names.clone(),
                            ))
                            .set_expression_attribute_values(Some(
                                many_plan.expression_attribute_values.clone(),
                            ))
                            .send(),
                    )
                    .map_err(|error| {
                        let formatted = DYNAMO_ERROR_FORMATTER.format_update_error(&error, &config);
                        classify_query_error(formatted)
                    })?;

                updated_count = updated_count.saturating_add(1);
            }

            return Ok(crud_result_with_affected_rows(updated_count));
        }

        let plan = self.plan_update_operation(update)?;
        let runtime = runtime();
        runtime
            .block_on(
                self.client
                    .update_item()
                    .table_name(&plan.table)
                    .set_key(Some(plan.key_map))
                    .update_expression(plan.update_expression)
                    .set_expression_attribute_names(Some(plan.expression_attribute_names))
                    .set_expression_attribute_values(Some(plan.expression_attribute_values))
                    .send(),
            )
            .map_err(|error| {
                let formatted = DYNAMO_ERROR_FORMATTER.format_update_error(&error, &config);
                classify_query_error(formatted)
            })?;

        Ok(crud_result_with_affected_rows(1))
    }

    fn delete_document(&self, delete: &DocumentDelete) -> Result<dbflux_core::CrudResult, DbError> {
        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        if delete.many {
            let many_plan = self.plan_delete_many_operation(delete)?;
            let runtime = runtime();

            let mut deleted_count: usize = 0;

            for key_map in many_plan.key_maps {
                runtime
                    .block_on(
                        self.client
                            .delete_item()
                            .table_name(&many_plan.table)
                            .set_key(Some(key_map))
                            .send(),
                    )
                    .map_err(|error| {
                        let formatted = DYNAMO_ERROR_FORMATTER.format_delete_error(&error, &config);
                        classify_query_error(formatted)
                    })?;

                deleted_count = deleted_count.saturating_add(1);
            }

            return Ok(crud_result_with_affected_rows(deleted_count));
        }

        let plan = self.plan_delete_operation(delete)?;

        let runtime = runtime();
        runtime
            .block_on(
                self.client
                    .delete_item()
                    .table_name(&plan.table)
                    .set_key(Some(plan.key_map))
                    .send(),
            )
            .map_err(|error| {
                let formatted = DYNAMO_ERROR_FORMATTER.format_delete_error(&error, &config);
                classify_query_error(formatted)
            })?;

        Ok(crud_result_with_affected_rows(1))
    }

    fn language_service(&self) -> &dyn LanguageService {
        &DYNAMO_LANGUAGE_SERVICE
    }

    fn query_generator(&self) -> Option<&dyn dbflux_core::QueryGenerator> {
        static GENERATOR: DynamoQueryGenerator = DynamoQueryGenerator;
        Some(&GENERATOR)
    }

    fn plan_semantic_request(&self, request: &SemanticRequest) -> Result<SemanticPlan, DbError> {
        plan_dynamo_semantic_request(request)
    }

    fn kind(&self) -> DbKind {
        DbKind::DynamoDB
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::SingleDatabase
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &dbflux_core::DefaultSqlDialect
    }

    fn build_truncate_sql(&self, _table: &str) -> Result<String, DbError> {
        // DynamoDB doesn't support TRUNCATE - use Scan + BatchWriteItem
        Ok("Scan + BatchWriteItem(delete)".to_string())
    }

    fn build_drop_index_sql(
        &self,
        _index_name: &str,
        _table_name: Option<&str>,
        _if_exists: bool,
    ) -> Result<String, DbError> {
        // DynamoDB uses UpdateTable to delete a GSI
        Ok("UpdateTable(delete GSI)".to_string())
    }

    fn version_query(&self) -> Result<&'static str, DbError> {
        // DynamoDB local doesn't have a version query; use DescribeTable
        Ok("DescribeTable")
    }

    fn supports_transactional_ddl(&self) -> bool {
        false
    }
}

impl DocumentConnection for DynamoConnection {}

impl ConnectionExt for DynamoConnection {
    fn as_relational(&self) -> Option<&dyn RelationalConnection> {
        None
    }

    fn as_document(&self) -> Option<&dyn DocumentConnection> {
        Some(self)
    }

    fn as_keyvalue(&self) -> Option<&dyn KeyValueConnection> {
        None
    }
}

impl DynamoConnection {
    /// Execute a single PartiQL statement through the DynamoDB
    /// `ExecuteStatement` API.
    ///
    /// `SELECT` statements map their returned items into a `QueryResult` (the
    /// SDK pagination token is carried as `next_page_token`); write statements
    /// (`INSERT`/`UPDATE`/`DELETE`) report an affected-row count. The request
    /// row budget is enforced on the returned items, never through the SDK
    /// `Limit`, which counts evaluated items rather than returned ones. Only single statements are supported here; the JSON command
    /// envelope remains the escape hatch for everything PartiQL cannot express.
    fn execute_partiql(&self, req: &QueryRequest) -> Result<QueryResult, DbError> {
        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        let runtime = runtime();

        // limitation: PartiQL pagination beyond page 1 needs an inbound page-token
        // seam on QueryRequest (deferred to the UI batch); only the first page is
        // returned and next_page_token is surfaced but cannot yet be fed back in.
        let request = self.client.execute_statement().statement(req.sql.trim());

        let output = runtime.block_on(request.send()).map_err(|error| {
            let formatted = DYNAMO_ERROR_FORMATTER.format_execute_statement_error(&error, &config);
            classify_query_error(formatted)
        })?;

        if partiql_verb(&req.sql) == Some(PartiqlVerb::Select) {
            let next_page_token = output.next_token().map(|token| token.to_string());
            Ok(bounded_partiql_query_result(
                output.items().to_vec(),
                next_page_token,
                req.limit,
            ))
        } else {
            // ExecuteStatement returns no affected-row count for writes, so the
            // affected count is reported as unknown rather than fabricated.
            let mut query_result =
                QueryResult::json(Vec::new(), Vec::new(), std::time::Duration::ZERO);
            query_result.affected_rows = None;
            Ok(query_result)
        }
    }

    fn browse_collection_with_read_options(
        &self,
        request: &CollectionBrowseRequest,
        read_options: &DynamoReadOptions,
        row_budget: Option<u32>,
    ) -> Result<QueryResult, DbError> {
        if request.collection.database != DYNAMODB_DEFAULT_DATABASE {
            return Err(DbError::object_not_found(format!(
                "Database '{}' is not available for DynamoDB",
                request.collection.database
            )));
        }

        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        let key_schema = self.fetch_table_key_schema(&request.collection.name)?;
        validate_read_options(&request.collection.name, &key_schema, read_options)?;
        let read_strategy =
            decide_read_strategy(request.filter.as_ref(), &key_schema, read_options)?;

        let page = self.read_items_page(
            &request.collection.name,
            &read_strategy,
            request.pagination.offset(),
            request.pagination.limit() as u64,
            &config,
        )?;

        let _ = page.has_more;

        // Serialize LastEvaluatedKey to JSON for next_page_token
        let next_page_token = page
            .last_evaluated_key
            .as_ref()
            .map(|key| {
                let wrapper = AttributeValue::M(key.clone());
                let json_value = attribute_value_to_json(&wrapper)?;
                serde_json::to_string(&json_value).map_err(|e| {
                    DbError::query_failed(format!("Failed to serialize pagination token: {}", e))
                })
            })
            .transpose()?;

        Ok(bounded_items_to_query_result(
            page.items,
            &key_schema,
            next_page_token,
            row_budget,
        ))
    }

    fn count_collection_with_read_options(
        &self,
        request: &CollectionCountRequest,
        read_options: &DynamoReadOptions,
    ) -> Result<u64, DbError> {
        if request.collection.database != DYNAMODB_DEFAULT_DATABASE {
            return Err(DbError::object_not_found(format!(
                "Database '{}' is not available for DynamoDB",
                request.collection.database
            )));
        }

        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        let key_schema = self.fetch_table_key_schema(&request.collection.name)?;
        validate_read_options(&request.collection.name, &key_schema, read_options)?;
        let read_strategy =
            decide_read_strategy(request.filter.as_ref(), &key_schema, read_options)?;

        self.count_items(&request.collection.name, &read_strategy, &config)
    }
    fn fetch_table_names(&self) -> Result<Vec<String>, DbError> {
        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        let runtime = runtime();
        let mut names = Vec::new();
        let mut cursor: Option<String> = None;

        loop {
            let request = match &cursor {
                Some(start) => self
                    .client
                    .list_tables()
                    .exclusive_start_table_name(start)
                    .limit(100),
                None => self.client.list_tables().limit(100),
            };

            let output = runtime.block_on(request.send()).map_err(|error| {
                let formatted = DYNAMO_ERROR_FORMATTER.format_probe_error(&error, &config);
                classify_connection_error(formatted)
            })?;

            for name in output.table_names() {
                names.push(name.clone());
            }

            cursor = output
                .last_evaluated_table_name()
                .map(|value| value.to_string());
            if cursor.is_none() {
                break;
            }
        }

        normalize_table_names(names)
    }

    fn fetch_table_key_schema(&self, table: &str) -> Result<DynamoTableKeySchema, DbError> {
        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        let runtime = runtime();

        // Retry up to 2 times on dispatch failure (transient SDK errors)
        let mut last_error = None;
        for attempt in 0..2 {
            if attempt > 0 {
                std::thread::sleep(std::time::Duration::from_millis(100));
            }

            match runtime.block_on(self.client.describe_table().table_name(table).send()) {
                Ok(output) => {
                    let description = output.table().ok_or_else(|| {
                        DbError::object_not_found(format!("Table '{}' was not found", table))
                    })?;

                    let keys = extract_key_components(
                        description.key_schema(),
                        description.attribute_definitions(),
                    );
                    let index_kinds = extract_table_index_kinds(description);

                    let partition_key = keys
                        .iter()
                        .find(|component| component.role == DynamoKeyRole::Partition)
                        .map(|component| component.name.clone());

                    let sort_key = keys
                        .iter()
                        .find(|component| component.role == DynamoKeyRole::Sort)
                        .map(|component| component.name.clone());

                    return Ok(DynamoTableKeySchema {
                        partition_key,
                        sort_key,
                        index_kinds,
                    });
                }
                Err(error) => {
                    let error_str = error.to_string();
                    let is_dispatch_failure = error_str.to_lowercase().contains("dispatch");

                    if is_dispatch_failure && attempt < 1 {
                        // Retry on dispatch failure
                        last_error = Some(error);
                        continue;
                    }

                    // Non-retriable error or final attempt
                    let formatted = DYNAMO_ERROR_FORMATTER.format_describe_error(&error, &config);
                    return Err(classify_connection_error(formatted));
                }
            }
        }

        // Should never reach here, but handle it just in case
        if let Some(error) = last_error {
            let formatted = DYNAMO_ERROR_FORMATTER.format_describe_error(&error, &config);
            Err(classify_connection_error(formatted))
        } else {
            Err(DbError::query_failed(
                "Failed to fetch table key schema after retries",
            ))
        }
    }

    fn read_items_page(
        &self,
        table: &str,
        strategy: &DynamoReadStrategy,
        offset: u64,
        limit: u64,
        config: &DynamoProfileConfig,
    ) -> Result<DynamoReadPage, DbError> {
        if limit == 0 {
            return Ok(DynamoReadPage {
                items: Vec::new(),
                has_more: false,
                last_evaluated_key: None,
            });
        }

        if strategy.client_filter().is_some()
            && strategy.filter_fallback_policy() == DynamoFilterFallbackPolicy::Reject
        {
            return Err(DbError::query_failed(
                "DynamoDB read strategy is invalid: client filter cannot be used when fallback is disabled",
            ));
        }

        let runtime = runtime();
        let mut remaining_skip = offset;
        let mut collected = Vec::new();
        let mut cursor: Option<HashMap<String, AttributeValue>> = None;
        let mut has_more = false;
        let mut last_evaluated_key: Option<HashMap<String, AttributeValue>> = None;

        loop {
            if collected.len() >= limit as usize {
                break;
            }

            let request_limit = std::cmp::max(
                1,
                std::cmp::min(
                    100,
                    remaining_skip.saturating_add((limit as usize - collected.len()) as u64),
                ) as i32,
            );

            let page = fetch_read_page(
                &self.client,
                table,
                strategy,
                request_limit,
                cursor.clone(),
                runtime,
                config,
            )?;

            if page.items.is_empty() {
                if page.last_evaluated_key.is_none() {
                    break;
                }

                cursor = page.last_evaluated_key;
                continue;
            }

            let filtered_page_items = apply_item_filter(&page.items, strategy.client_filter())?;

            let page_has_more = append_window_items(
                &filtered_page_items,
                &mut remaining_skip,
                &mut collected,
                limit as usize,
            );
            has_more = has_more || page_has_more;
            last_evaluated_key = page.last_evaluated_key.clone();

            if collected.len() >= limit as usize {
                has_more = has_more || page.last_evaluated_key.is_some();
                break;
            }

            cursor = page.last_evaluated_key;
            if cursor.is_none() {
                break;
            }
        }

        Ok(DynamoReadPage {
            items: collected,
            has_more,
            last_evaluated_key,
        })
    }

    fn count_items(
        &self,
        table: &str,
        strategy: &DynamoReadStrategy,
        config: &DynamoProfileConfig,
    ) -> Result<u64, DbError> {
        if strategy.client_filter().is_some()
            && strategy.filter_fallback_policy() == DynamoFilterFallbackPolicy::Reject
        {
            return Err(DbError::query_failed(
                "DynamoDB count strategy is invalid: client filter cannot be used when fallback is disabled",
            ));
        }

        let runtime = runtime();
        let mut total: u64 = 0;
        let mut cursor: Option<HashMap<String, AttributeValue>> = None;

        if strategy.client_filter().is_none() {
            loop {
                let page = fetch_count_page(
                    &self.client,
                    table,
                    strategy,
                    cursor.clone(),
                    runtime,
                    config,
                )?;

                total = total.saturating_add(page.count as u64);
                cursor = page.last_evaluated_key;

                if cursor.is_none() {
                    break;
                }
            }

            return Ok(total);
        }

        loop {
            let page = fetch_read_page(
                &self.client,
                table,
                strategy,
                100,
                cursor.clone(),
                runtime,
                config,
            )?;

            let matching_items = apply_item_filter(&page.items, strategy.client_filter())?;
            total = total.saturating_add(matching_items.len() as u64);
            cursor = page.last_evaluated_key;

            if cursor.is_none() {
                break;
            }
        }

        Ok(total)
    }

    fn plan_insert_operation(&self, insert: &DocumentInsert) -> Result<DynamoInsertPlan, DbError> {
        ensure_default_database(insert.database.as_deref())?;

        let key_schema = self.fetch_table_key_schema(&insert.collection)?;
        let mut items = Vec::with_capacity(insert.documents.len());

        for document in &insert.documents {
            let item_map = json_object_to_attribute_map(document)?;
            ensure_item_contains_required_keys(&item_map, &key_schema)?;
            items.push(item_map);
        }

        let total_items = items.len();
        let item_batches = build_item_batches(items, DYNAMODB_BATCH_WRITE_WINDOW)?;

        Ok(DynamoInsertPlan {
            table: insert.collection.clone(),
            item_batches,
            total_items,
        })
    }

    fn plan_update_operation(&self, update: &DocumentUpdate) -> Result<DynamoUpdatePlan, DbError> {
        ensure_default_database(update.database.as_deref())?;

        let key_schema = self.fetch_table_key_schema(&update.collection)?;
        let key_map = extract_key_map_from_filter(&update.filter.filter, &key_schema)?;
        let (update_expression, expression_attribute_names, expression_attribute_values) =
            build_update_expression_from_json(&update.update, &key_schema)?;

        Ok(DynamoUpdatePlan {
            table: update.collection.clone(),
            key_map,
            update_expression,
            expression_attribute_names,
            expression_attribute_values,
        })
    }

    fn plan_update_many_operation(
        &self,
        update: &DocumentUpdate,
    ) -> Result<DynamoUpdateManyPlan, DbError> {
        ensure_default_database(update.database.as_deref())?;

        let key_schema = self.fetch_table_key_schema(&update.collection)?;
        let read_options = DynamoReadOptions::default();
        let read_strategy =
            decide_read_strategy(Some(&update.filter.filter), &key_schema, &read_options)?;
        let key_maps =
            self.collect_matching_key_maps(&update.collection, &read_strategy, &key_schema)?;

        let (update_expression, expression_attribute_names, expression_attribute_values) =
            build_update_expression_from_json(&update.update, &key_schema)?;

        Ok(DynamoUpdateManyPlan {
            table: update.collection.clone(),
            key_maps,
            update_expression,
            expression_attribute_names,
            expression_attribute_values,
        })
    }

    fn plan_upsert_operation(&self, update: &DocumentUpdate) -> Result<DynamoUpsertPlan, DbError> {
        ensure_default_database(update.database.as_deref())?;

        let key_schema = self.fetch_table_key_schema(&update.collection)?;
        let key_map = resolve_upsert_key_map(update, &key_schema)?;

        let sanitized_update = strip_key_fields_from_update_payload(&update.update, &key_schema)?;
        let (update_expression, expression_attribute_names, expression_attribute_values) =
            build_update_expression_from_json(&sanitized_update, &key_schema)?;

        let insert_attributes = extract_non_key_update_attributes(&update.update, &key_schema)?;

        Ok(DynamoUpsertPlan {
            table: update.collection.clone(),
            key_map,
            partition_key_name: key_schema.partition_key.ok_or_else(|| {
                DbError::query_failed(
                    "Table metadata is missing a partition key; cannot resolve item identity",
                )
            })?,
            sort_key_name: key_schema.sort_key,
            update_expression,
            expression_attribute_names,
            expression_attribute_values,
            insert_attributes,
        })
    }

    fn plan_delete_operation(&self, delete: &DocumentDelete) -> Result<DynamoDeletePlan, DbError> {
        ensure_default_database(delete.database.as_deref())?;

        let key_schema = self.fetch_table_key_schema(&delete.collection)?;
        let key_map = extract_key_map_from_filter(&delete.filter.filter, &key_schema)?;

        Ok(DynamoDeletePlan {
            table: delete.collection.clone(),
            key_map,
        })
    }

    fn plan_delete_many_operation(
        &self,
        delete: &DocumentDelete,
    ) -> Result<DynamoDeleteManyPlan, DbError> {
        ensure_default_database(delete.database.as_deref())?;

        let key_schema = self.fetch_table_key_schema(&delete.collection)?;
        let read_options = DynamoReadOptions::default();
        let read_strategy =
            decide_read_strategy(Some(&delete.filter.filter), &key_schema, &read_options)?;
        let key_maps =
            self.collect_matching_key_maps(&delete.collection, &read_strategy, &key_schema)?;

        Ok(DynamoDeleteManyPlan {
            table: delete.collection.clone(),
            key_maps,
        })
    }

    fn collect_matching_key_maps(
        &self,
        table: &str,
        strategy: &DynamoReadStrategy,
        key_schema: &DynamoTableKeySchema,
    ) -> Result<Vec<HashMap<String, AttributeValue>>, DbError> {
        const READ_PAGE_LIMIT: i32 = 100;

        let config = DynamoProfileConfig {
            region: self.default_region.clone(),
            profile: None,
            endpoint: None,
            table: self.default_table.clone(),
        };

        let runtime = runtime();
        let mut cursor: Option<HashMap<String, AttributeValue>> = None;
        let mut key_maps = Vec::new();

        loop {
            let page = fetch_read_page(
                &self.client,
                table,
                strategy,
                READ_PAGE_LIMIT,
                cursor.clone(),
                runtime,
                &config,
            )?;

            let filtered_items = apply_item_filter(&page.items, strategy.client_filter())?;

            for item in &filtered_items {
                let key_map = extract_key_map_from_item(item, key_schema)?;
                key_maps.push(key_map);
            }

            cursor = page.last_evaluated_key;
            if cursor.is_none() {
                break;
            }
        }

        Ok(key_maps)
    }
}

fn append_window_items<T: Clone>(
    page_items: &[T],
    remaining_skip: &mut u64,
    collected: &mut Vec<T>,
    limit: usize,
) -> bool {
    let start_index = std::cmp::min(*remaining_skip as usize, page_items.len());
    *remaining_skip = (*remaining_skip).saturating_sub(start_index as u64);

    let mut has_more = false;
    for item in page_items.iter().skip(start_index) {
        if collected.len() >= limit {
            has_more = true;
            break;
        }

        collected.push(item.clone());
    }

    has_more
}

fn apply_item_filter(
    items: &[HashMap<String, AttributeValue>],
    filter: Option<&serde_json::Value>,
) -> Result<Vec<HashMap<String, AttributeValue>>, DbError> {
    let Some(filter_value) = filter else {
        return Ok(items.to_vec());
    };

    let mut filtered = Vec::new();

    for item in items {
        if item_matches_filter(item, filter_value)? {
            filtered.push(item.clone());
        }
    }

    Ok(filtered)
}

fn item_matches_filter(
    item: &HashMap<String, AttributeValue>,
    filter: &serde_json::Value,
) -> Result<bool, DbError> {
    let filter_object = filter
        .as_object()
        .ok_or_else(|| DbError::query_failed("DynamoDB filter must be a JSON object"))?;

    evaluate_filter_object(item, filter_object)
}

fn evaluate_filter_object(
    item: &HashMap<String, AttributeValue>,
    filter_object: &serde_json::Map<String, serde_json::Value>,
) -> Result<bool, DbError> {
    for (field, expected_value) in filter_object {
        if field == "$and" {
            let clauses = expected_value
                .as_array()
                .ok_or_else(|| DbError::query_failed("$and requires an array of filter objects"))?;

            for clause in clauses {
                let clause_object = clause.as_object().ok_or_else(|| {
                    DbError::query_failed("$and requires an array of filter objects")
                })?;

                if !evaluate_filter_object(item, clause_object)? {
                    return Ok(false);
                }
            }

            continue;
        }

        if field == "$or" {
            let clauses = expected_value
                .as_array()
                .ok_or_else(|| DbError::query_failed("$or requires an array of filter objects"))?;

            let mut any_match = false;
            for clause in clauses {
                let clause_object = clause.as_object().ok_or_else(|| {
                    DbError::query_failed("$or requires an array of filter objects")
                })?;

                if evaluate_filter_object(item, clause_object)? {
                    any_match = true;
                    break;
                }
            }

            if !any_match {
                return Ok(false);
            }

            continue;
        }

        if field.starts_with('$') {
            return Err(DbError::query_failed(format!(
                "Unsupported DynamoDB top-level filter operator '{field}'"
            )));
        }

        let Some(actual_value) = item.get(field) else {
            return Ok(false);
        };

        let actual_json = attribute_value_to_json(actual_value)?;

        let matches = if let Some(expected_object) = expected_value.as_object() {
            if expected_object.keys().any(|key| key.starts_with('$')) {
                evaluate_filter_operators(&actual_json, expected_object)?
            } else {
                actual_json == *expected_value
            }
        } else {
            actual_json == *expected_value
        };

        if !matches {
            return Ok(false);
        }
    }

    Ok(true)
}

fn evaluate_filter_operators(
    actual_value: &serde_json::Value,
    expected_object: &serde_json::Map<String, serde_json::Value>,
) -> Result<bool, DbError> {
    for (operator, expected_value) in expected_object {
        let matches = match operator.as_str() {
            "$eq" => actual_value == expected_value,
            "$ne" => actual_value != expected_value,
            "$gt" => compare_json_order(actual_value, expected_value, std::cmp::Ordering::Greater)?,
            "$gte" => {
                let ordering = compare_json_partial_order(actual_value, expected_value)?;
                matches!(
                    ordering,
                    Some(std::cmp::Ordering::Greater) | Some(std::cmp::Ordering::Equal)
                )
            }
            "$lt" => compare_json_order(actual_value, expected_value, std::cmp::Ordering::Less)?,
            "$lte" => {
                let ordering = compare_json_partial_order(actual_value, expected_value)?;
                matches!(
                    ordering,
                    Some(std::cmp::Ordering::Less) | Some(std::cmp::Ordering::Equal)
                )
            }
            "$begins_with" => {
                let actual_text = actual_value.as_str().ok_or_else(|| {
                    DbError::query_failed(
                        "$begins_with requires a string field value for DynamoDB filtering",
                    )
                })?;

                let expected_text = expected_value.as_str().ok_or_else(|| {
                    DbError::query_failed(
                        "$begins_with requires a string comparison value for DynamoDB filtering",
                    )
                })?;

                actual_text.starts_with(expected_text)
            }
            _ => {
                return Err(DbError::query_failed(format!(
                    "Unsupported DynamoDB filter operator '{operator}'"
                )));
            }
        };

        if !matches {
            return Ok(false);
        }
    }

    Ok(true)
}

fn compare_json_order(
    actual_value: &serde_json::Value,
    expected_value: &serde_json::Value,
    expected_ordering: std::cmp::Ordering,
) -> Result<bool, DbError> {
    let ordering = compare_json_partial_order(actual_value, expected_value)?;
    Ok(ordering == Some(expected_ordering))
}

fn compare_json_partial_order(
    actual_value: &serde_json::Value,
    expected_value: &serde_json::Value,
) -> Result<Option<std::cmp::Ordering>, DbError> {
    if let (Some(left), Some(right)) = (actual_value.as_f64(), expected_value.as_f64()) {
        return Ok(left.partial_cmp(&right));
    }

    if let (Some(left), Some(right)) = (actual_value.as_str(), expected_value.as_str()) {
        return Ok(Some(left.cmp(right)));
    }

    Err(DbError::query_failed(
        "DynamoDB comparison operators require comparable string or numeric values",
    ))
}

fn attribute_value_to_json(value: &AttributeValue) -> Result<serde_json::Value, DbError> {
    if let Ok(string) = value.as_s() {
        return Ok(serde_json::Value::String(string.clone()));
    }

    if let Ok(number) = value.as_n() {
        if let Ok(integer_value) = number.parse::<i64>() {
            return Ok(serde_json::Value::Number(serde_json::Number::from(
                integer_value,
            )));
        }

        let float_value = number.parse::<f64>().map_err(|error| {
            DbError::query_failed(format!(
                "Invalid DynamoDB numeric value '{number}': {error}"
            ))
        })?;

        let float_number = serde_json::Number::from_f64(float_value).ok_or_else(|| {
            DbError::query_failed(format!("Invalid DynamoDB numeric value '{number}'"))
        })?;

        return Ok(serde_json::Value::Number(float_number));
    }

    if let Ok(boolean) = value.as_bool() {
        return Ok(serde_json::Value::Bool(*boolean));
    }

    if let Ok(is_null) = value.as_null()
        && *is_null
    {
        return Ok(serde_json::Value::Null);
    }

    if let Ok(map) = value.as_m() {
        let mut json_map = serde_json::Map::new();

        for (key, nested_value) in map {
            json_map.insert(key.clone(), attribute_value_to_json(nested_value)?);
        }

        return Ok(serde_json::Value::Object(json_map));
    }

    if let Ok(list) = value.as_l() {
        let mut json_list = Vec::with_capacity(list.len());

        for nested_value in list {
            json_list.push(attribute_value_to_json(nested_value)?);
        }

        return Ok(serde_json::Value::Array(json_list));
    }

    if let Ok(blob) = value.as_b() {
        return Ok(serde_json::Value::Array(
            blob.as_ref()
                .iter()
                .map(|byte| serde_json::Value::Number(serde_json::Number::from(*byte)))
                .collect(),
        ));
    }

    if let Ok(strings) = value.as_ss() {
        return Ok(serde_json::Value::Array(
            strings
                .iter()
                .map(|item| serde_json::Value::String(item.clone()))
                .collect(),
        ));
    }

    if let Ok(numbers) = value.as_ns() {
        let mut out = Vec::with_capacity(numbers.len());

        for item in numbers {
            if let Ok(integer_value) = item.parse::<i64>() {
                out.push(serde_json::Value::Number(serde_json::Number::from(
                    integer_value,
                )));
                continue;
            }

            let float_value = item.parse::<f64>().map_err(|error| {
                DbError::query_failed(format!("Invalid DynamoDB numeric value '{item}': {error}"))
            })?;
            let float_number = serde_json::Number::from_f64(float_value).ok_or_else(|| {
                DbError::query_failed(format!("Invalid DynamoDB numeric value '{item}'"))
            })?;

            out.push(serde_json::Value::Number(float_number));
        }

        return Ok(serde_json::Value::Array(out));
    }

    if let Ok(blobs) = value.as_bs() {
        return Ok(serde_json::Value::Array(
            blobs
                .iter()
                .map(|item| {
                    serde_json::Value::Array(
                        item.as_ref()
                            .iter()
                            .map(|byte| serde_json::Value::Number(serde_json::Number::from(*byte)))
                            .collect(),
                    )
                })
                .collect(),
        ));
    }

    Err(DbError::query_failed(
        "Unsupported DynamoDB attribute value in filter evaluation",
    ))
}

fn ensure_default_database(database: Option<&str>) -> Result<(), DbError> {
    let selected_database = database.unwrap_or(DYNAMODB_DEFAULT_DATABASE);

    if selected_database != DYNAMODB_DEFAULT_DATABASE {
        return Err(DbError::object_not_found(format!(
            "Database '{}' is not available for DynamoDB",
            selected_database
        )));
    }

    Ok(())
}

fn build_item_batches<T>(items: Vec<T>, batch_size: usize) -> Result<Vec<Vec<T>>, DbError> {
    if batch_size == 0 {
        return Err(DbError::query_failed(
            "Batch size must be greater than zero",
        ));
    }

    if items.is_empty() {
        return Ok(Vec::new());
    }

    let mut batches = Vec::new();
    let mut current_batch = Vec::with_capacity(batch_size);

    for item in items {
        current_batch.push(item);
        if current_batch.len() == batch_size {
            batches.push(current_batch);
            current_batch = Vec::with_capacity(batch_size);
        }
    }

    if !current_batch.is_empty() {
        batches.push(current_batch);
    }

    Ok(batches)
}

fn build_batch_put_write_requests(
    items: &[HashMap<String, AttributeValue>],
) -> Result<Vec<WriteRequest>, DbError> {
    let mut requests = Vec::with_capacity(items.len());

    for item in items {
        let put_request = PutRequest::builder()
            .set_item(Some(item.clone()))
            .build()
            .map_err(|error| {
                DbError::query_failed(format!(
                    "Failed to build batch put request payload: {error}"
                ))
            })?;

        let write_request = WriteRequest::builder().put_request(put_request).build();
        requests.push(write_request);
    }

    Ok(requests)
}

fn execute_batch_write_with_retries(
    client: &Client,
    table: &str,
    write_requests: Vec<WriteRequest>,
    runtime: &tokio::runtime::Runtime,
    config: &DynamoProfileConfig,
) -> Result<(), DbError> {
    let mut pending = write_requests;

    for attempt in 1..=DYNAMODB_BATCH_WRITE_MAX_ATTEMPTS {
        let request_items = HashMap::from([(table.to_string(), pending)]);

        let output = runtime
            .block_on(
                client
                    .batch_write_item()
                    .set_request_items(Some(request_items))
                    .send(),
            )
            .map_err(|error| {
                let formatted = DYNAMO_ERROR_FORMATTER.format_batch_write_error(&error, config);
                classify_query_error(formatted)
            })?;

        let mut next_pending = output
            .unprocessed_items()
            .and_then(|items| items.get(table))
            .cloned()
            .unwrap_or_default();

        if next_pending.is_empty() {
            return Ok(());
        }

        if attempt == DYNAMODB_BATCH_WRITE_MAX_ATTEMPTS {
            return Err(DbError::query_failed(format!(
                "DynamoDB batch write left {} unprocessed item(s) for table '{}' after {} attempt(s)",
                next_pending.len(),
                table,
                DYNAMODB_BATCH_WRITE_MAX_ATTEMPTS
            )));
        }

        let backoff_ms = DYNAMODB_BATCH_WRITE_BASE_BACKOFF_MS
            .saturating_mul(2u64.saturating_pow(attempt.saturating_sub(1)));
        std::thread::sleep(std::time::Duration::from_millis(backoff_ms));

        pending = std::mem::take(&mut next_pending);
    }

    Err(DbError::query_failed(
        "DynamoDB batch write retry loop exhausted unexpectedly",
    ))
}

fn crud_result_with_affected_rows(affected_rows: usize) -> dbflux_core::CrudResult {
    dbflux_core::CrudResult::new(affected_rows as u64, None)
}

#[derive(Debug, Clone)]
struct DynamoProfileConfig {
    region: String,
    profile: Option<String>,
    endpoint: Option<String>,
    table: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DynamoKeyRole {
    Partition,
    Sort,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DynamoKeyComponent {
    name: String,
    role: DynamoKeyRole,
    attribute_type: String,
}

#[derive(Debug, Clone, Default)]
struct DynamoTableKeySchema {
    partition_key: Option<String>,
    sort_key: Option<String>,
    index_kinds: HashMap<String, DynamoIndexKind>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DynamoIndexKind {
    LocalSecondary,
    GlobalSecondary,
}

#[derive(Debug, Clone)]
enum DynamoReadStrategy {
    Scan(DynamoScanPlan),
    Query(DynamoQueryPlan),
}

#[derive(Debug, Clone)]
struct DynamoScanPlan {
    index_name: Option<String>,
    consistent_read: bool,
    server_filter_expression: Option<String>,
    server_filter_attribute_names: HashMap<String, String>,
    server_filter_attribute_values: HashMap<String, AttributeValue>,
    client_filter: Option<serde_json::Value>,
    filter_fallback_policy: DynamoFilterFallbackPolicy,
}

#[derive(Debug, Clone)]
struct DynamoQueryPlan {
    index_name: Option<String>,
    consistent_read: bool,
    scan_index_forward: Option<bool>,
    key_condition_expression: String,
    key_expression_attribute_names: HashMap<String, String>,
    key_expression_attribute_values: HashMap<String, AttributeValue>,
    server_filter_expression: Option<String>,
    server_filter_attribute_names: HashMap<String, String>,
    server_filter_attribute_values: HashMap<String, AttributeValue>,
    client_filter: Option<serde_json::Value>,
    filter_fallback_policy: DynamoFilterFallbackPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DynamoFilterFallbackPolicy {
    ClientSide,
    Reject,
}

impl DynamoReadStrategy {
    fn filter_fallback_policy(&self) -> DynamoFilterFallbackPolicy {
        match self {
            Self::Scan(plan) => plan.filter_fallback_policy,
            Self::Query(plan) => plan.filter_fallback_policy,
        }
    }

    fn client_filter(&self) -> Option<&serde_json::Value> {
        match self {
            Self::Scan(plan) => plan.client_filter.as_ref(),
            Self::Query(plan) => plan.client_filter.as_ref(),
        }
    }
}

type DynamoUpdateExpressionParts = (
    String,
    HashMap<String, String>,
    HashMap<String, AttributeValue>,
);

#[derive(Debug, Clone)]
struct DynamoFetchedPage {
    items: Vec<HashMap<String, AttributeValue>>,
    last_evaluated_key: Option<HashMap<String, AttributeValue>>,
}

#[derive(Debug, Clone)]
struct DynamoCountPage {
    count: i32,
    last_evaluated_key: Option<HashMap<String, AttributeValue>>,
}

#[derive(Debug, Clone)]
struct DynamoReadPage {
    items: Vec<HashMap<String, AttributeValue>>,
    has_more: bool,
    last_evaluated_key: Option<HashMap<String, AttributeValue>>,
}

#[derive(Debug, Clone)]
struct DynamoInsertPlan {
    table: String,
    item_batches: Vec<Vec<HashMap<String, AttributeValue>>>,
    total_items: usize,
}

#[derive(Debug, Clone)]
struct DynamoUpdatePlan {
    table: String,
    key_map: HashMap<String, AttributeValue>,
    update_expression: String,
    expression_attribute_names: HashMap<String, String>,
    expression_attribute_values: HashMap<String, AttributeValue>,
}

#[derive(Debug, Clone)]
struct DynamoUpdateManyPlan {
    table: String,
    key_maps: Vec<HashMap<String, AttributeValue>>,
    update_expression: String,
    expression_attribute_names: HashMap<String, String>,
    expression_attribute_values: HashMap<String, AttributeValue>,
}

#[derive(Debug, Clone)]
struct DynamoUpsertPlan {
    table: String,
    key_map: HashMap<String, AttributeValue>,
    partition_key_name: String,
    sort_key_name: Option<String>,
    update_expression: String,
    expression_attribute_names: HashMap<String, String>,
    expression_attribute_values: HashMap<String, AttributeValue>,
    insert_attributes: HashMap<String, AttributeValue>,
}

#[derive(Debug, Clone)]
struct DynamoDeletePlan {
    table: String,
    key_map: HashMap<String, AttributeValue>,
}

#[derive(Debug, Clone)]
struct DynamoDeleteManyPlan {
    table: String,
    key_maps: Vec<HashMap<String, AttributeValue>>,
}

fn profile_config(config: &DbConfig) -> Result<DynamoProfileConfig, DbError> {
    let DbConfig::DynamoDB {
        region,
        profile,
        endpoint,
        table,
    } = config
    else {
        return Err(DbError::InvalidProfile(
            "Expected DynamoDB configuration".to_string(),
        ));
    };

    let trimmed_region = region.trim();
    if trimmed_region.is_empty() {
        return Err(DbError::InvalidProfile(
            "AWS Region is required".to_string(),
        ));
    }

    Ok(DynamoProfileConfig {
        region: trimmed_region.to_string(),
        profile: profile
            .as_ref()
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(|value| value.to_string()),
        endpoint: endpoint
            .as_ref()
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(|value| value.to_string()),
        table: table
            .as_ref()
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(|value| value.to_string()),
    })
}

fn decide_read_strategy(
    filter: Option<&serde_json::Value>,
    key_schema: &DynamoTableKeySchema,
    read_options: &DynamoReadOptions,
) -> Result<DynamoReadStrategy, DbError> {
    let filter_fallback_policy = map_filter_fallback_policy(read_options.filter_fallback);

    if let Some(partition_key) = key_schema.partition_key.as_ref()
        && let Some(filter_obj) = filter.and_then(serde_json::Value::as_object)
        && let Some(partition_filter_value) = filter_obj.get(partition_key)
        && let Some(partition_value_json) = extract_eq_filter_value(partition_filter_value)
    {
        let mut key_expression_attribute_names = HashMap::new();
        let mut key_expression_attribute_values = HashMap::new();

        key_expression_attribute_names.insert("#pk".to_string(), partition_key.clone());
        key_expression_attribute_values.insert(
            ":pk".to_string(),
            json_value_to_attribute_value(partition_value_json)?,
        );

        let mut key_condition_expression = "#pk = :pk".to_string();
        let mut consumed_filter_fields = vec![partition_key.clone()];

        if let Some(sort_key) = key_schema.sort_key.as_ref()
            && let Some(sort_filter_value) = filter_obj.get(sort_key)
            && let Some((condition_suffix, token, sort_value_json)) =
                build_sort_key_condition(sort_filter_value)
        {
            key_expression_attribute_names.insert("#sk".to_string(), sort_key.clone());
            key_expression_attribute_values
                .insert(token, json_value_to_attribute_value(sort_value_json)?);
            key_condition_expression.push_str(&condition_suffix);
            consumed_filter_fields.push(sort_key.clone());
        }

        let residual_filter = residual_filter(filter, &consumed_filter_fields)?;
        let filter_execution =
            resolve_filter_execution(residual_filter.as_ref(), filter_fallback_policy, "query")?;

        return Ok(DynamoReadStrategy::Query(DynamoQueryPlan {
            index_name: read_options.index_name.clone(),
            consistent_read: read_options.consistent_read,
            scan_index_forward: read_options.scan_index_forward,
            key_condition_expression,
            key_expression_attribute_names,
            key_expression_attribute_values,
            server_filter_expression: filter_execution.server_filter_expression,
            server_filter_attribute_names: filter_execution.server_filter_attribute_names,
            server_filter_attribute_values: filter_execution.server_filter_attribute_values,
            client_filter: filter_execution.client_filter,
            filter_fallback_policy,
        }));
    }

    let residual_filter = residual_filter(filter, &[])?;
    let filter_execution =
        resolve_filter_execution(residual_filter.as_ref(), filter_fallback_policy, "scan")?;

    Ok(DynamoReadStrategy::Scan(DynamoScanPlan {
        index_name: read_options.index_name.clone(),
        consistent_read: read_options.consistent_read,
        server_filter_expression: filter_execution.server_filter_expression,
        server_filter_attribute_names: filter_execution.server_filter_attribute_names,
        server_filter_attribute_values: filter_execution.server_filter_attribute_values,
        client_filter: filter_execution.client_filter,
        filter_fallback_policy,
    }))
}

fn map_filter_fallback_policy(fallback: DynamoFilterFallback) -> DynamoFilterFallbackPolicy {
    match fallback {
        DynamoFilterFallback::ClientSide => DynamoFilterFallbackPolicy::ClientSide,
        DynamoFilterFallback::Reject => DynamoFilterFallbackPolicy::Reject,
    }
}

#[derive(Debug)]
struct DynamoFilterExecution {
    server_filter_expression: Option<String>,
    server_filter_attribute_names: HashMap<String, String>,
    server_filter_attribute_values: HashMap<String, AttributeValue>,
    client_filter: Option<serde_json::Value>,
}

#[derive(Debug)]
enum DynamoFilterTranslationError {
    Unsupported(String),
    Invalid(String),
}

#[derive(Debug, Default)]
struct DynamoFilterTranslationState {
    next_name_token: usize,
    next_value_token: usize,
    name_token_by_segment: HashMap<String, String>,
    attribute_names: HashMap<String, String>,
    attribute_values: HashMap<String, AttributeValue>,
}

fn residual_filter(
    filter: Option<&serde_json::Value>,
    consumed_fields: &[String],
) -> Result<Option<serde_json::Value>, DbError> {
    let Some(filter_value) = filter else {
        return Ok(None);
    };

    let mut filter_object = filter_value
        .as_object()
        .ok_or_else(|| DbError::query_failed("DynamoDB filter must be a JSON object"))?
        .clone();

    for field in consumed_fields {
        filter_object.remove(field);
    }

    if filter_object.is_empty() {
        return Ok(None);
    }

    Ok(Some(serde_json::Value::Object(filter_object)))
}

fn resolve_filter_execution(
    filter: Option<&serde_json::Value>,
    fallback_policy: DynamoFilterFallbackPolicy,
    operation: &str,
) -> Result<DynamoFilterExecution, DbError> {
    let Some(filter_value) = filter else {
        return Ok(DynamoFilterExecution {
            server_filter_expression: None,
            server_filter_attribute_names: HashMap::new(),
            server_filter_attribute_values: HashMap::new(),
            client_filter: None,
        });
    };

    let mut state = DynamoFilterTranslationState::default();

    match translate_filter_object(filter_value, &mut state) {
        Ok(server_filter_expression) => Ok(DynamoFilterExecution {
            server_filter_expression: Some(server_filter_expression),
            server_filter_attribute_names: state.attribute_names,
            server_filter_attribute_values: state.attribute_values,
            client_filter: None,
        }),
        Err(DynamoFilterTranslationError::Unsupported(reason)) => match fallback_policy {
            DynamoFilterFallbackPolicy::ClientSide => Ok(DynamoFilterExecution {
                server_filter_expression: None,
                server_filter_attribute_names: HashMap::new(),
                server_filter_attribute_values: HashMap::new(),
                client_filter: Some(filter_value.clone()),
            }),
            DynamoFilterFallbackPolicy::Reject => Err(DbError::query_failed(format!(
                "DynamoDB {operation} filter translation failed: {reason}"
            ))),
        },
        Err(DynamoFilterTranslationError::Invalid(reason)) => Err(DbError::query_failed(reason)),
    }
}

fn translate_filter_object(
    filter: &serde_json::Value,
    state: &mut DynamoFilterTranslationState,
) -> Result<String, DynamoFilterTranslationError> {
    let filter_object = filter.as_object().ok_or_else(|| {
        DynamoFilterTranslationError::Invalid("DynamoDB filter must be a JSON object".to_string())
    })?;

    if filter_object.is_empty() {
        return Err(DynamoFilterTranslationError::Unsupported(
            "empty filter object is not translatable".to_string(),
        ));
    }

    let mut clauses = Vec::new();

    for (field, expected_value) in filter_object {
        if field == "$and" {
            let and_clause = translate_logical_filter("AND", expected_value, state)?;
            clauses.push(and_clause);
            continue;
        }

        if field == "$or" {
            let or_clause = translate_logical_filter("OR", expected_value, state)?;
            clauses.push(or_clause);
            continue;
        }

        if field.starts_with('$') {
            return Err(DynamoFilterTranslationError::Unsupported(format!(
                "top-level operator '{field}' is not supported for server-side translation"
            )));
        }

        clauses.push(translate_field_filter(field, expected_value, state)?);
    }

    Ok(clauses.join(" AND "))
}

fn translate_logical_filter(
    join_operator: &str,
    value: &serde_json::Value,
    state: &mut DynamoFilterTranslationState,
) -> Result<String, DynamoFilterTranslationError> {
    let clauses = value.as_array().ok_or_else(|| {
        DynamoFilterTranslationError::Invalid(format!(
            "${} requires an array of filter objects",
            join_operator.to_ascii_lowercase()
        ))
    })?;

    if clauses.is_empty() {
        return Err(DynamoFilterTranslationError::Invalid(format!(
            "${} requires at least one filter object",
            join_operator.to_ascii_lowercase()
        )));
    }

    let mut translated = Vec::with_capacity(clauses.len());

    for clause in clauses {
        translated.push(translate_filter_object(clause, state)?);
    }

    if translated.len() == 1 {
        return Ok(translated.remove(0));
    }

    Ok(format!(
        "({})",
        translated.join(&format!(" {join_operator} "))
    ))
}

fn translate_field_filter(
    field: &str,
    expected_value: &serde_json::Value,
    state: &mut DynamoFilterTranslationState,
) -> Result<String, DynamoFilterTranslationError> {
    let path_expression = bind_attribute_path(field, state)?;

    if let Some(expected_object) = expected_value.as_object()
        && expected_object.keys().any(|key| key.starts_with('$'))
    {
        let mut clauses = Vec::new();

        for (operator, value) in expected_object {
            clauses.push(translate_field_operator(
                &path_expression,
                operator,
                value,
                state,
            )?);
        }

        return Ok(clauses.join(" AND "));
    }

    let value_token = bind_attribute_value(expected_value, state)?;
    Ok(format!("{path_expression} = {value_token}"))
}

fn translate_field_operator(
    path_expression: &str,
    operator: &str,
    value: &serde_json::Value,
    state: &mut DynamoFilterTranslationState,
) -> Result<String, DynamoFilterTranslationError> {
    match operator {
        "$eq" => {
            let value_token = bind_attribute_value(value, state)?;
            Ok(format!("{path_expression} = {value_token}"))
        }
        "$ne" => {
            let value_token = bind_attribute_value(value, state)?;
            Ok(format!("{path_expression} <> {value_token}"))
        }
        "$gt" => {
            let value_token = bind_attribute_value(value, state)?;
            Ok(format!("{path_expression} > {value_token}"))
        }
        "$gte" => {
            let value_token = bind_attribute_value(value, state)?;
            Ok(format!("{path_expression} >= {value_token}"))
        }
        "$lt" => {
            let value_token = bind_attribute_value(value, state)?;
            Ok(format!("{path_expression} < {value_token}"))
        }
        "$lte" => {
            let value_token = bind_attribute_value(value, state)?;
            Ok(format!("{path_expression} <= {value_token}"))
        }
        "$begins_with" => {
            if !value.is_string() {
                return Err(DynamoFilterTranslationError::Invalid(
                    "$begins_with requires a string comparison value".to_string(),
                ));
            }

            let value_token = bind_attribute_value(value, state)?;
            Ok(format!("begins_with({path_expression}, {value_token})"))
        }
        _ => Err(DynamoFilterTranslationError::Unsupported(format!(
            "operator '{operator}' is not translatable"
        ))),
    }
}

fn bind_attribute_path(
    path: &str,
    state: &mut DynamoFilterTranslationState,
) -> Result<String, DynamoFilterTranslationError> {
    let mut tokens = Vec::new();

    for segment in path.split('.') {
        if segment.trim().is_empty() {
            return Err(DynamoFilterTranslationError::Unsupported(format!(
                "attribute path '{path}' is invalid"
            )));
        }

        if let Some(existing_token) = state.name_token_by_segment.get(segment) {
            tokens.push(existing_token.clone());
            continue;
        }

        let token = format!("#n{}", state.next_name_token);
        state.next_name_token += 1;

        state
            .name_token_by_segment
            .insert(segment.to_string(), token.clone());
        state
            .attribute_names
            .insert(token.clone(), segment.to_string());
        tokens.push(token);
    }

    Ok(tokens.join("."))
}

fn bind_attribute_value(
    value: &serde_json::Value,
    state: &mut DynamoFilterTranslationState,
) -> Result<String, DynamoFilterTranslationError> {
    let token = format!(":v{}", state.next_value_token);
    state.next_value_token += 1;

    let attribute_value = json_value_to_attribute_value(value).map_err(|error| {
        DynamoFilterTranslationError::Invalid(format!(
            "DynamoDB filter value cannot be represented as AttributeValue: {error}"
        ))
    })?;

    state
        .attribute_values
        .insert(token.clone(), attribute_value);
    Ok(token)
}

fn extract_eq_filter_value(filter_value: &serde_json::Value) -> Option<&serde_json::Value> {
    if !filter_value.is_object() {
        return Some(filter_value);
    }

    filter_value.as_object()?.get("$eq")
}

fn build_sort_key_condition(
    filter_value: &serde_json::Value,
) -> Option<(String, String, &serde_json::Value)> {
    if !filter_value.is_object() {
        return Some((
            " AND #sk = :sk".to_string(),
            ":sk".to_string(),
            filter_value,
        ));
    }

    let filter_object = filter_value.as_object()?;

    if let Some(value) = filter_object.get("$eq") {
        return Some((" AND #sk = :sk".to_string(), ":sk".to_string(), value));
    }

    if let Some(value) = filter_object.get("$gt") {
        return Some((" AND #sk > :sk_gt".to_string(), ":sk_gt".to_string(), value));
    }

    if let Some(value) = filter_object.get("$gte") {
        return Some((
            " AND #sk >= :sk_gte".to_string(),
            ":sk_gte".to_string(),
            value,
        ));
    }

    if let Some(value) = filter_object.get("$lt") {
        return Some((" AND #sk < :sk_lt".to_string(), ":sk_lt".to_string(), value));
    }

    if let Some(value) = filter_object.get("$lte") {
        return Some((
            " AND #sk <= :sk_lte".to_string(),
            ":sk_lte".to_string(),
            value,
        ));
    }

    if let Some(value) = filter_object.get("$begins_with") {
        return Some((
            " AND begins_with(#sk, :sk_prefix)".to_string(),
            ":sk_prefix".to_string(),
            value,
        ));
    }

    None
}

fn fetch_read_page(
    client: &Client,
    table: &str,
    strategy: &DynamoReadStrategy,
    limit: i32,
    start_key: Option<HashMap<String, AttributeValue>>,
    runtime: &tokio::runtime::Runtime,
    config: &DynamoProfileConfig,
) -> Result<DynamoFetchedPage, DbError> {
    match strategy {
        DynamoReadStrategy::Scan(plan) => {
            let mut request = client
                .scan()
                .table_name(table)
                .set_index_name(plan.index_name.clone())
                .consistent_read(plan.consistent_read)
                .limit(limit)
                .set_exclusive_start_key(start_key)
                .set_expression_attribute_names(if plan.server_filter_attribute_names.is_empty() {
                    None
                } else {
                    Some(plan.server_filter_attribute_names.clone())
                })
                .set_expression_attribute_values(
                    if plan.server_filter_attribute_values.is_empty() {
                        None
                    } else {
                        Some(plan.server_filter_attribute_values.clone())
                    },
                );

            if let Some(filter_expression) = plan.server_filter_expression.as_ref() {
                request = request.filter_expression(filter_expression);
            }

            let output = runtime.block_on(request.send()).map_err(|error| {
                let formatted = DYNAMO_ERROR_FORMATTER.format_scan_error(&error, config);
                classify_query_error(formatted)
            })?;

            Ok(DynamoFetchedPage {
                items: output.items().to_vec(),
                last_evaluated_key: output.last_evaluated_key().cloned(),
            })
        }
        DynamoReadStrategy::Query(plan) => {
            let mut expression_attribute_names = plan.key_expression_attribute_names.clone();
            expression_attribute_names.extend(plan.server_filter_attribute_names.clone());

            let mut expression_attribute_values = plan.key_expression_attribute_values.clone();
            expression_attribute_values.extend(plan.server_filter_attribute_values.clone());

            let mut request = client
                .query()
                .table_name(table)
                .set_index_name(plan.index_name.clone())
                .consistent_read(plan.consistent_read)
                .set_scan_index_forward(plan.scan_index_forward)
                .key_condition_expression(&plan.key_condition_expression)
                .set_expression_attribute_names(Some(expression_attribute_names))
                .set_expression_attribute_values(Some(expression_attribute_values))
                .limit(limit)
                .set_exclusive_start_key(start_key);

            if let Some(filter_expression) = plan.server_filter_expression.as_ref() {
                request = request.filter_expression(filter_expression);
            }

            let output = runtime.block_on(request.send()).map_err(|error| {
                let formatted = DYNAMO_ERROR_FORMATTER.format_query_op_error(&error, config);
                classify_query_error(formatted)
            })?;

            Ok(DynamoFetchedPage {
                items: output.items().to_vec(),
                last_evaluated_key: output.last_evaluated_key().cloned(),
            })
        }
    }
}

fn fetch_count_page(
    client: &Client,
    table: &str,
    strategy: &DynamoReadStrategy,
    start_key: Option<HashMap<String, AttributeValue>>,
    runtime: &tokio::runtime::Runtime,
    config: &DynamoProfileConfig,
) -> Result<DynamoCountPage, DbError> {
    match strategy {
        DynamoReadStrategy::Scan(plan) => {
            let mut request = client
                .scan()
                .table_name(table)
                .set_index_name(plan.index_name.clone())
                .consistent_read(plan.consistent_read)
                .select(Select::Count)
                .set_exclusive_start_key(start_key)
                .set_expression_attribute_names(if plan.server_filter_attribute_names.is_empty() {
                    None
                } else {
                    Some(plan.server_filter_attribute_names.clone())
                })
                .set_expression_attribute_values(
                    if plan.server_filter_attribute_values.is_empty() {
                        None
                    } else {
                        Some(plan.server_filter_attribute_values.clone())
                    },
                );

            if let Some(filter_expression) = plan.server_filter_expression.as_ref() {
                request = request.filter_expression(filter_expression);
            }

            let output = runtime.block_on(request.send()).map_err(|error| {
                let formatted = DYNAMO_ERROR_FORMATTER.format_scan_error(&error, config);
                classify_query_error(formatted)
            })?;

            Ok(DynamoCountPage {
                count: output.count(),
                last_evaluated_key: output.last_evaluated_key().cloned(),
            })
        }
        DynamoReadStrategy::Query(plan) => {
            let mut expression_attribute_names = plan.key_expression_attribute_names.clone();
            expression_attribute_names.extend(plan.server_filter_attribute_names.clone());

            let mut expression_attribute_values = plan.key_expression_attribute_values.clone();
            expression_attribute_values.extend(plan.server_filter_attribute_values.clone());

            let mut request = client
                .query()
                .table_name(table)
                .set_index_name(plan.index_name.clone())
                .consistent_read(plan.consistent_read)
                .key_condition_expression(&plan.key_condition_expression)
                .set_expression_attribute_names(Some(expression_attribute_names))
                .set_expression_attribute_values(Some(expression_attribute_values))
                .select(Select::Count)
                .set_exclusive_start_key(start_key);

            if let Some(filter_expression) = plan.server_filter_expression.as_ref() {
                request = request.filter_expression(filter_expression);
            }

            let output = runtime.block_on(request.send()).map_err(|error| {
                let formatted = DYNAMO_ERROR_FORMATTER.format_query_op_error(&error, config);
                classify_query_error(formatted)
            })?;

            Ok(DynamoCountPage {
                count: output.count(),
                last_evaluated_key: output.last_evaluated_key().cloned(),
            })
        }
    }
}

/// Number of items an envelope Scan/Query reads. When the request row budget is
/// tighter than the envelope's own limit, one extra item is read so a dropped row
/// can be told apart from a result that fits the budget exactly.
fn envelope_read_limit(envelope_limit: Option<u32>, row_budget: Option<u32>) -> u32 {
    match (envelope_limit, row_budget) {
        (Some(limit), Some(budget)) if budget < limit => budget.saturating_add(1),
        (Some(limit), _) => limit,
        (None, Some(budget)) => budget.saturating_add(1),
        (None, None) => 100,
    }
}

/// Truncates `items` to the request row budget and reports whether any item was dropped.
fn retain_within_row_budget<T>(items: &mut Vec<T>, row_budget: Option<u32>) -> bool {
    let Some(budget) = row_budget else {
        return false;
    };
    let budget = usize::try_from(budget).unwrap_or(usize::MAX);
    if items.len() <= budget {
        return false;
    }
    items.truncate(budget);
    true
}

// A pagination token taken after the budget dropped rows would resume past
// those rows, so a truncated result carries no token.
fn bounded_items_to_query_result(
    mut items: Vec<HashMap<String, AttributeValue>>,
    key_schema: &DynamoTableKeySchema,
    next_page_token: Option<String>,
    row_budget: Option<u32>,
) -> QueryResult {
    let truncated = retain_within_row_budget(&mut items, row_budget);
    let next_page_token = next_page_token.filter(|_| !truncated);
    let mut result = items_to_query_result(&items, key_schema, next_page_token);
    result.set_rows_truncated(truncated);
    result
}

fn bounded_partiql_query_result(
    mut items: Vec<HashMap<String, AttributeValue>>,
    next_page_token: Option<String>,
    row_budget: Option<u32>,
) -> QueryResult {
    let truncated = retain_within_row_budget(&mut items, row_budget);
    let next_page_token = next_page_token.filter(|_| !truncated);
    let mut result = partiql_items_to_query_result(&items, next_page_token);
    result.set_rows_truncated(truncated);
    result
}

fn items_to_query_result(
    items: &[HashMap<String, AttributeValue>],
    key_schema: &DynamoTableKeySchema,
    next_page_token: Option<String>,
) -> QueryResult {
    // Insert PK columns first (partition key, then sort key), then discovered attributes.
    // This ensures the UI can detect PKs even when the table is empty.
    let mut field_names: Vec<String> = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    if let Some(pk) = &key_schema.partition_key
        && seen.insert(pk.clone())
    {
        field_names.push(pk.clone());
    }
    if let Some(sk) = &key_schema.sort_key
        && seen.insert(sk.clone())
    {
        field_names.push(sk.clone());
    }

    for item in items {
        let mut keys: Vec<&String> = item.keys().collect();
        keys.sort();

        for key in keys {
            if seen.insert(key.clone()) {
                field_names.push(key.clone());
            }
        }
    }

    if items.is_empty() {
        // Emit PK columns even with no rows so UI can show CRUD actions.
        // With no items there's nothing to infer the attribute type from, so
        // leave `type_name` empty — the UI hides the chip when it's blank.
        let columns = field_names
            .iter()
            .map(|name| {
                let is_primary_key = key_schema.partition_key.as_deref() == Some(name.as_str())
                    || key_schema.sort_key.as_deref() == Some(name.as_str());
                ColumnMeta {
                    name: name.clone(),
                    type_name: String::new(),
                    kind: ColumnKind::Unknown,
                    nullable: true,
                    is_primary_key,
                }
            })
            .collect();
        let mut result = QueryResult::json(columns, Vec::new(), std::time::Duration::ZERO);
        result.next_page_token = next_page_token;
        return result;
    }

    let columns = field_names
        .iter()
        .map(|name| {
            let is_primary_key = key_schema.partition_key.as_deref() == Some(name.as_str())
                || key_schema.sort_key.as_deref() == Some(name.as_str());

            ColumnMeta {
                name: name.clone(),
                type_name: infer_field_type_label(items, name),
                kind: infer_field_kind(items, name),
                nullable: true,
                is_primary_key,
            }
        })
        .collect();

    let rows = items
        .iter()
        .map(|item| {
            field_names
                .iter()
                .map(|field| {
                    item.get(field)
                        .map(attribute_value_to_value)
                        .unwrap_or(Value::Null)
                })
                .collect()
        })
        .collect();

    let mut result = QueryResult::json(columns, rows, std::time::Duration::ZERO);
    result.next_page_token = next_page_token;
    result
}

/// Build a `QueryResult` from PartiQL `ExecuteStatement` items.
///
/// Unlike `items_to_query_result`, no table key schema is available for a
/// free-form PartiQL `SELECT`, so column order is derived purely from the
/// sampled items and no column is marked as a primary key. Column kinds are
/// still inferred from the sampled values (per the `ColumnMeta::kind` rule in
/// AGENTS.md) so the chart engine can use them.
fn partiql_items_to_query_result(
    items: &[HashMap<String, AttributeValue>],
    next_page_token: Option<String>,
) -> QueryResult {
    let mut field_names: Vec<String> = Vec::new();
    let mut seen = std::collections::BTreeSet::new();

    for item in items {
        let mut keys: Vec<&String> = item.keys().collect();
        keys.sort();

        for key in keys {
            if seen.insert(key.clone()) {
                field_names.push(key.clone());
            }
        }
    }

    let columns = field_names
        .iter()
        .map(|name| ColumnMeta {
            name: name.clone(),
            type_name: infer_field_type_label(items, name),
            kind: infer_field_kind(items, name),
            nullable: true,
            is_primary_key: false,
        })
        .collect();

    let rows = items
        .iter()
        .map(|item| {
            field_names
                .iter()
                .map(|field| {
                    item.get(field)
                        .map(attribute_value_to_value)
                        .unwrap_or(Value::Null)
                })
                .collect()
        })
        .collect();

    let mut result = QueryResult::json(columns, rows, std::time::Duration::ZERO);
    result.next_page_token = next_page_token;
    result
}

fn crud_result_to_query_result(result: dbflux_core::CrudResult) -> QueryResult {
    let mut query_result = QueryResult::json(Vec::new(), Vec::new(), std::time::Duration::ZERO);
    query_result.affected_rows = Some(result.affected_rows);
    query_result
}

/// Map a DynamoDB `AttributeValue` to a short, user-facing type label
/// (`String`, `Number`, `Boolean`, `Binary`, `List`, `Map`, `String Set`,
/// `Number Set`, `Binary Set`, `Null`). Used for column headers when the
/// driver has no static schema and must infer types from sampled items.
fn attribute_value_type_label(value: &AttributeValue) -> &'static str {
    if value.as_s().is_ok() {
        "String"
    } else if value.as_n().is_ok() {
        "Number"
    } else if value.as_bool().is_ok() {
        "Boolean"
    } else if value.as_b().is_ok() {
        "Binary"
    } else if value.as_ss().is_ok() {
        "String Set"
    } else if value.as_ns().is_ok() {
        "Number Set"
    } else if value.as_bs().is_ok() {
        "Binary Set"
    } else if value.as_l().is_ok() {
        "List"
    } else if value.as_m().is_ok() {
        "Map"
    } else if value.as_null().is_ok() {
        "Null"
    } else {
        ""
    }
}

/// Infer the canonical DynamoDB type label for `field_name` from the first
/// item in `items` that contains a non-null value for it. Returns an empty
/// string if no item carries the field with a typed value.
fn infer_field_type_label(
    items: &[std::collections::HashMap<String, AttributeValue>],
    field_name: &str,
) -> String {
    for item in items {
        if let Some(attr) = item.get(field_name) {
            let label = attribute_value_type_label(attr);
            if !label.is_empty() {
                return label.to_string();
            }
        }
    }
    String::new()
}

/// Infer the `ColumnKind` for `field_name` by scanning `items` for the first
/// attribute that maps to a known kind (Integer, Float, or Text). Bool
/// attributes map to Integer because `Value::Bool` plots as 0/1 in the chart
/// engine (mirroring MSSQL BIT). Attributes whose type maps to Unknown are
/// skipped so a polymorphic column can resolve a kind from a later sample.
/// Returns `Unknown` when no item yields a known kind.
fn infer_field_kind(
    items: &[std::collections::HashMap<String, AttributeValue>],
    field_name: &str,
) -> ColumnKind {
    for item in items {
        if let Some(attr) = item.get(field_name) {
            if let Ok(n_str) = attr.as_n() {
                if n_str.parse::<i64>().is_ok() {
                    return ColumnKind::Integer;
                }
                return ColumnKind::Float;
            }
            if attr.as_s().is_ok() {
                return ColumnKind::Text;
            }
            if attr.as_bool().is_ok() {
                return ColumnKind::Integer;
            }
        }
    }
    ColumnKind::Unknown
}

fn attribute_value_to_value(value: &AttributeValue) -> Value {
    if let Ok(string) = value.as_s() {
        return Value::Text(string.clone());
    }

    if let Ok(number) = value.as_n() {
        if let Ok(int_value) = number.parse::<i64>() {
            return Value::Int(int_value);
        }
        return Value::Decimal(number.clone());
    }

    if let Ok(boolean) = value.as_bool() {
        return Value::Bool(*boolean);
    }

    if let Ok(is_null) = value.as_null()
        && *is_null
    {
        return Value::Null;
    }

    if let Ok(map) = value.as_m() {
        let mut out = std::collections::BTreeMap::new();
        for (key, nested) in map {
            out.insert(key.clone(), attribute_value_to_value(nested));
        }
        return Value::Document(out);
    }

    if let Ok(list) = value.as_l() {
        return Value::Array(list.iter().map(attribute_value_to_value).collect());
    }

    if let Ok(blob) = value.as_b() {
        return Value::Bytes(blob.as_ref().to_vec());
    }

    if let Ok(strings) = value.as_ss() {
        return Value::Array(
            strings
                .iter()
                .map(|item| Value::Text(item.clone()))
                .collect(),
        );
    }

    if let Ok(numbers) = value.as_ns() {
        return Value::Array(
            numbers
                .iter()
                .map(|item| {
                    item.parse::<i64>()
                        .map(Value::Int)
                        .unwrap_or_else(|_| Value::Decimal(item.clone()))
                })
                .collect(),
        );
    }

    if let Ok(blobs) = value.as_bs() {
        return Value::Array(
            blobs
                .iter()
                .map(|item| Value::Bytes(item.as_ref().to_vec()))
                .collect(),
        );
    }

    Value::Unsupported(format!("{value:?}"))
}

fn json_value_to_attribute_value(value: &serde_json::Value) -> Result<AttributeValue, DbError> {
    match value {
        serde_json::Value::Null => Ok(AttributeValue::Null(true)),
        serde_json::Value::Bool(boolean) => Ok(AttributeValue::Bool(*boolean)),
        serde_json::Value::Number(number) => Ok(AttributeValue::N(number.to_string())),
        serde_json::Value::String(string) => Ok(AttributeValue::S(string.clone())),
        serde_json::Value::Array(items) => {
            let converted = items
                .iter()
                .map(json_value_to_attribute_value)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(AttributeValue::L(converted))
        }
        serde_json::Value::Object(map) => {
            let converted = map
                .iter()
                .map(|(key, nested)| {
                    json_value_to_attribute_value(nested).map(|converted| (key.clone(), converted))
                })
                .collect::<Result<HashMap<_, _>, _>>()?;
            Ok(AttributeValue::M(converted))
        }
    }
}

fn json_object_to_attribute_map(
    value: &serde_json::Value,
) -> Result<HashMap<String, AttributeValue>, DbError> {
    let object = value
        .as_object()
        .ok_or_else(|| DbError::query_failed("DynamoDB item payload must be a JSON object"))?;

    object
        .iter()
        .map(|(key, nested)| {
            json_value_to_attribute_value(nested).map(|converted| (key.clone(), converted))
        })
        .collect()
}

fn ensure_item_contains_required_keys(
    item: &HashMap<String, AttributeValue>,
    key_schema: &DynamoTableKeySchema,
) -> Result<(), DbError> {
    if let Some(partition_key) = key_schema.partition_key.as_ref()
        && !item.contains_key(partition_key)
    {
        return Err(DbError::query_failed(format!(
            "Missing required partition key '{}' for PutItem",
            partition_key
        )));
    }

    if let Some(sort_key) = key_schema.sort_key.as_ref()
        && !item.contains_key(sort_key)
    {
        return Err(DbError::query_failed(format!(
            "Missing required sort key '{}' for PutItem",
            sort_key
        )));
    }

    Ok(())
}

fn extract_key_map_from_filter(
    filter: &serde_json::Value,
    key_schema: &DynamoTableKeySchema,
) -> Result<HashMap<String, AttributeValue>, DbError> {
    let filter_object = filter
        .as_object()
        .ok_or_else(|| DbError::query_failed("DynamoDB key filter must be a JSON object"))?;

    let mut key_map = HashMap::new();

    let partition_key = key_schema.partition_key.as_ref().ok_or_else(|| {
        DbError::query_failed(
            "Table metadata is missing a partition key; cannot resolve item identity",
        )
    })?;

    let partition_value = filter_object.get(partition_key).ok_or_else(|| {
        DbError::query_failed(format!(
            "DynamoDB mutation requires partition key '{}' in filter",
            partition_key
        ))
    })?;
    key_map.insert(
        partition_key.clone(),
        json_value_to_attribute_value(partition_value)?,
    );

    if let Some(sort_key) = key_schema.sort_key.as_ref() {
        let sort_value = filter_object.get(sort_key).ok_or_else(|| {
            DbError::query_failed(format!(
                "DynamoDB mutation requires sort key '{}' in filter",
                sort_key
            ))
        })?;
        key_map.insert(sort_key.clone(), json_value_to_attribute_value(sort_value)?);
    }

    Ok(key_map)
}

fn extract_key_map_from_item(
    item: &HashMap<String, AttributeValue>,
    key_schema: &DynamoTableKeySchema,
) -> Result<HashMap<String, AttributeValue>, DbError> {
    let mut key_map = HashMap::new();

    let partition_key = key_schema.partition_key.as_ref().ok_or_else(|| {
        DbError::query_failed(
            "Table metadata is missing a partition key; cannot resolve item identity",
        )
    })?;

    let partition_value = item.get(partition_key).ok_or_else(|| {
        DbError::query_failed(format!(
            "DynamoDB item is missing required partition key '{}' while planning many-item mutation",
            partition_key
        ))
    })?;
    key_map.insert(partition_key.clone(), partition_value.clone());

    if let Some(sort_key) = key_schema.sort_key.as_ref() {
        let sort_value = item.get(sort_key).ok_or_else(|| {
            DbError::query_failed(format!(
                "DynamoDB item is missing required sort key '{}' while planning many-item mutation",
                sort_key
            ))
        })?;
        key_map.insert(sort_key.clone(), sort_value.clone());
    }

    Ok(key_map)
}

fn resolve_upsert_key_map(
    update: &DocumentUpdate,
    key_schema: &DynamoTableKeySchema,
) -> Result<HashMap<String, AttributeValue>, DbError> {
    let filter_object = update.filter.filter.as_object().ok_or_else(|| {
        DbError::query_failed("DynamoDB key filter must be a JSON object for upsert")
    })?;

    let update_object = update_set_object(&update.update)?;

    let mut key_map = HashMap::new();

    let partition_key = key_schema.partition_key.as_ref().ok_or_else(|| {
        DbError::query_failed(
            "Table metadata is missing a partition key; cannot resolve item identity",
        )
    })?;

    let partition_value = filter_object
        .get(partition_key)
        .or_else(|| update_object.get(partition_key))
        .ok_or_else(|| {
            DbError::query_failed(format!(
                "DynamoDB upsert requires partition key '{}' in filter or update payload",
                partition_key
            ))
        })?;
    key_map.insert(
        partition_key.clone(),
        json_value_to_attribute_value(partition_value)?,
    );

    if let Some(sort_key) = key_schema.sort_key.as_ref() {
        let sort_value = filter_object
            .get(sort_key)
            .or_else(|| update_object.get(sort_key))
            .ok_or_else(|| {
                DbError::query_failed(format!(
                    "DynamoDB upsert requires sort key '{}' in filter or update payload",
                    sort_key
                ))
            })?;
        key_map.insert(sort_key.clone(), json_value_to_attribute_value(sort_value)?);
    }

    Ok(key_map)
}

fn strip_key_fields_from_update_payload(
    update: &serde_json::Value,
    key_schema: &DynamoTableKeySchema,
) -> Result<serde_json::Value, DbError> {
    let key_names = key_field_names(key_schema);

    let root = update
        .as_object()
        .ok_or_else(|| DbError::query_failed("DynamoDB update payload must be a JSON object"))?;

    if let Some(explicit_set) = root.get("$set") {
        let set_object = explicit_set
            .as_object()
            .ok_or_else(|| DbError::query_failed("$set must be a JSON object"))?;

        let filtered_set = set_object
            .iter()
            .filter(|(field, _)| !key_names.contains(field.as_str()))
            .map(|(field, value)| (field.clone(), value.clone()))
            .collect();

        return Ok(serde_json::Value::Object(serde_json::Map::from_iter([(
            "$set".to_string(),
            serde_json::Value::Object(filtered_set),
        )])));
    }

    let filtered_root = root
        .iter()
        .filter(|(field, _)| !key_names.contains(field.as_str()))
        .map(|(field, value)| (field.clone(), value.clone()))
        .collect();

    Ok(serde_json::Value::Object(filtered_root))
}

fn extract_non_key_update_attributes(
    update: &serde_json::Value,
    key_schema: &DynamoTableKeySchema,
) -> Result<HashMap<String, AttributeValue>, DbError> {
    let set_object = update_set_object(update)?;
    let key_names = key_field_names(key_schema);

    let mut attributes = HashMap::new();

    for (field, value) in set_object {
        if field.starts_with('$') {
            return Err(DbError::NotSupported(format!(
                "DynamoDB update supports only plain field updates and optional '$set'; operator '{}' is not supported",
                field
            )));
        }

        if key_names.contains(field.as_str()) {
            continue;
        }

        attributes.insert(field.clone(), json_value_to_attribute_value(value)?);
    }

    Ok(attributes)
}

fn update_set_object(
    update: &serde_json::Value,
) -> Result<&serde_json::Map<String, serde_json::Value>, DbError> {
    let root = update
        .as_object()
        .ok_or_else(|| DbError::query_failed("DynamoDB update payload must be a JSON object"))?;

    if let Some(explicit_set) = root.get("$set") {
        return explicit_set
            .as_object()
            .ok_or_else(|| DbError::query_failed("$set must be a JSON object"));
    }

    Ok(root)
}

fn key_field_names(key_schema: &DynamoTableKeySchema) -> std::collections::HashSet<&str> {
    let mut key_names = std::collections::HashSet::new();

    if let Some(partition_key) = key_schema.partition_key.as_ref() {
        key_names.insert(partition_key.as_str());
    }

    if let Some(sort_key) = key_schema.sort_key.as_ref() {
        key_names.insert(sort_key.as_str());
    }

    key_names
}

fn build_upsert_item_map(
    key_map: &HashMap<String, AttributeValue>,
    insert_attributes: &HashMap<String, AttributeValue>,
) -> HashMap<String, AttributeValue> {
    let mut item = key_map.clone();

    for (field, value) in insert_attributes {
        item.insert(field.clone(), value.clone());
    }

    item
}

fn build_update_expression_from_json(
    update: &serde_json::Value,
    key_schema: &DynamoTableKeySchema,
) -> Result<DynamoUpdateExpressionParts, DbError> {
    let root = update
        .as_object()
        .ok_or_else(|| DbError::query_failed("DynamoDB update payload must be a JSON object"))?;

    let set_object = if let Some(explicit_set) = root.get("$set") {
        explicit_set
            .as_object()
            .ok_or_else(|| DbError::query_failed("$set must be a JSON object"))?
    } else {
        root
    };

    if set_object.is_empty() {
        return Err(DbError::query_failed(
            "DynamoDB update payload must include at least one field",
        ));
    }

    let mut key_names = std::collections::HashSet::new();
    if let Some(partition_key) = key_schema.partition_key.as_ref() {
        key_names.insert(partition_key.as_str());
    }
    if let Some(sort_key) = key_schema.sort_key.as_ref() {
        key_names.insert(sort_key.as_str());
    }

    let mut names = HashMap::new();
    let mut values = HashMap::new();
    let mut assignments = Vec::new();

    for (index, (field, field_value)) in set_object.iter().enumerate() {
        if field.starts_with('$') {
            return Err(DbError::NotSupported(format!(
                "DynamoDB update supports only plain field updates and optional '$set'; operator '{}' is not supported",
                field
            )));
        }

        if key_names.contains(field.as_str()) {
            return Err(DbError::query_failed(format!(
                "DynamoDB key field '{}' cannot be updated; provide it in the filter instead",
                field
            )));
        }

        let name_token = format!("#u{index}");
        let value_token = format!(":v{index}");

        names.insert(name_token.clone(), field.clone());
        values.insert(
            value_token.clone(),
            json_value_to_attribute_value(field_value)?,
        );
        assignments.push(format!("{name_token} = {value_token}"));
    }

    if assignments.is_empty() {
        return Err(DbError::query_failed(
            "DynamoDB update payload must include at least one field",
        ));
    }

    Ok((format!("SET {}", assignments.join(", ")), names, values))
}

fn unsupported_operation(operation: &str, message: &str) -> DbError {
    DbError::NotSupported(format!("{message} (operation={operation})"))
}

fn build_client(config: &DynamoProfileConfig, egress: &AwsEgress) -> Result<Client, DbError> {
    egress.check_endpoint(config.endpoint.as_deref())?;

    let sdk_config =
        runtime().block_on(egress.load_sdk_config(&config.region, config.profile.as_deref()))?;

    let mut builder = DynamoConfigBuilder::from(&sdk_config);
    if let Some(endpoint) = &config.endpoint {
        builder = builder.endpoint_url(endpoint);

        if endpoint_looks_local(endpoint)
            && config.profile.is_none()
            && !has_environment_credentials()
        {
            builder = builder.credentials_provider(Credentials::new(
                "test",
                "test",
                None,
                None,
                "dbflux-dynamodb-local",
            ));
        }
    }

    Ok(Client::from_conf(builder.build()))
}

fn has_environment_credentials() -> bool {
    std::env::var_os("AWS_ACCESS_KEY_ID").is_some()
        && std::env::var_os("AWS_SECRET_ACCESS_KEY").is_some()
}

fn endpoint_looks_local(endpoint: &str) -> bool {
    let without_scheme = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
        .unwrap_or(endpoint);

    let host_with_port = without_scheme.split('/').next().unwrap_or_default();
    // An IPv6 host is bracketed (`[::1]:4566`), so the first ':' is inside it.
    match host_with_port.strip_prefix('[') {
        Some(bracketed) => bracketed
            .split(']')
            .next()
            .and_then(|host| host.parse::<std::net::Ipv6Addr>().ok())
            .is_some_and(|address| address.is_loopback()),
        None => {
            let host = host_with_port.split(':').next().unwrap_or_default();
            host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1"
        }
    }
}

fn probe_connection(client: &Client, config: &DynamoProfileConfig) -> Result<(), DbError> {
    let runtime = runtime();
    runtime
        .block_on(client.list_tables().limit(1).send())
        .map_err(|error| {
            let formatted = DYNAMO_ERROR_FORMATTER.format_probe_error(&error, config);
            classify_connection_error(formatted)
        })?;

    Ok(())
}

/// Process-wide tokio runtime shared across every DynamoDB SDK call.
///
/// Constructing a fresh runtime per call is expensive in file descriptors and
/// defeats connection pooling — hyper's pool is keyed to the runtime that
/// issued the request, so per-call runtimes lose keep-alive. A `LazyLock<Runtime>`
/// lives for the lifetime of the process and is never dropped, which also avoids
/// any Runtime-in-async-context panic risk.
#[allow(clippy::expect_used)]
static DYNAMODB_RUNTIME: LazyLock<tokio::runtime::Runtime> = LazyLock::new(|| {
    // Fatal at process scope: the driver cannot operate without a tokio
    // runtime and there is no recoverable path. A panic here surfaces the
    // OS-level reason (typically EMFILE / out-of-memory).
    tokio::runtime::Runtime::new().expect("DynamoDB driver failed to construct tokio runtime")
});

fn runtime() -> &'static tokio::runtime::Runtime {
    &DYNAMODB_RUNTIME
}

fn normalize_table_names(mut table_names: Vec<String>) -> Result<Vec<String>, DbError> {
    table_names.sort();
    table_names.dedup();

    Ok(table_names)
}

fn build_table_info_from_description(
    table_name: &str,
    database: &str,
    description: &TableDescription,
) -> TableInfo {
    let key_components = extract_key_components(
        description.key_schema(),
        description.attribute_definitions(),
    );

    let sample_fields = key_components_to_fields(&key_components);
    let indexes = table_description_to_indexes(description, &key_components);

    TableInfo {
        name: table_name.to_string(),
        schema: Some(database.to_string()),
        columns: None,
        indexes,
        foreign_keys: None,
        constraints: None,
        sample_fields,
        presentation: dbflux_core::CollectionPresentation::DataGrid,
        child_items: None,
        storage_hints: None,
        pseudo_columns: Box::default(),
    }
}

fn table_description_to_indexes(
    description: &TableDescription,
    primary_components: &[DynamoKeyComponent],
) -> Option<IndexData> {
    let mut indexes = Vec::new();

    if let Some(primary_index) = key_components_to_index_info("PRIMARY", primary_components, true) {
        indexes.push(primary_index);
    }

    for index in description.local_secondary_indexes() {
        let Some(index_name) = index.index_name() else {
            continue;
        };

        let components =
            extract_key_components(index.key_schema(), description.attribute_definitions());
        if let Some(index_info) = key_components_to_index_info(index_name, &components, false) {
            indexes.push(index_info);
        }
    }

    for index in description.global_secondary_indexes() {
        let Some(index_name) = index.index_name() else {
            continue;
        };

        let components =
            extract_key_components(index.key_schema(), description.attribute_definitions());
        if let Some(index_info) = key_components_to_index_info(index_name, &components, false) {
            indexes.push(index_info);
        }
    }

    if indexes.is_empty() {
        None
    } else {
        Some(IndexData::Document(indexes))
    }
}

fn extract_key_components(
    key_schema: &[KeySchemaElement],
    attribute_definitions: &[AttributeDefinition],
) -> Vec<DynamoKeyComponent> {
    let mut type_by_name: HashMap<&str, &ScalarAttributeType> = HashMap::new();

    for attribute in attribute_definitions {
        let name = attribute.attribute_name();
        let attribute_type = attribute.attribute_type();
        type_by_name.insert(name, attribute_type);
    }

    let mut components = Vec::new();

    for key in key_schema {
        let name = key.attribute_name();
        let key_type = key.key_type();

        let role = match key_type {
            KeyType::Hash => DynamoKeyRole::Partition,
            KeyType::Range => DynamoKeyRole::Sort,
            _ => continue,
        };

        let attribute_type = type_by_name
            .get(name)
            .map(|value| value.as_str().to_string())
            .unwrap_or_else(|| "unknown".to_string());

        components.push(DynamoKeyComponent {
            name: name.to_string(),
            role,
            attribute_type,
        });
    }

    components
}

fn extract_table_index_kinds(description: &TableDescription) -> HashMap<String, DynamoIndexKind> {
    let mut index_kinds = HashMap::new();

    for index in description.local_secondary_indexes() {
        if let Some(index_name) = index.index_name() {
            index_kinds.insert(index_name.to_string(), DynamoIndexKind::LocalSecondary);
        }
    }

    for index in description.global_secondary_indexes() {
        if let Some(index_name) = index.index_name() {
            index_kinds.insert(index_name.to_string(), DynamoIndexKind::GlobalSecondary);
        }
    }

    index_kinds
}

fn validate_read_options(
    table: &str,
    key_schema: &DynamoTableKeySchema,
    read_options: &DynamoReadOptions,
) -> Result<(), DbError> {
    let Some(index_name) = read_options.index_name.as_ref() else {
        return Ok(());
    };

    let Some(index_kind) = key_schema.index_kinds.get(index_name) else {
        let mut available_indexes: Vec<&str> =
            key_schema.index_kinds.keys().map(String::as_str).collect();
        available_indexes.sort();

        let available_text = if available_indexes.is_empty() {
            "none".to_string()
        } else {
            available_indexes.join(", ")
        };

        return Err(DbError::query_failed(format!(
            "DynamoDB table '{table}' does not define index '{index_name}' (available indexes: {available_text})"
        )));
    };

    if *index_kind == DynamoIndexKind::GlobalSecondary && read_options.consistent_read {
        return Err(DbError::query_failed(format!(
            "DynamoDB global secondary index '{index_name}' on table '{table}' cannot be used with 'consistent_read=true'"
        )));
    }

    Ok(())
}

fn key_components_to_fields(key_components: &[DynamoKeyComponent]) -> Option<Vec<FieldInfo>> {
    if key_components.is_empty() {
        return None;
    }

    let fields = key_components
        .iter()
        .map(|component| {
            let key_role = match component.role {
                DynamoKeyRole::Partition => "partition_key",
                DynamoKeyRole::Sort => "sort_key",
            };

            FieldInfo {
                name: component.name.clone(),
                common_type: format!("{} ({})", component.attribute_type, key_role),
                occurrence_rate: Some(1.0),
                nested_fields: None,
            }
        })
        .collect();

    Some(fields)
}

#[cfg(test)]
fn key_components_to_indexes(key_components: &[DynamoKeyComponent]) -> Option<IndexData> {
    key_components_to_index_info("PRIMARY", key_components, true)
        .map(|index| IndexData::Document(vec![index]))
}

fn key_components_to_index_info(
    name: &str,
    key_components: &[DynamoKeyComponent],
    is_primary: bool,
) -> Option<CollectionIndexInfo> {
    if key_components.is_empty() {
        return None;
    }

    let keys = key_components
        .iter()
        .map(|component| (component.name.clone(), IndexDirection::Ascending))
        .collect();

    Some(CollectionIndexInfo {
        name: name.to_string(),
        keys,
        is_unique: is_primary,
        is_sparse: false,
        expire_after_seconds: None,
    })
}

struct DynamoErrorFormatter;

impl DynamoErrorFormatter {
    fn format_from_code(
        &self,
        code: Option<&str>,
        message: &str,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        let mut formatted = FormattedError::new(message.to_string());

        if let Some(code_value) = code {
            formatted = formatted.with_code(code_value.to_string());
        }

        let hint = match code {
            Some("UnrecognizedClientException")
            | Some("InvalidSignatureException")
            | Some("ExpiredTokenException")
            | Some("IncompleteSignatureException")
            | Some("MissingAuthenticationToken") => {
                Some("Check AWS credentials (environment, profile, or SSO session) and retry.")
            }
            Some("AccessDeniedException") => {
                Some("Check IAM permissions for dynamodb:ListTables in the selected region.")
            }
            Some("ResourceNotFoundException") => Some(
                "Check resource names and ensure you are using the intended AWS region/account.",
            ),
            Some("ValidationException") => {
                Some("Review request fields (region, endpoint, table/key names) and try again.")
            }
            Some("ConditionalCheckFailedException") => Some(
                "Conditional update check failed. Verify key identity and condition assumptions before retrying.",
            ),
            Some("ProvisionedThroughputExceededException")
            | Some("ThrottlingException")
            | Some("RequestLimitExceeded") => {
                Some("Request was throttled. Retry with backoff or reduce request rate.")
            }
            _ => None,
        };

        if let Some(hint_value) = hint {
            formatted = formatted.with_hint(hint_value);
        }

        if code.is_some_and(|value| {
            matches!(
                value,
                "ProvisionedThroughputExceededException"
                    | "ThrottlingException"
                    | "RequestLimitExceeded"
            )
        }) {
            formatted = formatted.with_retriable(true);
        }

        if let Some(endpoint) = &config.endpoint {
            formatted = formatted.with_detail(format!(
                "region={}, endpoint_override={}",
                config.region, endpoint
            ));
        } else {
            formatted = formatted.with_detail(format!("region={}", config.region));
        }

        formatted
    }

    /// A transport fault the egress client caused (a certificate that does not
    /// verify, a plain-http request, a hop that failed) keeps its own reason
    /// instead of reading as a transient dispatch failure.
    fn format_sdk_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        match dbflux_aws::egress::egress_failure(error) {
            Some(failure) => failure,
            None => self.format_sdk_message(&error.to_string(), config),
        }
    }

    fn format_sdk_message(&self, message: &str, config: &DynamoProfileConfig) -> FormattedError {
        let lower = message.to_lowercase();

        let formatted = if lower.contains("credential") || lower.contains("token") {
            FormattedError::new("AWS credentials were not found or are invalid.")
                .with_hint("Configure credentials via AWS profile, environment, or SSO login.")
        } else if lower.contains("dispatch failure") || lower.contains("dispatch") {
            FormattedError::new("AWS SDK dispatch failure (transient error).")
                .with_hint("This is usually a temporary issue. Try the operation again, or refresh AWS credentials if using SSO.")
                .with_retriable(true)
        } else if lower.contains("timed out") || lower.contains("timeout") {
            FormattedError::new("Connection to DynamoDB timed out.")
                .with_hint("Check network connectivity, endpoint reachability, and region.")
                .with_retriable(true)
        } else if lower.contains("dns")
            || lower.contains("resolve")
            || lower.contains("endpoint")
            || lower.contains("connection refused")
        {
            FormattedError::new("Unable to reach DynamoDB endpoint.")
                .with_hint("Check endpoint override and region configuration.")
        } else {
            FormattedError::new(message.to_string())
        };

        if let Some(endpoint) = &config.endpoint {
            formatted.with_detail(format!(
                "region={}, endpoint_override={}",
                config.region, endpoint
            ))
        } else {
            formatted.with_detail(format!("region={}", config.region))
        }
    }

    fn format_probe_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<ListTablesError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }

    fn format_describe_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<DescribeTableError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }

    fn format_scan_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<ScanError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }

    fn format_query_op_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<QueryError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }

    fn format_execute_statement_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<ExecuteStatementError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }

    fn format_put_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<PutItemError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }

    fn format_batch_write_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<BatchWriteItemError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }

    fn format_update_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<UpdateItemError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }

    fn format_delete_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<DeleteItemError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }

    fn format_delete_table_error(
        &self,
        error: &aws_sdk_dynamodb::error::SdkError<DeleteTableError>,
        config: &DynamoProfileConfig,
    ) -> FormattedError {
        if let Some(service_error) = error.as_service_error() {
            let code = service_error.code();
            let message = service_error.message().unwrap_or("DynamoDB service error");
            return self.format_from_code(code, message, config);
        }

        self.format_sdk_error(error, config)
    }
}

impl QueryErrorFormatter for DynamoErrorFormatter {
    fn format_query_error(&self, error: &(dyn std::error::Error + 'static)) -> FormattedError {
        FormattedError::new(error.to_string())
    }
}

impl ConnectionErrorFormatter for DynamoErrorFormatter {
    fn format_connection_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        _host: &str,
        _port: u16,
    ) -> FormattedError {
        FormattedError::new(error.to_string())
    }

    fn format_uri_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        sanitized_uri: &str,
    ) -> FormattedError {
        FormattedError::new(error.to_string())
            .with_detail(format!("sanitized_endpoint={sanitized_uri}"))
    }
}

static DYNAMO_ERROR_FORMATTER: DynamoErrorFormatter = DynamoErrorFormatter;

struct DynamoLanguageService;

/// The leading PartiQL verb of a statement, when the text starts with one.
///
/// DynamoDB's query surface has two shapes: a JSON command envelope and PartiQL
/// statements (`SELECT`/`INSERT`/`UPDATE`/`DELETE`). This recognizes the latter
/// so validation, danger detection, and governance classification can treat
/// PartiQL distinctly from the envelope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartiqlVerb {
    Select,
    Insert,
    Update,
    Delete,
}

/// Strip leading `--` line comments and surrounding whitespace from a PartiQL
/// statement so verb detection sees the first real keyword. The editor
/// placeholder itself is a `--` comment, so a comment-led statement must still
/// classify by its underlying verb.
fn strip_partiql_leading_comments(query: &str) -> &str {
    let mut rest = query.trim_start();

    while let Some(after) = rest.strip_prefix("--") {
        match after.find('\n') {
            Some(newline) => rest = after[newline + 1..].trim_start(),
            None => return "",
        }
    }

    rest
}

fn partiql_verb(query: &str) -> Option<PartiqlVerb> {
    let stripped = strip_partiql_leading_comments(query);

    let verb_end = stripped
        .char_indices()
        .find(|(_, character)| character.is_ascii_whitespace())
        .map(|(index, _)| index)?;

    match stripped[..verb_end].to_ascii_lowercase().as_str() {
        "select" => Some(PartiqlVerb::Select),
        "insert" => Some(PartiqlVerb::Insert),
        "update" => Some(PartiqlVerb::Update),
        "delete" => Some(PartiqlVerb::Delete),
        _ => None,
    }
}

/// The text with every carriage return as a newline, for an engine that ends
/// a `--` comment there. Safety answers take the worse of both readings.
fn comments_ended_at_returns(query: &str) -> Option<String> {
    query.contains('\r').then(|| query.replace('\r', "\n"))
}

fn dangerous_reading(query: &str) -> Option<DangerousQueryKind> {
    if let Some(verb) = partiql_verb(query) {
        return match verb {
            PartiqlVerb::Delete if !partiql_has_where(query) => {
                Some(DangerousQueryKind::DeleteNoWhere)
            }
            PartiqlVerb::Update if !partiql_has_where(query) => {
                Some(DangerousQueryKind::UpdateNoWhere)
            }
            _ => None,
        };
    }

    let normalized = query.trim().to_ascii_lowercase();

    if normalized.contains("\"op\":\"delete\"") {
        return Some(DangerousQueryKind::DeleteNoWhere);
    }

    if normalized.contains("\"op\":\"update\"") {
        return Some(DangerousQueryKind::UpdateNoWhere);
    }

    None
}

fn execution_class_of_reading(query: &str) -> ExecutionClassification {
    if let Some(verb) = partiql_verb(query) {
        return match verb {
            PartiqlVerb::Select => ExecutionClassification::Read,
            PartiqlVerb::Insert | PartiqlVerb::Update => ExecutionClassification::Write,
            PartiqlVerb::Delete => ExecutionClassification::Destructive,
        };
    }

    let normalized = query.trim().to_ascii_lowercase();
    let holds = |operation: &str| normalized.contains(&format!("\"op\":\"{operation}\""));

    // The parsed operation decides, so nested values or spacing cannot lower it.
    match parse_command_envelope(query) {
        Ok(DynamoCommandEnvelope::Delete { .. }) => ExecutionClassification::Destructive,
        // A nested `"op":"delete"` keeps the higher rating it always had.
        Ok(DynamoCommandEnvelope::Put { .. } | DynamoCommandEnvelope::Update { .. }) => {
            if holds("delete") {
                ExecutionClassification::Destructive
            } else {
                ExecutionClassification::Write
            }
        }
        _ if holds("scan") || holds("query") => ExecutionClassification::Read,
        _ if holds("delete") => ExecutionClassification::Destructive,
        _ => ExecutionClassification::Write,
    }
}

/// Whether a PartiQL statement carries a `WHERE` clause. `WHERE` is matched as a
/// case-insensitive token bounded by ASCII whitespace on both sides, so a clause
/// whose keyword is followed by a newline or tab is still recognized.
fn partiql_has_where(query: &str) -> bool {
    let lower = query.to_ascii_lowercase();
    let bytes = lower.as_bytes();

    lower.match_indices("where").any(|(index, _)| {
        let before_ok = index
            .checked_sub(1)
            .is_none_or(|previous| bytes.get(previous).is_some_and(u8::is_ascii_whitespace));

        let after = index + "where".len();
        let after_ok = bytes
            .get(after)
            .is_none_or(|byte| byte.is_ascii_whitespace());

        before_ok && after_ok
    })
}

impl LanguageService for DynamoLanguageService {
    fn validate(&self, _query: &str) -> ValidationResult {
        ValidationResult::Valid
    }

    fn detect_dangerous(&self, query: &str) -> Option<DangerousQueryKind> {
        dangerous_reading(query).or_else(|| dangerous_reading(&comments_ended_at_returns(query)?))
    }

    fn editor_diagnostics(&self, query: &str) -> Vec<EditorDiagnostic> {
        let trimmed = query.trim();

        if trimmed.is_empty() || partiql_verb(query).is_some() {
            return Vec::new();
        }

        if !trimmed.starts_with('{') {
            return Vec::new();
        }

        match parse_command_envelope(query) {
            Ok(_) => Vec::new(),
            Err(error) => vec![EditorDiagnostic {
                severity: DiagnosticSeverity::Error,
                message: error.to_string(),
                range: dynamo_full_query_range(query),
            }],
        }
    }

    fn classify_execution(&self, query: &str) -> Option<ExecutionClassification> {
        let written = execution_class_of_reading(query);

        Some(comments_ended_at_returns(query).map_or(written, |reading| {
            written.max(execution_class_of_reading(&reading))
        }))
    }
}

static DYNAMO_LANGUAGE_SERVICE: DynamoLanguageService = DynamoLanguageService;

/// A diagnostic range spanning the whole query text (single-position editors
/// for the JSON envelope have no finer-grained span available).
fn dynamo_full_query_range(query: &str) -> TextPositionRange {
    let last_line = query.lines().count().saturating_sub(1) as u32;
    let last_column = query
        .lines()
        .last()
        .map(|line| line.chars().count())
        .unwrap_or(0) as u32;

    TextPositionRange::new(
        TextPosition::new(0, 0),
        TextPosition::new(last_line, last_column.max(1)),
    )
}

fn classify_connection_error(formatted: FormattedError) -> DbError {
    match formatted.code.as_deref() {
        Some(
            "UnrecognizedClientException"
            | "InvalidSignatureException"
            | "ExpiredTokenException"
            | "IncompleteSignatureException"
            | "MissingAuthenticationToken",
        ) => DbError::AuthFailed(formatted),
        Some("AccessDeniedException") => DbError::PermissionDenied(formatted),
        Some("ResourceNotFoundException") => DbError::ObjectNotFound(formatted),
        Some("ValidationException") => DbError::ConnectionFailed(formatted),
        Some(
            "ProvisionedThroughputExceededException"
            | "ThrottlingException"
            | "RequestLimitExceeded",
        ) => DbError::ConnectionFailed(formatted),
        _ => DbError::ConnectionFailed(formatted),
    }
}

fn classify_query_error(formatted: FormattedError) -> DbError {
    match formatted.code.as_deref() {
        Some(
            "UnrecognizedClientException"
            | "InvalidSignatureException"
            | "ExpiredTokenException"
            | "IncompleteSignatureException"
            | "MissingAuthenticationToken",
        ) => DbError::AuthFailed(formatted),
        Some("AccessDeniedException") => DbError::PermissionDenied(formatted),
        Some("ResourceNotFoundException") => DbError::ObjectNotFound(formatted),
        Some("ValidationException") => DbError::QueryFailed(formatted),
        Some("ConditionalCheckFailedException") => DbError::QueryFailed(formatted),
        Some(
            "ProvisionedThroughputExceededException"
            | "ThrottlingException"
            | "RequestLimitExceeded",
        ) => DbError::QueryFailed(formatted.with_retriable(true)),
        _ => DbError::QueryFailed(formatted),
    }
}

pub fn is_supported_mvp_flow(flow: &str) -> bool {
    DYNAMODB_MVP_SUPPORTED_FLOWS.contains(&flow)
}

pub fn is_unsupported_mvp_flow(flow: &str) -> bool {
    DYNAMODB_MVP_UNSUPPORTED_FLOWS.contains(&flow)
}

pub fn unsupported_mvp_message(flow: &str) -> String {
    format!(
        "Operation '{flow}' is not supported in DynamoDB MVP. This workflow is outside the current MVP scope."
    )
}

#[cfg(test)]
mod tests {

    #[test]
    fn endpoint_looks_local_recognises_loopback_hosts() {
        for endpoint in [
            "http://localhost:4566",
            "http://LOCALHOST",
            "http://127.0.0.1:4566/",
            "http://[::1]:4566",
            "https://[::1]/path",
            "[::1]:4566",
            "http://[0:0:0:0:0:0:0:1]:4566",
        ] {
            assert!(super::endpoint_looks_local(endpoint), "{endpoint}");
        }

        for endpoint in [
            "https://logs.us-east-1.amazonaws.com",
            "http://[2001:db8::1]:4566",
            "http://10.0.0.5:4566",
        ] {
            assert!(!super::endpoint_looks_local(endpoint), "{endpoint}");
        }
    }
    use super::{
        DYNAMODB_DEFAULT_DATABASE, DYNAMODB_FORM, DYNAMODB_METADATA, DynamoDriver,
        DynamoErrorFormatter, DynamoFilterFallbackPolicy, DynamoIndexKind, DynamoKeyComponent,
        DynamoKeyRole, DynamoLanguageService, DynamoProfileConfig, DynamoReadStrategy,
        DynamoTableKeySchema, append_window_items, apply_item_filter, attribute_value_to_value,
        bounded_items_to_query_result, bounded_partiql_query_result, build_item_batches,
        build_table_info_from_description, build_update_expression_from_json,
        classify_connection_error, classify_query_error, decide_read_strategy,
        dynamo_filter_json_from_semantic, ensure_default_database,
        ensure_item_contains_required_keys, envelope_read_limit, extract_key_map_from_filter,
        extract_non_key_update_attributes, infer_field_kind, json_value_to_attribute_value,
        key_components_to_fields, key_components_to_indexes, normalize_table_names,
        plan_dynamo_semantic_request, resolve_upsert_key_map, retain_within_row_budget, runtime,
        strip_key_fields_from_update_payload, unsupported_operation, validate_read_options,
    };
    use crate::query_parser::{DynamoFilterFallback, DynamoReadOptions};
    use aws_sdk_dynamodb::types::{
        AttributeDefinition, AttributeValue, KeySchemaElement, KeyType, ScalarAttributeType,
        TableDescription,
    };
    use dbflux_core::{
        CollectionBrowseRequest, CollectionCountRequest, CollectionRef, ColumnKind,
        ConnectionProfile, DangerousQueryKind, DatabaseCategory, DbConfig, DbDriver, DbError,
        DocumentFilter, DocumentUpdate, DriverCapabilities, ExecutionClassification, FormFieldKind,
        FormValues, IndexData, LanguageService, QueryLanguage, SemanticFilter, SemanticPlanKind,
        SemanticRequest, Value, WhereOperator,
    };
    use serde_json::json;
    use std::collections::HashMap;

    /// The placeholder texts emitted for truncate, drop-index and the version
    /// probe must stay byte-for-byte identical while the trait defaults move
    /// to `Result`. The SDK client points at a closed local port; building it
    /// contacts no server and these builders only format text.
    #[test]
    fn truncate_drop_index_and_version_texts_match_the_driver_contract() {
        use super::{
            BehaviorVersion, Client, Credentials, DynamoConfigBuilder, DynamoConnection, Region,
        };
        use dbflux_core::Connection as _;

        let config = DynamoConfigBuilder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "test",
                "test",
                None,
                None,
                "dynamodb-test",
            ))
            .endpoint_url("http://127.0.0.1:1")
            .build();
        let connection = DynamoConnection {
            client: Client::from_conf(config),
            default_region: "us-east-1".to_string(),
            default_table: None,
        };

        assert_eq!(
            connection
                .build_truncate_sql("users")
                .expect("the DynamoDB placeholder always builds"),
            "Scan + BatchWriteItem(delete)"
        );
        assert_eq!(
            connection
                .build_drop_index_sql("idx", Some("users"), false)
                .expect("the DynamoDB placeholder always builds"),
            "UpdateTable(delete GSI)"
        );
        assert_eq!(
            connection
                .version_query()
                .expect("the DynamoDB version probe is a constant"),
            "DescribeTable"
        );
    }

    /// `cancel` is text-only and ignores the handle; the SDK client points at a
    /// closed local port, so the call sends nothing.
    #[test]
    fn cancel_reports_the_user_facing_limitation() {
        use super::{
            BehaviorVersion, Client, Credentials, DynamoConfigBuilder, DynamoConnection, Region,
        };
        use dbflux_core::Connection as _;

        let config = DynamoConfigBuilder::new()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new(
                "test",
                "test",
                None,
                None,
                "dynamodb-test",
            ))
            .endpoint_url("http://127.0.0.1:1")
            .build();
        let connection = DynamoConnection {
            client: Client::from_conf(config),
            default_region: "us-east-1".to_string(),
            default_table: None,
        };

        let error = connection
            .cancel(&dbflux_core::QueryHandle::new())
            .expect_err("DynamoDB cancellations stay unsupported");

        match error {
            DbError::NotSupported(message) => {
                assert_eq!(message, "Query cancellation is not supported for DynamoDB");
            }
            other => panic!("expected NotSupported, got {other:?}"),
        }
    }

    #[test]
    fn infer_field_kind_cases() {
        let n_int_item: HashMap<String, AttributeValue> =
            [("count".to_string(), AttributeValue::N("42".to_string()))]
                .into_iter()
                .collect();

        let n_float_item: HashMap<String, AttributeValue> =
            [("score".to_string(), AttributeValue::N("3.14".to_string()))]
                .into_iter()
                .collect();

        let s_item: HashMap<String, AttributeValue> =
            [("name".to_string(), AttributeValue::S("alice".to_string()))]
                .into_iter()
                .collect();

        let bool_item: HashMap<String, AttributeValue> =
            [("active".to_string(), AttributeValue::Bool(true))]
                .into_iter()
                .collect();

        let bin_item: HashMap<String, AttributeValue> = [(
            "data".to_string(),
            AttributeValue::B(aws_sdk_dynamodb::primitives::Blob::new(vec![0u8])),
        )]
        .into_iter()
        .collect();

        // Integer N
        assert_eq!(
            infer_field_kind(std::slice::from_ref(&n_int_item), "count"),
            ColumnKind::Integer
        );

        // Decimal N
        assert_eq!(
            infer_field_kind(std::slice::from_ref(&n_float_item), "score"),
            ColumnKind::Float
        );

        // S → Text
        assert_eq!(
            infer_field_kind(std::slice::from_ref(&s_item), "name"),
            ColumnKind::Text
        );

        // Bool → Integer (Value::Bool plots as 0/1 in the chart engine, like MSSQL BIT).
        assert_eq!(
            infer_field_kind(std::slice::from_ref(&bool_item), "active"),
            ColumnKind::Integer
        );

        // Binary → Unknown
        assert_eq!(infer_field_kind(&[bin_item], "data"), ColumnKind::Unknown);

        // Missing field → Unknown
        assert_eq!(
            infer_field_kind(std::slice::from_ref(&n_int_item), "missing"),
            ColumnKind::Unknown
        );

        // Empty items → Unknown
        assert_eq!(infer_field_kind(&[], "count"), ColumnKind::Unknown);

        // Polymorphic: both items share the same field "count". The first item
        // holds a Null attribute (which matches none of the known-kind checks
        // and is skipped), the second holds an N integer. The scanner must skip
        // the Null and return Integer from the second item, proving the skip path.
        let poly_null_item: HashMap<String, AttributeValue> =
            [("count".to_string(), AttributeValue::Null(true))]
                .into_iter()
                .collect();
        let poly: Vec<HashMap<String, AttributeValue>> = vec![poly_null_item, n_int_item];
        assert_eq!(infer_field_kind(&poly, "count"), ColumnKind::Integer);
    }

    #[test]
    fn metadata_uses_document_semantics_with_truthful_phase4_caps() {
        assert_eq!(DYNAMODB_METADATA.category, DatabaseCategory::Document);
        assert!(
            DYNAMODB_METADATA
                .capabilities
                .contains(DriverCapabilities::AUTHENTICATION)
        );
        assert!(
            DYNAMODB_METADATA
                .capabilities
                .contains(DriverCapabilities::INSERT)
        );
        assert!(
            DYNAMODB_METADATA
                .capabilities
                .contains(DriverCapabilities::UPDATE)
        );
        assert!(
            DYNAMODB_METADATA
                .capabilities
                .contains(DriverCapabilities::DELETE)
        );
        assert!(
            DYNAMODB_METADATA
                .capabilities
                .contains(DriverCapabilities::PAGINATION)
        );
        assert!(
            DYNAMODB_METADATA
                .capabilities
                .contains(DriverCapabilities::FILTERING)
        );
        assert!(
            DYNAMODB_METADATA
                .capabilities
                .contains(DriverCapabilities::NESTED_DOCUMENTS)
        );
        assert!(
            DYNAMODB_METADATA
                .capabilities
                .contains(DriverCapabilities::ARRAYS)
        );
    }

    #[test]
    fn metadata_declares_request_row_limit() {
        assert!(
            DYNAMODB_METADATA
                .capabilities
                .contains(DriverCapabilities::REQUEST_ROW_LIMIT)
        );
    }

    #[test]
    fn envelope_read_limit_never_exceeds_envelope_and_overfetches_one_past_budget() {
        assert_eq!(envelope_read_limit(None, None), 100);
        assert_eq!(envelope_read_limit(Some(7), None), 7);
        assert_eq!(envelope_read_limit(None, Some(5)), 6);
        assert_eq!(envelope_read_limit(None, Some(0)), 1);
        assert_eq!(envelope_read_limit(Some(10), Some(3)), 4);
        assert_eq!(envelope_read_limit(Some(2), Some(0)), 1);
        // The envelope's own limit binds first, so no extra row is needed to
        // detect a budget truncation that cannot happen.
        assert_eq!(envelope_read_limit(Some(3), Some(3)), 3);
        assert_eq!(envelope_read_limit(Some(2), Some(5)), 2);
        assert_eq!(envelope_read_limit(Some(0), Some(0)), 0);
        assert_eq!(envelope_read_limit(None, Some(u32::MAX)), u32::MAX);
    }

    #[test]
    fn retain_within_row_budget_flags_only_rows_the_budget_dropped() {
        let mut items = vec![1, 2, 3];
        assert!(!retain_within_row_budget(&mut items, None));
        assert_eq!(items, vec![1, 2, 3]);

        let mut items = vec![1, 2, 3];
        assert!(!retain_within_row_budget(&mut items, Some(3)));
        assert_eq!(items, vec![1, 2, 3]);

        let mut items = vec![1, 2, 3];
        assert!(retain_within_row_budget(&mut items, Some(2)));
        assert_eq!(items, vec![1, 2]);

        let mut items = vec![1];
        assert!(retain_within_row_budget(&mut items, Some(0)));
        assert!(items.is_empty());

        let mut items: Vec<i32> = Vec::new();
        assert!(!retain_within_row_budget(&mut items, Some(0)));
    }

    fn numbered_items(count: usize) -> Vec<HashMap<String, AttributeValue>> {
        (0..count)
            .map(|index| HashMap::from([("pk".to_string(), AttributeValue::S(index.to_string()))]))
            .collect()
    }

    #[test]
    fn bounded_envelope_result_flags_truncation_on_the_returned_result() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            ..Default::default()
        };

        let truncated = bounded_items_to_query_result(
            numbered_items(3),
            &key_schema,
            Some("token".to_string()),
            Some(2),
        );
        assert_eq!(truncated.row_count(), 2);
        assert!(truncated.rows_truncated());
        assert_eq!(truncated.next_page_token, None);

        let exact = bounded_items_to_query_result(
            numbered_items(2),
            &key_schema,
            Some("token".to_string()),
            Some(2),
        );
        assert_eq!(exact.row_count(), 2);
        assert!(!exact.rows_truncated());
        assert_eq!(exact.next_page_token.as_deref(), Some("token"));

        let zero = bounded_items_to_query_result(numbered_items(1), &key_schema, None, Some(0));
        assert_eq!(zero.row_count(), 0);
        assert!(zero.rows_truncated());

        let unbounded = bounded_items_to_query_result(numbered_items(3), &key_schema, None, None);
        assert_eq!(unbounded.row_count(), 3);
        assert!(!unbounded.rows_truncated());
    }

    #[test]
    fn bounded_partiql_result_flags_truncation_on_the_returned_result() {
        let truncated =
            bounded_partiql_query_result(numbered_items(3), Some("token".to_string()), Some(1));
        assert_eq!(truncated.row_count(), 1);
        assert!(truncated.rows_truncated());
        assert_eq!(truncated.next_page_token, None);

        // A continuation token alone is not a budget truncation: the page
        // ended before the budget did.
        let short_page =
            bounded_partiql_query_result(numbered_items(2), Some("token".to_string()), Some(5));
        assert_eq!(short_page.row_count(), 2);
        assert!(!short_page.rows_truncated());
        assert_eq!(short_page.next_page_token.as_deref(), Some("token"));

        let zero = bounded_partiql_query_result(numbered_items(1), None, Some(0));
        assert_eq!(zero.row_count(), 0);
        assert!(zero.rows_truncated());
        assert!(zero.columns.is_empty());
    }

    // DynamoDB's server-side metrics live in CloudWatch itself; an InstanceCatalog
    // here would duplicate that surface per-driver instead of pointing at it. This
    // pins the exclusion so the flags aren't added without revisiting that call.
    #[test]
    fn metadata_excludes_instance_catalog_capabilities() {
        let excluded = [
            DriverCapabilities::INSTANCE_METRICS,
            DriverCapabilities::INSTANCE_INSPECTOR,
        ];

        for capability in excluded {
            assert!(
                !DYNAMODB_METADATA.capabilities.contains(capability),
                "capability {capability:?} must be absent: DynamoDB's instance metrics belong to CloudWatch, not a per-driver InstanceCatalog"
            );
        }
    }

    #[test]
    fn build_config_requires_region() {
        let driver = DynamoDriver::new();
        let values = FormValues::new();

        let error = driver
            .build_config(&values)
            .expect_err("region should be required");

        match error {
            DbError::InvalidProfile(message) => {
                assert!(message.to_lowercase().contains("region"));
            }
            other => panic!("expected InvalidProfile error, got {other:?}"),
        }
    }

    #[test]
    fn missing_credentials_error_is_actionable() {
        let formatter = DynamoErrorFormatter;
        let config = DynamoProfileConfig {
            region: "us-east-1".to_string(),
            profile: None,
            endpoint: None,
            table: None,
        };

        let formatted =
            formatter.format_sdk_message("No credentials found in credential chain", &config);
        let mapped = classify_connection_error(formatted);

        match mapped {
            DbError::ConnectionFailed(details) => {
                let hint = details.hint.unwrap_or_default();
                assert!(hint.to_lowercase().contains("credentials"));
            }
            other => panic!("expected ConnectionFailed, got {other:?}"),
        }
    }

    #[test]
    fn conditional_check_failure_hint_is_actionable() {
        let formatter = DynamoErrorFormatter;
        let config = DynamoProfileConfig {
            region: "us-east-1".to_string(),
            profile: None,
            endpoint: None,
            table: None,
        };

        let formatted = formatter.format_from_code(
            Some("ConditionalCheckFailedException"),
            "The conditional request failed",
            &config,
        );

        let mapped = classify_query_error(formatted);

        match mapped {
            DbError::QueryFailed(details) => {
                let hint = details.hint.unwrap_or_default().to_ascii_lowercase();
                assert!(hint.contains("conditional") || hint.contains("key identity"));
            }
            other => panic!("expected QueryFailed, got {other:?}"),
        }
    }

    #[test]
    fn invalid_region_validation_error_is_actionable() {
        let formatter = DynamoErrorFormatter;
        let config = DynamoProfileConfig {
            region: "invalid-region-1".to_string(),
            profile: None,
            endpoint: None,
            table: None,
        };

        let formatted = formatter.format_from_code(
            Some("ValidationException"),
            "Region must be a valid AWS region",
            &config,
        );

        let mapped = classify_connection_error(formatted);

        match mapped {
            DbError::ConnectionFailed(details) => {
                assert_eq!(details.code.as_deref(), Some("ValidationException"));
                let hint = details.hint.unwrap_or_default();
                assert!(hint.to_lowercase().contains("region"));
            }
            other => panic!("expected ConnectionFailed, got {other:?}"),
        }
    }

    #[test]
    fn auth_failure_codes_map_to_auth_failed_for_connection_flows() {
        let formatter = DynamoErrorFormatter;
        let config = DynamoProfileConfig {
            region: "us-east-1".to_string(),
            profile: None,
            endpoint: None,
            table: None,
        };

        let formatted = formatter.format_from_code(
            Some("UnrecognizedClientException"),
            "The security token included in the request is invalid",
            &config,
        );

        let mapped = classify_connection_error(formatted);

        match mapped {
            DbError::AuthFailed(details) => {
                assert_eq!(details.code.as_deref(), Some("UnrecognizedClientException"));
            }
            other => panic!("expected AuthFailed, got {other:?}"),
        }
    }

    #[test]
    fn auth_failure_codes_map_to_auth_failed_for_query_flows() {
        let formatter = DynamoErrorFormatter;
        let config = DynamoProfileConfig {
            region: "us-east-1".to_string(),
            profile: None,
            endpoint: None,
            table: None,
        };

        let formatted = formatter.format_from_code(
            Some("ExpiredTokenException"),
            "The security token included in the request is expired",
            &config,
        );

        let mapped = classify_query_error(formatted);

        match mapped {
            DbError::AuthFailed(details) => {
                assert_eq!(details.code.as_deref(), Some("ExpiredTokenException"));
            }
            other => panic!("expected AuthFailed, got {other:?}"),
        }
    }

    #[test]
    fn connect_and_test_connection_succeed_against_local_endpoint() {
        let endpoint = match std::env::var("DBFLUX_DYNAMODB_TEST_ENDPOINT") {
            Ok(value) if !value.trim().is_empty() => value,
            _ => return,
        };

        let profile = ConnectionProfile::new_with_driver(
            "dynamo-local",
            dbflux_core::DbKind::DynamoDB,
            "builtin:dynamodb",
            DbConfig::DynamoDB {
                region: "us-east-1".to_string(),
                profile: None,
                endpoint: Some(endpoint),
                table: None,
            },
        );

        let driver = DynamoDriver::new();

        driver
            .test_connection(&profile)
            .expect("test_connection should succeed against local endpoint");

        driver
            .connect(&profile)
            .expect("connect should succeed against local endpoint");
    }

    #[test]
    fn empty_endpoint_schema_returns_valid_empty_state() {
        let endpoint = match std::env::var("DBFLUX_DYNAMODB_TEST_ENDPOINT") {
            Ok(value) if !value.trim().is_empty() => value,
            _ => return,
        };

        let profile = ConnectionProfile::new_with_driver(
            "dynamo-local-empty",
            dbflux_core::DbKind::DynamoDB,
            "builtin:dynamodb",
            DbConfig::DynamoDB {
                region: "us-east-1".to_string(),
                profile: None,
                endpoint: Some(endpoint),
                table: None,
            },
        );

        let driver = DynamoDriver::new();
        let connection = driver
            .connect(&profile)
            .expect("connect should succeed against local endpoint");

        let schema = connection
            .schema()
            .expect("schema should resolve even when there are no tables");

        assert_eq!(schema.databases().len(), 1);
        assert_eq!(schema.collections().len(), 0);
    }

    #[test]
    fn table_discovery_is_sorted_and_deduplicated() {
        let input = vec![
            "z".to_string(),
            "a".to_string(),
            "m".to_string(),
            "a".to_string(),
        ];
        let output = normalize_table_names(input).expect("normalization should succeed");
        assert_eq!(
            output,
            vec!["a".to_string(), "m".to_string(), "z".to_string()]
        );
    }

    #[test]
    fn key_metadata_supports_partition_only_and_partition_sort_tables() {
        let partition_only = vec![DynamoKeyComponent {
            name: "pk".to_string(),
            role: DynamoKeyRole::Partition,
            attribute_type: "S".to_string(),
        }];

        let fields = key_components_to_fields(&partition_only).expect("fields should be present");
        assert_eq!(fields.len(), 1);
        assert!(fields[0].common_type.contains("partition_key"));

        let partition_sort = vec![
            DynamoKeyComponent {
                name: "pk".to_string(),
                role: DynamoKeyRole::Partition,
                attribute_type: "S".to_string(),
            },
            DynamoKeyComponent {
                name: "sk".to_string(),
                role: DynamoKeyRole::Sort,
                attribute_type: "N".to_string(),
            },
        ];

        let indexes =
            key_components_to_indexes(&partition_sort).expect("indexes should be present");
        match indexes {
            IndexData::Document(doc_indexes) => {
                assert_eq!(doc_indexes.len(), 1);
                assert_eq!(doc_indexes[0].keys.len(), 2);
            }
            other => panic!("expected document indexes, got {other:?}"),
        }
    }

    #[test]
    fn empty_discovery_path_returns_empty_collection_semantics() {
        let description = TableDescription::builder().table_name("unused").build();
        let table_info =
            build_table_info_from_description("users", DYNAMODB_DEFAULT_DATABASE, &description);

        assert_eq!(table_info.name, "users");
        assert!(table_info.sample_fields.is_none());
        assert!(table_info.indexes.is_none());
    }

    #[test]
    fn describe_mapping_includes_partition_and_sort_key_metadata() {
        let pk = KeySchemaElement::builder()
            .attribute_name("pk")
            .key_type(KeyType::Hash)
            .build()
            .expect("pk element should build");
        let sk = KeySchemaElement::builder()
            .attribute_name("sk")
            .key_type(KeyType::Range)
            .build()
            .expect("sk element should build");

        let pk_attr = AttributeDefinition::builder()
            .attribute_name("pk")
            .attribute_type(ScalarAttributeType::S)
            .build()
            .expect("pk attr should build");
        let sk_attr = AttributeDefinition::builder()
            .attribute_name("sk")
            .attribute_type(ScalarAttributeType::N)
            .build()
            .expect("sk attr should build");

        let description = TableDescription::builder()
            .table_name("users")
            .set_key_schema(Some(vec![pk, sk]))
            .set_attribute_definitions(Some(vec![pk_attr, sk_attr]))
            .build();

        let table_info =
            build_table_info_from_description("users", DYNAMODB_DEFAULT_DATABASE, &description);

        let fields = table_info
            .sample_fields
            .expect("sample fields should include key metadata");
        assert_eq!(fields.len(), 2);

        let indexes = table_info
            .indexes
            .expect("indexes should include primary key metadata");
        match indexes {
            IndexData::Document(doc_indexes) => {
                assert_eq!(doc_indexes[0].name, "PRIMARY");
                assert_eq!(doc_indexes[0].keys.len(), 2);
            }
            other => panic!("expected document indexes, got {other:?}"),
        }
    }

    #[test]
    fn browse_window_reports_continuation_on_partial_page() {
        let page_items = vec![1, 2, 3, 4, 5];
        let mut skip = 0;
        let mut collected = vec![1, 2];

        let has_more = append_window_items(&page_items, &mut skip, &mut collected, 4);

        assert!(has_more);
        assert_eq!(collected, vec![1, 2, 1, 2]);
    }

    #[test]
    fn browse_window_final_page_has_no_continuation() {
        let page_items = vec![10, 11, 12];
        let mut skip = 1;
        let mut collected = Vec::new();

        let has_more = append_window_items(&page_items, &mut skip, &mut collected, 10);

        assert!(!has_more);
        assert_eq!(collected, vec![11, 12]);
        assert_eq!(skip, 0);
    }

    #[test]
    fn key_filter_selects_query_strategy_and_missing_key_falls_back_to_scan() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: Some("sk".to_string()),
            ..Default::default()
        };

        let read_options = DynamoReadOptions::default();

        let query_strategy =
            decide_read_strategy(Some(&json!({"pk":"A","sk":1})), &key_schema, &read_options)
                .expect("strategy decision should succeed");
        assert!(matches!(query_strategy, DynamoReadStrategy::Query(_)));

        let scan_strategy =
            decide_read_strategy(Some(&json!({"other":"A"})), &key_schema, &read_options)
                .expect("strategy decision should succeed");
        assert!(matches!(scan_strategy, DynamoReadStrategy::Scan(_)));
    }

    #[test]
    fn read_strategy_carries_read_options_and_fallback_policy() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            ..Default::default()
        };

        let read_options = DynamoReadOptions {
            index_name: Some("gsi_users_by_status".to_string()),
            consistent_read: true,
            filter_fallback: DynamoFilterFallback::Reject,
            scan_index_forward: None,
        };

        let strategy =
            decide_read_strategy(Some(&json!({"pk":"USER#1"})), &key_schema, &read_options)
                .expect("strategy decision should succeed");

        match strategy {
            DynamoReadStrategy::Query(plan) => {
                assert_eq!(plan.index_name.as_deref(), Some("gsi_users_by_status"));
                assert!(plan.consistent_read);
                assert_eq!(
                    plan.filter_fallback_policy,
                    DynamoFilterFallbackPolicy::Reject
                );
                assert!(plan.server_filter_expression.is_none());
                assert!(plan.server_filter_attribute_names.is_empty());
                assert!(plan.server_filter_attribute_values.is_empty());
            }
            DynamoReadStrategy::Scan(_) => panic!("expected query strategy"),
        }
    }

    #[test]
    fn scan_strategy_carries_fallback_policy_without_key_plan() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            ..Default::default()
        };

        let read_options = DynamoReadOptions {
            index_name: Some("gsi_users_by_status".to_string()),
            consistent_read: false,
            filter_fallback: DynamoFilterFallback::Reject,
            scan_index_forward: None,
        };

        let strategy = decide_read_strategy(
            Some(&json!({"status":"active"})),
            &key_schema,
            &read_options,
        )
        .expect("strategy decision should succeed");

        match strategy {
            DynamoReadStrategy::Scan(plan) => {
                assert_eq!(plan.index_name.as_deref(), Some("gsi_users_by_status"));
                assert!(!plan.consistent_read);
                assert_eq!(
                    plan.filter_fallback_policy,
                    DynamoFilterFallbackPolicy::Reject
                );
            }
            DynamoReadStrategy::Query(_) => panic!("expected scan strategy"),
        }
    }

    #[test]
    fn query_strategy_pushes_non_key_filter_server_side() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: Some("sk".to_string()),
            ..Default::default()
        };

        let read_options = DynamoReadOptions::default();
        let strategy = decide_read_strategy(
            Some(&json!({"pk":"USER#1","status":"active","score":{"$gte":10}})),
            &key_schema,
            &read_options,
        )
        .expect("strategy decision should succeed");

        match strategy {
            DynamoReadStrategy::Query(plan) => {
                assert!(plan.server_filter_expression.is_some());
                assert!(plan.client_filter.is_none());

                let filter_expression = plan.server_filter_expression.unwrap_or_default();
                assert!(filter_expression.contains("#n0"));
                assert!(filter_expression.contains("#n1"));
            }
            DynamoReadStrategy::Scan(_) => panic!("expected query strategy"),
        }
    }

    #[test]
    fn query_strategy_rejects_untranslatable_filter_when_fallback_disabled() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            ..Default::default()
        };

        let read_options = DynamoReadOptions {
            index_name: None,
            consistent_read: false,
            filter_fallback: DynamoFilterFallback::Reject,
            scan_index_forward: None,
        };

        let error = decide_read_strategy(
            Some(&json!({"pk":"USER#1","meta..flag":true})),
            &key_schema,
            &read_options,
        )
        .expect_err("untranslatable filter should fail when fallback is disabled");

        assert!(error.to_string().contains("filter translation failed"));
    }

    #[test]
    fn query_strategy_fallback_uses_client_filter_without_reapplying_key_predicate() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            ..Default::default()
        };

        let read_options = DynamoReadOptions::default();
        let strategy = decide_read_strategy(
            Some(&json!({"pk":"USER#1","meta..flag":true})),
            &key_schema,
            &read_options,
        )
        .expect("fallback-enabled strategy should be constructed");

        match strategy {
            DynamoReadStrategy::Query(plan) => {
                assert!(plan.server_filter_expression.is_none());

                let client_filter = plan
                    .client_filter
                    .expect("client fallback filter must exist");
                let client_filter_object = client_filter
                    .as_object()
                    .expect("client fallback filter should be an object");

                assert!(!client_filter_object.contains_key("pk"));
                assert!(client_filter_object.contains_key("meta..flag"));
            }
            DynamoReadStrategy::Scan(_) => panic!("expected query strategy"),
        }
    }

    #[test]
    fn validate_read_options_rejects_unknown_index_name() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            index_kinds: HashMap::from([(
                "gsi_users_by_status".to_string(),
                DynamoIndexKind::GlobalSecondary,
            )]),
        };

        let read_options = DynamoReadOptions {
            index_name: Some("missing_index".to_string()),
            consistent_read: false,
            filter_fallback: DynamoFilterFallback::ClientSide,
            scan_index_forward: None,
        };

        let error = validate_read_options("users", &key_schema, &read_options)
            .expect_err("unknown index should fail validation");

        assert!(error.to_string().contains("does not define index"));
    }

    #[test]
    fn validate_read_options_rejects_consistent_reads_on_gsi() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            index_kinds: HashMap::from([(
                "gsi_users_by_status".to_string(),
                DynamoIndexKind::GlobalSecondary,
            )]),
        };

        let read_options = DynamoReadOptions {
            index_name: Some("gsi_users_by_status".to_string()),
            consistent_read: true,
            filter_fallback: DynamoFilterFallback::ClientSide,
            scan_index_forward: None,
        };

        let error = validate_read_options("users", &key_schema, &read_options)
            .expect_err("consistent reads against GSI should fail validation");

        assert!(
            error
                .to_string()
                .contains("cannot be used with 'consistent_read=true'")
        );
    }

    #[test]
    fn attribute_value_conversion_round_trips_nested_json_shapes() {
        let original = json!({
            "pk": "USER#1",
            "count": 42,
            "active": true,
            "tags": ["a", "b"],
            "meta": {
                "score": 9.5,
                "flags": [true, false, null]
            }
        });

        let attribute_value = json_value_to_attribute_value(&original)
            .expect("json to attribute conversion should work");
        let converted = attribute_value_to_value(&attribute_value);

        match converted {
            dbflux_core::Value::Document(map) => {
                assert!(map.contains_key("pk"));
                assert!(map.contains_key("count"));
                assert!(map.contains_key("meta"));
            }
            other => panic!("expected document value, got {other:?}"),
        }

        let av_map = AttributeValue::M(
            [
                ("pk".to_string(), AttributeValue::S("USER#1".to_string())),
                ("count".to_string(), AttributeValue::N("42".to_string())),
                (
                    "meta".to_string(),
                    AttributeValue::M(HashMap::from([(
                        "flag".to_string(),
                        AttributeValue::Bool(true),
                    )])),
                ),
            ]
            .into_iter()
            .collect(),
        );

        let converted_map = attribute_value_to_value(&av_map);
        match converted_map {
            dbflux_core::Value::Document(map) => {
                assert_eq!(
                    map.get("pk"),
                    Some(&dbflux_core::Value::Text("USER#1".to_string()))
                );
                assert_eq!(map.get("count"), Some(&dbflux_core::Value::Int(42)));
            }
            other => panic!("expected document value, got {other:?}"),
        }
    }

    #[test]
    fn put_requires_partition_key() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            ..Default::default()
        };

        let item = HashMap::from([("other".to_string(), AttributeValue::S("x".to_string()))]);
        let error = ensure_item_contains_required_keys(&item, &key_schema)
            .expect_err("missing partition key should fail");

        assert!(
            error
                .to_string()
                .to_ascii_lowercase()
                .contains("partition key")
        );
    }

    #[test]
    fn update_filter_requires_full_key_identity() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: Some("sk".to_string()),
            ..Default::default()
        };

        let error = extract_key_map_from_filter(&json!({"pk":"A"}), &key_schema)
            .expect_err("missing sort key should fail");

        assert!(error.to_string().contains("sort key 'sk'"));
    }

    #[test]
    fn upsert_key_resolution_accepts_key_from_update_payload() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            ..Default::default()
        };

        let update = DocumentUpdate {
            collection: "users".to_string(),
            database: None,
            filter: DocumentFilter::new(json!({"status":"active"})),
            update: json!({"$set":{"pk":"USER#1","name":"Alice"}}),
            many: false,
            upsert: true,
        };

        let key_map = resolve_upsert_key_map(&update, &key_schema)
            .expect("upsert should resolve key from filter or update payload");

        assert_eq!(
            key_map.get("pk"),
            Some(&AttributeValue::S("USER#1".to_string()))
        );
    }

    #[test]
    fn upsert_payload_strips_key_fields_from_update_expression_source() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            ..Default::default()
        };

        let sanitized = strip_key_fields_from_update_payload(
            &json!({"$set":{"pk":"USER#1","name":"Alice"}}),
            &key_schema,
        )
        .expect("sanitizing update payload should succeed");

        assert_eq!(sanitized, json!({"$set":{"name":"Alice"}}));
    }

    #[test]
    fn upsert_insert_attributes_exclude_key_fields() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: Some("sk".to_string()),
            ..Default::default()
        };

        let attributes = extract_non_key_update_attributes(
            &json!({"$set":{"pk":"A","sk":"B","name":"Alice"}}),
            &key_schema,
        )
        .expect("extracting insert attributes should succeed");

        assert_eq!(attributes.len(), 1);
        assert_eq!(
            attributes.get("name"),
            Some(&AttributeValue::S("Alice".to_string()))
        );
    }

    #[test]
    fn apply_item_filter_matches_exact_fields() {
        let items = vec![
            HashMap::from([
                ("pk".to_string(), AttributeValue::S("USER#1".to_string())),
                (
                    "status".to_string(),
                    AttributeValue::S("active".to_string()),
                ),
            ]),
            HashMap::from([
                ("pk".to_string(), AttributeValue::S("USER#2".to_string())),
                (
                    "status".to_string(),
                    AttributeValue::S("inactive".to_string()),
                ),
            ]),
        ];

        let filtered = apply_item_filter(&items, Some(&json!({"status":"active"})))
            .expect("filtering should succeed");

        assert_eq!(filtered.len(), 1);
        assert_eq!(
            filtered[0].get("pk"),
            Some(&AttributeValue::S("USER#1".to_string()))
        );
    }

    #[test]
    fn apply_item_filter_returns_error_for_non_object_filter() {
        let items = vec![HashMap::from([(
            "pk".to_string(),
            AttributeValue::S("USER#1".to_string()),
        )])];

        let error = apply_item_filter(&items, Some(&json!("invalid")))
            .expect_err("non-object filter should fail");

        assert!(error.to_string().contains("JSON object"));
    }

    #[test]
    fn apply_item_filter_supports_comparison_operators() {
        let items = vec![
            HashMap::from([("score".to_string(), AttributeValue::N("12".to_string()))]),
            HashMap::from([("score".to_string(), AttributeValue::N("3".to_string()))]),
        ];

        let filtered = apply_item_filter(&items, Some(&json!({"score":{"$gt":10}})))
            .expect("comparison operator filter should succeed");

        assert_eq!(filtered.len(), 1);
        assert_eq!(
            filtered[0].get("score"),
            Some(&AttributeValue::N("12".to_string()))
        );
    }

    #[test]
    fn key_strategy_uses_sort_operator_when_present() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: Some("sk".to_string()),
            ..Default::default()
        };

        let read_options = DynamoReadOptions::default();

        let strategy = decide_read_strategy(
            Some(&json!({"pk":"A","sk":{"$gte":5}})),
            &key_schema,
            &read_options,
        )
        .expect("strategy resolution should succeed");

        match strategy {
            DynamoReadStrategy::Query(plan) => {
                assert!(plan.key_condition_expression.contains("#sk >= :sk_gte"));
            }
            DynamoReadStrategy::Scan(_) => panic!("expected query strategy"),
        }
    }

    #[test]
    fn apply_item_filter_supports_and_or_composition() {
        let items = vec![
            HashMap::from([
                ("pk".to_string(), AttributeValue::S("USER#1".to_string())),
                (
                    "status".to_string(),
                    AttributeValue::S("active".to_string()),
                ),
                ("score".to_string(), AttributeValue::N("12".to_string())),
            ]),
            HashMap::from([
                ("pk".to_string(), AttributeValue::S("USER#2".to_string())),
                (
                    "status".to_string(),
                    AttributeValue::S("inactive".to_string()),
                ),
                ("score".to_string(), AttributeValue::N("6".to_string())),
            ]),
        ];

        let filtered = apply_item_filter(
            &items,
            Some(&json!({
                "$and": [
                    {"score": {"$gte": 10}},
                    {"$or": [{"status": "active"}, {"status": "pending"}]}
                ]
            })),
        )
        .expect("logical composition filter should succeed");

        assert_eq!(filtered.len(), 1);
        assert_eq!(
            filtered[0].get("pk"),
            Some(&AttributeValue::S("USER#1".to_string()))
        );
    }

    #[test]
    fn apply_item_filter_rejects_unknown_top_level_operator() {
        let items = vec![HashMap::from([(
            "pk".to_string(),
            AttributeValue::S("USER#1".to_string()),
        )])];

        let error = apply_item_filter(&items, Some(&json!({"$nor": [{"pk": "USER#1"}]})))
            .expect_err("unknown top-level operator should fail");

        assert!(error.to_string().contains("top-level filter operator"));
    }

    #[test]
    fn update_expression_rejects_key_mutation() {
        let key_schema = DynamoTableKeySchema {
            partition_key: Some("pk".to_string()),
            sort_key: None,
            ..Default::default()
        };

        let error = build_update_expression_from_json(&json!({"$set":{"pk":"new"}}), &key_schema)
            .expect_err("updating partition key should fail");

        assert!(error.to_string().contains("cannot be updated"));
    }

    #[test]
    fn unsupported_operations_are_not_supported_errors() {
        let error = unsupported_operation(
            "update_many_documents",
            "DynamoDB upsert is supported only for single-item updates.",
        );

        match error {
            DbError::NotSupported(message) => {
                assert!(message.contains("update_many_documents"));
            }
            other => panic!("expected NotSupported, got {other:?}"),
        }
    }

    #[test]
    fn insert_planner_batches_items_with_bounded_window() {
        let items = vec![1, 2, 3, 4, 5];
        let batches = build_item_batches(items, 2).expect("batching should succeed");

        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0], vec![1, 2]);
        assert_eq!(batches[1], vec![3, 4]);
        assert_eq!(batches[2], vec![5]);
    }

    #[test]
    fn non_default_database_is_rejected_early() {
        let error = ensure_default_database(Some("analytics"))
            .expect_err("non-default database should be rejected");

        assert!(matches!(error, DbError::ObjectNotFound(_)));
    }

    #[test]
    fn dangerous_detection_flags_update_and_delete_envelopes() {
        let service = DynamoLanguageService;

        let delete =
            service.detect_dangerous(r#"{"op":"delete","table":"users","key":{"pk":"1"}}"#);
        let update = service.detect_dangerous(
            r#"{"op":"update","table":"users","key":{"pk":"1"},"update":{"name":"A"}}"#,
        );
        let put = service.detect_dangerous(r#"{"op":"put","table":"users","item":{"pk":"1"}}"#);

        assert_eq!(delete, Some(DangerousQueryKind::DeleteNoWhere));
        assert_eq!(update, Some(DangerousQueryKind::UpdateNoWhere));
        assert_eq!(put, None);
    }

    #[test]
    fn dangerous_detection_flags_no_where_partiql_delete_and_update() {
        let service = DynamoLanguageService;

        assert_eq!(
            service.detect_dangerous("DELETE FROM \"users\""),
            Some(DangerousQueryKind::DeleteNoWhere)
        );
        assert_eq!(
            service.detect_dangerous("  delete from \"users\"  "),
            Some(DangerousQueryKind::DeleteNoWhere)
        );
        assert_eq!(
            service.detect_dangerous("UPDATE \"users\" SET name = 'A'"),
            Some(DangerousQueryKind::UpdateNoWhere)
        );
    }

    #[test]
    fn dangerous_detection_ignores_partiql_with_where() {
        let service = DynamoLanguageService;

        assert_eq!(
            service.detect_dangerous("DELETE FROM \"users\" WHERE pk = '1'"),
            None
        );
        assert_eq!(
            service.detect_dangerous("UPDATE \"users\" SET name = 'A' WHERE pk = '1'"),
            None
        );
        assert_eq!(
            service.detect_dangerous("SELECT * FROM \"users\" WHERE pk = '1'"),
            None
        );
    }

    #[test]
    fn dangerous_detection_recognizes_where_followed_by_newline_or_tab() {
        let service = DynamoLanguageService;

        assert_eq!(
            service.detect_dangerous("DELETE FROM \"users\" WHERE\n pk = '1'"),
            None
        );
        assert_eq!(
            service.detect_dangerous("DELETE FROM \"users\" WHERE\tpk = '1'"),
            None
        );
        assert_eq!(
            service.detect_dangerous("UPDATE \"users\" SET name = 'A' WHERE\n pk = '1'"),
            None
        );
    }

    #[test]
    fn verb_detection_handles_leading_comments_and_tab_delimited_verbs() {
        let service = DynamoLanguageService;

        assert_eq!(
            service.classify_execution("-- note\nSELECT * FROM \"users\" WHERE pk = '1'"),
            Some(ExecutionClassification::Read)
        );
        assert_eq!(
            service.classify_execution("SELECT\t* FROM \"users\" WHERE pk = '1'"),
            Some(ExecutionClassification::Read)
        );
        assert_eq!(
            service.classify_execution("DELETE\tFROM \"users\" WHERE pk = '1'"),
            Some(ExecutionClassification::Destructive)
        );
    }

    #[test]
    fn classify_execution_distinguishes_partiql_reads_and_writes() {
        let service = DynamoLanguageService;

        assert_eq!(
            service.classify_execution("SELECT * FROM \"users\" WHERE pk = '1'"),
            Some(ExecutionClassification::Read)
        );
        assert_eq!(
            service.classify_execution("INSERT INTO \"users\" VALUE {'pk': '1'}"),
            Some(ExecutionClassification::Write)
        );
        assert_eq!(
            service.classify_execution("UPDATE \"users\" SET name = 'A' WHERE pk = '1'"),
            Some(ExecutionClassification::Write)
        );
        assert_eq!(
            service.classify_execution("DELETE FROM \"users\" WHERE pk = '1'"),
            Some(ExecutionClassification::Destructive)
        );
    }

    #[test]
    fn classify_execution_rates_the_parsed_envelope_and_both_comment_endings() {
        use dbflux_core::ExecutionClassification as Class;

        let service = DynamoLanguageService;

        for (query, expected) in [
            (
                r#"{"op":"delete","table":"t","key":{"op":"scan"}}"#,
                Class::Destructive,
            ),
            (
                r#"{"op":"put","table":"t","item":{"op":"scan"}}"#,
                Class::Write,
            ),
            (
                r#"{"op":"update","table":"t","key":{"op":"query"},"update":{"a":1}}"#,
                Class::Write,
            ),
            ("-- c\rDELETE FROM t --\nSELECT x", Class::Destructive),
        ] {
            assert_eq!(
                service.classify_execution(query),
                Some(expected),
                "{query:?}"
            );
        }

        assert!(
            service
                .detect_dangerous("-- c\rDELETE FROM t --\nSELECT x")
                .is_some()
        );
    }

    #[test]
    fn classify_execution_handles_command_envelopes() {
        let service = DynamoLanguageService;

        assert_eq!(
            service.classify_execution(r#"{"op":"scan","table":"users"}"#),
            Some(ExecutionClassification::Read)
        );
        assert_eq!(
            service.classify_execution(r#"{"op":"query","table":"users"}"#),
            Some(ExecutionClassification::Read)
        );
        assert_eq!(
            service.classify_execution(r#"{"op":"put","table":"users","item":{"pk":"1"}}"#),
            Some(ExecutionClassification::Write)
        );
        assert_eq!(
            service.classify_execution(r#"{"op":"update","table":"users","key":{"pk":"1"}}"#),
            Some(ExecutionClassification::Write)
        );
        assert_eq!(
            service.classify_execution(r#"{"op":"delete","table":"users","key":{"pk":"1"}}"#),
            Some(ExecutionClassification::Destructive)
        );
        assert_eq!(
            service.classify_execution(
                "{ \"op\": \"delete\", \"table\": \"users\", \"key\": {\"pk\": \"1\"} }"
            ),
            Some(ExecutionClassification::Destructive)
        );
    }

    #[test]
    fn semantic_filter_translates_to_dynamo_json() {
        let filter = SemanticFilter::and(vec![
            SemanticFilter::compare("pk", WhereOperator::Eq, Value::Text("USER#1".into())),
            SemanticFilter::compare("score", WhereOperator::Gte, Value::Int(10)),
        ]);

        let translated =
            dynamo_filter_json_from_semantic(&filter).expect("filter should translate to json");

        assert_eq!(
            translated,
            json!({
                "$and": [
                    {"pk": "USER#1"},
                    {"score": {"$gte": 10}}
                ]
            })
        );
    }

    #[test]
    fn semantic_planner_builds_collection_browse_preview() {
        let request = CollectionBrowseRequest::new(CollectionRef::new("dynamodb", "users"))
            .with_semantic_filter(SemanticFilter::compare(
                "pk",
                WhereOperator::Eq,
                Value::Text("USER#1".into()),
            ));

        let plan = plan_dynamo_semantic_request(&SemanticRequest::CollectionBrowse(request))
            .expect("browse request should plan");

        assert_eq!(plan.kind, SemanticPlanKind::Query);
        assert_eq!(
            plan.queries[0].language,
            QueryLanguage::Custom("DynamoDB".into())
        );
        assert!(plan.queries[0].text.contains("\"op\": \"scan\""));
        assert!(plan.queries[0].text.contains("\"pk\": \"USER#1\""));
    }

    #[test]
    fn semantic_planner_builds_collection_count_preview_with_warning() {
        let request = CollectionCountRequest::new(CollectionRef::new("dynamodb", "users"))
            .with_semantic_filter(SemanticFilter::compare(
                "score",
                WhereOperator::Gt,
                Value::Int(5),
            ));

        let plan = plan_dynamo_semantic_request(&SemanticRequest::CollectionCount(request))
            .expect("count request should plan");

        assert_eq!(plan.kind, SemanticPlanKind::Query);
        assert_eq!(
            plan.queries[0].language,
            QueryLanguage::Custom("DynamoDB".into())
        );
        assert!(plan.queries[0].text.contains("\"select\": \"COUNT\""));
        assert_eq!(plan.warnings.len(), 1);
        assert!(plan.warnings[0].contains("scan-shaped envelope"));
    }

    #[test]
    fn semantic_planner_rejects_aggregate_requests_explicitly() {
        let error = plan_dynamo_semantic_request(&SemanticRequest::Aggregate(
            dbflux_core::AggregateRequest::new(dbflux_core::TableRef::new("users")),
        ))
        .expect_err("dynamo aggregate planning should stay explicitly unsupported");

        assert!(matches!(error, DbError::NotSupported(_)));
        assert!(error.to_string().contains("aggregate requests"));
    }

    #[test]
    fn dynamodb_profile_field_is_auth_profile_ref_with_none_provider_id() {
        let profile_field = DYNAMODB_FORM
            .tabs
            .iter()
            .flat_map(|t| t.sections.iter())
            .flat_map(|s| s.fields.iter())
            .find(|f| f.id == "profile")
            .expect("DynamoDB form must have a 'profile' field");

        assert!(
            matches!(
                &profile_field.kind,
                FormFieldKind::AuthProfileRef { provider_id: None }
            ),
            "DynamoDB 'profile' field must be AuthProfileRef {{ provider_id: None }}, got {:?}",
            profile_field.kind
        );
    }

    #[test]
    fn dynamodb_runtime_is_shared() {
        assert!(std::ptr::eq(runtime(), runtime()));
    }

    #[test]
    fn dynamodb_export_hint_profile_is_required_on_import() {
        let driver = DynamoDriver::new();
        let values = FormValues::default();
        assert_eq!(
            driver.export_field_hint("profile", &values),
            dbflux_core::ExportFieldHint::RequiredOnImport,
            "DynamoDB 'profile' field must be RequiredOnImport on export"
        );
    }

    mod strict_egress {
        use std::sync::Arc;

        use dbflux_aws::egress::{AwsEgress, STRICT_EGRESS_TLS_SETTING};
        use dbflux_core::{
            ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, FormValues,
            ProvidedStream, StreamDialer, TransportKind, TransportRoute,
        };

        use super::super::{DYNAMODB_METADATA, DynamoDriver, build_client, profile_config};

        struct NeverDialer;

        impl StreamDialer for NeverDialer {
            fn dial(&self, _host: &str, _port: u16) -> Result<ProvidedStream, DbError> {
                panic!("a profile that is refused must not use the hop");
            }

            fn route(&self) -> TransportRoute {
                TransportRoute {
                    kind: TransportKind::Proxy,
                    via: "test".to_string(),
                }
            }
        }

        fn profile(endpoint: Option<&str>, setting: Option<&str>) -> ConnectionProfile {
            let mut profile = ConnectionProfile::new(
                "aws",
                DbConfig::DynamoDB {
                    region: "us-east-1".to_string(),
                    profile: None,
                    endpoint: endpoint.map(str::to_string),
                    table: None,
                },
            );
            if let Some(value) = setting {
                profile.connection_settings = Some(FormValues::from([(
                    STRICT_EGRESS_TLS_SETTING.to_string(),
                    value.to_string(),
                )]));
            }
            profile
        }

        fn message(error: DbError) -> String {
            assert!(matches!(error, DbError::InvalidProfile(_)), "{error:?}");
            error.to_string()
        }

        #[test]
        fn the_driver_advertises_the_provided_stream_transport_and_the_shared_gate() {
            assert!(
                DYNAMODB_METADATA
                    .capabilities
                    .contains(DriverCapabilities::PROVIDED_STREAM)
            );
            assert_eq!(crate::STRICT_EGRESS_TLS_SETTING, "egress_tls");
        }

        #[test]
        fn a_strict_profile_refuses_a_plain_http_endpoint_on_every_connect_path() {
            let strict = profile(Some("http://localhost:4566"), Some("true"));
            let driver = DynamoDriver::new();

            let direct = driver.connect_with_secrets(&strict, None, None).err();
            assert!(message(direct.expect("refused")).contains("https"));
            let tested = driver.test_connection(&strict).err();
            assert!(message(tested.expect("refused")).contains("https"));
            let routed = driver
                .connect_with_transport(&strict, None, None, Arc::new(NeverDialer))
                .err();
            assert!(message(routed.expect("refused")).contains("https"));
        }

        #[test]
        fn a_hop_makes_the_profile_strict_without_the_setting() {
            let routed =
                driver_connect_with_transport_on(&profile(Some("http://example.com"), None));
            assert!(message(routed).contains("https"));
        }

        fn driver_connect_with_transport_on(profile: &ConnectionProfile) -> DbError {
            DynamoDriver::new()
                .connect_with_transport(profile, None, None, Arc::new(NeverDialer))
                .err()
                .expect("refused")
        }

        #[test]
        fn a_strict_profile_refuses_an_address_or_localhost_endpoint() {
            for endpoint in [
                "https://127.0.0.1:8000",
                "https://10.0.0.5",
                "https://169.254.169.254",
                "https://[::1]:8000",
                "https://localhost:4566",
            ] {
                let strict = profile(Some(endpoint), Some("true"));
                let error = DynamoDriver::new()
                    .connect_with_secrets(&strict, None, None)
                    .err()
                    .expect("refused");
                assert!(message(error).contains("DNS name"), "{endpoint}");
            }
        }

        #[test]
        fn a_malformed_gate_value_refuses_the_connection() {
            let error = DynamoDriver::new()
                .connect_with_secrets(&profile(None, Some("yes")), None, None)
                .err()
                .expect("refused");
            let text = message(error);
            assert!(text.contains(STRICT_EGRESS_TLS_SETTING), "{text}");
        }

        #[test]
        fn without_the_gate_the_desktop_keeps_its_endpoints() {
            for setting in [None, Some("false")] {
                let desktop = profile(Some("http://localhost:4566"), setting);
                let egress = AwsEgress::from_profile(&desktop).expect("policy");
                assert!(!egress.is_strict());
                egress
                    .check_endpoint(Some("http://localhost:4566"))
                    .expect("the desktop accepts a local endpoint");
                let config = profile_config(&desktop.config).expect("config");
                build_client(&config, &egress)
                    .expect("a desktop client builds against a local endpoint");
            }
        }
    }
}
