#![allow(clippy::result_large_err)]

pub mod access;
pub mod auth;
pub mod child_environment;
mod config;
mod connection;
mod core;
mod data;
pub mod document_id;
mod driver;
mod facade;
#[cfg(test)]
mod isolated_env;
pub mod keymap_types;
pub mod observability;
pub mod pipeline;
mod query;
pub mod release_channel;
mod schema;
mod sql;
mod storage;
pub mod values;

pub use access::{
    AccessHandle, AccessKind, AccessManager, SSM_PROVIDER, SsmAccessParams,
    check_untrusted_ssm_access,
};

pub use document_id::DocumentId;

pub use release_channel::{ReleaseChannel, client_identity, client_identity_token};

pub use auth::{
    AuthEditCapabilities, AuthEditSnapshot, AuthEditTarget, AuthFormDef, AuthProfile,
    AuthProfileSummary, AuthProvider, AuthSaveOutcome, AuthSession, AuthSessionState,
    DanglingMessage, DynAuthProvider, FetchOptionsError, FetchOptionsRequest, FetchOptionsResponse,
    ImportableProfile, ResolvedCredentials,
};

pub use config::{
    AccentColor, AppConfig, AppConfigWarning, AppStyle, DangerousAction, DriverKey,
    EXTERNAL_SERVICES_CONFIG_KEY, EffectiveSettings, ExternalScriptRoot, GeneralSettings,
    GlobalOverrides, GovernanceSettings, InterfaceSizeChange, KeyHintOrderSetting,
    KeyHintScopeSetting, KeyHintStyleSetting, LoadedAppConfig, MountedScriptRoot, PolicyRoleConfig,
    RefreshPolicy, RefreshPolicySetting, RpcServiceKind, ScriptEntry, ScriptRootAvailability,
    ScriptsDirectory, ScriptsScan, ScriptsScanRequest, ScrollbarVisibility, ServiceConfig,
    ServiceRpcApiContract, StartupFocus, ThemeSetting, ToolPolicyConfig, TrustedClientConfig,
    all_script_extensions, driver_maps_differ, filter_entries, hook_script_path,
    is_openable_script, migrate_app_config,
};

pub use connection::daemon_egress;
pub use connection::manager::FencedTableDetailsFailure;
#[allow(deprecated)]
pub use connection::{
    ApplyFetchOutcome, AuthProfileManager, CacheEntry, CacheKey, ConnectProfileParams,
    ConnectProfileResult, ConnectedProfile, ConnectionEnvironment, ConnectionHook,
    ConnectionHookBindings, ConnectionHooks, ConnectionManager, ConnectionMcpGovernance,
    ConnectionMcpPolicyBinding, ConnectionProfile, ConnectionResolutionError, ConnectionTree,
    ConnectionTreeManager, ConnectionTreeNode, ConnectionTreeNodeKind, DatabaseConnection,
    DatabaseRefreshGuard, DbConfig, DbKind, DefaultMutationPolicyResolver, DetachedProcessHandle,
    DetachedProcessReceiver, DetachedProcessSender, EnvironmentAudit, EnvironmentCatalog,
    EnvironmentDecision, EnvironmentDefinition, EnvironmentRef, EnvironmentRefusal,
    EnvironmentRule, EnvironmentTaggedSink, EnvironmentTone, ExecutionContext,
    ExecutionSourceContext, FencedTableDetailsParams, FetchCollectionChildrenParams,
    FetchCollectionChildrenResult, FetchDatabaseListParams, FetchDatabaseSchemaParams,
    FetchDatabaseSchemaResult, FetchExplicitDatabaseSchemaParams, FetchSchemaColumnsParams,
    FetchSchemaColumnsResult, FetchSchemaForeignKeysParams, FetchSchemaForeignKeysResult,
    FetchSchemaIndexesParams, FetchSchemaIndexesResult, FetchSchemaRoutinesParams,
    FetchSchemaRoutinesResult, FetchSchemaTypesParams, FetchSchemaTypesResult,
    FetchTableDetailsParams, FetchTableDetailsResult, FetchedDatabaseList,
    FetchedExplicitDatabaseSchema, FetchedTableDetails, GuardedDatabaseConnectionInstall,
    GuardedInstalledDatabaseConnection, HookContext, HookExecution, HookExecutionContext,
    HookExecutionMode, HookExecutor, HookFailureMode, HookKind, HookPhase, HookPhaseOutcome,
    HookResult, HookRunner, Identifiable, InfluxVersion, InstallDatabaseConnectionOutcome,
    ItemManager, LuaCapabilities, MetricQuerySeries, MutationPolicy, NavigatorView, OffRuntimeDrop,
    OutputEvent, OutputReceiver, OutputSender, OutputStreamKind, OwnedCacheEntry,
    PrepareConnectError, ProcessContainment, ProcessExecutionError, ProcessExecutor,
    ProfileManager, ProfilePolicyResolver, ProxyAuth, ProxyKind, ProxyManager, ProxyProfile,
    ReadOnlyReason, RedisKeyCache, RedisKeyCacheEntry, RefreshViewsParams, RefreshedViews,
    ResolvedProxy, SchemaCacheKey, ScriptLanguage, ScriptSource, SshAuthMethod, SshTunnelConfig,
    SshTunnelManager, SshTunnelProfile, SslInfo, SslMode, StaleFetchReason, StaleInstallReason,
    SwitchDatabaseParams, SwitchDatabaseResult, SwitchRegionParams, SwitchRegionResult,
    TableDetailsPrepareError, TestConnectionResult, TreeLoadResult, TreeSnapshotSink, TreeStore,
    WritePrivilege, compose_mutation_policy, decide_environment_rule, detached_process_channel,
    execute_streaming_process, host_matches_no_proxy, output_channel, ssl_mode_from_id,
    ssl_mode_id_is_cert_active, ssl_mode_id_requires_root_cert,
    ssl_mode_id_verifies_server_identity, ssl_mode_requires_root_cert,
};
pub use connection::{ConnectionOrigin, ConnectionRuntime, GeneratedPassword};

pub use connection::{
    CheckOutcome, CheckResult, CheckSummary, DiagnosticGroup, DiagnosticProbe, DiagnosticReport,
    DiagnosticStep, DiagnosticVerdict, EnglishReportText, OutcomeCounts, PrivilegeObservation,
    ReportLabel, ReportText, SuggestedFix, TlsObservation, redact_text as redact_diagnostic_text,
};

pub use connection::carried_files::{CarriedFileKind, MAX_CARRIED_FILE_BYTES};
pub use connection::{
    DaemonEgressMode, EgressFailure, EgressMode, EgressPlan, EgressTransport, ProvidedStream,
    StreamDialer, TransportKind, TransportRoute, own_listening_tcp_sockets,
};
pub use connection::{decode_uri_component, split_uri_host_port, uri_host};

pub use connection::{
    DimensionFilter, MetricCatalog, MetricCatalogPage, MetricDescriptor, MetricNamespace,
};

pub use connection::dashboard_import::{
    DashboardImporter, ImportedMetricSeries, MetricView, WidgetImportKind, WidgetImportSpec,
    WidgetLayout,
};

pub use connection::dashboard_source::{DashboardRef, DashboardSource, RemoteDashboard};
pub use connection::root_section::{
    LocalizedText, RootItemPresentation, RootSectionAction, RootSectionDef, RootSectionItem,
    RootSectionPage, RootSectionPresentation, RootSectionSource,
};
pub use connection::secret_store::{
    DEFAULT_RECOVERY_WINDOW_DAYS, MAX_RECOVERY_WINDOW_DAYS, MAX_TAGS, MIN_RECOVERY_WINDOW_DAYS,
    SecretCreateChoices, SecretCreateRequest, SecretCreated, SecretDeleteRequest, SecretDeletion,
    SecretDescriptionChange, SecretDescriptionUpdate, SecretDetails, SecretListPage,
    SecretListRequest, SecretPayload, SecretPutRequest, SecretRollback, SecretRollbackRequest,
    SecretRotation, SecretRotationChange, SecretRotationStart, SecretRotationUpdate,
    SecretStoreCapabilities, SecretStoreDescriptor, SecretStoreSource, SecretSummary, SecretTag,
    SecretTagsUpdate, SecretValue, SecretVersionInfo, SecretVersionStage, encode_base64,
    require_name, scrub_echoed_values, scrub_submitted_payload, validate_rotation_function,
    validate_rotation_schedule, validate_rotation_window, validate_rotation_window_fits,
    validate_tag,
};

pub use connection::dump_analysis::{
    DumpAnalysisError, DumpAnalysisReport, DumpAnalyzer, DumpKeyEntry, DumpPrefixEntry,
};

pub use connection::{
    DefaultDashboardPanel, DefaultInstanceDashboard, InspectorRowAction, InstanceCatalog,
    InstanceInspectorDef, InstanceMetricDef, InstanceMetricId, InstanceMetricUnit,
};

pub use core::{
    BucketCreateOptions, BucketCreateOutcome, BucketDetails, BucketEncryption, BucketInfo,
    BucketSizeEstimate, CancelAllSummary, CancelHook, CancelOutcome, CancelPolicy,
    CancelRequestOutcome, CancelToken, CodeGenScope, CodeGeneratorInfo, Connection,
    ConnectionErrorFormatter, ConnectionExt, ConnectionOverrides, DbDriver, DbError,
    DefaultErrorFormatter, DeletePrefixOutcome, DocumentConnection, ErrorLocation,
    EventStreamTarget, ExecutionSession, ExecutionSessionFactory, ExecutionSessionScope,
    FormattedError, KeyValueApi, KeyValueConnection, LogErr, NoopCancelHandle, ObjectListingPage,
    ObjectMetadata, ObjectStoreConnection, ObjectSummary, ObjectVersionSummary, PresignMethod,
    PublicAccessStatus, QueryCancelHandle, QueryErrorFormatter, RelationalConnection,
    SENSITIVE_URI_PARAMETERS, SchemaDropTarget, SchemaFeatures, SchemaLoadingStrategy,
    SchemaObjectKind, SchemaSnapshotAuthority, ShutdownCoordinator, ShutdownPhase,
    SourceContextSpec, SourceQueryMode, StatementLocator, TaskBusy, TaskHandle, TaskId, TaskKind,
    TaskManager, TaskRequest, TaskSlot, TaskSnapshot, TaskStatus, TaskTarget, TransactionStateNote,
    Value, VersioningStatus, byte_offset_to_line_column, char_position_to_byte_offset,
    object_changed_while_read, redact_uri_credentials, sanitize_uri,
};
pub use core::{is_windows_device, safe_file_name, safe_launch_file_name};

pub use data::{AggregatePipelineError, CollectionAggregateRequest, parse_aggregate_pipeline};
pub use data::{
    CollectionSchemaRequest, CollectionSchemaSample, DocumentFeatures, DocumentFetchRequest,
    DocumentIdentity, DocumentPatch, DocumentPatchRequest, DocumentReplaceRequest,
    DocumentServerState, FieldChange, FieldPath, FieldSchemaStats, FieldTypeShare,
    FieldValueSummary, NULL_TYPE_NAME, SampledField, SchemaSampleAccumulator, ServerChange,
    ValueShare, assess_server_change, coerce_edited_value, collect_field_paths,
    document_json_to_value, field_path_to_dotted, field_paths_overlap, parse_field_path,
    remove_value_at_path, set_value_at_path, value_at_path, value_to_document_json,
};
pub use data::{
    ColumnAssignment, CrudResult, DecodeOutcome, DecodedPayload, DecodedValue, DocumentDelete,
    DocumentFilter, DocumentInsert, DocumentUpdate, Encoding, HashDeleteRequest, HashSetRequest,
    KeyBulkGetRequest, KeyDeleteRequest, KeyEntry, KeyExistsRequest, KeyExpireRequest,
    KeyGetRequest, KeyGetResult, KeyLoadState, KeyPersistRequest, KeyRenameRequest, KeyScanPage,
    KeyScanRequest, KeySetRequest, KeyTtlRequest, KeyType, KeyTypeRequest, ListEnd,
    ListPushRequest, ListRemoveRequest, ListSetRequest, MutationRequest, RecordIdentity, RowDelete,
    RowIdentity, RowInsert, RowPatch, RowState, SetAddRequest, SetCondition, SetRemoveRequest,
    SqlDeleteRequest, SqlUpdateRequest, SqlUpsertRequest, StreamAddRequest, StreamDeleteRequest,
    StreamEntryId, StreamMaxLen, ValueRepr, ZSetAddRequest, ZSetRemoveRequest, decode, decode_as,
    detect, probe_message_pack,
};
pub use data::{
    ColumnBadge, ColumnProfile, ColumnProjection, DEFAULT_PAGE_ROWS,
    DEFAULT_PROJECTION_BUDGET_BYTES, DEFAULT_PROJECTION_MAX_COLUMNS, EstimateScope, PartUnit,
    ProfileSource, ReadEstimate, TableFact, TableFactKind, TablePartition, TablePartitions,
    TableProfile, TableViewFeatures, ValueCount, ValueRange, default_projection,
};

pub use data::{
    KeyBulkDeleteRequest, KeyMetadata, KeyMetadataRequest, KeyValueFeatures, KeyValuePrefixRequest,
    RangeOrder, StreamClaimRequest, StreamConsumerGroup, StreamEntry, StreamGroupsRequest,
    StreamPendingEntry, StreamPendingRequest, StreamRangePage, StreamRangeRequest, ZSetMember,
    ZSetRangePage, ZSetRangeRequest,
};

pub use driver::{
    DatabaseCategory, DdlCapabilities, DeploymentClass, DriverCapabilities, DriverFormDef,
    DriverLimits, DriverMetadata, DriverMetadataBuilder, EditorLanguageProfile,
    ExecutionClassification, ExportFieldHint, FieldEquals, FieldExportTransform, FormFieldDef,
    FormFieldKind, FormSection, FormSectionIcon, FormTab, FormValues, Icon, IsolationLevel,
    LocalAccess, MutationCapabilities, NativeConsoleProfile, OperationClassifier, OrderByMode,
    PaginationStyle, QueryCapabilities, QueryLanguage, RefreshTrigger, SelectOption,
    ServerVerification, SqlSplitOptions, SslCertFields, SslModeOption, SyntaxInfo, TlsNotice,
    TransactionCapabilities, TransferFamily, WhereOperator, field, field_file_path, field_password,
    field_required, field_use_uri, is_network_share_path, ssh_tab, tls_notice, transfer_compatible,
    when_checked, when_field_equals, when_unchecked, with_default, with_help,
};

pub use facade::{DangerousQuerySuppressions, SessionFacade};

pub use query::types::ReadOnlyEnforcement;

pub use query::{
    AUDIT_GAP_METADATA_KEY, ActiveQuery, AggFn, AggregateFunction, AggregateRequest, AggregateSpec,
    AliasOrigin, Assignment, AssignmentValue, AuditGap, BoolOp, ClassifiedMutation, CodeAction,
    CodeActionEdit, CollectionBrowseRequest, CollectionCountEstimate, CollectionCountRequest,
    CollectionRef, CollectionTemplateRequest, ColumnKind, ColumnMeta, ColumnOrigin, ColumnRef,
    Comparator, CountSpec, CreateTableSpec, DangerousQueryKind, DescribeRequest, Diagnostic,
    DiagnosticSeverity, EditableBinding, EditorDiagnostic, ExplainRequest, FLUX_MODE, FilterNode,
    GeneratedMutation, GeneratedQuery, GeneratorError, GroupByEntry, INFLUXQL_MODE, JoinFilterNode,
    JoinKind, JoinOn, JoinPredicate, JoinStep, LanguageService, LiteralValue, MutationCategory,
    MutationKind, MutationTemplateOperation, MutationTemplateRequest, OrderByColumn, Pagination,
    PlannedQuery, Predicate, PredicateValue, ProjectedColumn, Projection, QueryGenError,
    QueryGenerator, QueryHandle, QueryRequest, QueryResult, QueryResultShape,
    ReadTemplateOperation, ReadTemplateRequest, ResolvedWindow, Row, SERVER_NOTICES_METADATA_KEY,
    ScalarLiteral, SchemaColumns, ScopeRelation, ScriptMethod, ScriptOperation,
    ScriptOperationCounts, ScriptOperationHost, ScriptOperationOutcome, ScriptTarget, SelectQuery,
    SemanticFieldRef, SemanticFilter, SemanticPlan, SemanticPlanKind, SemanticPlanner,
    SemanticPredicate, SemanticRequest, SemanticRequestKind, ServerNotice, SortDirection,
    SortEntry, SourceTable, SpecError, SqlClause, SqlCompletionContext, SqlContextEngine,
    SqlCursorAnalysis, SqlFormatDialect, SqlLanguageService, SqlMutationGenerator, StatementScope,
    TableBrowseRequest, TableCountRequest, TableRef, TextPosition, TextPositionRange, TextRange,
    TransactionVocab, TransferColumn, ValidationResult, VisualAggregateSpec, VisualMutationSpec,
    VisualQuerySpec, VisualSortDirection, aggregate_writes_output, ceiling_permits,
    classify_influx_query, classify_influx_query_in_mode, classify_log_pipeline,
    classify_query_for_governance, classify_query_for_language,
    classify_query_for_language_with_service, classify_sql_execution, classify_user_query,
    classify_user_request, classify_visual_mutation, contains_compound_block, contains_time_macros,
    detect_dangerous_query, detect_dangerous_sql, format_sql, format_sql_text, infer_column_kind,
    inline_params, is_flux_query, is_safe_read_query, lower_keyset_predicate, may_be_influxql,
    parse_semantic_filter_json, project_aggregate_kinds, render_filter_node_sql,
    render_semantic_filter_sql, sql_statement_keywords, strip_leading_comments,
    substitute_time_macros,
};
pub use query::{
    DocumentAccumulator, DocumentAccumulatorKind, DocumentCombinator, DocumentCondition,
    DocumentFieldType, DocumentFilterGroup, DocumentFilterNode, DocumentFindSlots,
    DocumentGroupStage, DocumentOperator, DocumentProjection, DocumentProjectionMode,
    DocumentQueryCodec, DocumentQueryMode, DocumentQuerySpec, DocumentSlot, DocumentSlotParse,
    DocumentSortDirection, DocumentSortKey, DocumentSpecProblem, DocumentValue,
    UnrepresentableClause,
};
pub use query::{
    ESTIMATE_GAP_THRESHOLD, EstimateGap, PlanCondition, PlanFormat, PlanNode, QueryPlan,
    QueryPlanMode, QueryPlanRequest, analyze_allowed, analyze_statement, analyze_unsupported,
    parse_sqlite_query_plan, plan_text_from_result, single_plan_statement, sqlite_plan_statement,
};
pub use query::{
    JOIN_CONDITION_FORM, JoinColumnRef, JoinComparison, JoinConditionError,
    is_plain_sql_identifier, join_on_conditions, parse_join_condition,
    semantic_filter_to_filter_node,
};
pub use query::{MAX_NAME_SUGGESTIONS, MAX_SUGGESTED_NAME_LENGTH, suggest_names};
pub use query::{
    ParsedSnippet, PlaceholderSpan, SnippetParseError, SnippetParseErrorKind, Tabstop,
    parse_snippet, snippet_placeholder_spans,
};
pub use query::{normalize_relaxed_json, parse_relaxed_json};

pub use query::relational_filter::{
    RelationalFilterError, ResolveError as RelationalResolveError, parse_and_resolve,
};

pub use query::relational_filter::count::{count_query_from_spec, count_query_from_sql};

/// Build a parameterized SELECT from a `VisualQuerySpec` using the given dialect.
///
/// Exposed for external callers that have resolved a spec via `parse_and_resolve`
/// and need to execute the resulting SQL directly (e.g., integration tests or
/// custom query runners that bypass the `DataGridPanel` rendering path).
pub fn select_query_from_spec(
    spec: &VisualQuerySpec,
    dialect: &dyn sql::dialect::SqlDialect,
) -> Result<SelectQuery, QueryGenError> {
    query::generator::build_select_query(spec, dialect)
}

/// Build the grouped-query total-count subquery:
/// `SELECT COUNT(*) FROM (<full grouped query without LIMIT/OFFSET>) AS _dbflux_count_subq`.
///
/// Used by the DataGridPanel when `spec.is_grouped()` to get the correct group
/// count for pagination (a plain `COUNT(*) FROM table` would count source rows, not groups).
pub fn build_count_of_grouped_query(
    spec: &VisualQuerySpec,
    dialect: &dyn sql::dialect::SqlDialect,
) -> Result<SelectQuery, QueryGenError> {
    query::generator::build_grouped_count_query(spec, dialect)
}

pub use schema::node_id as schema_node_id;
pub use schema::{
    ApplyOrderError, ApplyPhase, ApplyPlan, ApplyStep, CheckSnapshot, CollectionChildInfo,
    CollectionChildrenCache, CollectionChildrenPage, CollectionChildrenRequest,
    CollectionIndexInfo, CollectionInfo, CollectionPresentation, ColumnDiff, ColumnInfo,
    ColumnRenameError, ColumnRenames, ColumnSnapshot, ConstraintInfo, ConstraintKind,
    ContainerInfo, CreationBlocker, CustomTypeInfo, CustomTypeKind, DataStructure, DatabaseInfo,
    DatabaseLayout, DbSchemaInfo, DocumentSchema, FieldInfo, ForeignKeyBuilder, ForeignKeyInfo,
    ForeignKeySnapshot, IdentitySpec, IndexBuilder, IndexData, IndexDirection, IndexInfo,
    IndexSnapshot, KeyInfo, KeySpaceInfo, KeyValueSchema, MeasurementInfo, MetadataCompleteness,
    MissingCreationMetadata, NEAREST_DISTANCE_COLUMN, NearestNeighborRequest, ObjectFacet,
    ObjectFolder, OrderResult, ParseSchemaNodeIdError, PrimaryKeyCheck, PrimaryKeySpec,
    QueryTableRef, RelationKind, RelationRef, RelationalSchema, RetentionPolicyInfo, ReviewRow,
    RiskedChange, RoutineInfo, RoutineKind, SchemaChange, SchemaColumnInfo, SchemaFingerprint,
    SchemaForeignKeyBuilder, SchemaForeignKeyInfo, SchemaIndexBuilder, SchemaIndexInfo,
    SchemaNodeId, SchemaNodeKind, SchemaRenames, SchemaSnapshot, SchemaSnapshotRecord,
    SnapshotDepth, StepPart, StepSource, TableAlterNormalizationError, TableChange,
    TableCreationMetadata, TableInfo, TableStorageHint, TimeSeriesFacet, TimeSeriesFieldInfo,
    TimeSeriesSchema, UniqueSnapshot, VectorDistance, VectorFacet, ViewInfo,
    category_collection_facets, check_primary_key, classify_table_added, classify_table_removed,
    diff_schema, diff_schema_with_renames, diff_table_info, diff_table_info_with_renames,
    extract_referenced_tables, normalize_selected_table_alter, plan_apply_order, topological_order,
};

pub use sql::{
    AddCheckRequest, AddColumnRequest, AddEnumValueRequest, AddForeignKeyRequest,
    AddPrimaryKeyRequest, AddUniqueRequest, AlterColumnRequest, CodeGenCapabilities, CodeGenerator,
    CreateIndexRequest, CreateTypeRequest, DdlRejection, DefaultSpec, DefaultSqlDialect,
    DropColumnRequest, DropForeignKeyRequest, DropIndexRequest, DropNamedConstraintRequest,
    DropPrimaryKeyRequest, DropTypeRequest, MutationTargetAlias, NoOpCodeGenerator,
    OwnedDefaultSpec, PlaceholderStyle, PreparedTableAlter, ReindexRequest, RenameColumnRequest,
    SchemaEditUnavailable, SqlDialect, SqlGenerationOptions, SqlGenerationRequest, SqlOperation,
    SqlQueryBuilder, SqlValueMode, TableAlterExpectedColumn, TableAlterOperation,
    TableAlterOutcome, TableAlterPlanner, TableAlterPreview, TableAlterRequest, TableAlterRoute,
    TransactionControl, TypeAttributeDefinition, TypeDefinition, TypeFamily,
    classify_sql_transaction_control, generate_create_table, generate_delete_template,
    generate_drop_table, generate_insert_template, generate_select_star, generate_sql,
    generate_truncate, generate_update_template, quote_double_quoted_identifier,
    schema_edit_access, type_family, validate_check_condition, validate_column_type,
    validate_constraint_columns, validate_ddl_fragment, validate_dialect_column_type,
    validated_referential_action,
};

pub use pipeline::{
    PipelineError, PipelineInput, PipelineOutput, PipelineState, StateSender, StateWatcher,
    pipeline_state_channel, resolve_profile_values, run_pipeline,
};
pub use values::{
    CachedValue, CompositeValueResolver, DynParameterProvider, DynSecretProvider, FieldValue,
    ParameterProvider, ProviderError, ResolveContext, ResolvedValue, SecretProvider, ValueCache,
    ValueCacheKey, ValueOrigin, ValueRef, expand_home_path,
};

pub use chrono;
pub use secrecy;
#[cfg(any(test, feature = "test-support"))]
pub use storage::stand_in_system_secret_store;
pub use storage::{
    HasSecretRef, HistoryEntry, KeyringSecretStore, NoopSecretStore, RecentFile, SavedQuery,
    SecretManager, SecretStore, SessionManifest, SessionStore, SessionTab, SessionTabKind, UiState,
    UiStateStore, auth_field_secret_ref, connection_secret_ref, create_secret_store,
    keyring_password_for_connect, password_lives_in_keyring, proxy_secret_ref,
    ssh_tunnel_secret_ref,
};

pub use observability::{
    EventActorType, EventCapturePolicy, EventCategory, EventDetail, EventObjectRef, EventOutcome,
    EventPage, EventQuery, EventRecord, EventRetentionPolicy, EventSeverity, EventSink,
    EventSinkError, EventSource, EventSourceError, EventSourceId,
};

// Backward-compatible public module paths for external crates that use
// `dbflux_core::connection_manager::*` etc.
pub use connection::manager as connection_manager;
pub use connection::profile_manager;
pub use connection::proxy_manager;
pub use connection::ssh_tunnel_manager;
pub use connection::tree_manager as connection_tree_manager;
pub use facade::session as session_facade;
pub use storage::secret_manager;

/// Safely truncate a string at a character boundary, appending "..." if truncated.
pub fn truncate_string_safe(s: &str, max_len: usize) -> String {
    if s.len() <= max_len {
        return s.to_string();
    }

    let truncate_at = max_len.saturating_sub(3);
    let safe_end = s
        .char_indices()
        .take_while(|(idx, _)| *idx <= truncate_at)
        .last()
        .map(|(idx, _)| idx)
        .unwrap_or(0);

    format!("{}...", &s[..safe_end])
}

#[cfg(test)]
mod truncate_tests {
    use super::truncate_string_safe;

    #[test]
    fn keeps_short_strings_verbatim() {
        assert_eq!(truncate_string_safe("SELECT 1;", 80), "SELECT 1;");
    }

    #[test]
    fn truncates_ascii_with_ellipsis() {
        let long = "a".repeat(200);
        let truncated = truncate_string_safe(&long, 80);
        assert_eq!(truncated, format!("{}...", "a".repeat(77)));
    }

    #[test]
    fn truncates_inside_multibyte_codepoint_without_panicking() {
        let digits: String = "1234567890".chars().cycle().take(76).collect();
        let sql = format!("-- {digits}中\nSELECT 1;");
        assert!(!sql.is_char_boundary(80), "byte 80 must split 中");

        assert_eq!(
            truncate_string_safe(&sql, 80),
            format!("-- {}...", &digits[..74])
        );
    }

    #[test]
    fn truncates_between_every_byte_of_a_multibyte_run() {
        // 4-byte emoji, 3-byte CJK and 2-byte latin-1 mixed, so every possible
        // cut index lands somewhere inside a codepoint for some `max_len`.
        let text = "🚀中ä".repeat(40);
        for max_len in 0..text.len() {
            let truncated = truncate_string_safe(&text, max_len);
            assert!(
                text.starts_with(truncated.trim_end_matches('.')),
                "max_len {max_len} produced a non-prefix truncation"
            );
        }
    }

    #[test]
    fn never_splits_a_codepoint_at_the_exact_limit() {
        // "中" occupies bytes 77..80, so max_len 80 cuts at byte 77.
        let sql = format!("{}中tail", "x".repeat(77));
        assert_eq!(
            truncate_string_safe(&sql, 80),
            format!("{}...", "x".repeat(77))
        );
    }
}
