use super::*;

pub(super) static DEFAULT_SQL_DIALECT: DefaultSqlDialect = DefaultSqlDialect;
pub(super) static SQL_LANGUAGE_SERVICE: SqlLanguageService = SqlLanguageService;
pub(super) static REDIS_LANGUAGE_SERVICE: RedisLanguageService = RedisLanguageService;
pub(super) static MONGO_LANGUAGE_SERVICE: MongoLanguageService = MongoLanguageService;

pub(super) static FAKE_POSTGRES_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-postgres".into(),
        display_name: "Fake PostgreSQL".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Relational,
        transfer_family: TransferFamily::Sql,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::RELATIONAL_BASE
            .union(DriverCapabilities::NATIVE_CONSOLE)
            .union(DriverCapabilities::REQUEST_ROW_LIMIT),
        default_port: Some(5432),
        uri_scheme: "postgresql".into(),
        icon: Icon::Postgres,
        syntax: Some(SyntaxInfo {
            identifier_quote: '"',
            string_quote: '\'',
            placeholder_style: dbflux_core::PlaceholderStyle::DollarNumber,
            supports_schemas: true,
            default_schema: Some("public".to_string()),
            case_sensitive_identifiers: true,
            misreads_unknown_quoted_identifiers: false,
        }),
        query: Some(QueryCapabilities::default()),
        mutation: Some(MutationCapabilities {
            supports_upsert: true,
            supports_returning: true,
            ..Default::default()
        }),
        ddl: Some(DdlCapabilities::default()),
        transactions: Some(TransactionCapabilities::default()),
        limits: Some(DriverLimits {
            max_parameters: 32767,
            max_identifier_length: 63,
            max_columns: 250,
            max_indexes_per_table: 32,
            ..Default::default()
        }),
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static FAKE_CLICKHOUSE_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-clickhouse".into(),
        display_name: "Fake ClickHouse".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Relational,
        transfer_family: TransferFamily::Incompatible,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::from_bits_truncate(
            DriverCapabilities::MULTIPLE_DATABASES.bits()
                | DriverCapabilities::SSL.bits()
                | DriverCapabilities::AUTHENTICATION.bits()
                | DriverCapabilities::VIEWS.bits()
                | DriverCapabilities::PAGINATION.bits()
                | DriverCapabilities::SORTING.bits()
                | DriverCapabilities::FILTERING.bits()
                | DriverCapabilities::EXPORT_CSV.bits()
                | DriverCapabilities::EXPORT_JSON.bits()
                | DriverCapabilities::CHART_AUTHORING.bits(),
        ),
        default_port: Some(8123),
        uri_scheme: "http".into(),
        icon: Icon::Database,
        syntax: Some(SyntaxInfo {
            identifier_quote: '`',
            string_quote: '\'',
            placeholder_style: dbflux_core::PlaceholderStyle::QuestionMark,
            supports_schemas: false,
            default_schema: None,
            case_sensitive_identifiers: true,
            misreads_unknown_quoted_identifiers: false,
        }),
        query: Some(QueryCapabilities {
            pagination: vec![dbflux_core::PaginationStyle::Offset],
            where_operators: vec![
                dbflux_core::WhereOperator::Eq,
                dbflux_core::WhereOperator::Ne,
                dbflux_core::WhereOperator::Gt,
                dbflux_core::WhereOperator::Gte,
                dbflux_core::WhereOperator::Lt,
                dbflux_core::WhereOperator::Lte,
                dbflux_core::WhereOperator::Like,
                dbflux_core::WhereOperator::Null,
                dbflux_core::WhereOperator::In,
                dbflux_core::WhereOperator::NotIn,
                dbflux_core::WhereOperator::And,
                dbflux_core::WhereOperator::Or,
                dbflux_core::WhereOperator::Not,
            ],
            supports_order_by: true,
            order_by_mode: dbflux_core::OrderByMode::AnyColumns,
            supports_group_by: true,
            supports_having: true,
            supports_distinct: true,
            supports_limit: true,
            supports_offset: true,
            supports_joins: true,
            supports_subqueries: true,
            supports_union: true,
            supports_intersect: true,
            supports_except: true,
            supports_case_expressions: true,
            supports_window_functions: true,
            supports_ctes: true,
            supports_explain: true,
            supports_explain_analyze: false,
            max_query_parameters: 0,
            max_order_by_columns: 0,
            max_group_by_columns: 0,
        }),
        mutation: None,
        ddl: None,
        transactions: Some(TransactionCapabilities {
            supports_transactions: false,
            supported_isolation_levels: Vec::new(),
            default_isolation_level: None,
            supports_savepoints: false,
            supports_nested_transactions: false,
            supports_read_only: true,
            supports_deferrable: false,
        }),
        limits: None,
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static CLICKHOUSE_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![FormSection {
            title: "Connection".into(),
            icon: None,
            fields: vec![
                field_required("url", "URL", FormFieldKind::Text, "http://localhost:8123"),
                field_required("user", "User", FormFieldKind::Text, "default"),
                field("password", "Password", FormFieldKind::Password, ""),
                field_required("database", "Database", FormFieldKind::Text, "default"),
                field(
                    "request_timeout_seconds",
                    "Request timeout (seconds)",
                    FormFieldKind::Number,
                    "optional",
                ),
            ],
        }],
    }],
});

/// A Trino-family coordinator: the same read-only SQL contract for Trino and
/// Presto, which differ only by name.
fn fake_coordinator_metadata(id: &str, display_name: &str) -> DriverMetadata {
    DriverMetadata {
        id: id.into(),
        display_name: display_name.into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Relational,
        transfer_family: TransferFamily::Incompatible,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::from_bits_truncate(
            DriverCapabilities::MULTIPLE_DATABASES.bits()
                | DriverCapabilities::SCHEMAS.bits()
                | DriverCapabilities::SSL.bits()
                | DriverCapabilities::AUTHENTICATION.bits()
                | DriverCapabilities::VIEWS.bits()
                | DriverCapabilities::PAGINATION.bits()
                | DriverCapabilities::SORTING.bits()
                | DriverCapabilities::FILTERING.bits()
                | DriverCapabilities::EXPORT_CSV.bits()
                | DriverCapabilities::EXPORT_JSON.bits()
                | DriverCapabilities::CHART_AUTHORING.bits(),
        ),
        default_port: Some(8080),
        uri_scheme: "http".into(),
        icon: Icon::Database,
        syntax: Some(SyntaxInfo {
            identifier_quote: '"',
            string_quote: '\'',
            placeholder_style: dbflux_core::PlaceholderStyle::QuestionMark,
            supports_schemas: true,
            default_schema: None,
            case_sensitive_identifiers: false,
            misreads_unknown_quoted_identifiers: false,
        }),
        query: Some(QueryCapabilities {
            pagination: vec![dbflux_core::PaginationStyle::Offset],
            where_operators: vec![
                dbflux_core::WhereOperator::Eq,
                dbflux_core::WhereOperator::Ne,
                dbflux_core::WhereOperator::Gt,
                dbflux_core::WhereOperator::Gte,
                dbflux_core::WhereOperator::Lt,
                dbflux_core::WhereOperator::Lte,
                dbflux_core::WhereOperator::Like,
                dbflux_core::WhereOperator::Null,
                dbflux_core::WhereOperator::In,
                dbflux_core::WhereOperator::NotIn,
                dbflux_core::WhereOperator::And,
                dbflux_core::WhereOperator::Or,
                dbflux_core::WhereOperator::Not,
            ],
            supports_order_by: true,
            order_by_mode: dbflux_core::OrderByMode::AnyColumns,
            supports_group_by: true,
            supports_having: true,
            supports_distinct: true,
            supports_limit: true,
            supports_offset: true,
            supports_joins: true,
            supports_subqueries: true,
            supports_union: true,
            supports_intersect: true,
            supports_except: true,
            supports_case_expressions: true,
            supports_window_functions: true,
            supports_ctes: true,
            supports_explain: true,
            supports_explain_analyze: true,
            max_query_parameters: 0,
            max_order_by_columns: 0,
            max_group_by_columns: 0,
        }),
        mutation: None,
        ddl: None,
        transactions: None,
        limits: None,
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    }
}

pub(super) static FAKE_TRINO_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| fake_coordinator_metadata("fake-trino", "Fake Trino"));

pub(super) static FAKE_PRESTO_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| fake_coordinator_metadata("fake-presto", "Fake Presto"));

pub(super) static TRINO_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![FormSection {
            title: "Connection".into(),
            icon: None,
            fields: vec![
                field_required("url", "URL", FormFieldKind::Text, "http://localhost:8080"),
                field_required("user", "User", FormFieldKind::Text, "dbflux"),
                field("password", "Password", FormFieldKind::Password, ""),
                field("catalog", "Catalog", FormFieldKind::Text, "optional"),
                field("schema", "Schema", FormFieldKind::Text, "optional"),
                field(
                    "request_timeout_seconds",
                    "Request timeout (seconds)",
                    FormFieldKind::Number,
                    "optional",
                ),
            ],
        }],
    }],
});

pub(super) static FAKE_TURSO_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-turso".into(),
        display_name: "Fake TursoDB".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Relational,
        transfer_family: TransferFamily::Sql,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::RELATIONAL_BASE & !DriverCapabilities::TRANSACTIONS,
        default_port: None,
        uri_scheme: "https".into(),
        icon: Icon::Database,
        syntax: Some(SyntaxInfo {
            identifier_quote: '"',
            string_quote: '\'',
            placeholder_style: dbflux_core::PlaceholderStyle::QuestionMark,
            supports_schemas: false,
            default_schema: None,
            case_sensitive_identifiers: true,
            misreads_unknown_quoted_identifiers: false,
        }),
        query: Some(QueryCapabilities::default()),
        mutation: Some(MutationCapabilities::default()),
        ddl: Some(DdlCapabilities::default()),
        transactions: None,
        limits: Some(DriverLimits {
            max_parameters: 32766,
            max_identifier_length: 100_000,
            max_columns: 32766,
            max_indexes_per_table: 64,
            ..Default::default()
        }),
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static FAKE_SQLITE_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-sqlite".into(),
        display_name: "Fake SQLite".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Relational,
        transfer_family: TransferFamily::Sql,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::RELATIONAL_BASE,
        default_port: None,
        uri_scheme: "sqlite".into(),
        icon: Icon::Sqlite,
        syntax: Some(SyntaxInfo {
            identifier_quote: '"',
            string_quote: '\'',
            placeholder_style: dbflux_core::PlaceholderStyle::QuestionMark,
            supports_schemas: false,
            default_schema: None,
            case_sensitive_identifiers: true,
            misreads_unknown_quoted_identifiers: false,
        }),
        query: Some(QueryCapabilities::default()),
        mutation: Some(MutationCapabilities {
            supports_upsert: true,
            supports_returning: true,
            ..Default::default()
        }),
        ddl: Some(DdlCapabilities {
            supports_alter_table: false,
            supports_add_column: true,
            supports_rename_column: true,
            supports_drop_column: false,
            supports_alter_column: false,
            supports_add_constraint: false,
            supports_drop_constraint: false,
            transactional_ddl: false,
            ..Default::default()
        }),
        transactions: Some(TransactionCapabilities {
            supported_isolation_levels: vec![dbflux_core::IsolationLevel::ReadCommitted],
            default_isolation_level: Some(dbflux_core::IsolationLevel::ReadCommitted),
            supports_nested_transactions: false,
            supports_deferrable: true,
            ..Default::default()
        }),
        limits: Some(DriverLimits {
            max_query_length: 1_000_000_000,
            max_parameters: 32766,
            max_identifier_length: 100_000,
            max_columns: 32766,
            max_indexes_per_table: 64,
            ..Default::default()
        }),
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static FAKE_MYSQL_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-mysql".into(),
        display_name: "Fake MySQL".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Relational,
        transfer_family: TransferFamily::Sql,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::RELATIONAL_BASE,
        default_port: Some(3306),
        uri_scheme: "mysql".into(),
        icon: Icon::Mysql,
        syntax: Some(SyntaxInfo {
            identifier_quote: '`',
            string_quote: '\'',
            placeholder_style: dbflux_core::PlaceholderStyle::QuestionMark,
            supports_schemas: false,
            default_schema: None,
            case_sensitive_identifiers: false,
            misreads_unknown_quoted_identifiers: false,
        }),
        query: Some(QueryCapabilities::default()),
        mutation: Some(MutationCapabilities::default()),
        ddl: Some(DdlCapabilities {
            transactional_ddl: false,
            supports_rename_column: false,
            supports_drop_column: false,
            ..Default::default()
        }),
        transactions: Some(TransactionCapabilities::default()),
        limits: Some(DriverLimits {
            max_parameters: 65535,
            max_identifier_length: 64,
            max_columns: 4096,
            max_indexes_per_table: 64,
            ..Default::default()
        }),
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static FAKE_MARIADB_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-mariadb".into(),
        display_name: "Fake MariaDB".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Relational,
        transfer_family: TransferFamily::Sql,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::RELATIONAL_BASE,
        default_port: Some(3306),
        uri_scheme: "mysql".into(),
        icon: Icon::Mariadb,
        syntax: Some(SyntaxInfo {
            identifier_quote: '`',
            string_quote: '\'',
            placeholder_style: dbflux_core::PlaceholderStyle::QuestionMark,
            supports_schemas: false,
            default_schema: None,
            case_sensitive_identifiers: false,
            misreads_unknown_quoted_identifiers: false,
        }),
        query: Some(QueryCapabilities::default()),
        mutation: Some(MutationCapabilities::default()),
        ddl: Some(DdlCapabilities {
            transactional_ddl: false,
            supports_rename_column: false,
            supports_drop_column: false,
            ..Default::default()
        }),
        transactions: Some(TransactionCapabilities::default()),
        limits: Some(DriverLimits {
            max_parameters: 65535,
            max_identifier_length: 64,
            max_columns: 4096,
            max_indexes_per_table: 64,
            ..Default::default()
        }),
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static FAKE_MONGODB_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-mongodb".into(),
        display_name: "Fake MongoDB".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Document,
        transfer_family: TransferFamily::Incompatible,
        deployment_class: None,
        query_language: QueryLanguage::MongoQuery,
        capabilities: DriverCapabilities::DOCUMENT_BASE.union(DriverCapabilities::NATIVE_CONSOLE),
        default_port: Some(27017),
        uri_scheme: "mongodb".into(),
        icon: Icon::Mongodb,
        syntax: None,
        query: Some(QueryCapabilities {
            pagination: vec![
                dbflux_core::PaginationStyle::Cursor,
                dbflux_core::PaginationStyle::PageToken,
            ],
            where_operators: vec![
                dbflux_core::WhereOperator::Eq,
                dbflux_core::WhereOperator::Ne,
                dbflux_core::WhereOperator::Gt,
                dbflux_core::WhereOperator::Gte,
                dbflux_core::WhereOperator::Lt,
                dbflux_core::WhereOperator::Lte,
                dbflux_core::WhereOperator::In,
                dbflux_core::WhereOperator::NotIn,
                dbflux_core::WhereOperator::And,
                dbflux_core::WhereOperator::Or,
                dbflux_core::WhereOperator::Not,
            ],
            supports_joins: false,
            supports_union: false,
            supports_intersect: false,
            supports_except: false,
            supports_ctes: false,
            ..Default::default()
        }),
        mutation: None,
        ddl: None,
        transactions: Some(TransactionCapabilities {
            supports_transactions: false,
            supported_isolation_levels: vec![],
            default_isolation_level: None,
            supports_savepoints: false,
            supports_nested_transactions: false,
            supports_read_only: true,
            supports_deferrable: false,
        }),
        limits: None,
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static FAKE_REDIS_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-redis".into(),
        display_name: "Fake Redis".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::KeyValue,
        transfer_family: TransferFamily::Incompatible,
        deployment_class: None,
        query_language: QueryLanguage::RedisCommands,
        capabilities: DriverCapabilities::KEYVALUE_BASE.union(DriverCapabilities::NATIVE_CONSOLE),
        default_port: Some(6379),
        uri_scheme: "redis".into(),
        icon: Icon::Redis,
        syntax: None,
        query: Some(QueryCapabilities {
            pagination: vec![dbflux_core::PaginationStyle::Cursor],
            where_operators: vec![],
            supports_order_by: false,
            supports_group_by: false,
            supports_having: false,
            supports_distinct: false,
            supports_limit: false,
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
            ..Default::default()
        }),
        mutation: None,
        ddl: None,
        transactions: Some(TransactionCapabilities {
            supports_transactions: false,
            supported_isolation_levels: vec![],
            default_isolation_level: None,
            supports_savepoints: false,
            supports_nested_transactions: false,
            supports_read_only: true,
            supports_deferrable: false,
        }),
        limits: None,
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static FAKE_DYNAMODB_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-dynamodb".into(),
        display_name: "Fake DynamoDB".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Document,
        transfer_family: TransferFamily::Incompatible,
        deployment_class: None,
        query_language: QueryLanguage::Custom("DynamoDB".into()),
        capabilities: DriverCapabilities::DOCUMENT_BASE,
        default_port: None,
        uri_scheme: "dynamodb".into(),
        icon: Icon::Dynamodb,
        syntax: None,
        query: None,
        mutation: None,
        ddl: None,
        transactions: Some(TransactionCapabilities {
            supports_transactions: false,
            supported_isolation_levels: vec![],
            default_isolation_level: None,
            supports_savepoints: false,
            supports_nested_transactions: false,
            supports_read_only: false,
            supports_deferrable: false,
        }),
        limits: None,
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static FAKE_S3_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "fake-s3".into(),
    display_name: "Fake S3".into(),
    description: "Deterministic fake driver for tests".into(),
    category: DatabaseCategory::ObjectStorage,
    transfer_family: TransferFamily::Incompatible,
    deployment_class: None,
    query_language: QueryLanguage::Custom("S3".into()),
    capabilities: DriverCapabilities::OBJECT_STORAGE | DriverCapabilities::OBJECT_PREFIX_DELETE,
    default_port: None,
    uri_scheme: "s3".into(),
    icon: Icon::S3,
    syntax: None,
    query: None,
    mutation: None,
    ddl: None,
    transactions: Some(TransactionCapabilities {
        supports_transactions: false,
        supported_isolation_levels: vec![],
        default_isolation_level: None,
        supports_savepoints: false,
        supports_nested_transactions: false,
        supports_read_only: false,
        supports_deferrable: false,
    }),
    limits: None,
    ssl_modes: None,
    ssl_cert_fields: None,
    classification_override: None,
    default_chunk_size: None,
    supports_lock_timeout: false,
    editor_profile: None,
});

pub(super) static FAKE_AWS_SECRETS_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-aws-secrets".into(),
        display_name: "Fake AWS Secrets".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::SecretStore,
        transfer_family: TransferFamily::Incompatible,
        deployment_class: None,
        query_language: QueryLanguage::Custom("Secrets".into()),
        capabilities: DriverCapabilities::SECRET_STORE,
        default_port: None,
        uri_scheme: "aws-secrets".into(),
        icon: Icon::Database,
        syntax: None,
        query: None,
        mutation: None,
        ddl: None,
        transactions: None,
        limits: None,
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

/// Minimal placeholder form for tests — the real `S3_FORM` (with the full
/// static-credentials/endpoint/path-style field set) is defined in
/// `dbflux_driver_s3` once the driver itself is implemented.
pub(super) static S3_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![FormSection {
            title: "AWS".into(),
            icon: None,
            fields: vec![
                field_required("region", "Region", FormFieldKind::Text, "us-east-1"),
                field(
                    "profile",
                    "Profile",
                    FormFieldKind::AuthProfileRef { provider_id: None },
                    "",
                ),
                field(
                    "access_key_id",
                    "Access Key ID",
                    FormFieldKind::Text,
                    "optional",
                ),
                field(
                    "endpoint",
                    "Endpoint Override",
                    FormFieldKind::Text,
                    "optional",
                ),
            ],
        }],
    }],
});

pub(super) static TURSO_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![FormSection {
            title: "Connection".into(),
            icon: None,
            fields: vec![
                field_required("url", "URL", FormFieldKind::Text, ""),
                field("password", "Auth Token", FormFieldKind::Password, ""),
            ],
        }],
    }],
});

pub(super) static FAKE_CLOUDWATCH_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-cloudwatch".into(),
        display_name: "Fake CloudWatch Logs".into(),
        description: "Deterministic fake driver for tests".into(),
        category: DatabaseCategory::Document,
        transfer_family: TransferFamily::Incompatible,
        deployment_class: None,
        query_language: QueryLanguage::Sql,
        capabilities: DriverCapabilities::AUTHENTICATION,
        default_port: None,
        uri_scheme: "cloudwatch".into(),
        icon: Icon::Dynamodb,
        syntax: None,
        query: None,
        mutation: None,
        ddl: None,
        transactions: Some(TransactionCapabilities {
            supports_transactions: false,
            supported_isolation_levels: vec![],
            default_isolation_level: None,
            supports_savepoints: false,
            supports_nested_transactions: false,
            supports_read_only: false,
            supports_deferrable: false,
        }),
        limits: None,
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });

pub(super) static FAKE_INFLUXDB_METADATA: LazyLock<DriverMetadata> =
    LazyLock::new(|| DriverMetadata {
        id: "fake-influxdb".into(),
        display_name: "Fake InfluxDB".into(),
        description: "Deterministic fake driver for tests".into(),
        category: dbflux_core::DatabaseCategory::TimeSeries,
        transfer_family: TransferFamily::Incompatible,
        deployment_class: None,
        query_language: QueryLanguage::Flux,
        capabilities: DriverCapabilities::AUTHENTICATION,
        default_port: Some(8086),
        uri_scheme: "http".into(),
        icon: Icon::Influxdb,
        syntax: None,
        query: None,
        mutation: None,
        ddl: None,
        transactions: Some(TransactionCapabilities {
            supports_transactions: false,
            supported_isolation_levels: vec![],
            default_isolation_level: None,
            supports_savepoints: false,
            supports_nested_transactions: false,
            supports_read_only: false,
            supports_deferrable: false,
        }),
        limits: None,
        ssl_modes: None,
        ssl_cert_fields: None,
        classification_override: None,
        default_chunk_size: None,
        supports_lock_timeout: false,
        editor_profile: None,
    });
