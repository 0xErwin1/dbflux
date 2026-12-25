use std::collections::{BTreeMap, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::sync::Mutex;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use std::sync::Arc;

use bson::{Bson, Document, doc};
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{decode_uri_component, split_uri_host_port, uri_host};

use crate::language_service::MongoLanguageService;
use dbflux_core::{
    CollectionAggregateRequest, CollectionBrowseRequest, CollectionCountEstimate,
    CollectionCountRequest, CollectionIndexInfo, CollectionSchemaRequest, CollectionSchemaSample,
    ColumnKind, ColumnMeta, Connection, ConnectionErrorFormatter, ConnectionExt, ConnectionProfile,
    CrudResult, DatabaseCategory, DatabaseInfo, DbConfig, DbDriver, DbError, DbKind, DbSchemaInfo,
    DdlCapabilities, DeploymentClass, DescribeRequest, DocumentConnection, DocumentDelete,
    DocumentFeatures, DocumentFetchRequest, DocumentInsert, DocumentPatchRequest,
    DocumentReplaceRequest, DocumentSchema, DocumentUpdate, DriverCapabilities, DriverFormDef,
    DriverLimits, DriverMetadata, ExecutionSourceContext, FieldExportTransform, FieldInfo,
    FormFieldDef, FormFieldKind, FormSection, FormTab, FormValues, FormattedError, Icon, IndexData,
    IndexDirection, InstanceCatalog, KeyValueConnection, LanguageService, LocalAccess,
    MutationCapabilities, PaginationStyle, PlaceholderStyle, QueryCancelHandle, QueryCapabilities,
    QueryErrorFormatter, QueryGenerator, QueryHandle, QueryLanguage, QueryRequest, QueryResult,
    RelationalConnection, Row, SchemaDropTarget, SchemaLoadingStrategy, SchemaObjectKind,
    SchemaSampleAccumulator, SchemaSnapshot, SemanticFieldRef, SemanticFilter, SemanticPlan,
    SemanticPlanKind, SemanticRequest, SqlDialect, SshTunnelConfig, TableInfo,
    TransactionCapabilities, TransferFamily, Value, ViewInfo, WhereOperator, field, field_password,
    field_required, field_use_uri, sanitize_uri, ssh_tab, when_checked, when_unchecked,
    with_default,
};
use dbflux_ssh::{OpenedSshTunnel, SshTunnel};
use mongodb::action::Action;
use mongodb::options::{ClientOptions, UpdateModifications};
use mongodb::sync::{Client, Database};
use uuid::Uuid;

pub static MONGODB_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![
        FormTab {
            id: "main".into(),
            label: "Main".into(),
            sections: vec![
                FormSection {
                    title: "Server".into(),
                    icon: Some(dbflux_core::FormSectionIcon::Server),
                    fields: vec![
                        field_use_uri(),
                        when_checked(
                            field_required(
                                "uri",
                                "Connection URI",
                                FormFieldKind::Text,
                                "mongodb://host:port or mongodb+srv://...",
                            ),
                            "use_uri",
                        ),
                        when_unchecked(
                            with_default(
                                field_required("host", "Host", FormFieldKind::Text, "localhost"),
                                "localhost",
                            ),
                            "use_uri",
                        ),
                        when_unchecked(
                            with_default(
                                field_required("port", "Port", FormFieldKind::Number, "27017"),
                                "27017",
                            ),
                            "use_uri",
                        ),
                        field(
                            "database",
                            "Database",
                            FormFieldKind::Text,
                            "optional - leave empty to browse all",
                        ),
                    ],
                },
                FormSection {
                    title: "Authentication".into(),
                    icon: Some(dbflux_core::FormSectionIcon::Authentication),
                    fields: vec![
                        field("user", "User", FormFieldKind::Text, "optional"),
                        field_password(),
                        when_unchecked(
                            field(
                                "auth_database",
                                "Auth Database",
                                FormFieldKind::Text,
                                "admin (default)",
                            ),
                            "use_uri",
                        ),
                    ],
                },
            ],
        },
        ssh_tab(),
    ],
});

/// MongoDB driver metadata.
pub static MONGODB_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "mongodb".into(),
    display_name: "MongoDB".into(),
    description: "Document database for modern applications".into(),
    category: DatabaseCategory::Document,
    transfer_family: TransferFamily::Incompatible,
    deployment_class: Some(DeploymentClass::SelfHosted),
    query_language: QueryLanguage::MongoQuery,
    capabilities: DriverCapabilities::from_bits_truncate(
        DriverCapabilities::DOCUMENT_BASE.bits()
            | DriverCapabilities::AGGREGATION.bits()
            | DriverCapabilities::SSH_TUNNEL.bits()
            | DriverCapabilities::INDEXES.bits()
            | DriverCapabilities::INSTANCE_METRICS.bits()
            | DriverCapabilities::INSTANCE_INSPECTOR.bits()
            | DriverCapabilities::CHART_AUTHORING.bits()
            | DriverCapabilities::SCRIPT_EXECUTION.bits()
            | DriverCapabilities::NATIVE_CONSOLE.bits()
            | DriverCapabilities::REQUEST_ROW_LIMIT.bits(),
    ),
    default_port: Some(27017),
    uri_scheme: "mongodb".into(),
    icon: Icon::Mongodb,
    syntax: None,
    query: Some(QueryCapabilities {
        pagination: vec![PaginationStyle::Cursor, PaginationStyle::PageToken],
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
        order_by_mode: dbflux_core::OrderByMode::AnyColumns,
        // The visual builder emits `find()` reads, which have no GROUP BY / HAVING
        // form (those belong to the aggregation pipeline the builder does not
        // generate). Advertising them would render builder sections whose run path
        // rejects the spec as `InvalidSpec`, so they are reported as unsupported to
        // keep the offered sections truthful.
        supports_group_by: false,
        supports_having: false,
        supports_distinct: false,
        supports_limit: true,
        supports_offset: true,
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
        max_order_by_columns: 0,
        max_group_by_columns: 0,
    }),
    mutation: Some(MutationCapabilities {
        supports_insert: true,
        supports_update: true,
        supports_delete: true,
        supports_upsert: true,
        supports_returning: false,
        supports_batch: false,
        supports_bulk_update: false,
        supports_bulk_delete: false,
        max_insert_values: 0,
    }),
    ddl: Some(DdlCapabilities {
        supports_create_database: false,
        supports_drop_database: true,
        supports_create_table: false,
        supports_drop_table: true,
        supports_alter_table: false,
        supports_create_index: true,
        supports_drop_index: true,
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
        supports_transactions: true,
        supported_isolation_levels: vec![],
        default_isolation_level: None,
        supports_savepoints: false,
        supports_nested_transactions: false,
        // Honoured by checking every operation against a Read ceiling before
        // it is sent; see `effective_ceiling`.
        supports_read_only: true,
        supports_deferrable: false,
    }),
    limits: Some(DriverLimits {
        max_query_length: 0,
        max_parameters: 0,
        max_result_rows: 0,
        max_connections: 0,
        max_nested_subqueries: 0,
        max_identifier_length: 63,
        max_columns: 0,
        max_indexes_per_table: 64,
        max_bulk_insert_rows: 0,
    }),
    ssl_modes: Some(&[
        dbflux_core::SslModeOption {
            id: "off",
            label: "off",
            verifies: dbflux_core::ServerVerification::Unencrypted,
        },
        dbflux_core::SslModeOption {
            id: "on",
            label: "on",
            verifies: dbflux_core::ServerVerification::Unverified,
        },
        dbflux_core::SslModeOption {
            id: "verify",
            label: "verify",
            verifies: dbflux_core::ServerVerification::CertificateAndHost,
        },
    ]),
    ssl_cert_fields: Some(dbflux_core::SslCertFields {
        root_cert: true,
        client_cert: true,
    }),
    classification_override: None,
    default_chunk_size: None,
    supports_lock_timeout: false,
    editor_profile: None,
});

pub struct MongoDriver;

impl MongoDriver {
    pub fn new() -> Self {
        Self
    }
}

impl Default for MongoDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl DbDriver for MongoDriver {
    fn daemon_egress_refusal(
        &self,
        profile: &ConnectionProfile,
        mode: dbflux_core::DaemonEgressMode,
    ) -> Option<String> {
        dbflux_core::daemon_egress::relaxed_only_refusal(self, profile, mode)
    }

    fn kind(&self) -> DbKind {
        DbKind::MongoDB
    }

    fn metadata(&self) -> &DriverMetadata {
        &MONGODB_METADATA
    }

    fn picker_rank(&self) -> u16 {
        0
    }

    fn driver_key(&self) -> dbflux_core::DriverKey {
        "builtin:mongodb".into()
    }

    fn settings_schema(&self) -> Option<Arc<DriverFormDef>> {
        Some(Arc::new(DriverFormDef {
            tabs: vec![FormTab {
                id: "settings".into(),
                label: "Settings".into(),
                sections: vec![FormSection {
                    title: "Schema".into(),
                    icon: Some(dbflux_core::FormSectionIcon::Schema),
                    fields: vec![
                        FormFieldDef {
                            id: "schema_sample_size".into(),
                            label: "Schema sample size".into(),
                            kind: FormFieldKind::Number,
                            placeholder: "100".into(),
                            required: false,
                            default_value: "100".into(),
                            enabled_when_checked: None,
                            enabled_when_unchecked: None,
                            disabled_when_field_set: None,
                            enabled_when_field_equals: None,
                            help: None,
                        },
                        FormFieldDef {
                            id: "show_system_databases".into(),
                            label: "Show system databases".into(),
                            kind: FormFieldKind::Checkbox,
                            placeholder: String::new(),
                            required: false,
                            default_value: "false".into(),
                            enabled_when_checked: None,
                            enabled_when_unchecked: None,
                            disabled_when_field_set: None,
                            enabled_when_field_equals: None,
                            help: None,
                        },
                    ],
                }],
            }],
        }))
    }

    fn form_definition(&self) -> &DriverFormDef {
        &MONGODB_FORM
    }

    fn generated_password(
        &self,
        profile: &ConnectionProfile,
    ) -> Option<&'static dyn dbflux_core::GeneratedPassword> {
        crate::aws_iam::profile_uri(profile).map(|_| &crate::aws_iam::MongoIam as _)
    }

    fn uri_only_options(&self, values: &FormValues) -> Vec<&'static str> {
        if values
            .get("uri")
            .is_some_and(|uri| crate::aws_iam::requested(uri))
        {
            vec!["authMechanism=MONGODB-AWS"]
        } else {
            Vec::new()
        }
    }

    fn export_field_transform(&self, field_id: &str, values: &FormValues) -> FieldExportTransform {
        if field_id != "uri" {
            return FieldExportTransform::None;
        }

        let use_uri = values.get("use_uri").map(|s| s == "true").unwrap_or(false);
        if !use_uri {
            return FieldExportTransform::None;
        }

        let uri = match values.get("uri") {
            Some(u) if !u.is_empty() => u.as_str(),
            _ => return FieldExportTransform::None,
        };

        split_mongodb_uri_secret(uri)
    }

    fn imported_local_access(&self, values: &FormValues) -> Vec<(&'static str, LocalAccess)> {
        let mut access = Vec::new();

        if values
            .get("uri")
            .is_some_and(|uri| crate::aws_iam::uses_machine_credentials(uri))
        {
            access.push(("uri", LocalAccess::MachineCredentials));
        }

        // The form mode writes the host into a URI as it is, so a host can
        // carry URI options of its own.
        let form_uri = values
            .get("host")
            .filter(|host| !host.is_empty())
            .map(|host| {
                let port = values.get("port").and_then(|port| port.parse().ok());
                let user = values.get("user").filter(|user| !user.is_empty());
                build_mongodb_uri(
                    host,
                    port.unwrap_or(27017),
                    user.map(String::as_str),
                    None,
                    values.get("auth_database").map(String::as_str),
                    "",
                )
            });
        if form_uri.is_some_and(|uri| crate::aws_iam::uses_machine_credentials(&uri)) {
            access.push(("host", LocalAccess::MachineCredentials));
        }

        access
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let use_uri = values.get("use_uri").map(|s| s == "true").unwrap_or(false);

        let uri = values.get("uri").filter(|s| !s.is_empty()).cloned();

        let host = values
            .get("host")
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| "localhost".to_string());

        let port = values
            .get("port")
            .filter(|s| !s.is_empty())
            .and_then(|s| s.parse().ok())
            .unwrap_or(27017);

        let user = values.get("user").filter(|s| !s.is_empty()).cloned();
        let database = values.get("database").filter(|s| !s.is_empty()).cloned();
        let auth_database = values
            .get("auth_database")
            .filter(|s| !s.is_empty())
            .cloned();

        if use_uri && uri.is_none() {
            return Err(DbError::InvalidProfile(
                "Connection URI is required when using URI mode".to_string(),
            ));
        }

        if !use_uri && host.is_empty() {
            return Err(DbError::InvalidProfile("Host is required".to_string()));
        }

        if use_uri && let Some(uri) = uri.as_deref().filter(|uri| crate::aws_iam::requested(uri)) {
            crate::aws_iam::parse(uri, None)?;
        }

        Ok(DbConfig::MongoDB {
            use_uri,
            uri,
            host,
            port,
            user,
            database,
            auth_database,
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        let mut values = HashMap::new();

        if let DbConfig::MongoDB {
            use_uri,
            uri,
            host,
            port,
            user,
            database,
            auth_database,
            ..
        } = config
        {
            values.insert(
                "use_uri".to_string(),
                if *use_uri { "true" } else { "" }.to_string(),
            );
            values.insert("uri".to_string(), uri.clone().unwrap_or_default());
            values.insert("host".to_string(), host.clone());
            values.insert("port".to_string(), port.to_string());
            values.insert("user".to_string(), user.clone().unwrap_or_default());
            values.insert("database".to_string(), database.clone().unwrap_or_default());
            values.insert(
                "auth_database".to_string(),
                auth_database.clone().unwrap_or_default(),
            );
        }

        values
    }

    fn build_uri(&self, values: &FormValues, password: &str) -> Option<String> {
        let host = values.get("host").map(|s| s.as_str()).unwrap_or("");
        let port = values.get("port").map(|s| s.as_str()).unwrap_or("27017");
        let user = values.get("user").map(|s| s.as_str()).unwrap_or("");
        let database = values.get("database").map(|s| s.as_str()).unwrap_or("");
        let auth_db = values
            .get("auth_database")
            .map(|s| s.as_str())
            .unwrap_or("");

        let credentials = if !user.is_empty() {
            if !password.is_empty() {
                format!(
                    "{}:{}@",
                    urlencoding::encode(user),
                    urlencoding::encode(password)
                )
            } else {
                format!("{}@", urlencoding::encode(user))
            }
        } else {
            String::new()
        };

        let db_part = if !database.is_empty() {
            format!("/{}", urlencoding::encode(database))
        } else {
            String::new()
        };

        let query = if !auth_db.is_empty() {
            format!("?authSource={}", urlencoding::encode(auth_db))
        } else {
            String::new()
        };

        Some(format!(
            "mongodb://{}{}:{}{}{}",
            credentials,
            uri_host(host),
            port,
            db_part,
            query
        ))
    }

    fn parse_uri(&self, uri: &str) -> Option<FormValues> {
        if uri.starts_with("mongodb+srv://") {
            return Some(parse_srv_uri(uri));
        }

        let stripped = uri.strip_prefix("mongodb://")?;

        let mut values = HashMap::new();
        let (credentials, host_part) = if let Some(at_pos) = stripped.rfind('@') {
            (&stripped[..at_pos], &stripped[at_pos + 1..])
        } else {
            ("", stripped)
        };

        if !credentials.is_empty() {
            if let Some(colon) = credentials.find(':') {
                let user = urlencoding::decode(&credentials[..colon])
                    .unwrap_or_default()
                    .into_owned();
                values.insert("user".to_string(), user);
                let password = decode_uri_component(&credentials[colon + 1..]);
                if !password.is_empty() {
                    values.insert("password".to_string(), password);
                }
            } else {
                let user = urlencoding::decode(credentials)
                    .unwrap_or_default()
                    .into_owned();
                values.insert("user".to_string(), user);
            }
        } else {
            values.insert("user".to_string(), String::new());
        }

        let (host_port_db, query) = if let Some(q) = host_part.find('?') {
            (&host_part[..q], Some(&host_part[q + 1..]))
        } else {
            (host_part, None)
        };

        let (host_port, database) = if let Some(slash) = host_port_db.find('/') {
            (&host_port_db[..slash], &host_port_db[slash + 1..])
        } else {
            (host_port_db, "")
        };

        values.insert("database".to_string(), decode_uri_component(database));

        let (host, port) = split_uri_host_port(host_port);
        values.insert("host".to_string(), host.to_string());
        values.insert("port".to_string(), port.unwrap_or("27017").to_string());

        let mut found_auth_source = false;
        if let Some(query_str) = query {
            for param in query_str.split('&') {
                if let Some(val) = param.strip_prefix("authSource=") {
                    let auth_db = urlencoding::decode(val).unwrap_or_default().into_owned();
                    values.insert("auth_database".to_string(), auth_db);
                    found_auth_source = true;
                }
            }
        }
        if !found_auth_source {
            values.insert("auth_database".to_string(), String::new());
        }

        Some(values)
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        let config = extract_mongodb_config(&profile.config)?;
        let schema_settings = Self::schema_settings(profile);

        let password = password.map(|value| value.expose_secret());
        let ssh_secret = ssh_secret.map(|value| value.expose_secret());

        // Compute the SSL URI fragment once. In URI mode we skip it entirely — the
        // user-supplied URI owns its own `tls=` directives.
        //
        // When the user supplies BOTH a client cert and a separate key file, we
        // concatenate them into a single temp PEM (mode 0600, removed on drop)
        // because MongoDB's `tlsCertificateKeyFile` accepts only one file. The
        // resulting guard is moved into the connection so the temp file outlives
        // every TLS handshake performed by the underlying client.
        let (ssl_params, pem_guard) = if config.use_uri {
            (String::new(), None)
        } else {
            let pem_guard = build_combined_pem_if_needed(
                config.ssl_client_cert_path.as_deref(),
                config.ssl_client_key_path.as_deref(),
            )?;

            let effective_client_cert_path: Option<String> = match &pem_guard {
                Some(guard) => Some(guard.path().to_string_lossy().into_owned()),
                None => config.ssl_client_cert_path.clone(),
            };

            let params = mongo_ssl_mode_to_uri_params(
                config.ssl_mode.as_deref(),
                config.ssl_root_cert_path.as_deref(),
                effective_client_cert_path.as_deref(),
            )
            .map_err(DbError::InvalidProfile)?;

            (params, pem_guard)
        };

        if config.use_uri {
            self.connect_with_uri(profile, config, password, schema_settings)
        } else if let Some(tunnel_config) = &config.ssh_tunnel {
            self.connect_via_ssh_tunnel(
                tunnel_config,
                ssh_secret,
                &config.host,
                config.port,
                config.user.as_deref(),
                config.database.clone(),
                config.auth_database.as_deref(),
                password,
                &ssl_params,
                pem_guard,
                schema_settings,
            )
        } else {
            self.connect_direct(
                &config.host,
                config.port,
                config.user.as_deref(),
                config.database,
                config.auth_database.as_deref(),
                password,
                &ssl_params,
                pem_guard,
                schema_settings,
            )
        }
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        let conn = self.connect_with_secrets(profile, None, None)?;
        conn.ping()
    }
}

impl MongoDriver {
    fn schema_settings(profile: &ConnectionProfile) -> MongoSchemaSettings {
        let settings = profile.connection_settings.as_ref();

        let schema_sample_size = settings
            .and_then(|values| values.get("schema_sample_size"))
            .and_then(|value| value.parse::<i32>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(DEFAULT_SAMPLE_SIZE);

        let show_system_databases = settings
            .and_then(|values| values.get("show_system_databases"))
            .map(|value| value == "true")
            .unwrap_or(false);

        MongoSchemaSettings {
            schema_sample_size,
            show_system_databases,
        }
    }

    fn connect_with_uri(
        &self,
        profile: &ConnectionProfile,
        config: ExtractedMongoConfig,
        password: Option<&str>,
        schema_settings: MongoSchemaSettings,
    ) -> Result<Box<dyn Connection>, DbError> {
        log::info!("Connecting to MongoDB with URI");
        let base_uri = config.uri.as_deref().unwrap_or_default();
        let (options, connection_uri, database) = if crate::aws_iam::requested(base_uri) {
            let parsed = crate::aws_iam::parse(base_uri, Some(profile))?;
            let database = config.database.or_else(|| parsed.default_database.clone());
            (
                ClientOptions::parse(parsed).run(),
                sanitize_uri(base_uri),
                database,
            )
        } else {
            let uri = inject_credentials_into_uri(base_uri, config.user.as_deref(), password);
            (
                ClientOptions::parse(&uri).run(),
                sanitize_uri(&uri),
                config.database,
            )
        };
        let mut options = options.map_err(|e| format_mongo_uri_error(&e, base_uri))?;
        if let Some(credential) = options.credential.as_mut() {
            crate::aws_iam::bind_daemon_credentials(credential);
        }
        apply_default_app_name(&mut options);

        let client =
            Client::with_options(options).map_err(|e| format_mongo_uri_error(&e, base_uri))?;

        client
            .list_database_names()
            .run()
            .map_err(|e| format_mongo_uri_error(&e, base_uri))?;

        log::info!("[CONNECT] MongoDB connection established via URI");

        Ok(Box::new(MongoConnection {
            client: Arc::new(Mutex::new(client)),
            default_database: database,
            schema_settings,
            ssh_tunnel: None,
            connection_uri,
            active_query: RwLock::new(None),
            cancelled: Arc::new(AtomicBool::new(false)),
            _tls_pem_guard: None,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn connect_direct(
        &self,
        host: &str,
        port: u16,
        user: Option<&str>,
        database: Option<String>,
        auth_database: Option<&str>,
        password: Option<&str>,
        ssl_params: &str,
        pem_guard: Option<CombinedPemFile>,
        schema_settings: MongoSchemaSettings,
    ) -> Result<Box<dyn Connection>, DbError> {
        let uri = build_mongodb_uri(host, port, user, password, auth_database, ssl_params);

        log::info!("Connecting to MongoDB at {}:{}", host, port);

        let mut options = ClientOptions::parse(&uri)
            .run()
            .map_err(|e| format_mongo_error(&e, host, port))?;
        apply_default_app_name(&mut options);

        let client =
            Client::with_options(options).map_err(|e| format_mongo_error(&e, host, port))?;

        client
            .list_database_names()
            .run()
            .map_err(|e| format_mongo_error(&e, host, port))?;

        log::info!("[CONNECT] MongoDB connection established");

        Ok(Box::new(MongoConnection {
            client: Arc::new(Mutex::new(client)),
            default_database: database,
            schema_settings,
            ssh_tunnel: None,
            connection_uri: sanitize_uri(&uri),
            active_query: RwLock::new(None),
            cancelled: Arc::new(AtomicBool::new(false)),
            _tls_pem_guard: pem_guard,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn connect_via_ssh_tunnel(
        &self,
        tunnel_config: &SshTunnelConfig,
        ssh_secret: Option<&str>,
        db_host: &str,
        db_port: u16,
        user: Option<&str>,
        database: Option<String>,
        auth_database: Option<&str>,
        password: Option<&str>,
        ssl_params: &str,
        pem_guard: Option<CombinedPemFile>,
        schema_settings: MongoSchemaSettings,
    ) -> Result<Box<dyn Connection>, DbError> {
        let total_start = Instant::now();

        let OpenedSshTunnel { tunnel, ssh_host } =
            dbflux_ssh::open_tunnel(tunnel_config, ssh_secret, db_host, db_port)?;
        let local_port = tunnel.local_port();

        log::info!("[DB] Connecting to MongoDB via tunnel");
        let phase_start = Instant::now();

        let uri = build_mongodb_uri(
            "127.0.0.1",
            local_port,
            user,
            password,
            auth_database,
            ssl_params,
        );
        let client = Client::with_uri_str(&uri)
            .map_err(|e| format_mongo_error(&e, "127.0.0.1", local_port))?;

        client
            .list_database_names()
            .run()
            .map_err(|e| format_mongo_error(&e, "127.0.0.1", local_port))?;

        log::info!(
            "[DB] MongoDB connection established in {:.2}ms",
            phase_start.elapsed().as_secs_f64() * 1000.0
        );

        log::info!(
            "[CONNECT] Total connection time: {:.2}ms ({}:{} via SSH {})",
            total_start.elapsed().as_secs_f64() * 1000.0,
            db_host,
            db_port,
            ssh_host
        );

        Ok(Box::new(MongoConnection {
            client: Arc::new(Mutex::new(client)),
            default_database: database,
            schema_settings,
            ssh_tunnel: Some(tunnel),
            connection_uri: sanitize_uri(&uri),
            active_query: RwLock::new(None),
            cancelled: Arc::new(AtomicBool::new(false)),
            _tls_pem_guard: pem_guard,
        }))
    }
}

/// Returns a `CombinedPemFile` guard when the user has supplied BOTH the
/// client certificate path AND a separate private key path. When only the
/// cert is set, returns `None` (the cert file is assumed to already contain
/// the key, as is standard for MongoDB's `tlsCertificateKeyFile`).
fn build_combined_pem_if_needed(
    cert_path: Option<&str>,
    key_path: Option<&str>,
) -> Result<Option<CombinedPemFile>, DbError> {
    let cert = cert_path.and_then(non_empty_str);
    let key = key_path.and_then(non_empty_str);

    match (cert, key) {
        (Some(cert), Some(key)) => CombinedPemFile::create(Path::new(cert), Path::new(key))
            .map(Some)
            .map_err(|e| {
                DbError::InvalidProfile(format!(
                    "Failed to assemble client certificate PEM for MongoDB TLS: {}",
                    e
                ))
            }),
        _ => Ok(None),
    }
}

#[derive(Clone, Copy)]
struct MongoSchemaSettings {
    schema_sample_size: i32,
    show_system_databases: bool,
}

struct ExtractedMongoConfig {
    use_uri: bool,
    uri: Option<String>,
    host: String,
    port: u16,
    user: Option<String>,
    database: Option<String>,
    auth_database: Option<String>,
    ssl_mode: Option<String>,
    ssl_root_cert_path: Option<String>,
    ssl_client_cert_path: Option<String>,
    /// Optional separate private-key PEM. When set together with
    /// `ssl_client_cert_path`, the driver concatenates both into a temp PEM
    /// for MongoDB's `tlsCertificateKeyFile` parameter. When unset, the cert
    /// path is assumed to already contain the key.
    ssl_client_key_path: Option<String>,
    ssh_tunnel: Option<SshTunnelConfig>,
}

fn extract_mongodb_config(config: &DbConfig) -> Result<ExtractedMongoConfig, DbError> {
    match config {
        DbConfig::MongoDB {
            use_uri,
            uri,
            host,
            port,
            user,
            database,
            auth_database,
            ssl_mode,
            ssl_root_cert_path,
            ssl_client_cert_path,
            ssl_client_key_path,
            ssh_tunnel,
            ..
        } => Ok(ExtractedMongoConfig {
            use_uri: *use_uri,
            uri: uri.clone(),
            host: host.clone(),
            port: *port,
            user: user.clone(),
            database: database.clone(),
            auth_database: auth_database.clone(),
            ssl_mode: ssl_mode.clone(),
            ssl_root_cert_path: ssl_root_cert_path.clone(),
            ssl_client_cert_path: ssl_client_cert_path.clone(),
            ssl_client_key_path: ssl_client_key_path.clone(),
            ssh_tunnel: ssh_tunnel.clone(),
        }),
        _ => Err(DbError::InvalidProfile(
            "Expected MongoDB configuration".to_string(),
        )),
    }
}

/// Builds the URI-query fragment that encodes the selected SSL mode and cert paths
/// for a MongoDB connection. Returns either an empty string (mode `"off"` or `None`),
/// or a string starting with `&` such as `&tls=true&tlsCAFile=/path/to/ca.pem`.
///
/// The returned fragment is appended to a URI that already contains `?appName=...`
/// (or another query parameter) so it always begins with `&` when non-empty.
///
/// Returns `Err` for unknown mode ids.
pub(crate) fn mongo_ssl_mode_to_uri_params(
    mode_id: Option<&str>,
    root_cert_path: Option<&str>,
    client_cert_or_combined_pem: Option<&str>,
) -> Result<String, String> {
    let mode = mode_id.unwrap_or("off");

    match mode {
        "" | "off" => Ok(String::new()),
        "on" => Ok(
            // The rustls backend rejects tlsAllowInvalidHostnames; with rustls,
            // tlsAllowInvalidCertificates already skips the hostname check.
            "&tls=true&tlsAllowInvalidCertificates=true".to_string(),
        ),
        "verify" => {
            let mut params = String::from("&tls=true");
            if let Some(ca) = root_cert_path.and_then(non_empty_str) {
                params.push_str("&tlsCAFile=");
                params.push_str(&urlencoding::encode(ca));
            }
            if let Some(cert) = client_cert_or_combined_pem.and_then(non_empty_str) {
                params.push_str("&tlsCertificateKeyFile=");
                params.push_str(&urlencoding::encode(cert));
            }
            Ok(params)
        }
        other => Err(format!("Unknown MongoDB SSL mode: '{}'", other)),
    }
}

fn non_empty_str(s: &str) -> Option<&str> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed)
    }
}

/// Owns a temporary PEM file containing a client certificate followed by its
/// private key, formatted for MongoDB's `tlsCertificateKeyFile` option (which
/// expects a single concatenated PEM rather than separate files).
///
/// The file is created with mode `0600` on Unix and exclusive-create semantics
/// to avoid clobbering or sharing with other processes. The temp file is
/// removed on drop; if the process exits abnormally before drop runs, the OS
/// temp-dir cleanup eventually reclaims it (best-effort).
#[derive(Debug)]
pub(crate) struct CombinedPemFile {
    path: PathBuf,
}

impl CombinedPemFile {
    /// Reads `cert_path` and `key_path`, concatenates them (cert first, then a
    /// newline if missing, then key), and writes the result to a freshly
    /// created temp file with restrictive permissions.
    pub(crate) fn create(cert_path: &Path, key_path: &Path) -> io::Result<Self> {
        let cert_bytes = std::fs::read(cert_path)?;
        let key_bytes = std::fs::read(key_path)?;

        let mut combined = Vec::with_capacity(cert_bytes.len() + key_bytes.len() + 1);
        combined.extend_from_slice(&cert_bytes);
        if !cert_bytes.ends_with(b"\n") {
            combined.push(b'\n');
        }
        combined.extend_from_slice(&key_bytes);

        let filename = format!("dbflux-mongo-pem-{}.pem", Uuid::new_v4());
        let path = std::env::temp_dir().join(filename);

        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);

        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }

        let mut file = options.open(&path)?;
        use std::io::Write;
        file.write_all(&combined)?;
        file.sync_all()?;
        drop(file);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let perms = std::fs::Permissions::from_mode(0o600);
            std::fs::set_permissions(&path, perms)?;
        }

        Ok(Self { path })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for CombinedPemFile {
    fn drop(&mut self) {
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&self.path);
    }
}

fn build_mongodb_uri(
    host: &str,
    port: u16,
    user: Option<&str>,
    password: Option<&str>,
    auth_database: Option<&str>,
    ssl_params: &str,
) -> String {
    let mut uri = String::from("mongodb://");

    if let Some(u) = user {
        uri.push_str(&urlencoding::encode(u));
        if let Some(p) = password {
            uri.push(':');
            uri.push_str(&urlencoding::encode(p));
        }
        uri.push('@');
    }

    uri.push_str(host);
    uri.push(':');
    uri.push_str(&port.to_string());
    // The form takes a single host, so connect to exactly that server (as
    // Compass does). Without directConnection the driver follows the replica
    // set's advertised member hosts; behind an SSH tunnel those name the remote
    // side (e.g. 127.0.0.1:27017) and resolve to the local machine instead.
    uri.push_str("/?appName=dbflux&directConnection=true");

    // Add authSource if specified, or default to "admin" when user is provided
    if let Some(auth_db) = auth_database {
        uri.push_str("&authSource=");
        uri.push_str(&urlencoding::encode(auth_db));
    } else if user.is_some() {
        // Default to admin for authenticated connections
        uri.push_str("&authSource=admin");
    }

    // SSL query parameters built from the driver-level SSL mode. Skipped entirely
    // when the user is in URI mode — pasted URIs own their own `tls=` directives.
    uri.push_str(ssl_params);

    uri
}

// Only called from `parse_uri` after `starts_with("mongodb+srv://")` is verified.
#[allow(clippy::expect_used)]
fn parse_srv_uri(uri: &str) -> FormValues {
    let mut values = HashMap::new();
    values.insert("use_uri".to_string(), "true".to_string());
    values.insert("uri".to_string(), uri.to_string());
    // Clear host/port so sync_uri_to_fields does not retain stale values
    // from a previous non-SRV profile when switching to SRV URI mode.
    values.insert("host".to_string(), String::new());
    values.insert("port".to_string(), String::new());

    let stripped = uri
        .strip_prefix("mongodb+srv://")
        .expect("caller verified mongodb+srv:// prefix");

    let (credentials, host_part) = if let Some(at_pos) = stripped.rfind('@') {
        (&stripped[..at_pos], &stripped[at_pos + 1..])
    } else {
        ("", stripped)
    };

    if !credentials.is_empty() {
        if let Some(colon) = credentials.find(':') {
            let user = urlencoding::decode(&credentials[..colon])
                .unwrap_or_default()
                .into_owned();
            values.insert("user".to_string(), user);
            let password = decode_uri_component(&credentials[colon + 1..]);
            if !password.is_empty() {
                values.insert("password".to_string(), password);
            }
        } else {
            let user = urlencoding::decode(credentials)
                .unwrap_or_default()
                .into_owned();
            values.insert("user".to_string(), user);
        }
    } else {
        values.insert("user".to_string(), String::new());
    }

    let (host_port_db, query) = if let Some(q) = host_part.find('?') {
        (&host_part[..q], Some(&host_part[q + 1..]))
    } else {
        (host_part, None)
    };

    if let Some(slash) = host_port_db.find('/') {
        values.insert(
            "database".to_string(),
            decode_uri_component(&host_port_db[slash + 1..]),
        );
    } else {
        values.insert("database".to_string(), String::new());
    }

    let mut found_auth_source = false;
    if let Some(query_str) = query {
        for param in query_str.split('&') {
            if let Some(val) = param.strip_prefix("authSource=") {
                let auth_db = urlencoding::decode(val).unwrap_or_default().into_owned();
                values.insert("auth_database".to_string(), auth_db);
                found_auth_source = true;
            }
        }
    }
    if !found_auth_source {
        values.insert("auth_database".to_string(), String::new());
    }

    values
}

/// Extract the password from a mongodb:// or mongodb+srv:// URI into a `SplitSecret`.
///
/// Returns `None` when the URI has no embedded credentials or when the password is
/// already empty. The runtime password-injection path (`inject_credentials_into_uri`)
/// re-merges the skeleton + secret at connect time.
fn split_mongodb_uri_secret(uri: &str) -> FieldExportTransform {
    let (prefix, rest) = if let Some(r) = uri.strip_prefix("mongodb+srv://") {
        ("mongodb+srv://", r)
    } else if let Some(r) = uri.strip_prefix("mongodb://") {
        ("mongodb://", r)
    } else {
        return FieldExportTransform::None;
    };

    let at_pos = match rest.find('@') {
        Some(p) => p,
        None => return FieldExportTransform::None,
    };

    let user_pass = &rest[..at_pos];
    let after_at = &rest[at_pos..];

    let colon_pos = match user_pass.find(':') {
        Some(p) => p,
        None => return FieldExportTransform::None,
    };

    let user = &user_pass[..colon_pos];
    let encoded_pass = &user_pass[colon_pos + 1..];

    if encoded_pass.is_empty() {
        return FieldExportTransform::None;
    }

    let password = urlencoding::decode(encoded_pass)
        .unwrap_or_else(|_| encoded_pass.into())
        .into_owned();

    let skeleton = format!("{}{}:{}", prefix, user, after_at);

    FieldExportTransform::SplitSecret {
        skeleton,
        secret: dbflux_core::secrecy::SecretString::from(password),
    }
}

fn inject_credentials_into_uri(
    base_uri: &str,
    user: Option<&str>,
    password: Option<&str>,
) -> String {
    let (prefix, rest) = if let Some(rest) = base_uri.strip_prefix("mongodb://") {
        ("mongodb://", rest)
    } else if let Some(rest) = base_uri.strip_prefix("mongodb+srv://") {
        ("mongodb+srv://", rest)
    } else {
        return base_uri.to_string();
    };

    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if let Some(at_pos) = authority.rfind('@') {
        let userinfo = &authority[..at_pos];
        let password_separator = if let Some((_, password)) = userinfo.split_once(':') {
            if !password.is_empty() {
                return base_uri.to_string();
            }
            ""
        } else {
            ":"
        };

        if !userinfo.is_empty()
            && let Some(password) = password
        {
            return format!(
                "{}{}{}{}{}",
                prefix,
                &rest[..at_pos],
                password_separator,
                urlencoding::encode(password),
                &rest[at_pos..]
            );
        }

        return base_uri.to_string();
    }

    let user = user.unwrap_or("");
    // Do not inject when there is no username — injecting ":password@" produces
    // a malformed authority and would silently use the stored password against
    // a URI that was never intended to carry credentials.
    if user.is_empty() {
        return base_uri.to_string();
    }

    format!(
        "{}{}:{}@{}",
        prefix,
        urlencoding::encode(user),
        urlencoding::encode(password.unwrap_or("")),
        rest
    )
}

/// Fills in a default `appName` when the URI did not already set one via `appName=`,
/// so a user-supplied value always wins over ours.
fn apply_default_app_name(options: &mut ClientOptions) {
    if options.app_name.is_none() {
        options.app_name = Some(dbflux_core::client_identity().to_string());
    }
}

pub struct MongoErrorFormatter;

impl MongoErrorFormatter {
    fn format_connection_message(source: &str, host: &str, port: u16) -> String {
        if source.contains("Connection refused") || source.contains("No servers available") {
            format!(
                "Connection refused. Is MongoDB running at {}:{}?",
                host, port
            )
        } else if source.contains("Authentication failed") {
            "Authentication failed. Check username and password.".to_string()
        } else if source.contains("timed out") {
            "Connection timed out.".to_string()
        } else {
            source.to_string()
        }
    }
}

impl QueryErrorFormatter for MongoErrorFormatter {
    fn format_query_error(&self, error: &(dyn std::error::Error + 'static)) -> FormattedError {
        FormattedError::new(error.to_string())
    }
}

impl ConnectionErrorFormatter for MongoErrorFormatter {
    fn format_connection_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        host: &str,
        port: u16,
    ) -> FormattedError {
        let source = error.to_string();
        let message = Self::format_connection_message(&source, host, port);
        FormattedError::new(message)
    }

    fn format_uri_error(
        &self,
        error: &(dyn std::error::Error + 'static),
        sanitized_uri: &str,
    ) -> FormattedError {
        let source = error.to_string();

        let message =
            if source.contains("Connection refused") || source.contains("No servers available") {
                format!("Connection refused. Check URI: {}", sanitized_uri)
            } else if source.contains("Authentication failed") {
                "Authentication failed. Check username and password.".to_string()
            } else if source.contains("timed out") {
                "Connection timed out.".to_string()
            } else {
                source
            };

        FormattedError::new(message)
    }
}

static MONGO_ERROR_FORMATTER: MongoErrorFormatter = MongoErrorFormatter;

fn format_mongo_uri_error(e: &mongodb::error::Error, uri: &str) -> DbError {
    if let mongodb::error::ErrorKind::Authentication { message, .. } = e.kind.as_ref()
        && crate::aws_iam::requested(uri)
    {
        return DbError::connection_failed(format!(
            "MongoDB IAM authentication failed. Check the AWS session and its Atlas database user. {message}"
        ));
    }
    let sanitized = sanitize_uri(uri);
    let formatted = MONGO_ERROR_FORMATTER.format_uri_error(e, &sanitized);
    formatted.into_connection_error()
}

fn format_mongo_error(e: &mongodb::error::Error, host: &str, port: u16) -> DbError {
    let formatted = MONGO_ERROR_FORMATTER.format_connection_error(e, host, port);
    formatted.into_connection_error()
}

pub(crate) fn format_mongo_query_error(e: &mongodb::error::Error) -> DbError {
    let formatted = MONGO_ERROR_FORMATTER.format_query_error(e);
    let message = formatted.to_display_string();
    log::error!("MongoDB query failed: {}", message);
    formatted.into_query_error()
}

pub struct MongoConnection {
    client: Arc<Mutex<Client>>,
    default_database: Option<String>,
    schema_settings: MongoSchemaSettings,
    #[allow(dead_code)]
    ssh_tunnel: Option<SshTunnel>,
    #[allow(dead_code)]
    connection_uri: String,
    active_query: RwLock<Option<Uuid>>,
    cancelled: Arc<AtomicBool>,
    /// Holds the temp PEM file (cert + key concatenation) for the lifetime of
    /// the connection. Drop deletes the file. Underscore prefix indicates the
    /// field is intentionally unused beyond its drop side effect.
    #[allow(dead_code)]
    _tls_pem_guard: Option<CombinedPemFile>,
}

struct MongoCancelHandle {
    cancelled: Arc<AtomicBool>,
}

impl QueryCancelHandle for MongoCancelHandle {
    fn cancel(&self) -> Result<(), DbError> {
        self.cancelled.store(true, Ordering::SeqCst);
        log::info!("[CANCEL] MongoDB cancel flag set");
        Ok(())
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

struct ActiveQueryGuard<'a> {
    active_query: &'a RwLock<Option<Uuid>>,
}

impl<'a> ActiveQueryGuard<'a> {
    fn activate(active_query: &'a RwLock<Option<Uuid>>, query_id: Uuid) -> Result<Self, DbError> {
        let mut active = active_query
            .write()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;
        *active = Some(query_id);
        drop(active);
        Ok(Self { active_query })
    }
}

impl Drop for ActiveQueryGuard<'_> {
    fn drop(&mut self) {
        match self.active_query.write() {
            Ok(mut active) => {
                *active = None;
            }
            Err(error) => {
                log::warn!(
                    "[CLEANUP] Failed to clear active MongoDB query state: {}",
                    error
                );
            }
        }
    }
}

fn mongo_filter_json_from_request(
    legacy_filter: Option<&serde_json::Value>,
    semantic_filter: Option<&SemanticFilter>,
) -> Result<Option<serde_json::Value>, DbError> {
    match semantic_filter {
        Some(filter) => Ok(Some(mongo_filter_json_from_semantic(filter)?)),
        None => Ok(legacy_filter.cloned()),
    }
}

fn mongo_filter_document_from_request(
    legacy_filter: Option<&serde_json::Value>,
    semantic_filter: Option<&SemanticFilter>,
) -> Result<Document, DbError> {
    let filter = mongo_filter_json_from_request(legacy_filter, semantic_filter)?;

    filter
        .map(|value| json_to_bson_doc(&value))
        .transpose()
        .map(|value| value.unwrap_or_default())
}

fn mongo_filter_json_from_semantic(filter: &SemanticFilter) -> Result<serde_json::Value, DbError> {
    match filter {
        SemanticFilter::Predicate(predicate) => {
            let field_name = mongo_filter_field_name(&predicate.field)?;

            let filter_value = match predicate.operator {
                WhereOperator::Eq => predicate
                    .value
                    .as_ref()
                    .map(Value::to_serde_json)
                    .ok_or_else(|| {
                        DbError::query_failed("MongoDB semantic filter requires a value")
                    })?,
                WhereOperator::Null => serde_json::Value::Null,
                WhereOperator::Ne => mongo_operator_filter("$ne", predicate.value.as_ref())?,
                WhereOperator::Gt => mongo_operator_filter("$gt", predicate.value.as_ref())?,
                WhereOperator::Gte => mongo_operator_filter("$gte", predicate.value.as_ref())?,
                WhereOperator::Lt => mongo_operator_filter("$lt", predicate.value.as_ref())?,
                WhereOperator::Lte => mongo_operator_filter("$lte", predicate.value.as_ref())?,
                WhereOperator::In => mongo_operator_filter("$in", predicate.value.as_ref())?,
                WhereOperator::NotIn => mongo_operator_filter("$nin", predicate.value.as_ref())?,
                WhereOperator::Regex => mongo_operator_filter("$regex", predicate.value.as_ref())?,
                unsupported => {
                    return Err(DbError::NotSupported(format!(
                        "MongoDB semantic filters do not support operator {:?}",
                        unsupported
                    )));
                }
            };

            let mut object = serde_json::Map::new();
            object.insert(field_name, filter_value);
            Ok(serde_json::Value::Object(object))
        }
        SemanticFilter::And(filters) => mongo_logical_filter_json("$and", filters),
        SemanticFilter::Or(filters) => mongo_logical_filter_json("$or", filters),
        SemanticFilter::Not(filter) => {
            let inner = mongo_filter_json_from_semantic(filter)?;
            Ok(serde_json::json!({ "$nor": [inner] }))
        }
    }
}

fn mongo_logical_filter_json(
    operator: &str,
    filters: &[SemanticFilter],
) -> Result<serde_json::Value, DbError> {
    if filters.is_empty() {
        return Err(DbError::query_failed(format!(
            "MongoDB semantic filter '{}' requires at least one child expression",
            operator
        )));
    }

    let mut object = serde_json::Map::new();
    object.insert(
        operator.to_string(),
        serde_json::Value::Array(
            filters
                .iter()
                .map(mongo_filter_json_from_semantic)
                .collect::<Result<Vec<_>, _>>()?,
        ),
    );
    Ok(serde_json::Value::Object(object))
}

fn mongo_operator_filter(
    operator: &str,
    value: Option<&Value>,
) -> Result<serde_json::Value, DbError> {
    let value =
        value.ok_or_else(|| DbError::query_failed("MongoDB semantic filter requires a value"))?;

    let mut object = serde_json::Map::new();
    object.insert(operator.to_string(), Value::to_serde_json(value));
    Ok(serde_json::Value::Object(object))
}

fn mongo_filter_field_name(field: &SemanticFieldRef) -> Result<String, DbError> {
    match field {
        SemanticFieldRef::Column(column) => Ok(column.qualified_name()),
        SemanticFieldRef::Path(segments) => {
            if segments.is_empty() {
                return Err(DbError::query_failed(
                    "MongoDB semantic filter path must contain at least one segment",
                ));
            }

            Ok(segments.join("."))
        }
    }
}

fn mongo_collection_shell_prefix(collection: &dbflux_core::CollectionRef) -> String {
    format!(
        "db.getSiblingDB({}).getCollection({})",
        serde_json::to_string(&collection.database)
            .unwrap_or_else(|_| format!("\"{}\"", collection.database)),
        serde_json::to_string(&collection.name)
            .unwrap_or_else(|_| format!("\"{}\"", collection.name)),
    )
}

fn plan_mongo_collection_browse(
    request: &CollectionBrowseRequest,
) -> Result<SemanticPlan, DbError> {
    let filter =
        mongo_filter_json_from_request(request.filter.as_ref(), request.semantic_filter.as_ref())?
            .unwrap_or_else(|| serde_json::json!({}));
    let filter_text = serde_json::to_string_pretty(&filter).map_err(|error| {
        DbError::query_failed(format!("Failed to render MongoDB filter preview: {error}"))
    })?;

    let mut query = format!(
        "{}.find({filter_text})",
        mongo_collection_shell_prefix(&request.collection)
    );

    let offset = request.pagination.offset();
    if offset > 0 {
        query.push_str(&format!(".skip({offset})"));
    }

    query.push_str(&format!(".limit({})", request.pagination.limit()));

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(QueryLanguage::MongoQuery, query)
            .with_database(Some(request.collection.database.clone())),
    ))
}

fn plan_mongo_collection_count(request: &CollectionCountRequest) -> Result<SemanticPlan, DbError> {
    let filter =
        mongo_filter_json_from_request(request.filter.as_ref(), request.semantic_filter.as_ref())?
            .unwrap_or_else(|| serde_json::json!({}));
    let filter_text = serde_json::to_string_pretty(&filter).map_err(|error| {
        DbError::query_failed(format!("Failed to render MongoDB filter preview: {error}"))
    })?;

    let query = format!(
        "{}.countDocuments({filter_text})",
        mongo_collection_shell_prefix(&request.collection)
    );

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(QueryLanguage::MongoQuery, query)
            .with_database(Some(request.collection.database.clone())),
    ))
}

fn validate_mongo_output_field_name(name: &str, context: &str) -> Result<(), DbError> {
    if name.is_empty() {
        return Err(DbError::query_failed(format!(
            "MongoDB aggregate {context} cannot be empty"
        )));
    }

    if name.starts_with('$') || name.contains('.') {
        return Err(DbError::NotSupported(format!(
            "MongoDB aggregate {context} '{name}' is not supported because output field names cannot contain '.' or start with '$'"
        )));
    }

    Ok(())
}

fn mongo_field_path_from_column(column: &dbflux_core::ColumnRef) -> String {
    column.qualified_name()
}

fn mongo_field_path_from_semantic_field(field: &SemanticFieldRef) -> Result<String, DbError> {
    match field {
        SemanticFieldRef::Column(column) => Ok(mongo_field_path_from_column(column)),
        SemanticFieldRef::Path(segments) => {
            if segments.is_empty() {
                return Err(DbError::query_failed(
                    "MongoDB aggregate field path must contain at least one segment",
                ));
            }

            Ok(segments.join("."))
        }
    }
}

fn mongo_aggregate_output_field_from_semantic(field: &SemanticFieldRef) -> Result<String, DbError> {
    let name = mongo_field_path_from_semantic_field(field)?;
    validate_mongo_output_field_name(&name, "field")?;
    Ok(name)
}

fn mongo_aggregate_output_field_from_column(
    column: &dbflux_core::ColumnRef,
) -> Result<String, DbError> {
    mongo_aggregate_output_field_from_semantic(&column.clone().into())
}

fn mongo_aggregate_accumulator(
    aggregation: &dbflux_core::AggregateSpec,
) -> Result<serde_json::Value, DbError> {
    use dbflux_core::AggregateFunction;

    let column_path = aggregation
        .column
        .as_ref()
        .map(mongo_field_path_from_column);

    match aggregation.function {
        AggregateFunction::Count => {
            if let Some(column_path) = column_path {
                Ok(serde_json::json!({
                    "$sum": {
                        "$cond": [
                            {
                                "$ne": [
                                    { "$ifNull": [format!("${column_path}"), serde_json::Value::Null] },
                                    serde_json::Value::Null
                                ]
                            },
                            1,
                            0
                        ]
                    }
                }))
            } else {
                Ok(serde_json::json!({ "$sum": 1 }))
            }
        }
        AggregateFunction::Sum => {
            let column_path = column_path
                .ok_or_else(|| DbError::query_failed("MongoDB SUM aggregate requires a column"))?;
            Ok(serde_json::json!({ "$sum": format!("${column_path}") }))
        }
        AggregateFunction::Avg => {
            let column_path = column_path
                .ok_or_else(|| DbError::query_failed("MongoDB AVG aggregate requires a column"))?;
            Ok(serde_json::json!({ "$avg": format!("${column_path}") }))
        }
        AggregateFunction::Min => {
            let column_path = column_path
                .ok_or_else(|| DbError::query_failed("MongoDB MIN aggregate requires a column"))?;
            Ok(serde_json::json!({ "$min": format!("${column_path}") }))
        }
        AggregateFunction::Max => {
            let column_path = column_path
                .ok_or_else(|| DbError::query_failed("MongoDB MAX aggregate requires a column"))?;
            Ok(serde_json::json!({ "$max": format!("${column_path}") }))
        }
    }
}

fn plan_mongo_aggregate(request: &dbflux_core::AggregateRequest) -> Result<SemanticPlan, DbError> {
    if request.aggregations.is_empty() {
        return Err(DbError::query_failed(
            "MongoDB aggregate request requires at least one aggregation",
        ));
    }

    let mut pipeline = Vec::new();

    if let Some(filter) = &request.filter {
        pipeline.push(serde_json::json!({
            "$match": mongo_filter_json_from_semantic(filter)?
        }));
    }

    let mut group_id = serde_json::Map::new();
    let mut project = serde_json::Map::new();
    project.insert("_id".to_string(), serde_json::json!(0));

    for column in &request.group_by {
        let field_name = column.qualified_name();
        validate_mongo_output_field_name(&field_name, "group-by column")?;

        group_id.insert(
            field_name.clone(),
            serde_json::json!(format!("${field_name}")),
        );
        project.insert(
            field_name.clone(),
            serde_json::json!(format!("$_id.{field_name}")),
        );
    }

    let mut group = serde_json::Map::new();
    group.insert(
        "_id".to_string(),
        if group_id.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::Value::Object(group_id)
        },
    );

    for aggregation in &request.aggregations {
        validate_mongo_output_field_name(&aggregation.alias, "aggregation alias")?;
        group.insert(
            aggregation.alias.clone(),
            mongo_aggregate_accumulator(aggregation)?,
        );
        project.insert(
            aggregation.alias.clone(),
            serde_json::json!(format!("${}", aggregation.alias)),
        );
    }

    pipeline.push(serde_json::json!({ "$group": serde_json::Value::Object(group) }));
    pipeline.push(serde_json::json!({ "$project": serde_json::Value::Object(project) }));

    if let Some(having) = &request.having {
        pipeline.push(serde_json::json!({
            "$match": mongo_filter_json_from_semantic(having)?
        }));
    }

    if !request.order_by.is_empty() {
        let mut sort = serde_json::Map::new();

        for order in &request.order_by {
            let field_name = mongo_aggregate_output_field_from_column(&order.column)?;
            sort.insert(
                field_name,
                serde_json::json!(match order.direction {
                    dbflux_core::SortDirection::Ascending => 1,
                    dbflux_core::SortDirection::Descending => -1,
                }),
            );
        }

        pipeline.push(serde_json::json!({ "$sort": serde_json::Value::Object(sort) }));
    }

    if let Some(limit) = request.limit {
        pipeline.push(serde_json::json!({ "$limit": limit }));
    }

    let mut query = serde_json::Map::new();
    query.insert(
        "collection".to_string(),
        serde_json::Value::String(request.table.name.clone()),
    );
    query.insert("aggregate".to_string(), serde_json::Value::Array(pipeline));

    let target_database = request
        .target_database
        .clone()
        .or_else(|| request.table.schema.clone());

    if let Some(database) = &target_database {
        query.insert(
            "database".to_string(),
            serde_json::Value::String(database.clone()),
        );
    }

    let query_text =
        serde_json::to_string_pretty(&serde_json::Value::Object(query)).map_err(|error| {
            DbError::query_failed(format!(
                "Failed to render MongoDB aggregate preview: {error}"
            ))
        })?;

    Ok(SemanticPlan::single_query(
        SemanticPlanKind::Query,
        dbflux_core::PlannedQuery::new(QueryLanguage::MongoQuery, query_text)
            .with_database(target_database),
    ))
}

fn plan_mongo_mutation(mutation: &dbflux_core::MutationRequest) -> Result<SemanticPlan, DbError> {
    static GENERATOR: crate::query_generator::MongoShellGenerator =
        crate::query_generator::MongoShellGenerator;

    GENERATOR.plan_mutation(mutation).ok_or_else(|| {
        DbError::NotSupported("MongoDB semantic planning does not support this mutation".into())
    })
}

fn plan_mongo_semantic_request(request: &SemanticRequest) -> Result<SemanticPlan, DbError> {
    match request {
        SemanticRequest::CollectionBrowse(request) => plan_mongo_collection_browse(request),
        SemanticRequest::CollectionCount(request) => plan_mongo_collection_count(request),
        SemanticRequest::Aggregate(request) => plan_mongo_aggregate(request),
        SemanticRequest::Mutation(mutation) => plan_mongo_mutation(mutation),
        _ => Err(DbError::NotSupported(
            "MongoDB semantic planning does not support this request".into(),
        )),
    }
}

/// Column definitions for the schema field-listing result returned by `describe_table`.
///
/// Extracted as a pure function so tests can assert `ColumnKind` values without a
/// live MongoDB connection. Column order must match the row values built in `describe_table`.
fn schema_listing_columns() -> Vec<ColumnMeta> {
    vec![
        ColumnMeta {
            name: "field_name".to_string(),
            type_name: "text".to_string(),
            kind: ColumnKind::Text,
            nullable: false,
            is_primary_key: false,
        },
        ColumnMeta {
            name: "common_type".to_string(),
            type_name: "text".to_string(),
            kind: ColumnKind::Text,
            nullable: false,
            is_primary_key: false,
        },
        ColumnMeta {
            name: "occurrence_rate".to_string(),
            type_name: "float".to_string(),
            kind: ColumnKind::Float,
            nullable: true,
            is_primary_key: false,
        },
        ColumnMeta {
            name: "is_indexed".to_string(),
            type_name: "bool".to_string(),
            kind: ColumnKind::Integer,
            nullable: false,
            is_primary_key: false,
        },
        ColumnMeta {
            name: "index_names".to_string(),
            type_name: "text".to_string(),
            kind: ColumnKind::Text,
            nullable: true,
            is_primary_key: false,
        },
        ColumnMeta {
            name: "nested_field_count".to_string(),
            type_name: "int".to_string(),
            kind: ColumnKind::Integer,
            nullable: false,
            is_primary_key: false,
        },
    ]
}

impl MongoConnection {
    /// Runs `req.sql` as a mongosh-style multi-statement script through
    /// `dbflux_js::run`, then folds the run outcome into one `QueryResult`:
    /// the first dispatched statement becomes the primary result, later
    /// statements become `additional_results`, `print()` output surfaces in
    /// `text_body`, and the dispatch ledger / any mid-script failure are
    /// serialized into `metadata_extra` under `script_operations` /
    /// `script_failure` for `execution.rs`'s audit fan-out to consume.
    ///
    /// Every dispatched operation is checked against `effective_ceiling(req)`
    /// before it is sent: the governance ceiling authorised by the caller
    /// (the editor's one-time confirmation, or the MCP policy decision),
    /// `Read` when it is omitted, and at most `Read` when the request
    /// requires read-only enforcement.
    fn execute_script(
        &self,
        req: &QueryRequest,
        client: &Client,
        start: Instant,
    ) -> Result<QueryResult, DbError> {
        let db_name = req
            .database
            .as_ref()
            .or(self.default_database.as_ref())
            .ok_or_else(|| DbError::query_failed("No database specified".to_string()))?;
        let db = client.database(db_name);

        let host = crate::script_host::MongoScriptHost::new(
            client,
            &db,
            self.cancelled.clone(),
            req.read_only.is_required(),
        );
        let ceiling = effective_ceiling(req);

        let config = dbflux_js::ScriptRunConfig {
            source: req.sql.clone(),
            ceiling,
            cancel_token: dbflux_core::CancelToken::new(),
        };

        let outcome =
            dbflux_js::run(config, &host).map_err(|e| DbError::query_failed(e.to_string()))?;

        let query_time = start.elapsed();

        log::debug!(
            "[SCRIPT] Completed in {:.2}ms, {} statement(s) dispatched",
            query_time.as_secs_f64() * 1000.0,
            outcome.ledger.len()
        );

        let mut budget = RowBudget::new(req.limit);
        let mut statement_results: Vec<QueryResult> = outcome
            .statements
            .iter()
            .map(|statement| {
                let returns_rows = outcome
                    .ledger
                    .iter()
                    .find(|entry| entry.index == statement.index)
                    .is_some_and(|entry| script_method_returns_rows(&entry.method));
                script_statement_result(statement, &mut budget, returns_rows, query_time)
            })
            .collect();

        let mut primary = if statement_results.is_empty() {
            QueryResult::json(Vec::new(), Vec::new(), query_time)
        } else {
            statement_results.remove(0)
        };

        if !outcome.print_output.is_empty() {
            primary.text_body = Some(outcome.print_output.clone());
        }

        for extra in statement_results {
            primary.push_additional_result(extra);
        }

        let mut metadata_extra = primary.metadata_extra.take().unwrap_or_default();
        metadata_extra.insert(
            "script_operations".to_string(),
            serde_json::Value::Array(script_ledger_to_json(&outcome.ledger)),
        );
        if let Some(failure) = &outcome.failure {
            metadata_extra.insert(
                "script_failure".to_string(),
                serde_json::json!({ "index": failure.index, "message": failure.message }),
            );
        }
        primary.metadata_extra = Some(metadata_extra);

        Ok(primary)
    }
}

/// The classification ceiling a request runs under.
///
/// `confirmed_ceiling` is the ceiling the caller authorised, and an omitted
/// one defaults to `Read`, so it refuses a write rather than permitting one
/// (see `QueryRequest::confirmed_ceiling`). A request that requires
/// read-only enforcement runs under at most `Read`: a higher ceiling is
/// lowered to `Read`, a lower one (`Metadata`) is kept.
///
/// This is how the driver honours `ReadOnlyEnforcement::Required`. MongoDB
/// has no read-only session mode, so the guarantee comes from the closed set
/// of operations `execute` can send: every one is classified before it is
/// sent (the script engine per dispatched statement, the single-statement
/// path by `ensure_operation_within_ceiling`), anything the parsers do not
/// recognise is refused, and the driver-owned instance metric and inspector
/// requests only run fixed `serverStatus` and `$currentOp` reads.
fn effective_ceiling(req: &QueryRequest) -> dbflux_core::ExecutionClassification {
    use dbflux_core::ExecutionClassification;

    let confirmed = req
        .confirmed_ceiling
        .unwrap_or(ExecutionClassification::Read);

    let exceeds_read = !dbflux_core::ceiling_permits(ExecutionClassification::Read, confirmed);
    if req.read_only.is_required() && exceeds_read {
        return ExecutionClassification::Read;
    }

    confirmed
}

/// Refuses a single-statement operation whose classification exceeds
/// `ceiling`, before anything is sent to the server.
fn ensure_operation_within_ceiling(
    operation: &MongoOperation,
    ceiling: dbflux_core::ExecutionClassification,
) -> Result<(), DbError> {
    let classification = mongo_operation_classification(operation);

    if dbflux_core::ceiling_permits(ceiling, classification) {
        return Ok(());
    }

    Err(DbError::query_failed(format!(
        "MongoDB: the operation is classified {classification:?}, which exceeds the {ceiling:?} \
         ceiling of this read-only request; nothing was sent to the server"
    )))
}

/// Governance classification of a single-statement operation, from what it
/// does rather than from the query text. Mirrors
/// `ScriptMethod::classification`: an arbitrary command is rated as the worst
/// case because its effect depends on a document the driver does not
/// interpret, and an `aggregate` with a `$out` or `$merge` stage is a write.
fn mongo_operation_classification(
    operation: &MongoOperation,
) -> dbflux_core::ExecutionClassification {
    use dbflux_core::ExecutionClassification;

    match operation {
        MongoOperation::Find { .. } => ExecutionClassification::Read,
        MongoOperation::Aggregate { pipeline } => {
            if pipeline.iter().any(document_contains_output_stage) {
                ExecutionClassification::Write
            } else {
                ExecutionClassification::Read
            }
        }
        MongoOperation::Count { .. }
        | MongoOperation::GetName
        | MongoOperation::GetCollectionNames
        | MongoOperation::GetCollectionInfos
        | MongoOperation::DbStats
        | MongoOperation::ServerStatus
        | MongoOperation::Version
        | MongoOperation::HostInfo
        | MongoOperation::CurrentOp => ExecutionClassification::Metadata,
        MongoOperation::InsertOne { .. }
        | MongoOperation::InsertMany { .. }
        | MongoOperation::UpdateOne { .. }
        | MongoOperation::UpdateMany { .. }
        | MongoOperation::ReplaceOne { .. } => ExecutionClassification::Write,
        MongoOperation::DeleteOne { .. }
        | MongoOperation::DeleteMany { .. }
        | MongoOperation::Drop
        | MongoOperation::DropDatabase => ExecutionClassification::Destructive,
        MongoOperation::CreateCollection { .. } => ExecutionClassification::AdminSafe,
        MongoOperation::RunCommand { .. } | MongoOperation::AdminCommand { .. } => {
            ExecutionClassification::AdminDestructive
        }
    }
}

/// Aggregation stages that write their output to a collection.
const OUTPUT_STAGES: &[&str] = &["$out", "$merge"];

/// The aggregation stage that opens a change stream.
const CHANGE_STREAM_STAGES: &[&str] = &["$changeStream"];

/// True when `document` holds a `$out` or `$merge` key at any depth, which
/// covers the sub-pipelines of `$facet`, `$lookup` and `$unionWith`.
fn document_contains_output_stage(document: &Document) -> bool {
    document_contains_key(document, OUTPUT_STAGES)
}

/// Refuses an `aggregate` that opens a change stream, for a request that
/// requires read-only enforcement.
///
/// A change stream is a read, but it never ends: it would hold the
/// connection's client lock for as long as the server keeps the cursor open,
/// so an unattended read must not start one. `$changeStream` is detected at
/// any depth, like the output stages.
pub(crate) fn ensure_no_change_stream(pipeline: &[Document]) -> Result<(), DbError> {
    let opens_change_stream = pipeline
        .iter()
        .any(|stage| document_contains_key(stage, CHANGE_STREAM_STAGES));

    if opens_change_stream {
        return Err(DbError::query_failed(
            "MongoDB: a read-only request cannot open a change stream ($changeStream), \
             because it never ends; nothing was sent to the server",
        ));
    }

    Ok(())
}

fn document_contains_key(document: &Document, keys: &[&str]) -> bool {
    document
        .iter()
        .any(|(key, value)| keys.contains(&key.as_str()) || bson_contains_key(value, keys))
}

fn bson_contains_key(value: &Bson, keys: &[&str]) -> bool {
    match value {
        Bson::Document(document) => document_contains_key(document, keys),
        Bson::Array(items) => items.iter().any(|item| bson_contains_key(item, keys)),
        _ => false,
    }
}

/// Serializes the engine's dispatch ledger into the JSON shape
/// `execution.rs` fans into one audit `EventRecord` per entry.
fn script_ledger_to_json(ledger: &[dbflux_js::ScriptLedgerEntry]) -> Vec<serde_json::Value> {
    ledger
        .iter()
        .map(|entry| {
            let target = match &entry.target {
                dbflux_core::ScriptTarget::Database => serde_json::json!({ "kind": "database" }),
                dbflux_core::ScriptTarget::Container(name) => {
                    serde_json::json!({ "kind": "container", "name": name })
                }
            };
            let (outcome, message) = match &entry.outcome {
                dbflux_js::ScriptLedgerOutcome::Success => ("success", None),
                dbflux_js::ScriptLedgerOutcome::Failed { message } => {
                    ("failed", Some(message.clone()))
                }
            };

            serde_json::json!({
                "index": entry.index,
                "target": target,
                "method": entry.method,
                "classification": entry.classification,
                "outcome": outcome,
                "message": message,
                "counts": {
                    "matched": entry.counts.matched,
                    "modified": entry.counts.modified,
                    "inserted": entry.counts.inserted,
                    "deleted": entry.counts.deleted,
                    "upserted": entry.counts.upserted,
                },
            })
        })
        .collect()
}

/// Builds the result set of one script statement. Only statements that read
/// documents (`returns_rows`) spend the request row budget; counts, write
/// acknowledgements and command replies are kept whole, as in the
/// single-statement path.
fn script_statement_result(
    statement: &dbflux_js::ScriptStatementResult,
    budget: &mut RowBudget,
    returns_rows: bool,
    query_time: std::time::Duration,
) -> QueryResult {
    let (kept, truncated) = if returns_rows {
        budget.admit(statement.documents.len())
    } else {
        (statement.documents.len(), false)
    };
    // Cut before conversion: the columns are the union of every converted
    // document's keys, so a dropped document must not reach it.
    let internal = documents_to_json_result(statement.documents.get(..kept).unwrap_or_default());
    let mut result = QueryResult::json(internal.columns, internal.rows, query_time);
    let mut metadata_extra = HashMap::new();
    metadata_extra.insert(
        "script_statement_index".to_string(),
        serde_json::json!(statement.index),
    );
    result.metadata_extra = Some(metadata_extra);
    // The flag lives in `metadata_extra`, so it is set after the map is
    // replaced or the replacement would erase it.
    result.set_rows_truncated(truncated);
    result
}

/// Converts one statement's JSON documents into the tabular shape the UI's
/// JSON grid renders, mirroring `documents_to_result`'s BSON path but keyed
/// on `serde_json::Value`. Documents that are JSON objects get one column
/// per union key (`_id` first, matching the BSON path); a non-object result
/// (a scalar `count`, a collection-name string) gets a single `value`
/// column instead.
fn documents_to_json_result(documents: &[serde_json::Value]) -> QueryResultInternal {
    if documents.is_empty() {
        return QueryResultInternal {
            columns: Vec::new(),
            rows: Vec::new(),
            affected_rows: None,
        };
    }

    let all_objects = documents.iter().all(serde_json::Value::is_object);

    if !all_objects {
        let rows: Vec<Row> = documents
            .iter()
            .map(|doc| vec![json_to_value(doc)])
            .collect();
        return QueryResultInternal {
            columns: vec![ColumnMeta {
                name: "value".to_string(),
                type_name: "JSON".to_string(),
                kind: ColumnKind::Unknown,
                nullable: true,
                is_primary_key: false,
            }],
            rows,
            affected_rows: None,
        };
    }

    let mut field_names: Vec<String> = Vec::new();
    let mut seen_fields: std::collections::HashSet<String> = std::collections::HashSet::new();
    for doc in documents {
        if let Some(obj) = doc.as_object() {
            for key in obj.keys() {
                if seen_fields.insert(key.clone()) {
                    field_names.push(key.clone());
                }
            }
        }
    }
    if let Some(pos) = field_names.iter().position(|k| k == "_id") {
        field_names.remove(pos);
        field_names.insert(0, "_id".to_string());
    }

    let columns: Vec<ColumnMeta> = field_names
        .iter()
        .map(|name| ColumnMeta {
            name: name.clone(),
            type_name: "JSON".to_string(),
            kind: ColumnKind::Unknown,
            nullable: true,
            is_primary_key: name == "_id",
        })
        .collect();

    let rows: Vec<Row> = documents
        .iter()
        .map(|doc| {
            field_names
                .iter()
                .map(|field| doc.get(field).map(json_to_value).unwrap_or(Value::Null))
                .collect()
        })
        .collect();

    QueryResultInternal {
        columns,
        rows,
        affected_rows: None,
    }
}

/// Converts a `serde_json::Value` (already relaxed-extJSON-shaped by
/// `script_host`) into the core `Value` the UI's grid renders.
fn json_to_value(value: &serde_json::Value) -> Value {
    match value {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else if let Some(f) = n.as_f64() {
                Value::Float(f)
            } else {
                Value::Text(n.to_string())
            }
        }
        serde_json::Value::String(s) => Value::Text(s.clone()),
        serde_json::Value::Array(arr) => Value::Array(arr.iter().map(json_to_value).collect()),
        serde_json::Value::Object(obj) => {
            let map: BTreeMap<String, Value> = obj
                .iter()
                .map(|(k, v)| (k.clone(), json_to_value(v)))
                .collect();
            Value::Document(map)
        }
    }
}

impl Connection for MongoConnection {
    /// Every collection holds documents and can also be shown as a grid.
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
        &MONGODB_METADATA
    }

    fn ping(&self) -> Result<(), DbError> {
        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        client
            .database("admin")
            .run_command(doc! { "ping": 1 })
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;

        Ok(())
    }

    fn close(&mut self) -> Result<(), DbError> {
        // MongoDB sync client doesn't require explicit close
        Ok(())
    }

    fn probe_write_privilege(&self) -> dbflux_core::WritePrivilege {
        let Ok(client_guard) = self.client.lock() else {
            return dbflux_core::WritePrivilege::Unknown;
        };

        crate::instance_catalog::MongoInstanceCatalog::probe_write_privilege(&client_guard)
    }

    fn instance_catalog(&self) -> Option<Box<dyn InstanceCatalog>> {
        let client_guard = self.client.lock().ok()?;
        let cluster_monitor =
            crate::instance_catalog::MongoInstanceCatalog::probe_cluster_monitor(&client_guard);
        let inprog = crate::instance_catalog::MongoInstanceCatalog::probe_inprog(&client_guard);
        let killop = crate::instance_catalog::MongoInstanceCatalog::probe_killop(&client_guard);

        Some(Box::new(
            crate::instance_catalog::MongoInstanceCatalog::new_probed(
                Arc::clone(&self.client),
                cluster_monitor,
                inprog,
                killop,
            ),
        ))
    }

    fn execute(&self, req: &QueryRequest) -> Result<QueryResult, DbError> {
        if req.statement_timeout.is_some() {
            return Err(DbError::NotSupported(
                "MongoDB execute cannot enforce a requested statement timeout".to_string(),
            ));
        }
        self.cancelled.store(false, Ordering::SeqCst);

        if let Some(source) = req
            .execution_context
            .as_ref()
            .and_then(|ctx| ctx.source.as_ref())
        {
            if req.limit.is_some()
                && matches!(
                    source,
                    ExecutionSourceContext::InstanceMetricQuery { .. }
                        | ExecutionSourceContext::InstanceInspectorQuery { .. }
                )
            {
                return Err(DbError::NotSupported(
                    "MongoDB instance metric and inspector queries cannot enforce a requested row limit"
                        .to_string(),
                ));
            }

            match source {
                ExecutionSourceContext::InstanceMetricQuery { metric_id, .. } => {
                    let client = self.client.lock().map_err(|_| {
                        DbError::QueryFailed("mongo client mutex poisoned".to_string().into())
                    })?;
                    return crate::instance_catalog::dispatch_metric_series(&client, metric_id);
                }
                ExecutionSourceContext::InstanceInspectorQuery { metric_id } => {
                    let client = self.client.lock().map_err(|_| {
                        DbError::QueryFailed("mongo client mutex poisoned".to_string().into())
                    })?;
                    return crate::instance_catalog::dispatch_inspector_snapshot(
                        &client, metric_id,
                    );
                }
                _ => {}
            }
        }

        let query_id = Uuid::new_v4();
        let _active_query_guard = ActiveQueryGuard::activate(&self.active_query, query_id)?;

        let start = Instant::now();

        let sql_preview = dbflux_core::truncate_string_safe(&req.sql, 80);
        log::debug!(
            "[QUERY] Executing (id={}): {}",
            query_id,
            sql_preview.replace('\n', " ")
        );

        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        // A `db.`-shell buffer that parses as exactly one statement takes the
        // stage-1 path unchanged. `parse_query` itself is what tells the two
        // shapes apart: a genuine JS construct (`looks_like_javascript`) or
        // unparsed trailing content after the first statement (a second
        // `db.` call) both surface as `SCRIPT_UNSUPPORTED_MESSAGE` — the
        // exact signal that this buffer belongs to the multi-statement
        // script engine instead of a parse failure to report.
        match crate::query_parser::parse_query(&req.sql) {
            Ok(query) => {
                if req.read_only.is_required() {
                    ensure_operation_within_ceiling(&query.operation, effective_ceiling(req))?;

                    if let MongoOperation::Aggregate { pipeline } = &query.operation {
                        ensure_no_change_stream(pipeline)?;
                    }
                }

                let db_name = query
                    .database
                    .as_ref()
                    .or(req.database.as_ref())
                    .or(self.default_database.as_ref())
                    .ok_or_else(|| DbError::query_failed("No database specified".to_string()))?;

                let db = client.database(db_name);

                let mut budget = RowBudget::new(req.limit);
                let mut result =
                    execute_mongo_query(&client, &db, &query, self.cancelled.clone(), &mut budget)?;
                // Find and Aggregate spend the budget before their columns are
                // built. Collection listings have fixed columns, so they are cut
                // here. Counts, writes and command replies are not result rows.
                if operation_lists_collections(&query.operation) {
                    budget.retain(&mut result.rows);
                }
                let truncated = budget.dropped_rows();

                let query_time = start.elapsed();

                log::debug!(
                    "[QUERY] Completed in {:.2}ms, {} documents",
                    query_time.as_secs_f64() * 1000.0,
                    result.rows.len()
                );

                let mut qr = QueryResult::json(result.columns, result.rows, query_time);
                qr.affected_rows = result.affected_rows;
                qr.set_rows_truncated(truncated);
                Ok(qr)
            }
            Err(e) if e.to_string() == crate::query_parser::SCRIPT_UNSUPPORTED_MESSAGE => {
                self.execute_script(req, &client, start)
            }
            Err(e) => Err(e),
        }
    }

    fn cancel(&self, handle: &QueryHandle) -> Result<(), DbError> {
        let active = self
            .active_query
            .read()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        match *active {
            Some(id) if id == handle.id => {
                drop(active);
                self.cancelled.store(true, Ordering::SeqCst);
                log::info!("[CANCEL] MongoDB cancel requested for query {}", handle.id);
                Ok(())
            }
            Some(_) => Err(DbError::QueryFailed(
                "No matching active query to cancel".to_string().into(),
            )),
            None => {
                log::debug!(
                    "[CANCEL] Query {} already completed, cancel is a no-op",
                    handle.id
                );
                Ok(())
            }
        }
    }

    fn cancel_active(&self) -> Result<(), DbError> {
        self.cancelled.store(true, Ordering::SeqCst);

        let active = self
            .active_query
            .read()
            .map_err(|e| DbError::QueryFailed(format!("Lock error: {}", e).into()))?;

        match *active {
            Some(id) => {
                drop(active);
                log::info!("[CANCEL] MongoDB cancel requested for active query {}", id);
                Ok(())
            }
            None => {
                log::debug!("[CANCEL] No active MongoDB query to cancel");
                Ok(())
            }
        }
    }

    fn cancel_handle(&self) -> Arc<dyn QueryCancelHandle> {
        Arc::new(MongoCancelHandle {
            cancelled: self.cancelled.clone(),
        })
    }

    fn cleanup_after_cancel(&self) -> Result<(), DbError> {
        if !self.cancelled.load(Ordering::SeqCst) {
            return Ok(());
        }

        log::info!("[CLEANUP] MongoDB connection cleanup after cancel");
        self.cancelled.store(false, Ordering::SeqCst);
        Ok(())
    }

    fn schema_snapshot_authority(&self) -> dbflux_core::SchemaSnapshotAuthority {
        dbflux_core::SchemaSnapshotAuthority::EnumerationOnly
    }

    fn schema(&self) -> Result<SchemaSnapshot, DbError> {
        let databases = self.list_databases()?;
        log::debug!("[SCHEMA] Found {} databases", databases.len());

        Ok(SchemaSnapshot::document(DocumentSchema {
            databases,
            current_database: self.default_database.clone(),
            collections: Vec::new(),
        }))
    }

    fn list_databases(&self) -> Result<Vec<DatabaseInfo>, DbError> {
        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let db_names = client
            .list_database_names()
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;

        Ok(db_names
            .into_iter()
            .filter(|name| {
                self.schema_settings.show_system_databases
                    || (name != "admin" && name != "config" && name != "local")
            })
            .map(|name| {
                let is_current = self.default_database.as_ref() == Some(&name);
                DatabaseInfo { name, is_current }
            })
            .collect())
    }

    fn schema_for_database(&self, database: &str) -> Result<DbSchemaInfo, DbError> {
        log::debug!("[SCHEMA] Fetching schema for database: {}", database);

        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let db = client.database(database);

        let collection_names = db
            .list_collection_names()
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;

        log::info!(
            "[SCHEMA] Found {} collections in {}",
            collection_names.len(),
            database
        );

        // Map collections to TableInfo with stats and indexes
        let tables: Vec<TableInfo> = collection_names
            .into_iter()
            .map(|name| {
                let indexes = fetch_collection_indexes(&db, &name).map(IndexData::Document);
                TableInfo {
                    name,
                    schema: Some(database.to_string()),
                    columns: None,
                    indexes,
                    foreign_keys: None,
                    constraints: None,
                    sample_fields: None,
                    presentation: dbflux_core::CollectionPresentation::DataGrid,
                    child_items: None,
                    storage_hints: None,
                    pseudo_columns: Box::default(),
                }
            })
            .collect();

        Ok(DbSchemaInfo {
            name: database.to_string(),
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
        let client = self
            .client
            .lock()
            .map_err(|error| DbError::query_failed(format!("Lock error: {}", error)))?;

        match target.kind {
            SchemaObjectKind::Collection => {
                let database_name = target
                    .database
                    .as_deref()
                    .or(self.default_database.as_deref())
                    .ok_or_else(|| {
                        DbError::query_failed(
                            "MongoDB collection drop requires a target database".to_string(),
                        )
                    })?;

                let database = client.database(database_name);
                let collection_exists = database
                    .list_collection_names()
                    .run()
                    .map_err(|error| format_mongo_query_error(&error))?
                    .into_iter()
                    .any(|name| name == target.name);

                if !collection_exists {
                    return if if_exists {
                        Ok(())
                    } else {
                        Err(DbError::object_not_found(format!(
                            "Collection '{}.{}' was not found",
                            database_name, target.name
                        )))
                    };
                }

                database
                    .collection::<Document>(&target.name)
                    .drop()
                    .run()
                    .map_err(|error| format_mongo_query_error(&error))?;

                Ok(())
            }
            SchemaObjectKind::Database => {
                let database_exists = client
                    .list_database_names()
                    .run()
                    .map_err(|error| format_mongo_query_error(&error))?
                    .into_iter()
                    .any(|name| name == target.name);

                if !database_exists {
                    return if if_exists {
                        Ok(())
                    } else {
                        Err(DbError::object_not_found(format!(
                            "Database '{}' was not found",
                            target.name
                        )))
                    };
                }

                client
                    .database(&target.name)
                    .drop()
                    .run()
                    .map_err(|error| format_mongo_query_error(&error))?;

                Ok(())
            }
            unsupported_kind => Err(DbError::NotSupported(format!(
                "MongoDB drop_schema_object only supports collections and databases, got {:?}",
                unsupported_kind
            ))),
        }
    }

    fn table_details(
        &self,
        database: &str,
        _schema: Option<&str>,
        collection: &str,
    ) -> Result<TableInfo, DbError> {
        log::info!(
            "[SCHEMA] Fetching details for collection: {}.{}",
            database,
            collection
        );

        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let db = client.database(database);
        let indexes = fetch_collection_indexes(&db, collection).map(IndexData::Document);

        let sample_fields =
            sample_collection_fields(&db, collection, self.schema_settings.schema_sample_size);

        Ok(TableInfo {
            name: collection.to_string(),
            schema: Some(database.to_string()),
            columns: None,
            indexes,
            foreign_keys: None,
            constraints: None,
            sample_fields: Some(sample_fields),
            presentation: dbflux_core::CollectionPresentation::DataGrid,
            child_items: None,
            storage_hints: None,
            pseudo_columns: Box::default(),
        })
    }

    fn describe_table(&self, request: &DescribeRequest) -> Result<QueryResult, DbError> {
        let start = Instant::now();

        let database = request
            .table
            .schema
            .as_deref()
            .or(self.default_database.as_deref())
            .ok_or_else(|| DbError::query_failed("No database specified".to_string()))?;

        let details = self.table_details(database, None, &request.table.name)?;

        let index_lookup = details
            .indexes
            .as_ref()
            .and_then(|indexes| match indexes {
                IndexData::Document(indexes) => Some(build_document_index_lookup(indexes)),
                IndexData::Relational(_) => None,
            })
            .unwrap_or_default();

        let mut flattened_fields = Vec::new();
        if let Some(fields) = details.sample_fields.as_ref() {
            flatten_field_infos(fields, None, &mut flattened_fields);
        }

        let rows = flattened_fields
            .into_iter()
            .map(|field| {
                let index_names = index_lookup.get(&field.name).cloned().unwrap_or_default();

                vec![
                    Value::Text(field.name),
                    Value::Text(field.common_type),
                    field
                        .occurrence_rate
                        .map(|rate| Value::Float(rate as f64))
                        .unwrap_or(Value::Null),
                    Value::Bool(!index_names.is_empty()),
                    if index_names.is_empty() {
                        Value::Null
                    } else {
                        Value::Text(index_names.join(", "))
                    },
                    Value::Int(field.nested_field_count as i64),
                ]
            })
            .collect();

        Ok(QueryResult::table(
            schema_listing_columns(),
            rows,
            None,
            start.elapsed(),
        ))
    }

    fn view_details(
        &self,
        database: &str,
        _schema: Option<&str>,
        view: &str,
    ) -> Result<ViewInfo, DbError> {
        Ok(ViewInfo {
            name: view.to_string(),
            schema: Some(database.to_string()),
        })
    }

    fn kind(&self) -> DbKind {
        DbKind::MongoDB
    }

    fn schema_loading_strategy(&self) -> SchemaLoadingStrategy {
        SchemaLoadingStrategy::LazyPerDatabase
    }

    fn update_document(&self, update: &DocumentUpdate) -> Result<CrudResult, DbError> {
        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let db_name = update
            .database
            .as_ref()
            .or(self.default_database.as_ref())
            .ok_or_else(|| DbError::query_failed("No database specified".to_string()))?;

        let db = client.database(db_name);
        let collection = db.collection::<Document>(&update.collection);

        let filter = json_to_bson_doc(&update.filter.filter)?;
        let update_doc = json_to_bson_doc(&update.update)?;

        let mut options = mongodb::options::UpdateOptions::default();
        options.upsert = Some(update.upsert);

        let result = if update.many {
            collection
                .update_many(filter, update_doc)
                .with_options(options)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?
        } else {
            collection
                .update_one(filter, update_doc)
                .with_options(options)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?
        };

        let affected = result.modified_count + result.upserted_id.map(|_| 1).unwrap_or(0);

        Ok(CrudResult::new(affected, None))
    }

    // The `docs.len() == 1` guard inside this function ensures `next()` is always Some.
    #[allow(clippy::unwrap_used)]
    fn insert_document(&self, insert: &DocumentInsert) -> Result<CrudResult, DbError> {
        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let db_name = insert
            .database
            .as_ref()
            .or(self.default_database.as_ref())
            .ok_or_else(|| DbError::query_failed("No database specified".to_string()))?;

        let db = client.database(db_name);
        let collection = db.collection::<Document>(&insert.collection);

        if insert.documents.is_empty() {
            return Ok(CrudResult::empty());
        }

        let docs: Vec<Document> = insert
            .documents
            .iter()
            .map(json_to_bson_doc)
            .collect::<Result<Vec<_>, _>>()?;

        if docs.len() == 1 {
            let result = collection
                .insert_one(docs.into_iter().next().unwrap())
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let inserted_id = bson_to_value(&Bson::ObjectId(
                result.inserted_id.as_object_id().unwrap_or_default(),
            ));

            Ok(CrudResult::new(1, Some(vec![inserted_id])))
        } else {
            let result = collection
                .insert_many(docs)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            Ok(CrudResult::new(result.inserted_ids.len() as u64, None))
        }
    }

    fn delete_document(&self, delete: &DocumentDelete) -> Result<CrudResult, DbError> {
        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let db_name = delete
            .database
            .as_ref()
            .or(self.default_database.as_ref())
            .ok_or_else(|| DbError::query_failed("No database specified".to_string()))?;

        let db = client.database(db_name);
        let collection = db.collection::<Document>(&delete.collection);

        let filter = json_to_bson_doc(&delete.filter.filter)?;

        let result = if delete.many {
            collection
                .delete_many(filter)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?
        } else {
            collection
                .delete_one(filter)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?
        };

        Ok(CrudResult::new(result.deleted_count, None))
    }

    fn browse_collection(&self, request: &CollectionBrowseRequest) -> Result<QueryResult, DbError> {
        let start = Instant::now();

        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let db_name = request.collection.database.as_str();
        let db = client.database(db_name);

        let filter = mongo_filter_document_from_request(
            request.filter.as_ref(),
            request.semantic_filter.as_ref(),
        )?;

        let collection = db.collection::<Document>(&request.collection.name);

        let projection = request
            .projection
            .as_ref()
            .map(json_to_bson_doc)
            .transpose()?
            .filter(|projection| !projection.is_empty());
        let sort = request
            .sort
            .as_ref()
            .map(json_to_bson_doc)
            .transpose()?
            .filter(|sort| !sort.is_empty());

        let cursor = collection
            .find(filter)
            .skip(request.pagination.offset())
            .limit(request.pagination.limit() as i64)
            .optional(projection, |find, projection| find.projection(projection))
            .optional(sort, |find, sort| find.sort(sort))
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;

        let docs = collect_cursor_documents(cursor, &self.cancelled, None)?;

        let internal = documents_to_result(docs)?;
        let query_time = start.elapsed();

        log::debug!(
            "[BROWSE] Collection {}.{}: {} documents in {:.2}ms",
            db_name,
            request.collection.name,
            internal.rows.len(),
            query_time.as_secs_f64() * 1000.0,
        );

        let mut qr = QueryResult::json(internal.columns, internal.rows, query_time);
        qr.affected_rows = internal.affected_rows;
        Ok(qr)
    }

    fn count_collection(&self, request: &CollectionCountRequest) -> Result<u64, DbError> {
        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let db_name = request.collection.database.as_str();
        let db = client.database(db_name);
        let collection = db.collection::<Document>(&request.collection.name);

        let filter = mongo_filter_document_from_request(
            request.filter.as_ref(),
            request.semantic_filter.as_ref(),
        )?;

        let count = collection
            .count_documents(filter)
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;

        Ok(count)
    }

    fn document_features(&self) -> DocumentFeatures {
        DocumentFeatures::QUERY_SLOTS
            | DocumentFeatures::FIELD_PATCH
            | DocumentFeatures::AGGREGATE
            | DocumentFeatures::VISUAL_BUILDER
    }

    fn document_query_codec(&self) -> Option<&dyn dbflux_core::DocumentQueryCodec> {
        static CODEC: crate::document_codec::MongoDocumentCodec =
            crate::document_codec::MongoDocumentCodec;
        Some(&CODEC)
    }

    fn estimate_collection_count(
        &self,
        request: &CollectionCountRequest,
    ) -> Result<CollectionCountEstimate, DbError> {
        let unfiltered = request
            .filter
            .as_ref()
            .is_none_or(|filter| filter.as_object().is_some_and(serde_json::Map::is_empty))
            && request.semantic_filter.is_none();

        if !unfiltered {
            return Connection::count_collection(self, request)
                .map(|count| CollectionCountEstimate { count, exact: true });
        }

        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let count = client
            .database(&request.collection.database)
            .collection::<Document>(&request.collection.name)
            .estimated_document_count()
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;

        Ok(CollectionCountEstimate {
            count,
            exact: false,
        })
    }

    fn sample_collection_schema(
        &self,
        request: &CollectionSchemaRequest,
    ) -> Result<CollectionSchemaSample, DbError> {
        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let collection = client
            .database(&request.collection.database)
            .collection::<Document>(&request.collection.name);

        let filter = request.filter.as_ref().map(json_to_bson_doc).transpose()?;
        let unfiltered = filter.as_ref().is_none_or(Document::is_empty);

        let pipeline = crate::document_ops::sample_pipeline(filter, request.sample_size);
        let cursor = collection
            .aggregate(pipeline)
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;
        let documents = collect_cursor_documents(cursor, &self.cancelled, None)?;

        let mut accumulator = SchemaSampleAccumulator::new();
        for document in &documents {
            accumulator
                .observe_document(crate::document_ops::sampled_fields(document, bson_to_value));
        }

        let total_documents = if unfiltered {
            match collection.estimated_document_count().run() {
                Ok(count) => Some(count),
                Err(error) => {
                    log::warn!(
                        "[SCHEMA] Estimated count failed for {}: {}",
                        request.collection.qualified_name(),
                        error
                    );
                    None
                }
            }
        } else {
            None
        };

        Ok(accumulator.finish(total_documents))
    }

    fn aggregate_collection(
        &self,
        request: &CollectionAggregateRequest,
    ) -> Result<QueryResult, DbError> {
        let start = Instant::now();
        let limit = request.limit as usize;
        let pipeline = crate::document_ops::limited_aggregate_pipeline(
            request
                .pipeline
                .iter()
                .map(json_to_bson_doc)
                .collect::<Result<Vec<_>, _>>()?,
            request.limit,
        );

        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let cursor = client
            .database(&request.collection.database)
            .collection::<Document>(&request.collection.name)
            .aggregate(pipeline)
            .allow_disk_use(request.allow_disk_use)
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;
        let mut documents = collect_cursor_documents(cursor, &self.cancelled, None)?;

        let truncated = documents.len() > limit;
        documents.truncate(limit);

        let internal = documents_to_result(documents)?;
        let mut result = QueryResult::json(internal.columns, internal.rows, start.elapsed());
        result.set_rows_truncated(truncated);

        log::debug!(
            "[AGGREGATE] Collection {}: {} documents in {:.2}ms",
            request.collection.qualified_name(),
            result.rows.len(),
            result.execution_time.as_secs_f64() * 1000.0,
        );

        Ok(result)
    }

    fn patch_document(&self, request: &DocumentPatchRequest) -> Result<CrudResult, DbError> {
        let filter = crate::document_ops::identity_filter(&request.identity)?;

        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let collection = client
            .database(&request.collection.database)
            .collection::<Document>(&request.collection.name);

        // The server copy tells each edited value which BSON type to keep.
        let current = collection
            .find_one(filter.clone())
            .run()
            .map_err(|e| format_mongo_query_error(&e))?
            .ok_or_else(|| DbError::query_failed("The document no longer exists".to_string()))?;

        let update = crate::document_ops::patch_update_document(&request.patch, Some(&current))?;

        let result = collection
            .update_one(filter, update)
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;

        if result.matched_count == 0 {
            return Err(DbError::query_failed(
                "The document no longer exists".to_string(),
            ));
        }

        Ok(CrudResult::new(result.modified_count, None))
    }

    fn replace_document(&self, request: &DocumentReplaceRequest) -> Result<CrudResult, DbError> {
        let filter = crate::document_ops::identity_filter(&request.identity)?;

        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let collection = client
            .database(&request.collection.database)
            .collection::<Document>(&request.collection.name);

        // The server copy tells each field of the replacement which BSON type
        // to keep.
        let current = collection
            .find_one(filter.clone())
            .run()
            .map_err(|e| format_mongo_query_error(&e))?
            .ok_or_else(|| DbError::query_failed("The document no longer exists".to_string()))?;

        let replacement = crate::document_ops::replacement_document(
            &request.document,
            &request.identity,
            Some(&current),
        )?;

        let result = collection
            .replace_one(filter, replacement)
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;

        if result.matched_count == 0 {
            return Err(DbError::query_failed(
                "The document no longer exists".to_string(),
            ));
        }

        Ok(CrudResult::new(result.modified_count, None))
    }

    fn fetch_document(&self, request: &DocumentFetchRequest) -> Result<Option<Value>, DbError> {
        let filter = crate::document_ops::identity_filter(&request.identity)?;

        let client = self
            .client
            .lock()
            .map_err(|e| DbError::query_failed(format!("Lock error: {}", e)))?;

        let document = client
            .database(&request.collection.database)
            .collection::<Document>(&request.collection.name)
            .find_one(filter)
            .run()
            .map_err(|e| format_mongo_query_error(&e))?;

        Ok(document.map(|document| bson_to_value(&Bson::Document(document))))
    }

    fn language_service(&self) -> &dyn LanguageService {
        &MongoLanguageService
    }

    fn dialect(&self) -> &dyn SqlDialect {
        &MongoDialect
    }

    fn query_generator(&self) -> Option<&dyn QueryGenerator> {
        static GENERATOR: crate::query_generator::MongoShellGenerator =
            crate::query_generator::MongoShellGenerator;
        Some(&GENERATOR)
    }

    fn plan_semantic_request(&self, request: &SemanticRequest) -> Result<SemanticPlan, DbError> {
        plan_mongo_semantic_request(request)
    }

    fn build_truncate_sql(&self, _table: &str) -> Result<String, DbError> {
        // MongoDB doesn't use SQL - this is for SQL-based drivers
        Ok("TRUNCATE TABLE table".to_string())
    }

    fn build_drop_index_sql(
        &self,
        _index_name: &str,
        _table_name: Option<&str>,
        _if_exists: bool,
    ) -> Result<String, DbError> {
        // MongoDB doesn't use SQL - this is for SQL-based drivers
        Ok("DROP INDEX index_name".to_string())
    }

    fn version_query(&self) -> Result<&'static str, DbError> {
        // MongoDB uses db.version() shell command, not SQL
        Ok("db.version()")
    }

    fn supports_transactional_ddl(&self) -> bool {
        false
    }
}

impl DocumentConnection for MongoConnection {}

impl ConnectionExt for MongoConnection {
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

/// Stub dialect for MongoDB. SQL generation is not used for document databases.
struct MongoDialect;

impl SqlDialect for MongoDialect {
    fn quote_identifier(&self, name: &str) -> String {
        name.to_string()
    }

    fn qualified_table(&self, database: Option<&str>, collection: &str) -> String {
        match database {
            Some(db) => format!("{}.{}", db, collection),
            None => collection.to_string(),
        }
    }

    fn value_to_literal(&self, value: &Value) -> String {
        match value {
            Value::Null => "null".to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Int(i) => i.to_string(),
            Value::Float(f) => f.to_string(),
            Value::Text(s) => format!("\"{}\"", s.replace('\"', "\\\"")),
            Value::Bytes(b) => format!("BinData(0, \"{}\")", base64_encode(b)),
            Value::Json(j) => j.clone(),
            Value::Decimal(d) => d.clone(),
            Value::DateTime(dt) => format!("ISODate(\"{}\")", dt.to_rfc3339()),
            Value::Date(d) => format!("ISODate(\"{}T00:00:00Z\")", d),
            Value::Time(t) => format!("\"{}\"", t),
            Value::Array(arr) => {
                let items: Vec<String> = arr.iter().map(|v| self.value_to_literal(v)).collect();
                format!("[{}]", items.join(", "))
            }
            Value::Document(doc) => {
                let pairs: Vec<String> = doc
                    .iter()
                    .map(|(k, v)| format!("\"{}\": {}", k, self.value_to_literal(v)))
                    .collect();
                format!("{{{}}}", pairs.join(", "))
            }
            Value::ObjectId(oid) => format!("ObjectId(\"{}\")", oid),
            Value::Unsupported(type_name) => format!("\"UNSUPPORTED<{}>\"", type_name),
        }
    }

    fn escape_string(&self, s: &str) -> String {
        s.replace('\\', "\\\\").replace('\"', "\\\"")
    }

    fn placeholder_style(&self) -> PlaceholderStyle {
        PlaceholderStyle::QuestionMark
    }
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

pub struct MongoQuery {
    pub database: Option<String>,
    /// `None` for database-level commands (`db.getName()`, `db.stats()`, etc.).
    pub collection: Option<String>,
    pub operation: MongoOperation,
}

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum MongoOperation {
    Find {
        filter: Document,
        projection: Option<Document>,
        sort: Option<Document>,
        limit: Option<i64>,
        skip: Option<u64>,
    },
    Aggregate {
        pipeline: Vec<Document>,
    },
    Count {
        filter: Document,
    },
    InsertOne {
        document: Document,
    },
    InsertMany {
        documents: Vec<Document>,
    },
    UpdateOne {
        filter: Document,
        update: UpdateModifications,
        upsert: bool,
    },
    UpdateMany {
        filter: Document,
        update: UpdateModifications,
        upsert: bool,
    },
    DeleteOne {
        filter: Document,
    },
    DeleteMany {
        filter: Document,
    },
    ReplaceOne {
        filter: Document,
        replacement: Document,
        upsert: bool,
    },
    Drop,

    // -- Database-level operations (db.method()) --
    GetName,
    GetCollectionNames,
    GetCollectionInfos,
    DbStats,
    ServerStatus,
    CreateCollection {
        name: String,
    },
    DropDatabase,
    RunCommand {
        command: Document,
    },
    AdminCommand {
        command: Document,
    },
    Version,
    HostInfo,
    CurrentOp,
}

pub fn json_to_bson_doc(val: &serde_json::Value) -> Result<Document, DbError> {
    let bson = json_to_bson(val)?;
    match bson {
        Bson::Document(doc) => Ok(doc),
        _ => Err(DbError::query_failed("Expected BSON document".to_string())),
    }
}

pub fn json_array_to_bson_docs(val: &serde_json::Value) -> Result<Vec<Document>, DbError> {
    let arr = val
        .as_array()
        .ok_or_else(|| DbError::query_failed("Expected array".to_string()))?;

    arr.iter().map(json_to_bson_doc).collect()
}

/// Convert the update argument of `updateOne`/`updateMany`, which is either an
/// update document or an aggregation pipeline (MongoDB 4.2+). `method` names the
/// call in error messages.
pub fn json_to_update_modifications(
    val: &serde_json::Value,
    method: &str,
) -> Result<UpdateModifications, DbError> {
    match val {
        serde_json::Value::Object(_) => json_to_bson_doc(val).map(UpdateModifications::Document),
        serde_json::Value::Array(stages) if stages.is_empty() => Err(DbError::query_failed(
            format!("{method} requires at least one stage in the update pipeline"),
        )),
        serde_json::Value::Array(_) => {
            json_array_to_bson_docs(val).map(UpdateModifications::Pipeline)
        }
        _ => Err(DbError::query_failed(format!(
            "{method} requires an update document or pipeline"
        ))),
    }
}

fn json_to_bson(val: &serde_json::Value) -> Result<Bson, DbError> {
    json_to_bson_in(val, false)
}

/// Whether a value stored under `key` is an `_id`, where a 24-character hex
/// string is read as an ObjectId. Operators (`$in`, `$eq`, ...) inherit the
/// context of the key they sit under.
fn is_id_context(key: &str, parent_is_id: bool) -> bool {
    key == "_id" || key.ends_with("._id") || (parent_is_id && key.starts_with('$'))
}

/// Converts JSON to BSON. A 24-character hex string becomes an ObjectId only
/// in an `_id` context; anywhere else it stays a string, and an ObjectId is
/// written explicitly as `ObjectId("...")` or `{"$oid": "..."}`.
fn json_to_bson_in(val: &serde_json::Value, is_id: bool) -> Result<Bson, DbError> {
    match val {
        serde_json::Value::Null => Ok(Bson::Null),
        serde_json::Value::Bool(b) => Ok(Bson::Boolean(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Bson::Int64(i))
            } else if let Some(f) = n.as_f64() {
                Ok(Bson::Double(f))
            } else {
                Err(DbError::query_failed("Invalid number".to_string()))
            }
        }
        serde_json::Value::String(s) => {
            if is_id
                && s.len() == 24
                && s.chars().all(|c| c.is_ascii_hexdigit())
                && let Ok(oid) = bson::oid::ObjectId::parse_str(s)
            {
                return Ok(Bson::ObjectId(oid));
            }
            Ok(Bson::String(s.clone()))
        }
        serde_json::Value::Array(arr) => {
            let bson_arr: Result<Vec<Bson>, _> = arr
                .iter()
                .map(|item| json_to_bson_in(item, is_id))
                .collect();
            Ok(Bson::Array(bson_arr?))
        }
        serde_json::Value::Object(obj) => {
            // Check for special BSON types like {"$oid": "..."}, {"$date": ...}
            if let Some(oid_val) = obj.get("$oid")
                && let Some(oid_str) = oid_val.as_str()
            {
                let oid = bson::oid::ObjectId::parse_str(oid_str)
                    .map_err(|e| DbError::query_failed(format!("Invalid ObjectId: {}", e)))?;
                return Ok(Bson::ObjectId(oid));
            }

            if obj.len() == 1
                && let Some(date_value) = obj.get("$date")
                && let Some(date_text) = date_value.as_str()
            {
                let date = chrono::DateTime::parse_from_rfc3339(date_text)
                    .map_err(|e| DbError::query_failed(format!("Invalid date: {}", e)))?;
                return Ok(Bson::DateTime(bson::DateTime::from_millis(
                    date.timestamp_millis(),
                )));
            }

            let mut doc = Document::new();
            for (k, v) in obj {
                doc.insert(k.clone(), json_to_bson_in(v, is_id_context(k, is_id))?);
            }
            Ok(Bson::Document(doc))
        }
    }
}

struct QueryResultInternal {
    columns: Vec<ColumnMeta>,
    rows: Vec<Row>,
    affected_rows: Option<u64>,
}

/// The `QueryRequest::limit` budget, spent once across every result set a
/// request produces.
struct RowBudget {
    remaining: Option<usize>,
    dropped_rows: bool,
}

impl RowBudget {
    fn new(limit: Option<u32>) -> Self {
        Self {
            remaining: limit.map(|limit| limit as usize),
            dropped_rows: false,
        }
    }

    /// Charges `available` rows against the budget and returns how many of
    /// them to keep and whether any were dropped.
    fn admit(&mut self, available: usize) -> (usize, bool) {
        let Some(remaining) = self.remaining.as_mut() else {
            return (available, false);
        };
        let kept = available.min(*remaining);
        *remaining -= kept;
        let truncated = kept < available;
        self.dropped_rows |= truncated;
        (kept, truncated)
    }

    /// Whether any `admit` or `retain` call on this budget dropped rows.
    fn dropped_rows(&self) -> bool {
        self.dropped_rows
    }

    /// How many documents to pull from a cursor: one past the remaining
    /// budget, so `retain` can tell a dropped row from an exact fit.
    fn collect_cap(&self) -> Option<usize> {
        self.remaining.map(|remaining| remaining.saturating_add(1))
    }

    /// Keeps the rows the budget still allows and reports whether any were dropped.
    fn retain<T>(&mut self, rows: &mut Vec<T>) -> bool {
        let (kept, truncated) = self.admit(rows.len());
        rows.truncate(kept);
        truncated
    }
}

/// Converts the documents of a Find or Aggregate cursor, keeping only those
/// the budget allows.
fn bounded_documents_to_result(
    documents: Vec<Document>,
    budget: &mut RowBudget,
) -> Result<QueryResultInternal, DbError> {
    // Cut before conversion: the columns are the union of every converted
    // document's keys, so a dropped document must not reach it.
    let mut documents = documents;
    budget.retain(&mut documents);
    documents_to_result(documents)
}

/// Only document reads and collection listings produce result rows, so only
/// they spend the budget in a script, as in the single-statement path.
fn script_method_returns_rows(method: &str) -> bool {
    matches!(
        dbflux_core::ScriptMethod::from_js_name(method),
        Some(
            dbflux_core::ScriptMethod::FindDocuments
                | dbflux_core::ScriptMethod::AggregateDocuments
                | dbflux_core::ScriptMethod::ListContainers
        )
    )
}

fn operation_lists_collections(operation: &MongoOperation) -> bool {
    matches!(
        operation,
        MongoOperation::GetCollectionNames | MongoOperation::GetCollectionInfos
    )
}

fn collect_cursor_documents(
    cursor: mongodb::sync::Cursor<Document>,
    cancelled: &Arc<AtomicBool>,
    cap: Option<usize>,
) -> Result<Vec<Document>, DbError> {
    let mut documents = Vec::new();
    if cap == Some(0) {
        return Ok(documents);
    }
    for result in cursor {
        if cancelled.load(Ordering::SeqCst) {
            log::info!("[QUERY] MongoDB query cancelled during cursor iteration");
            return Err(DbError::Cancelled);
        }
        let doc = result.map_err(|e| format_mongo_query_error(&e))?;
        documents.push(doc);
        if cap.is_some_and(|cap| documents.len() >= cap) {
            break;
        }
    }
    Ok(documents)
}

#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn execute_mongo_query(
    client: &Client,
    db: &Database,
    query: &MongoQuery,
    cancelled: Arc<AtomicBool>,
    budget: &mut RowBudget,
) -> Result<QueryResultInternal, DbError> {
    if query.collection.is_none() {
        return execute_db_operation(client, db, &query.operation);
    }

    let collection_name = query.collection.as_deref().unwrap_or_default();
    let collection = db.collection::<Document>(collection_name);

    match &query.operation {
        MongoOperation::Find {
            filter,
            projection,
            sort,
            limit,
            skip,
        } => {
            let mut find_options = mongodb::options::FindOptions::default();
            find_options.projection = projection.clone();
            find_options.sort = sort.clone();
            find_options.limit = *limit;
            find_options.skip = *skip;

            let cursor = collection
                .find(filter.clone())
                .with_options(find_options)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let documents = collect_cursor_documents(cursor, &cancelled, budget.collect_cap())?;

            bounded_documents_to_result(documents, budget)
        }

        MongoOperation::Aggregate { pipeline } => {
            let cursor = collection
                .aggregate(pipeline.clone())
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let documents = collect_cursor_documents(cursor, &cancelled, budget.collect_cap())?;

            bounded_documents_to_result(documents, budget)
        }

        MongoOperation::Count { filter } => {
            let count = collection
                .count_documents(filter.clone())
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "count".to_string(),
                    type_name: "Int64".to_string(),
                    kind: ColumnKind::Integer,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![Value::Int(count as i64)]],
                affected_rows: None,
            })
        }

        MongoOperation::InsertOne { document } => {
            let result = collection
                .insert_one(document.clone())
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let inserted_id = bson_to_value(&result.inserted_id);

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "insertedId".to_string(),
                    type_name: "ObjectId".to_string(),
                    kind: ColumnKind::Unknown,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![inserted_id]],
                affected_rows: Some(1),
            })
        }

        MongoOperation::InsertMany { documents } => {
            let result = collection
                .insert_many(documents.clone())
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let count = result.inserted_ids.len() as u64;

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "insertedCount".to_string(),
                    type_name: "Int64".to_string(),
                    kind: ColumnKind::Integer,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![Value::Int(count as i64)]],
                affected_rows: Some(count),
            })
        }

        MongoOperation::UpdateOne {
            filter,
            update,
            upsert,
        } => {
            let mut options = mongodb::options::UpdateOptions::default();
            options.upsert = Some(*upsert);

            let result = collection
                .update_one(filter.clone(), update.clone())
                .with_options(options)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let matched = result.matched_count;
            let modified = result.modified_count;
            let upserted = result.upserted_id.is_some();

            Ok(QueryResultInternal {
                columns: vec![
                    ColumnMeta {
                        name: "matchedCount".to_string(),
                        type_name: "Int64".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    },
                    ColumnMeta {
                        name: "modifiedCount".to_string(),
                        type_name: "Int64".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    },
                    ColumnMeta {
                        name: "upserted".to_string(),
                        type_name: "Bool".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    },
                ],
                rows: vec![vec![
                    Value::Int(matched as i64),
                    Value::Int(modified as i64),
                    Value::Bool(upserted),
                ]],
                affected_rows: Some(modified + if upserted { 1 } else { 0 }),
            })
        }

        MongoOperation::UpdateMany {
            filter,
            update,
            upsert,
        } => {
            let mut options = mongodb::options::UpdateOptions::default();
            options.upsert = Some(*upsert);

            let result = collection
                .update_many(filter.clone(), update.clone())
                .with_options(options)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let matched = result.matched_count;
            let modified = result.modified_count;
            let upserted = result.upserted_id.is_some();

            Ok(QueryResultInternal {
                columns: vec![
                    ColumnMeta {
                        name: "matchedCount".to_string(),
                        type_name: "Int64".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    },
                    ColumnMeta {
                        name: "modifiedCount".to_string(),
                        type_name: "Int64".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    },
                    ColumnMeta {
                        name: "upserted".to_string(),
                        type_name: "Bool".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    },
                ],
                rows: vec![vec![
                    Value::Int(matched as i64),
                    Value::Int(modified as i64),
                    Value::Bool(upserted),
                ]],
                affected_rows: Some(modified + if upserted { 1 } else { 0 }),
            })
        }

        MongoOperation::DeleteOne { filter } => {
            let result = collection
                .delete_one(filter.clone())
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let deleted = result.deleted_count;

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "deletedCount".to_string(),
                    type_name: "Int64".to_string(),
                    kind: ColumnKind::Integer,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![Value::Int(deleted as i64)]],
                affected_rows: Some(deleted),
            })
        }

        MongoOperation::DeleteMany { filter } => {
            let result = collection
                .delete_many(filter.clone())
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let deleted = result.deleted_count;

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "deletedCount".to_string(),
                    type_name: "Int64".to_string(),
                    kind: ColumnKind::Integer,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![Value::Int(deleted as i64)]],
                affected_rows: Some(deleted),
            })
        }

        MongoOperation::ReplaceOne {
            filter,
            replacement,
            upsert,
        } => {
            let mut options = mongodb::options::ReplaceOptions::default();
            options.upsert = Some(*upsert);

            let result = collection
                .replace_one(filter.clone(), replacement.clone())
                .with_options(options)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let matched = result.matched_count;
            let modified = result.modified_count;
            let upserted = result.upserted_id.is_some();

            Ok(QueryResultInternal {
                columns: vec![
                    ColumnMeta {
                        name: "matchedCount".to_string(),
                        type_name: "Int64".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    },
                    ColumnMeta {
                        name: "modifiedCount".to_string(),
                        type_name: "Int64".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    },
                    ColumnMeta {
                        name: "upserted".to_string(),
                        type_name: "Bool".to_string(),
                        kind: ColumnKind::Integer,
                        nullable: false,
                        is_primary_key: false,
                    },
                ],
                rows: vec![vec![
                    Value::Int(matched as i64),
                    Value::Int(modified as i64),
                    Value::Bool(upserted),
                ]],
                affected_rows: Some(modified + if upserted { 1 } else { 0 }),
            })
        }

        MongoOperation::Drop => {
            collection
                .drop()
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "result".to_string(),
                    type_name: "Text".to_string(),
                    kind: ColumnKind::Text,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![Value::Text("Collection dropped".to_string())]],
                affected_rows: None,
            })
        }

        MongoOperation::GetName
        | MongoOperation::GetCollectionNames
        | MongoOperation::GetCollectionInfos
        | MongoOperation::DbStats
        | MongoOperation::ServerStatus
        | MongoOperation::CreateCollection { .. }
        | MongoOperation::DropDatabase
        | MongoOperation::RunCommand { .. }
        | MongoOperation::AdminCommand { .. }
        | MongoOperation::Version
        | MongoOperation::HostInfo
        | MongoOperation::CurrentOp => {
            unreachable!("db-level ops handled before collection dispatch")
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn execute_db_operation(
    client: &Client,
    db: &Database,
    operation: &MongoOperation,
) -> Result<QueryResultInternal, DbError> {
    match operation {
        MongoOperation::GetName => {
            let name = db.name().to_string();
            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "name".to_string(),
                    type_name: "Text".to_string(),
                    kind: ColumnKind::Text,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![Value::Text(name)]],
                affected_rows: None,
            })
        }

        MongoOperation::GetCollectionNames => {
            let names = db
                .list_collection_names()
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let rows = names.into_iter().map(|n| vec![Value::Text(n)]).collect();

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "collection".to_string(),
                    type_name: "Text".to_string(),
                    kind: ColumnKind::Text,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows,
                affected_rows: None,
            })
        }

        MongoOperation::GetCollectionInfos => {
            let cursor = db
                .list_collections()
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let specs: Vec<mongodb::results::CollectionSpecification> = cursor
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| format_mongo_query_error(&e))?;

            let documents: Vec<Document> = specs
                .into_iter()
                .map(|spec| {
                    let mut doc = Document::new();
                    doc.insert("name", spec.name);
                    doc.insert("type", format!("{:?}", spec.collection_type));
                    if let Ok(bson) = bson::serialize_to_bson(&spec.options) {
                        doc.insert("options", bson);
                    }
                    doc
                })
                .collect();

            documents_to_result(documents)
        }

        MongoOperation::DbStats => {
            let result = db
                .run_command(doc! { "dbStats": 1 })
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            documents_to_result(vec![result])
        }

        MongoOperation::ServerStatus => {
            let result = db
                .run_command(doc! { "serverStatus": 1 })
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            documents_to_result(vec![result])
        }

        MongoOperation::CreateCollection { name } => {
            db.create_collection(name)
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "result".to_string(),
                    type_name: "Text".to_string(),
                    kind: ColumnKind::Text,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![Value::Text(format!("Collection '{}' created", name))]],
                affected_rows: None,
            })
        }

        MongoOperation::DropDatabase => {
            db.drop().run().map_err(|e| format_mongo_query_error(&e))?;

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "result".to_string(),
                    type_name: "Text".to_string(),
                    kind: ColumnKind::Text,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![Value::Text("Database dropped".to_string())]],
                affected_rows: None,
            })
        }

        MongoOperation::RunCommand { command } => {
            let result = db
                .run_command(command.clone())
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            documents_to_result(vec![result])
        }

        MongoOperation::AdminCommand { command } => {
            let admin_db = client.database("admin");
            let result = admin_db
                .run_command(command.clone())
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            documents_to_result(vec![result])
        }

        MongoOperation::Version => {
            let result = db
                .run_command(doc! { "buildInfo": 1 })
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            let version = result.get_str("version").unwrap_or("unknown").to_string();

            Ok(QueryResultInternal {
                columns: vec![ColumnMeta {
                    name: "version".to_string(),
                    type_name: "Text".to_string(),
                    kind: ColumnKind::Text,
                    nullable: false,
                    is_primary_key: false,
                }],
                rows: vec![vec![Value::Text(version)]],
                affected_rows: None,
            })
        }

        MongoOperation::HostInfo => {
            let result = db
                .run_command(doc! { "hostInfo": 1 })
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            documents_to_result(vec![result])
        }

        MongoOperation::CurrentOp => {
            let result = db
                .run_command(doc! { "currentOp": 1 })
                .run()
                .map_err(|e| format_mongo_query_error(&e))?;

            documents_to_result(vec![result])
        }

        _ => Err(DbError::query_failed(
            "Operation requires a collection target".to_string(),
        )),
    }
}

/// Map a single BSON value to a `ColumnKind`. Returns `Unknown` for types
/// that have no useful chart representation (arrays, documents, object IDs, etc.).
///
/// `Bson::DateTime` maps to `ColumnKind::Timestamp` because `bson_to_value`
/// converts it to `Value::DateTime`, which the chart engine extracts as epoch-ms.
/// `Bson::Timestamp` is an oplog logical clock emitted as `Value::Text`; it
/// carries no wall-clock meaning and remains `Unknown`.
fn bson_to_column_kind(value: &Bson) -> ColumnKind {
    match value {
        Bson::Int32(_) | Bson::Int64(_) => ColumnKind::Integer,
        Bson::Double(_) | Bson::Decimal128(_) => ColumnKind::Float,
        // Value::Bool plots as 0/1 in the chart engine (like MSSQL BIT).
        Bson::Boolean(_) => ColumnKind::Integer,
        // Bson::DateTime is converted to Value::DateTime by bson_to_value and
        // can now be plotted on a time axis as epoch-ms.
        Bson::DateTime(_) => ColumnKind::Timestamp,
        // Bson::Timestamp is an oplog logical clock, not a wall-clock instant.
        // bson_to_value renders it as Value::Text("Timestamp(t, i)"), which is
        // not plottable on a time axis.
        Bson::Timestamp(_) => ColumnKind::Unknown,
        Bson::String(_) => ColumnKind::Text,
        _ => ColumnKind::Unknown,
    }
}

/// Infer the `ColumnKind` for `field` by scanning `documents` for the first
/// value that maps to a known kind, skipping Unknown-mapping values.
fn infer_document_field_kind(documents: &[Document], field: &str) -> ColumnKind {
    for doc in documents {
        if let Some(value) = doc.get(field) {
            let kind = bson_to_column_kind(value);
            if kind != ColumnKind::Unknown {
                return kind;
            }
        }
    }
    ColumnKind::Unknown
}

fn documents_to_result(documents: Vec<Document>) -> Result<QueryResultInternal, DbError> {
    if documents.is_empty() {
        return Ok(QueryResultInternal {
            columns: Vec::new(),
            rows: Vec::new(),
            affected_rows: None,
        });
    }

    // Collect all unique field names from all documents
    let mut field_names: Vec<String> = Vec::new();
    let mut seen_fields: std::collections::HashSet<String> = std::collections::HashSet::new();

    for doc in &documents {
        for key in doc.keys() {
            if !seen_fields.contains(key) {
                seen_fields.insert(key.clone());
                field_names.push(key.clone());
            }
        }
    }

    // Put _id first if present
    if let Some(pos) = field_names.iter().position(|k| k == "_id") {
        field_names.remove(pos);
        field_names.insert(0, "_id".to_string());
    }

    let columns: Vec<ColumnMeta> = field_names
        .iter()
        .map(|name| ColumnMeta {
            name: name.clone(),
            type_name: "BSON".to_string(),
            kind: infer_document_field_kind(&documents, name),
            nullable: true,
            is_primary_key: name == "_id",
        })
        .collect();

    let rows: Vec<Row> = documents
        .iter()
        .map(|doc| {
            field_names
                .iter()
                .map(|field| doc.get(field).map(bson_to_value).unwrap_or(Value::Null))
                .collect()
        })
        .collect();

    Ok(QueryResultInternal {
        columns,
        rows,
        affected_rows: None,
    })
}

fn bson_to_value(bson: &Bson) -> Value {
    match bson {
        Bson::Null => Value::Null,
        Bson::Boolean(b) => Value::Bool(*b),
        Bson::Int32(i) => Value::Int(*i as i64),
        Bson::Int64(i) => Value::Int(*i),
        Bson::Double(f) => Value::Float(*f),
        Bson::String(s) => Value::Text(s.clone()),
        Bson::ObjectId(oid) => Value::ObjectId(oid.to_hex()),
        Bson::DateTime(dt) => {
            // Convert BSON DateTime to chrono DateTime
            let millis = dt.timestamp_millis();
            if let Some(datetime) = chrono::DateTime::from_timestamp_millis(millis) {
                Value::DateTime(datetime)
            } else {
                Value::Text(dt.to_string())
            }
        }
        Bson::Binary(bin) => Value::Bytes(bin.bytes.clone()),
        Bson::Array(arr) => {
            let values: Vec<Value> = arr.iter().map(bson_to_value).collect();
            Value::Array(values)
        }
        Bson::Document(doc) => {
            let map: BTreeMap<String, Value> = doc
                .iter()
                .map(|(k, v)| (k.clone(), bson_to_value(v)))
                .collect();
            Value::Document(map)
        }
        Bson::Decimal128(d) => Value::Decimal(d.to_string()),
        Bson::RegularExpression(regex) => {
            Value::Text(format!("/{}/{}", regex.pattern, regex.options))
        }
        Bson::JavaScriptCode(code) => Value::Text(code.clone()),
        Bson::JavaScriptCodeWithScope(code) => Value::Text(code.code.clone()),
        Bson::Timestamp(ts) => Value::Text(format!("Timestamp({}, {})", ts.time, ts.increment)),
        Bson::Symbol(s) => Value::Text(s.clone()),
        Bson::Undefined => Value::Null,
        Bson::MaxKey => Value::Text("MaxKey".to_string()),
        Bson::MinKey => Value::Text("MinKey".to_string()),
        Bson::DbPointer(_) => Value::Text("DBPointer".to_string()),
    }
}

/// Fetch indexes for a collection. Returns `None` on failure or empty results.
fn fetch_collection_indexes(
    db: &Database,
    collection_name: &str,
) -> Option<Vec<CollectionIndexInfo>> {
    let collection = db.collection::<Document>(collection_name);

    let cursor = match collection.list_indexes().run() {
        Ok(c) => c,
        Err(e) => {
            log::warn!(
                "[SCHEMA] Failed to fetch indexes for {}: {}",
                collection_name,
                e
            );
            return None;
        }
    };

    let indexes: Vec<CollectionIndexInfo> = cursor
        .filter_map(|result| {
            let index_model = match result {
                Ok(model) => model,
                Err(e) => {
                    log::warn!(
                        "[SCHEMA] Failed to deserialize index for {}: {}",
                        collection_name,
                        e
                    );
                    return None;
                }
            };

            let keys: Vec<(String, IndexDirection)> = index_model
                .keys
                .iter()
                .map(|(field, value)| {
                    let direction = bson_to_index_direction(value);
                    (field.to_string(), direction)
                })
                .collect();

            let name = index_model
                .options
                .as_ref()
                .and_then(|opts| opts.name.clone())
                .unwrap_or_else(|| {
                    keys.iter()
                        .map(|(f, _)| f.as_str())
                        .collect::<Vec<_>>()
                        .join("_")
                });

            let is_unique = index_model
                .options
                .as_ref()
                .and_then(|opts| opts.unique)
                .unwrap_or(false);

            let is_sparse = index_model
                .options
                .as_ref()
                .and_then(|opts| opts.sparse)
                .unwrap_or(false);

            let expire_after_seconds = index_model
                .options
                .as_ref()
                .and_then(|opts| opts.expire_after)
                .map(|d| d.as_secs());

            Some(CollectionIndexInfo {
                name,
                keys,
                is_unique,
                is_sparse,
                expire_after_seconds,
            })
        })
        .collect();

    if indexes.is_empty() {
        None
    } else {
        Some(indexes)
    }
}

fn bson_to_index_direction(value: &Bson) -> IndexDirection {
    match value {
        Bson::Int32(1) | Bson::Int64(1) => IndexDirection::Ascending,
        Bson::Int32(-1) | Bson::Int64(-1) => IndexDirection::Descending,
        Bson::Double(v) if *v == 1.0 => IndexDirection::Ascending,
        Bson::Double(v) if *v == -1.0 => IndexDirection::Descending,
        Bson::String(s) => match s.as_str() {
            "text" => IndexDirection::Text,
            "hashed" => IndexDirection::Hashed,
            "2d" => IndexDirection::Geo2d,
            "2dsphere" => IndexDirection::Geo2dSphere,
            _ => IndexDirection::Ascending,
        },
        _ => IndexDirection::Ascending,
    }
}

const DEFAULT_SAMPLE_SIZE: i32 = 100;

fn sample_collection_fields(
    db: &Database,
    collection_name: &str,
    sample_size: i32,
) -> Vec<FieldInfo> {
    let collection = db.collection::<Document>(collection_name);

    let pipeline = vec![doc! { "$sample": { "size": sample_size } }];
    let cursor = match collection.aggregate(pipeline).run() {
        Ok(c) => c,
        Err(e) => {
            log::warn!(
                "[SCHEMA] Failed to sample documents with $sample for {}: {}",
                collection_name,
                e
            );

            match collection.find(doc! {}).limit(sample_size as i64).run() {
                Ok(c) => c,
                Err(find_error) => {
                    log::warn!(
                        "[SCHEMA] Fallback sampling (find+limit) failed for {}: {}",
                        collection_name,
                        find_error
                    );
                    return Vec::new();
                }
            }
        }
    };

    let documents: Vec<Document> = cursor
        .filter_map(|r| match r {
            Ok(doc) => Some(doc),
            Err(e) => {
                log::warn!("[SCHEMA] Error reading sample document: {}", e);
                None
            }
        })
        .collect();

    if documents.is_empty() {
        return Vec::new();
    }

    let total = documents.len() as f32;
    let mut field_stats: BTreeMap<String, FieldStats> = BTreeMap::new();

    for doc in &documents {
        collect_field_stats(doc, &mut field_stats);
    }

    let mut fields: Vec<FieldInfo> = field_stats
        .into_iter()
        .map(|(name, stats)| build_field_info(&name, &stats, total))
        .collect();

    // _id always first, then alphabetical (BTreeMap already sorts the rest)
    fields.sort_by(|a, b| {
        let a_is_id = a.name == "_id";
        let b_is_id = b.name == "_id";
        match (a_is_id, b_is_id) {
            (true, false) => std::cmp::Ordering::Less,
            (false, true) => std::cmp::Ordering::Greater,
            _ => a.name.cmp(&b.name),
        }
    });

    fields
}

#[derive(Debug)]
struct FlattenedFieldInfo {
    name: String,
    common_type: String,
    occurrence_rate: Option<f32>,
    nested_field_count: usize,
}

fn flatten_field_infos(
    fields: &[FieldInfo],
    prefix: Option<&str>,
    output: &mut Vec<FlattenedFieldInfo>,
) {
    for field in fields {
        let full_name = match prefix {
            Some(prefix) => format!("{}.{}", prefix, field.name),
            None => field.name.clone(),
        };

        let nested_field_count = field.nested_fields.as_ref().map_or(0, Vec::len);

        output.push(FlattenedFieldInfo {
            name: full_name.clone(),
            common_type: field.common_type.clone(),
            occurrence_rate: field.occurrence_rate,
            nested_field_count,
        });

        if let Some(nested_fields) = field.nested_fields.as_ref() {
            flatten_field_infos(nested_fields, Some(&full_name), output);
        }
    }
}

fn build_document_index_lookup(indexes: &[CollectionIndexInfo]) -> BTreeMap<String, Vec<String>> {
    let mut lookup = BTreeMap::new();

    for index in indexes {
        for (field_name, _) in &index.keys {
            lookup
                .entry(field_name.clone())
                .or_insert_with(Vec::new)
                .push(index.name.clone());
        }
    }

    lookup
}

struct FieldStats {
    occurrence_count: u32,
    type_counts: HashMap<String, u32>,
    nested_stats: Option<BTreeMap<String, FieldStats>>,
}

fn collect_field_stats(doc: &Document, stats: &mut BTreeMap<String, FieldStats>) {
    for (key, value) in doc {
        let type_name = bson_type_name(value);
        let entry = stats.entry(key.clone()).or_insert_with(|| FieldStats {
            occurrence_count: 0,
            type_counts: HashMap::new(),
            nested_stats: None,
        });

        entry.occurrence_count += 1;
        *entry.type_counts.entry(type_name).or_insert(0) += 1;

        if let Bson::Document(nested_doc) = value {
            let nested = entry.nested_stats.get_or_insert_with(BTreeMap::new);
            collect_field_stats(nested_doc, nested);
            continue;
        }

        if let Bson::Array(items) = value {
            let nested = entry.nested_stats.get_or_insert_with(BTreeMap::new);

            for item in items {
                if let Bson::Document(nested_doc) = item {
                    collect_field_stats(nested_doc, nested);
                }
            }
        }
    }
}

fn build_field_info(name: &str, stats: &FieldStats, total: f32) -> FieldInfo {
    let common_type = stats
        .type_counts
        .iter()
        .max_by_key(|(_, count)| *count)
        .map(|(t, _)| t.clone())
        .unwrap_or_else(|| "Unknown".to_string());

    let occurrence_rate = stats.occurrence_count as f32 / total;

    let nested_fields = stats.nested_stats.as_ref().map(|nested| {
        nested
            .iter()
            .map(|(n, s)| build_field_info(n, s, stats.occurrence_count as f32))
            .collect()
    });

    FieldInfo {
        name: name.to_string(),
        common_type,
        occurrence_rate: Some(occurrence_rate),
        nested_fields,
    }
}

fn bson_type_name(value: &Bson) -> String {
    match value {
        Bson::Double(_) => "Double".to_string(),
        Bson::String(_) => "String".to_string(),
        Bson::Document(_) => "Document".to_string(),
        Bson::Array(_) => "Array".to_string(),
        Bson::Binary(_) => "Binary".to_string(),
        Bson::ObjectId(_) => "ObjectId".to_string(),
        Bson::Boolean(_) => "Boolean".to_string(),
        Bson::DateTime(_) => "DateTime".to_string(),
        Bson::Null => "Null".to_string(),
        Bson::RegularExpression(_) => "Regex".to_string(),
        Bson::Int32(_) => "Int32".to_string(),
        Bson::Int64(_) => "Int64".to_string(),
        Bson::Timestamp(_) => "Timestamp".to_string(),
        Bson::Decimal128(_) => "Decimal128".to_string(),
        _ => "Unknown".to_string(),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn ssl_modes_declare_what_they_verify() {
        use dbflux_core::ServerVerification as V;

        let metadata = &*super::MONGODB_METADATA;
        let declared: Vec<_> = metadata
            .ssl_modes
            .into_iter()
            .flatten()
            .map(|mode| (mode.id, mode.verifies))
            .collect();

        assert_eq!(
            declared,
            [
                ("off", V::Unencrypted),
                ("on", V::Unverified),
                ("verify", V::CertificateAndHost),
            ],
            "{}",
            metadata.id
        );
    }

    use super::*;
    use crate::query_parser::parse_query;
    use dbflux_core::{
        CollectionBrowseRequest, CollectionCountRequest, CollectionRef, ColumnKind,
        DatabaseCategory, DbDriver, DbError, QueryLanguage, SemanticFilter, SemanticPlanKind,
        SemanticRequest, Value, WhereOperator,
    };

    /// The placeholder SQL texts emitted for truncate, drop-index and the
    /// version probe must stay byte-for-byte identical while the trait
    /// defaults move to `Result`. The client points at a closed local port;
    /// building it contacts no server and these builders only format text.
    #[test]
    fn truncate_drop_index_and_version_texts_match_the_driver_contract() {
        let uri = "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200";
        let client = Client::with_uri_str(uri).expect("client options parse without a server");
        let connection = MongoConnection {
            client: Arc::new(Mutex::new(client)),
            default_database: Some("testdb".to_string()),
            schema_settings: MongoSchemaSettings {
                schema_sample_size: 100,
                show_system_databases: false,
            },
            ssh_tunnel: None,
            connection_uri: uri.to_string(),
            active_query: RwLock::new(None),
            cancelled: Arc::new(AtomicBool::new(false)),
            _tls_pem_guard: None,
        };

        assert_eq!(
            connection
                .build_truncate_sql("users")
                .expect("the MongoDB placeholder always builds"),
            "TRUNCATE TABLE table"
        );
        assert_eq!(
            connection
                .build_drop_index_sql("idx", Some("users"), false)
                .expect("the MongoDB placeholder always builds"),
            "DROP INDEX index_name"
        );
        assert_eq!(
            connection
                .version_query()
                .expect("the MongoDB version probe is a constant"),
            "db.version()"
        );
    }

    #[test]
    fn json_to_bson_reads_extended_json_dates() {
        let document =
            json_to_bson_doc(&serde_json::json!({"at": {"$date": "2024-03-09T14:30:05.250Z"}}))
                .unwrap();
        assert_eq!(
            document.get("at"),
            Some(&Bson::DateTime(bson::DateTime::from_millis(
                1_709_994_605_250
            )))
        );

        assert!(json_to_bson_doc(&serde_json::json!({"at": {"$date": "yesterday"}})).is_err());
    }

    #[test]
    fn mongodb_metadata_declares_script_execution_capability() {
        assert!(
            MONGODB_METADATA
                .capabilities
                .contains(DriverCapabilities::SCRIPT_EXECUTION)
        );
    }

    // ==================== T9: script-result JSON conversion ====================

    #[test]
    fn documents_to_json_result_builds_columns_from_object_union_with_id_first() {
        let documents = vec![
            serde_json::json!({"name": "a", "_id": {"$oid": "507f1f77bcf86cd799439011"}}),
            serde_json::json!({"_id": {"$oid": "507f1f77bcf86cd799439012"}, "active": true}),
        ];

        let internal = documents_to_json_result(&documents);

        let names: Vec<&str> = internal.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names[0], "_id", "_id must be first");
        assert!(names.contains(&"name"));
        assert!(names.contains(&"active"));
        assert_eq!(internal.rows.len(), 2);
    }

    #[test]
    fn documents_to_json_result_on_scalars_uses_a_single_value_column() {
        let documents = vec![serde_json::json!(3), serde_json::json!("collection_a")];
        let internal = documents_to_json_result(&documents);

        assert_eq!(internal.columns.len(), 1);
        assert_eq!(internal.columns[0].name, "value");
        assert_eq!(internal.rows.len(), 2);
    }

    #[test]
    fn documents_to_json_result_on_empty_input_is_empty() {
        let internal = documents_to_json_result(&[]);
        assert!(internal.columns.is_empty());
        assert!(internal.rows.is_empty());
    }

    #[test]
    fn script_ledger_to_json_carries_target_method_classification_and_outcome() {
        let ledger = vec![
            dbflux_js::ScriptLedgerEntry {
                index: 0,
                target: dbflux_core::ScriptTarget::Container("users".to_string()),
                method: "deleteMany".to_string(),
                classification: Some(dbflux_core::ExecutionClassification::Destructive),
                outcome: dbflux_js::ScriptLedgerOutcome::Success,
                counts: dbflux_core::ScriptOperationCounts {
                    deleted: Some(3),
                    ..Default::default()
                },
            },
            dbflux_js::ScriptLedgerEntry {
                index: 1,
                target: dbflux_core::ScriptTarget::Database,
                method: "dropDatabase".to_string(),
                classification: Some(dbflux_core::ExecutionClassification::Destructive),
                outcome: dbflux_js::ScriptLedgerOutcome::Failed {
                    message: "boom".to_string(),
                },
                counts: dbflux_core::ScriptOperationCounts::default(),
            },
        ];

        let json = script_ledger_to_json(&ledger);
        assert_eq!(json.len(), 2);
        assert_eq!(json[0]["target"]["kind"], "container");
        assert_eq!(json[0]["target"]["name"], "users");
        assert_eq!(json[0]["method"], "deleteMany");
        assert_eq!(json[0]["outcome"], "success");
        assert_eq!(json[0]["counts"]["deleted"], 3);
        assert_eq!(json[1]["target"]["kind"], "database");
        assert_eq!(json[1]["outcome"], "failed");
        assert_eq!(json[1]["message"], "boom");
    }

    #[test]
    fn schema_listing_column_kinds() {
        let columns = schema_listing_columns();

        let find = |name: &str| {
            columns
                .iter()
                .find(|c| c.name == name)
                .unwrap_or_else(|| panic!("column '{name}' not found in schema_listing_columns"))
        };

        assert_eq!(find("field_name").kind, ColumnKind::Text);
        assert_eq!(find("common_type").kind, ColumnKind::Text);
        assert_eq!(find("occurrence_rate").kind, ColumnKind::Float);
        // Value::Bool plots as 0/1 in the chart engine (like MSSQL BIT).
        assert_eq!(find("is_indexed").kind, ColumnKind::Integer);
        assert_eq!(find("index_names").kind, ColumnKind::Text);
        assert_eq!(find("nested_field_count").kind, ColumnKind::Integer);

        assert_eq!(
            columns.len(),
            6,
            "column count must match describe_table output"
        );

        // Assert exact column order so any future reordering breaks this test.
        // Order must match the row values produced in describe_table.
        let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "field_name",
                "common_type",
                "occurrence_rate",
                "is_indexed",
                "index_names",
                "nested_field_count",
            ],
            "column order must match describe_table row construction"
        );
    }

    #[test]
    fn build_config_requires_uri_in_uri_mode() {
        let driver = MongoDriver::new();
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "true".to_string());

        let result = driver.build_config(&values);
        assert!(matches!(result, Err(DbError::InvalidProfile(_))));
    }

    #[test]
    fn build_config_defaults_host_and_port() {
        let driver = MongoDriver::new();
        let values = FormValues::new();

        let config = driver.build_config(&values).expect("config should build");
        let DbConfig::MongoDB { host, port, .. } = config else {
            panic!("expected mongodb config");
        };

        assert_eq!(host, "localhost");
        assert_eq!(port, 27017);
    }

    #[test]
    fn extract_values_includes_uri_flags_and_auth_database() {
        let driver = MongoDriver::new();
        let config = DbConfig::MongoDB {
            use_uri: true,
            uri: Some("mongodb://user:pass@host:27017/app?authSource=admin".to_string()),
            host: String::new(),
            port: 27017,
            user: Some("user".to_string()),
            database: Some("app".to_string()),
            auth_database: Some("admin".to_string()),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        };

        let values = driver.extract_values(&config);
        assert_eq!(values.get("use_uri").map(String::as_str), Some("true"));
        assert_eq!(
            values.get("auth_database").map(String::as_str),
            Some("admin")
        );
    }

    #[test]
    fn build_uri_encodes_credentials_and_auth_source() {
        let driver = MongoDriver::new();
        let mut values = FormValues::new();
        values.insert("host".to_string(), "localhost".to_string());
        values.insert("port".to_string(), "27017".to_string());
        values.insert("user".to_string(), "app user".to_string());
        values.insert("database".to_string(), "main".to_string());
        values.insert("auth_database".to_string(), "admin db".to_string());

        let uri = driver
            .build_uri(&values, "s3cr@t")
            .expect("mongodb should support uri build");

        assert_eq!(
            uri,
            "mongodb://app%20user:s3cr%40t@localhost:27017/main?authSource=admin%20db"
        );
    }

    #[test]
    fn parse_uri_supports_srv_and_auth_source() {
        let driver = MongoDriver::new();
        let values = driver
            .parse_uri("mongodb+srv://user:pass@cluster0.example.net/main?authSource=admin")
            .expect("mongodb+srv uri should parse");

        assert_eq!(values.get("use_uri").map(String::as_str), Some("true"));
        assert_eq!(
            values.get("uri").map(String::as_str),
            Some("mongodb+srv://user:pass@cluster0.example.net/main?authSource=admin")
        );
        assert_eq!(values.get("user").map(String::as_str), Some("user"));
        assert_eq!(values.get("database").map(String::as_str), Some("main"));
        assert_eq!(
            values.get("auth_database").map(String::as_str),
            Some("admin")
        );
        assert_eq!(values.get("host").map(String::as_str), Some(""));
        assert_eq!(values.get("port").map(String::as_str), Some(""));
    }

    #[test]
    fn parse_uri_srv_preserves_original_string() {
        let driver = MongoDriver::new();
        let original = "mongodb+srv://user:pass@cluster.mongodb.net/mydb";
        let values = driver.parse_uri(original).expect("SRV URI should parse");

        assert_eq!(values.get("use_uri").map(String::as_str), Some("true"));
        assert_eq!(values.get("uri").map(String::as_str), Some(original));
    }

    #[test]
    fn parse_uri_srv_without_credentials() {
        let driver = MongoDriver::new();
        let values = driver
            .parse_uri("mongodb+srv://cluster.mongodb.net/mydb")
            .expect("SRV URI without credentials should parse");

        assert_eq!(values.get("use_uri").map(String::as_str), Some("true"));
        assert_eq!(values.get("user").map(String::as_str), Some(""));
        assert_eq!(values.get("database").map(String::as_str), Some("mydb"));
        assert_eq!(values.get("auth_database").map(String::as_str), Some(""));
    }

    #[test]
    fn parse_uri_handles_ipv6_hosts_encoded_databases_and_passwords() {
        let driver = MongoDriver::new();

        let parsed = driver
            .parse_uri("mongodb://alice:p%40ss@[::1]:27017/my%20db")
            .expect("IPv6 URI should parse");
        assert_eq!(parsed.get("host").map(String::as_str), Some("::1"));
        assert_eq!(parsed.get("port").map(String::as_str), Some("27017"));
        assert_eq!(parsed.get("database").map(String::as_str), Some("my db"));
        assert_eq!(parsed.get("user").map(String::as_str), Some("alice"));
        assert_eq!(parsed.get("password").map(String::as_str), Some("p@ss"));

        let without_port = driver
            .parse_uri("mongodb://[2001:db8::7]/app")
            .expect("IPv6 URI without port should parse");
        assert_eq!(
            without_port.get("host").map(String::as_str),
            Some("2001:db8::7")
        );
        assert_eq!(without_port.get("port").map(String::as_str), Some("27017"));

        let mut values = parsed.clone();
        values.remove("password");
        let built = driver.build_uri(&values, "p@ss").expect("URI should build");
        assert_eq!(built, "mongodb://alice:p%40ss@[::1]:27017/my%20db");
    }

    #[test]
    fn parse_uri_standard_mongodb_unchanged() {
        let driver = MongoDriver::new();
        let values = driver
            .parse_uri("mongodb://user:pass@localhost:27017/mydb?authSource=admin")
            .expect("standard mongodb uri should parse");

        assert!(
            !values.contains_key("use_uri"),
            "standard URI should not set use_uri"
        );
        assert!(
            !values.contains_key("uri"),
            "standard URI should not set uri"
        );
        assert_eq!(values.get("host").map(String::as_str), Some("localhost"));
        assert_eq!(values.get("port").map(String::as_str), Some("27017"));
        assert_eq!(values.get("database").map(String::as_str), Some("mydb"));
        assert_eq!(values.get("user").map(String::as_str), Some("user"));
        assert_eq!(
            values.get("auth_database").map(String::as_str),
            Some("admin")
        );
    }

    #[test]
    fn build_config_srv_uri_round_trip() {
        let driver = MongoDriver::new();
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "true".to_string());
        values.insert(
            "uri".to_string(),
            "mongodb+srv://user:pass@cluster.mongodb.net/mydb".to_string(),
        );

        let config = driver.build_config(&values).expect("config should build");
        let DbConfig::MongoDB {
            use_uri,
            uri,
            host,
            port,
            ..
        } = config
        else {
            panic!("expected mongodb config");
        };

        assert!(use_uri);
        assert_eq!(
            uri.as_deref(),
            Some("mongodb+srv://user:pass@cluster.mongodb.net/mydb")
        );
        // host/port are defaults when use_uri=true
        assert_eq!(host, "localhost");
        assert_eq!(port, 27017);
    }

    #[test]
    fn parse_uri_rejects_non_mongodb_scheme() {
        let driver = MongoDriver::new();
        assert!(driver.parse_uri("redis://localhost:6379/0").is_none());
    }

    #[test]
    fn srv_uri_full_round_trip_parse_config_extract() {
        let driver = MongoDriver::new();
        let original = "mongodb+srv://user:pass@cluster.mongodb.net/mydb?authSource=admin";

        // Phase 1: parse_uri (simulates user pasting URI into connection form)
        let parsed = driver.parse_uri(original).expect("SRV URI should parse");
        assert_eq!(parsed.get("use_uri").map(String::as_str), Some("true"));
        assert_eq!(parsed.get("uri").map(String::as_str), Some(original));

        // Phase 2: build_config (simulates saving the profile)
        let config = driver.build_config(&parsed).expect("config should build");
        let DbConfig::MongoDB {
            use_uri,
            uri,
            user,
            database,
            auth_database,
            ..
        } = config
        else {
            panic!("expected mongodb config");
        };

        assert!(use_uri);
        assert_eq!(uri.as_deref(), Some(original));
        assert_eq!(user.as_deref(), Some("user"));
        assert_eq!(database.as_deref(), Some("mydb"));
        assert_eq!(auth_database.as_deref(), Some("admin"));

        // Phase 3: extract_values (simulates reloading profile for editing)
        let reloaded = driver.extract_values(&DbConfig::MongoDB {
            use_uri,
            uri,
            host: "localhost".to_string(),
            port: 27017,
            user,
            database,
            auth_database,
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        });

        assert_eq!(reloaded.get("use_uri").map(String::as_str), Some("true"));
        assert_eq!(reloaded.get("uri").map(String::as_str), Some(original));
        assert!(reloaded.get("uri").unwrap().starts_with("mongodb+srv://"));
        assert!(!reloaded.get("uri").unwrap().contains(":27017"));
    }

    #[test]
    fn standard_mongodb_uri_full_round_trip() {
        let driver = MongoDriver::new();
        let original = "mongodb://user:pass@localhost:27017/mydb?authSource=admin";

        let parsed = driver
            .parse_uri(original)
            .expect("standard URI should parse");
        assert!(!parsed.contains_key("use_uri"));
        assert!(!parsed.contains_key("uri"));

        // Standard URI uses host/port form, not URI mode
        let config = driver.build_config(&parsed).expect("config should build");
        let DbConfig::MongoDB {
            use_uri,
            uri,
            host,
            port,
            user,
            database,
            auth_database,
            ..
        } = config
        else {
            panic!("expected mongodb config");
        };

        assert!(!use_uri);
        assert!(uri.is_none());
        assert_eq!(host, "localhost");
        assert_eq!(port, 27017);
        assert_eq!(user.as_deref(), Some("user"));
        assert_eq!(database.as_deref(), Some("mydb"));
        assert_eq!(auth_database.as_deref(), Some("admin"));

        // Extract values round-trip preserves non-URI mode
        let reloaded = driver.extract_values(&DbConfig::MongoDB {
            use_uri,
            uri,
            host,
            port,
            user,
            database,
            auth_database,
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        });

        assert_eq!(reloaded.get("use_uri").map(String::as_str), Some(""));
        assert_eq!(reloaded.get("host").map(String::as_str), Some("localhost"));
        assert_eq!(reloaded.get("port").map(String::as_str), Some("27017"));
    }

    #[test]
    fn inject_credentials_preserves_srv_prefix() {
        let injected = inject_credentials_into_uri(
            "mongodb+srv://cluster.mongodb.net/mydb",
            Some("alice"),
            Some("pw"),
        );
        assert!(injected.starts_with("mongodb+srv://"));
        assert!(!injected.contains(":27017"));
        assert_eq!(injected, "mongodb+srv://alice:pw@cluster.mongodb.net/mydb");

        let untouched = inject_credentials_into_uri(
            "mongodb+srv://existing:creds@cluster.mongodb.net/mydb",
            Some("alice"),
            Some("pw"),
        );
        assert_eq!(
            untouched,
            "mongodb+srv://existing:creds@cluster.mongodb.net/mydb"
        );
    }

    #[test]
    fn parse_srv_uri_clears_host_and_port_from_previous_non_srv() {
        let driver = MongoDriver::new();

        // Simulate previous non-SRV parse that set host/port
        let old = driver
            .parse_uri("mongodb://myhost:27017/mydb")
            .expect("standard URI should parse");
        assert_eq!(old.get("host").map(String::as_str), Some("myhost"));
        assert_eq!(old.get("port").map(String::as_str), Some("27017"));

        // Now parse an SRV URI — host/port must be cleared
        let new = driver
            .parse_uri("mongodb+srv://cluster.mongodb.net/otherdb")
            .expect("SRV URI should parse");
        assert_eq!(new.get("host").map(String::as_str), Some(""));
        assert_eq!(new.get("port").map(String::as_str), Some(""));
    }

    #[test]
    fn standard_parse_uri_clears_user_and_auth_database_when_absent() {
        let driver = MongoDriver::new();

        let with_auth = driver
            .parse_uri("mongodb://alice:pw@localhost/db?authSource=admin")
            .expect("URI with auth should parse");
        assert_eq!(with_auth.get("user").map(String::as_str), Some("alice"));
        assert_eq!(
            with_auth.get("auth_database").map(String::as_str),
            Some("admin")
        );

        let without_auth = driver
            .parse_uri("mongodb://localhost/otherdb")
            .expect("URI without auth should parse");
        assert_eq!(without_auth.get("user").map(String::as_str), Some(""));
        assert_eq!(
            without_auth.get("auth_database").map(String::as_str),
            Some("")
        );
    }

    #[test]
    fn inject_credentials_skips_when_user_is_empty() {
        let result = inject_credentials_into_uri(
            "mongodb://cluster.mongodb.net/mydb",
            Some(""),
            Some("secretpw"),
        );
        assert_eq!(result, "mongodb://cluster.mongodb.net/mydb");

        let result_none = inject_credentials_into_uri(
            "mongodb+srv://cluster.mongodb.net/mydb",
            None,
            Some("secretpw"),
        );
        assert_eq!(result_none, "mongodb+srv://cluster.mongodb.net/mydb");

        let both_none = inject_credentials_into_uri("mongodb://localhost:27017/admin", None, None);
        assert_eq!(both_none, "mongodb://localhost:27017/admin");
    }

    #[test]
    fn parse_srv_uri_clears_optional_fields_when_absent() {
        let driver = MongoDriver::new();
        let values = driver
            .parse_uri("mongodb+srv://cluster.mongodb.net")
            .expect("SRV URI without optional fields should parse");

        assert_eq!(values.get("user").map(String::as_str), Some(""));
        assert_eq!(values.get("database").map(String::as_str), Some(""));
        assert_eq!(values.get("auth_database").map(String::as_str), Some(""));
        assert_eq!(values.get("host").map(String::as_str), Some(""));
        assert_eq!(values.get("port").map(String::as_str), Some(""));
    }

    #[test]
    fn parse_srv_uri_clears_previous_user_when_new_uri_has_none() {
        let driver = MongoDriver::new();

        let with_user = driver
            .parse_uri("mongodb+srv://alice:pw@cluster.mongodb.net/db1?authSource=admin")
            .expect("SRV URI with user should parse");
        assert_eq!(with_user.get("user").map(String::as_str), Some("alice"));
        assert_eq!(with_user.get("database").map(String::as_str), Some("db1"));
        assert_eq!(
            with_user.get("auth_database").map(String::as_str),
            Some("admin")
        );

        let without_user = driver
            .parse_uri("mongodb+srv://cluster.mongodb.net")
            .expect("SRV URI without user should parse");
        assert_eq!(without_user.get("user").map(String::as_str), Some(""));
        assert_eq!(without_user.get("database").map(String::as_str), Some(""));
        assert_eq!(
            without_user.get("auth_database").map(String::as_str),
            Some("")
        );
    }

    #[test]
    fn inject_credentials_fills_password_for_username_only_uri_authority() {
        let srv = inject_credentials_into_uri(
            "mongodb+srv://user@cluster.mongodb.net/mydb",
            Some("separate-user"),
            Some("secret"),
        );
        assert_eq!(srv, "mongodb+srv://user:secret@cluster.mongodb.net/mydb");

        let standard = inject_credentials_into_uri(
            "mongodb://encoded%40user:@localhost:27017/admin",
            Some("separate-user"),
            Some("p@ss word"),
        );
        assert_eq!(
            standard,
            "mongodb://encoded%40user:p%40ss%20word@localhost:27017/admin"
        );

        let complete = inject_credentials_into_uri(
            "mongodb://existing:creds@localhost:27017/admin",
            Some("separate-user"),
            Some("secret"),
        );
        assert_eq!(complete, "mongodb://existing:creds@localhost:27017/admin");

        let without_password = inject_credentials_into_uri(
            "mongodb+srv://user@cluster.mongodb.net/mydb",
            Some("separate-user"),
            None,
        );
        assert_eq!(
            without_password,
            "mongodb+srv://user@cluster.mongodb.net/mydb"
        );

        let query_at = inject_credentials_into_uri(
            "mongodb://localhost:27017/admin?tag=user@example.com",
            Some("alice"),
            Some("secret"),
        );
        assert_eq!(
            query_at,
            "mongodb://alice:secret@localhost:27017/admin?tag=user@example.com"
        );
    }

    #[test]
    fn inject_credentials_adds_only_when_absent() {
        let injected = inject_credentials_into_uri(
            "mongodb://localhost:27017/admin",
            Some("alice"),
            Some("pw"),
        );
        assert_eq!(injected, "mongodb://alice:pw@localhost:27017/admin");

        let untouched = inject_credentials_into_uri(
            "mongodb://existing:creds@localhost:27017/admin",
            Some("alice"),
            Some("pw"),
        );
        assert_eq!(untouched, "mongodb://existing:creds@localhost:27017/admin");
    }

    #[test]
    fn apply_default_app_name_keeps_user_supplied_app_name() {
        let mut options = ClientOptions::parse("mongodb://localhost:27017/?appName=custom")
            .run()
            .expect("parsing a plain URI must not require a network round trip");

        apply_default_app_name(&mut options);

        assert_eq!(options.app_name.as_deref(), Some("custom"));
    }

    #[test]
    fn apply_default_app_name_fills_missing_app_name() {
        let mut options = ClientOptions::parse("mongodb://localhost:27017")
            .run()
            .expect("parsing a plain URI must not require a network round trip");

        apply_default_app_name(&mut options);

        assert_eq!(
            options.app_name.as_deref(),
            Some(dbflux_core::client_identity())
        );
    }

    #[test]
    fn build_mongodb_uri_defaults_auth_source_for_authenticated_connections() {
        let uri = build_mongodb_uri("localhost", 27017, Some("user"), Some("pass"), None, "");
        assert!(uri.contains("authSource=admin"));
    }

    #[test]
    fn build_mongodb_uri_connects_directly_to_the_given_host() {
        let uri = build_mongodb_uri("127.0.0.1", 40123, None, None, None, "");
        assert!(uri.contains("directConnection=true"));

        let options = ClientOptions::parse(&uri)
            .run()
            .expect("form URI should parse");
        assert_eq!(options.direct_connection, Some(true));
    }

    #[test]
    fn mongo_ssl_mode_on_produces_options_the_driver_accepts() {
        let params = mongo_ssl_mode_to_uri_params(Some("on"), None, None)
            .expect("on should map to insecure TLS params");
        let uri = build_mongodb_uri("127.0.0.1", 27017, None, None, None, &params);

        ClientOptions::parse(&uri)
            .run()
            .expect("SSL mode on should produce a URI the driver accepts");
    }

    #[test]
    fn mongo_ssl_mode_off_returns_empty_params() {
        let params =
            mongo_ssl_mode_to_uri_params(Some("off"), None, None).expect("off should map to empty");
        assert!(params.is_empty());
    }

    #[test]
    fn mongo_ssl_mode_none_returns_empty_params() {
        let params =
            mongo_ssl_mode_to_uri_params(None, None, None).expect("None should map to empty");
        assert!(params.is_empty());
    }

    #[test]
    fn mongo_ssl_mode_on_allows_invalid_certs() {
        let params = mongo_ssl_mode_to_uri_params(Some("on"), None, None)
            .expect("on should map to insecure TLS params");
        assert!(params.contains("tls=true"));
        assert!(params.contains("tlsAllowInvalidCertificates=true"));
        assert!(!params.contains("tlsAllowInvalidHostnames"));
    }

    #[test]
    fn mongo_ssl_mode_verify_without_certs_only_enables_tls() {
        let params = mongo_ssl_mode_to_uri_params(Some("verify"), None, None)
            .expect("verify without certs is valid");
        assert!(params.contains("tls=true"));
        assert!(!params.contains("tlsCAFile="));
        assert!(!params.contains("tlsAllowInvalidCertificates"));
    }

    #[test]
    fn mongo_ssl_mode_verify_with_ca_includes_cafile() {
        let params = mongo_ssl_mode_to_uri_params(Some("verify"), Some("/etc/ssl/ca.pem"), None)
            .expect("verify with CA should embed tlsCAFile");
        assert!(params.contains("tls=true"));
        assert!(params.contains("tlsCAFile=%2Fetc%2Fssl%2Fca.pem"));
    }

    #[test]
    fn mongo_ssl_mode_verify_with_client_cert_includes_certificate_key_file() {
        let params = mongo_ssl_mode_to_uri_params(
            Some("verify"),
            Some("/etc/ssl/ca.pem"),
            Some("/etc/ssl/client.pem"),
        )
        .expect("verify with client cert should embed tlsCertificateKeyFile");
        assert!(params.contains("tlsCAFile="));
        assert!(params.contains("tlsCertificateKeyFile=%2Fetc%2Fssl%2Fclient.pem"));
    }

    #[test]
    fn mongo_ssl_mode_unknown_id_returns_error() {
        let err = mongo_ssl_mode_to_uri_params(Some("bogus"), None, None)
            .expect_err("unknown mode should fail");
        assert!(err.contains("Unknown MongoDB SSL mode"));
    }

    #[test]
    fn extract_mongodb_config_rejects_non_mongodb_config() {
        let result = extract_mongodb_config(&DbConfig::default_postgres());
        assert!(matches!(result, Err(DbError::InvalidProfile(_))));
    }

    #[test]
    fn metadata_and_form_definition_match_mongodb_contract() {
        let driver = MongoDriver::new();
        let metadata = driver.metadata();

        assert_eq!(metadata.category, DatabaseCategory::Document);
        assert_eq!(metadata.query_language, QueryLanguage::MongoQuery);
        assert_eq!(metadata.default_port, Some(27017));
        assert_eq!(metadata.uri_scheme, "mongodb");
        assert!(!driver.form_definition().tabs.is_empty());
    }

    #[test]
    fn test_parse_find_query() {
        let json = r#"{"collection": "users", "filter": {"name": "John"}}"#;
        let query = parse_query(json).unwrap();
        assert_eq!(query.collection.as_deref(), Some("users"));
        assert!(matches!(query.operation, MongoOperation::Find { .. }));
    }

    #[test]
    fn test_parse_aggregate_query() {
        let json = r#"{"collection": "orders", "aggregate": [{"$match": {"status": "active"}}]}"#;
        let query = parse_query(json).unwrap();
        assert_eq!(query.collection.as_deref(), Some("orders"));
        assert!(matches!(query.operation, MongoOperation::Aggregate { .. }));
    }

    #[test]
    fn test_parse_count_query() {
        let json = r#"{"collection": "products", "count": {}}"#;
        let query = parse_query(json).unwrap();
        assert_eq!(query.collection.as_deref(), Some("products"));
        assert!(matches!(query.operation, MongoOperation::Count { .. }));
    }

    #[test]
    fn test_bson_to_value_primitives() {
        assert_eq!(bson_to_value(&Bson::Null), Value::Null);
        assert_eq!(bson_to_value(&Bson::Boolean(true)), Value::Bool(true));
        assert_eq!(bson_to_value(&Bson::Int32(42)), Value::Int(42));
        assert_eq!(bson_to_value(&Bson::Int64(100)), Value::Int(100));
        assert_eq!(bson_to_value(&Bson::Double(2.5)), Value::Float(2.5));
        assert_eq!(
            bson_to_value(&Bson::String("hello".to_string())),
            Value::Text("hello".to_string())
        );
    }

    #[test]
    fn test_bson_to_value_objectid() {
        let oid = bson::oid::ObjectId::parse_str("507f1f77bcf86cd799439011").unwrap();
        let value = bson_to_value(&Bson::ObjectId(oid));
        assert!(matches!(value, Value::ObjectId(_)));
        if let Value::ObjectId(id) = value {
            assert_eq!(id, "507f1f77bcf86cd799439011");
        }
    }

    #[test]
    fn test_bson_to_value_array() {
        let arr = Bson::Array(vec![Bson::Int32(1), Bson::Int32(2), Bson::Int32(3)]);
        let value = bson_to_value(&arr);
        assert!(matches!(value, Value::Array(_)));
        if let Value::Array(arr) = value {
            assert_eq!(arr.len(), 3);
        }
    }

    #[test]
    fn test_bson_to_value_document() {
        let doc = doc! { "name": "test", "value": 42 };
        let value = bson_to_value(&Bson::Document(doc));
        assert!(matches!(value, Value::Document(_)));
        if let Value::Document(map) = value {
            assert_eq!(map.len(), 2);
        }
    }

    #[test]
    fn documents_to_result_bson_column_kind_inference() {
        use bson::oid::ObjectId;

        let docs = vec![doc! {
            "count": Bson::Int64(10),
            "ratio": Bson::Double(0.5),
            "label": Bson::String("hello".to_string()),
            "active": Bson::Boolean(true),
            "id": Bson::ObjectId(ObjectId::new()),
            "created_at": Bson::DateTime(bson::DateTime::now()),
            "oplog_ts": Bson::Timestamp(bson::Timestamp { time: 1, increment: 0 }),
        }];

        let result = documents_to_result(docs).expect("should succeed");

        let kind_of = |name: &str| {
            result
                .columns
                .iter()
                .find(|c| c.name == name)
                .unwrap_or_else(|| panic!("column '{name}' not found"))
                .kind
        };

        assert_eq!(kind_of("count"), ColumnKind::Integer);
        assert_eq!(kind_of("ratio"), ColumnKind::Float);
        assert_eq!(kind_of("label"), ColumnKind::Text);
        // Value::Bool plots as 0/1 in the chart engine (like MSSQL BIT).
        assert_eq!(kind_of("active"), ColumnKind::Integer);
        assert_eq!(kind_of("id"), ColumnKind::Unknown);
        // Bson::DateTime maps to Value::DateTime, which the chart engine now
        // extracts as epoch-ms, so it must be Timestamp.
        assert_eq!(kind_of("created_at"), ColumnKind::Timestamp);
        // Bson::Timestamp is an oplog logical clock emitted as Value::Text;
        // it has no wall-clock meaning and must remain Unknown.
        assert_eq!(kind_of("oplog_ts"), ColumnKind::Unknown);
    }

    #[test]
    fn settings_schema_exposes_schema_fields() {
        let driver = MongoDriver::new();
        let schema = driver
            .settings_schema()
            .expect("mongodb should have a settings schema");

        assert_eq!(schema.tabs.len(), 1);
        assert_eq!(schema.tabs[0].sections.len(), 1);

        let section = &schema.tabs[0].sections[0];
        assert_eq!(section.title, "Schema");
        assert_eq!(section.fields.len(), 2);
        assert_eq!(section.fields[0].id, "schema_sample_size");
        assert_eq!(section.fields[0].default_value, "100");
        assert_eq!(section.fields[1].id, "show_system_databases");
        assert_eq!(section.fields[1].default_value, "false");
    }

    #[test]
    fn driver_key_is_builtin_mongodb() {
        let driver = MongoDriver::new();
        assert_eq!(driver.driver_key(), "builtin:mongodb");
    }

    #[test]
    fn semantic_filter_translates_to_mongo_json() {
        let filter = SemanticFilter::and(vec![
            SemanticFilter::compare("status", WhereOperator::Eq, Value::Text("active".into())),
            SemanticFilter::compare("score", WhereOperator::Gte, Value::Int(10)),
        ]);

        let translated = mongo_filter_json_from_semantic(&filter)
            .expect("filter should translate to mongo json");

        assert_eq!(
            translated,
            serde_json::json!({
                "$and": [
                    {"status": "active"},
                    {"score": {"$gte": 10}}
                ]
            })
        );
    }

    #[test]
    fn semantic_planner_builds_collection_browse_preview() {
        let request =
            CollectionBrowseRequest::new(CollectionRef::new("app", "users")).with_semantic_filter(
                SemanticFilter::compare("status", WhereOperator::Eq, Value::Text("active".into())),
            );

        let plan = plan_mongo_semantic_request(&SemanticRequest::CollectionBrowse(request))
            .expect("browse request should plan");

        assert_eq!(plan.kind, SemanticPlanKind::Query);
        assert_eq!(plan.queries[0].language, QueryLanguage::MongoQuery);
        assert_eq!(plan.queries[0].target_database.as_deref(), Some("app"));
        assert!(plan.queries[0].text.contains("find"));
        assert!(plan.queries[0].text.contains("status"));
    }

    #[test]
    fn semantic_planner_builds_collection_count_preview() {
        let request =
            CollectionCountRequest::new(CollectionRef::new("app", "users")).with_semantic_filter(
                SemanticFilter::compare("score", WhereOperator::Gt, Value::Int(5)),
            );

        let plan = plan_mongo_semantic_request(&SemanticRequest::CollectionCount(request))
            .expect("count request should plan");

        assert_eq!(plan.kind, SemanticPlanKind::Query);
        assert_eq!(plan.queries[0].language, QueryLanguage::MongoQuery);
        assert!(plan.queries[0].text.contains("countDocuments"));
        assert!(plan.queries[0].text.contains("score"));
    }

    #[test]
    fn semantic_planner_builds_aggregate_preview() {
        let request = dbflux_core::AggregateRequest::new(dbflux_core::TableRef::new("orders"))
            .with_filter(SemanticFilter::compare(
                "status",
                WhereOperator::Eq,
                Value::Text("active".into()),
            ))
            .with_group_by(vec![dbflux_core::ColumnRef::new("customer_id")])
            .with_aggregations(vec![
                dbflux_core::AggregateSpec::count_all("total_orders"),
                dbflux_core::AggregateSpec::new(
                    dbflux_core::AggregateFunction::Sum,
                    Some(dbflux_core::ColumnRef::new("amount")),
                    "total_amount",
                ),
            ])
            .with_having(SemanticFilter::compare(
                "total_orders",
                WhereOperator::Gt,
                Value::Int(1),
            ))
            .with_order_by(vec![dbflux_core::OrderByColumn::desc("total_amount")])
            .with_limit(Some(10))
            .with_target_database(Some("app".into()));

        let plan = plan_mongo_semantic_request(&SemanticRequest::Aggregate(request))
            .expect("mongo aggregate request should plan");

        assert_eq!(plan.kind, SemanticPlanKind::Query);
        assert_eq!(plan.queries[0].language, QueryLanguage::MongoQuery);
        assert_eq!(plan.queries[0].target_database.as_deref(), Some("app"));
        assert!(plan.queries[0].text.contains("\"collection\": \"orders\""));
        assert!(plan.queries[0].text.contains("\"$group\""));
        assert!(plan.queries[0].text.contains("\"total_orders\""));
        assert!(plan.queries[0].text.contains("\"total_amount\""));
        assert!(plan.queries[0].text.contains("\"$match\""));
        assert!(plan.queries[0].text.contains("\"$sort\""));
        assert!(plan.queries[0].text.contains("\"$limit\""));
    }

    #[test]
    fn flatten_field_infos_uses_dot_paths() {
        let fields = vec![FieldInfo {
            name: "profile".to_string(),
            common_type: "Document".to_string(),
            occurrence_rate: Some(1.0),
            nested_fields: Some(vec![FieldInfo {
                name: "email".to_string(),
                common_type: "String".to_string(),
                occurrence_rate: Some(0.5),
                nested_fields: None,
            }]),
        }];

        let mut flattened = Vec::new();
        flatten_field_infos(&fields, None, &mut flattened);

        assert_eq!(flattened.len(), 2);
        assert_eq!(flattened[0].name, "profile");
        assert_eq!(flattened[0].nested_field_count, 1);
        assert_eq!(flattened[1].name, "profile.email");
        assert_eq!(flattened[1].nested_field_count, 0);
    }

    #[test]
    fn build_document_index_lookup_groups_indexes_per_field() {
        let indexes = vec![
            CollectionIndexInfo {
                name: "email_idx".to_string(),
                keys: vec![("profile.email".to_string(), IndexDirection::Ascending)],
                is_unique: true,
                is_sparse: false,
                expire_after_seconds: None,
            },
            CollectionIndexInfo {
                name: "email_text_idx".to_string(),
                keys: vec![("profile.email".to_string(), IndexDirection::Text)],
                is_unique: false,
                is_sparse: false,
                expire_after_seconds: None,
            },
        ];

        let lookup = build_document_index_lookup(&indexes);

        assert_eq!(
            lookup.get("profile.email"),
            Some(&vec!["email_idx".to_string(), "email_text_idx".to_string()])
        );
    }

    #[test]
    fn collect_field_stats_infers_embedded_document_fields_inside_arrays() {
        let document = doc! {
            "items": [
                { "sku": "A-1", "qty": 2 },
                { "sku": "B-2" }
            ]
        };
        let mut stats = BTreeMap::new();

        collect_field_stats(&document, &mut stats);

        let items = stats.get("items").expect("items field should be tracked");
        let field = build_field_info("items", items, 1.0);
        let nested_fields = field
            .nested_fields
            .expect("array-of-document fields should expose nested fields");

        assert_eq!(field.common_type, "Array");
        assert!(nested_fields.iter().any(|nested| nested.name == "sku"));
        assert!(nested_fields.iter().any(|nested| nested.name == "qty"));
    }

    mod combined_pem_file_tests {
        use super::super::CombinedPemFile;
        use std::path::PathBuf;

        struct TempDir {
            path: PathBuf,
        }

        impl TempDir {
            fn new(label: &str) -> Self {
                let mut path = std::env::temp_dir();
                path.push(format!("dbflux-test-{}-{}", label, uuid::Uuid::new_v4()));
                std::fs::create_dir_all(&path).expect("create test temp dir");
                Self { path }
            }

            fn write(&self, name: &str, bytes: &[u8]) -> PathBuf {
                let p = self.path.join(name);
                std::fs::write(&p, bytes).expect("write temp file");
                p
            }
        }

        impl Drop for TempDir {
            fn drop(&mut self) {
                #[expect(
                    clippy::let_underscore_must_use,
                    reason = "legacy discard; handle the Result with ?, log_err or report_error"
                )]
                let _ = std::fs::remove_dir_all(&self.path);
            }
        }

        #[test]
        fn create_with_both_files_produces_combined_pem() {
            let dir = TempDir::new("combined");
            let cert = dir.write("client.crt", b"-----CERT-----\nBODY1\n-----END-----\n");
            let key = dir.write("client.key", b"-----KEY-----\nBODY2\n-----END-----\n");

            let combined = CombinedPemFile::create(&cert, &key).expect("combined pem creates");
            let written = std::fs::read(combined.path()).expect("read combined");

            let cert_pos = twoway_find(&written, b"-----CERT-----")
                .expect("cert body present in combined output");
            let key_pos = twoway_find(&written, b"-----KEY-----")
                .expect("key body present in combined output");
            assert!(cert_pos < key_pos, "cert must appear before key");
        }

        #[test]
        fn create_handles_missing_trailing_newline_on_cert() {
            let dir = TempDir::new("nonewline");
            let cert = dir.write("client.crt", b"-----CERT-----BODY-----END-----");
            let key = dir.write("client.key", b"-----KEY-----BODY-----END-----");

            let combined = CombinedPemFile::create(&cert, &key).expect("combined pem creates");
            let written = std::fs::read(combined.path()).expect("read combined");

            let cert_end = twoway_find(&written, b"-----END-----").expect("cert end token");
            // Byte right after the first cert end token must be a newline so the
            // following PEM block parses correctly.
            let separator_index = cert_end + b"-----END-----".len();
            assert_eq!(
                written.get(separator_index).copied(),
                Some(b'\n'),
                "expected newline inserted after cert when it lacks one"
            );
        }

        #[test]
        fn drop_removes_temp_file() {
            let dir = TempDir::new("drop");
            let cert = dir.write("c.crt", b"CERT\n");
            let key = dir.write("c.key", b"KEY\n");

            let combined = CombinedPemFile::create(&cert, &key).expect("combined pem creates");
            let path = combined.path().to_path_buf();
            assert!(path.exists(), "temp pem should exist before drop");

            drop(combined);

            assert!(!path.exists(), "temp pem should be removed on drop");
        }

        #[test]
        fn create_with_nonexistent_cert_returns_error() {
            let dir = TempDir::new("missingcert");
            let missing = dir.path.join("does-not-exist.crt");
            let key = dir.write("c.key", b"KEY\n");

            let err = CombinedPemFile::create(&missing, &key)
                .expect_err("missing cert should propagate io::Error");
            assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        }

        #[cfg(unix)]
        #[test]
        fn combined_pem_file_has_0600_permissions_on_unix() {
            use std::os::unix::fs::PermissionsExt;

            let dir = TempDir::new("perms");
            let cert = dir.write("c.crt", b"CERT\n");
            let key = dir.write("c.key", b"KEY\n");

            let combined = CombinedPemFile::create(&cert, &key).expect("combined pem creates");
            let meta = std::fs::metadata(combined.path()).expect("metadata for combined pem");
            let mode = meta.permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "expected 0600 perms, got {:o}", mode);
        }

        // Tiny substring search to avoid pulling in a new dependency for tests.
        fn twoway_find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
            if needle.is_empty() || needle.len() > haystack.len() {
                return None;
            }
            haystack
                .windows(needle.len())
                .position(|window| window == needle)
        }
    }

    #[test]
    fn mongodb_metadata_advertises_chart_authoring() {
        assert!(
            MONGODB_METADATA
                .capabilities
                .contains(DriverCapabilities::CHART_AUTHORING),
            "CHART_AUTHORING must be set: MongoDB advertises INSTANCE_METRICS and needs \
             CHART_AUTHORING so the sidebar surfaces Dashboards / Saved Charts folders"
        );
    }

    #[test]
    fn mongodb_metadata_advertises_instance_metrics() {
        assert!(
            MONGODB_METADATA
                .capabilities
                .contains(DriverCapabilities::INSTANCE_METRICS),
            "INSTANCE_METRICS must remain set on MongoDB driver"
        );
    }

    #[test]
    fn mongo_ssl_mode_verify_with_separate_cert_and_key_uses_combined_pem_path() {
        // Simulates the post-concatenation hand-off: callers resolve the combined
        // temp PEM path before invoking the URI-params helper.
        let combined_path = "/tmp/dbflux-mongo-pem-xyz.pem";
        let params = mongo_ssl_mode_to_uri_params(
            Some("verify"),
            Some("/etc/ssl/ca.pem"),
            Some(combined_path),
        )
        .expect("verify with combined pem path should embed tlsCertificateKeyFile");

        assert!(params.contains("tls=true"));
        assert!(params.contains("tlsCAFile=%2Fetc%2Fssl%2Fca.pem"));
        assert!(params.contains("tlsCertificateKeyFile=%2Ftmp%2Fdbflux-mongo-pem-xyz.pem"));
    }

    // --- Phase 2.4: URI transform splits password (R-SEC-1 / C1 / ADR-1) ---

    #[test]
    fn uri_transform_splits_password() {
        use dbflux_core::secrecy::ExposeSecret;
        use dbflux_core::{FieldExportTransform, FormValues};

        let driver = MongoDriver;
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "true".to_string());
        values.insert(
            "uri".to_string(),
            "mongodb://alice:s3cr3t@cluster.example.net/mydb".to_string(),
        );

        let transform = driver.export_field_transform("uri", &values);

        let FieldExportTransform::SplitSecret { skeleton, secret } = transform else {
            panic!("expected SplitSecret but got None");
        };

        assert!(
            !skeleton.contains("s3cr3t"),
            "skeleton must not contain the password: {skeleton}"
        );
        assert_eq!(secret.expose_secret(), "s3cr3t");
    }

    #[test]
    fn uri_transform_srv_splits_password() {
        use dbflux_core::secrecy::ExposeSecret;
        use dbflux_core::{FieldExportTransform, FormValues};

        let driver = MongoDriver;
        let mut values = FormValues::new();
        values.insert("use_uri".to_string(), "true".to_string());
        values.insert(
            "uri".to_string(),
            "mongodb+srv://alice:s3cr3t@cluster0.example.net/main".to_string(),
        );

        let transform = driver.export_field_transform("uri", &values);

        let FieldExportTransform::SplitSecret { skeleton, secret } = transform else {
            panic!("expected SplitSecret for SRV URI but got None");
        };

        assert!(!skeleton.contains("s3cr3t"));
        assert!(skeleton.starts_with("mongodb+srv://"));
        assert_eq!(secret.expose_secret(), "s3cr3t");
    }

    mod read_only {
        use super::*;
        use dbflux_core::{ExecutionClassification, ReadOnlyEnforcement};

        /// A connection whose client points at a closed local port. Building
        /// the client contacts no server, and an operation that does reach
        /// for one fails with a server-selection error after a short timeout,
        /// so a refusal naming the ceiling proves nothing was sent.
        fn offline_connection() -> MongoConnection {
            let uri = "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=200&connectTimeoutMS=200";
            let client = Client::with_uri_str(uri).expect("client options parse without a server");

            MongoConnection {
                client: Arc::new(Mutex::new(client)),
                default_database: Some("testdb".to_string()),
                schema_settings: MongoSchemaSettings {
                    schema_sample_size: 100,
                    show_system_databases: false,
                },
                ssh_tunnel: None,
                connection_uri: uri.to_string(),
                active_query: RwLock::new(None),
                cancelled: Arc::new(AtomicBool::new(false)),
                _tls_pem_guard: None,
            }
        }

        fn read_only_request(
            query: &str,
            ceiling: Option<ExecutionClassification>,
        ) -> QueryRequest {
            let request = QueryRequest::new(query).with_read_only(ReadOnlyEnforcement::Required);

            match ceiling {
                Some(ceiling) => request.with_confirmed_ceiling(ceiling),
                None => request,
            }
        }

        fn is_server_selection_failure(message: &str) -> bool {
            message.to_ascii_lowercase().contains("server selection")
        }

        fn assert_refused_by_ceiling(connection: &MongoConnection, request: &QueryRequest) {
            match connection.execute(request) {
                Err(DbError::QueryFailed(error)) => {
                    let message = error.to_string();
                    assert!(
                        message.contains("ceiling"),
                        "{}: expected a ceiling refusal, got {message}",
                        request.sql
                    );
                }
                other => panic!("{}: expected a ceiling refusal, got {other:?}", request.sql),
            }
        }

        /// Runs a script under `Required` and asserts it stopped before any
        /// operation reached the server: the run reports a failure, no
        /// dispatched operation succeeded, and the failure is not a
        /// server-selection error.
        fn assert_script_stopped_before_the_server(
            connection: &MongoConnection,
            request: &QueryRequest,
        ) -> String {
            let result = connection
                .execute(request)
                .unwrap_or_else(|error| panic!("{}: script must run, got {error:?}", request.sql));
            let extra = result.metadata_extra.unwrap_or_default();

            let message = extra
                .get("script_failure")
                .and_then(|failure| failure["message"].as_str())
                .unwrap_or_else(|| panic!("{}: the script must stop", request.sql))
                .to_string();
            assert!(
                !is_server_selection_failure(&message),
                "{}: the operation reached for the server: {message}",
                request.sql
            );

            let operations = extra
                .get("script_operations")
                .and_then(|operations| operations.as_array())
                .cloned()
                .unwrap_or_default();
            assert!(
                operations
                    .iter()
                    .all(|operation| operation["outcome"] != "success"),
                "{}: no operation may succeed: {operations:?}",
                request.sql
            );

            message
        }

        #[test]
        fn metadata_declares_read_only_enforcement() {
            assert!(MONGODB_METADATA.enforces_read_only());
        }

        #[test]
        fn required_refuses_single_statement_writes_before_any_server_call() {
            let connection = offline_connection();

            for query in [
                r#"db.users.insertOne({"name": "a"})"#,
                r#"db.users.insertMany([{"name": "a"}])"#,
                r#"db.users.updateOne({}, {"$set": {"a": 1}})"#,
                r#"db.users.updateMany({"a": 1}, {"$set": {"a": 2}})"#,
                r#"db.users.replaceOne({}, {"a": 1})"#,
                r#"db.users.deleteOne({})"#,
                r#"db.users.deleteMany({"a": 1})"#,
                "db.users.drop()",
                "db.dropDatabase()",
                r#"db.createCollection("archive")"#,
                r#"db.runCommand({"ping": 1})"#,
                r#"db.runCommand({"insert": "users", "documents": [{"a": 1}]})"#,
                r#"db.runCommand({"findAndModify": "users", "update": {"$set": {"a": 1}}})"#,
                r#"db.adminCommand({"renameCollection": "testdb.a", "to": "testdb.b"})"#,
                r#"db.users.aggregate([{"$out": "archive"}])"#,
                r#"db.users.aggregate([{"$match": {}}, {"$merge": {"into": "archive"}}])"#,
                r#"db.users.aggregate([{"$facet": {"copy": [{"$merge": "archive"}]}}])"#,
                r#"db.users.aggregate([{"$lookup": {"from": "o", "pipeline": [{"$out": "archive"}], "as": "x"}}])"#,
                r#"db.users.aggregate([{"$unionWith": {"coll": "o", "pipeline": [{"$merge": "archive"}]}}])"#,
                r#"{"collection": "users", "pipeline": [{"$out": "archive"}]}"#,
                r#"{"collection": "users", "replace": {"filter": {}, "replacement": {"a": 1}}}"#,
            ] {
                assert_refused_by_ceiling(
                    &connection,
                    &read_only_request(query, Some(ExecutionClassification::Read)),
                );
            }
        }

        #[test]
        fn required_refuses_unsupported_single_statement_operations_without_a_server_call() {
            let connection = offline_connection();

            for query in [
                r#"db.users.findOneAndUpdate({}, {"$set": {"a": 1}})"#,
                r#"db.users.findOneAndDelete({})"#,
                r#"db.users.findOneAndReplace({}, {"a": 1})"#,
                r#"db.users.bulkWrite([{"insertOne": {"document": {"a": 1}}}])"#,
                r#"db.users.mapReduce("function() {}", "function() {}", {"out": "x"})"#,
                r#"db.users.renameCollection("archive")"#,
                r#"db.users.createIndex({"a": 1})"#,
                r#"db.users.copyTo("archive")"#,
                r#"db.eval("1")"#,
                r#"db.getSiblingDB("admin").runCommand({"ping": 1})"#,
                r#"db.users.find({}).forEach(function (d) {})"#,
            ] {
                let request = read_only_request(query, Some(ExecutionClassification::Read));
                match connection.execute(&request) {
                    Ok(result) => {
                        let message = result
                            .metadata_extra
                            .as_ref()
                            .and_then(|extra| extra.get("script_failure"))
                            .and_then(|failure| failure["message"].as_str())
                            .map(str::to_string)
                            .unwrap_or_else(|| panic!("{query}: must not succeed"));
                        assert!(!is_server_selection_failure(&message), "{query}: {message}");
                    }
                    Err(DbError::NotSupported(message)) => {
                        panic!("{query}: Required must be honoured, got NotSupported({message})")
                    }
                    Err(error) => {
                        let message = error.to_string();
                        assert!(!is_server_selection_failure(&message), "{query}: {message}");
                    }
                }
            }
        }

        #[test]
        fn required_stops_script_writes_before_any_server_call() {
            let connection = offline_connection();

            for script in [
                "var n = 1; db.users.insertOne({name: 'a'});",
                "var n = 1; db.users.insertMany([{name: 'a'}]);",
                "var n = 1; db.users.updateOne({}, {$set: {a: 1}});",
                "var n = 1; db.users.updateMany({}, {$set: {a: 1}});",
                "var n = 1; db.users.replaceOne({}, {a: 1});",
                "var n = 1; db.users.deleteOne({});",
                "var n = 1; db.users.deleteMany({});",
                "var n = 1; db.users.drop();",
                "var n = 1; db.dropDatabase();",
                "var n = 1; db.createCollection('archive');",
                "var n = 1; db.runCommand({ping: 1});",
                "var n = 1; db.runCommand({insert: 'users', documents: [{a: 1}]});",
                "var n = 1; db.getSiblingDB.runCommand({ping: 1});",
                "var n = 1; db.users.aggregate([{$out: 'archive'}]);",
                "var n = 1; db.users.aggregate([{$merge: {into: 'archive'}}]);",
                "var n = 1; db.users.aggregate([{$facet: {copy: [{$merge: 'archive'}]}}]);",
                "var n = 1; db.users.aggregate([{$lookup: {from: 'o', pipeline: [{$out: 'archive'}], as: 'x'}}]);",
                "var n = 1; db.users.aggregate([{$unionWith: {coll: 'o', pipeline: [{$merge: 'archive'}]}}]);",
                "var stage = {}; stage['$mer' + 'ge'] = 'archive'; db.users.aggregate([stage]);",
                "const m = 'insert' + 'One'; db.users[m]({a: 1});",
                "var n = 1; db.users.findOneAndUpdate({}, {$set: {a: 1}});",
                "var n = 1; db.users.findOneAndDelete({});",
                "var n = 1; db.users.findOneAndReplace({}, {a: 1});",
                "var n = 1; db.users.bulkWrite([{insertOne: {document: {a: 1}}}]);",
                "var n = 1; db.users.mapReduce('function() {}', 'function() {}', {out: 'x'});",
                "var n = 1; db.users.renameCollection('archive');",
                "var n = 1; db.users.createIndex({a: 1});",
                "var n = 1; db.users.copyTo('archive');",
                "var n = 1; db.eval('1');",
                "var n = 1; db.adminCommand({ping: 1});",
                "var n = 1; db.getSiblingDB('admin').runCommand({ping: 1});",
                "var n = 1; new Mongo().getDB('admin');",
                "var n = 1; load('other.js');",
                "var n = 1; db.fs.files.insertOne({filename: 'a'});",
            ] {
                assert_script_stopped_before_the_server(
                    &connection,
                    &read_only_request(script, Some(ExecutionClassification::Read)),
                );
            }
        }

        #[test]
        fn required_refuses_change_streams_before_any_server_call() {
            let connection = offline_connection();

            for query in [
                r#"db.users.aggregate([{"$changeStream": {}}])"#,
                r#"db.users.aggregate([{"$facet": {"s": [{"$changeStream": {}}]}}])"#,
                r#"{"collection": "users", "pipeline": [{"$changeStream": {}}]}"#,
            ] {
                let request = read_only_request(query, Some(ExecutionClassification::Read));
                match connection.execute(&request) {
                    Err(DbError::QueryFailed(error)) => {
                        assert!(
                            error.to_string().contains("change stream"),
                            "{query}: {error}"
                        );
                    }
                    other => panic!("{query}: expected a change stream refusal, got {other:?}"),
                }
            }

            for script in [
                "var n = 1; db.users.aggregate([{$changeStream: {}}]);",
                "var n = 1; db.users.aggregate([{$unionWith: {coll: 'o', pipeline: [{$changeStream: {}}]}}]);",
                "var n = 1; db.users.watch();",
            ] {
                assert_script_stopped_before_the_server(
                    &connection,
                    &read_only_request(script, Some(ExecutionClassification::Read)),
                );
            }
        }

        #[test]
        fn required_forces_a_read_ceiling_over_a_higher_confirmed_one() {
            let connection = offline_connection();

            for ceiling in [
                None,
                Some(ExecutionClassification::Write),
                Some(ExecutionClassification::Destructive),
                Some(ExecutionClassification::AdminDestructive),
            ] {
                assert_refused_by_ceiling(
                    &connection,
                    &read_only_request(r#"db.users.insertOne({"a": 1})"#, ceiling),
                );

                let message = assert_script_stopped_before_the_server(
                    &connection,
                    &read_only_request("var n = 1; db.users.deleteMany({});", ceiling),
                );
                assert!(message.contains("Read ceiling"), "{ceiling:?}: {message}");
            }
        }

        #[test]
        fn required_keeps_a_lower_confirmed_ceiling() {
            let connection = offline_connection();

            assert_refused_by_ceiling(
                &connection,
                &read_only_request(
                    r#"db.users.find({})"#,
                    Some(ExecutionClassification::Metadata),
                ),
            );

            let message = assert_script_stopped_before_the_server(
                &connection,
                &read_only_request(
                    "var n = 1; db.users.find({});",
                    Some(ExecutionClassification::Metadata),
                ),
            );
            assert!(message.contains("Metadata ceiling"), "{message}");
        }

        #[test]
        fn required_lets_reads_reach_the_server() {
            let connection = offline_connection();

            for query in [
                r#"db.users.find({"a": 1})"#,
                r#"db.users.findOne({})"#,
                r#"db.users.aggregate([{"$match": {}}, {"$group": {"_id": "$merge"}}])"#,
                r#"db.users.countDocuments({})"#,
                "db.getCollectionNames()",
                "db.stats()",
                r#"{"collection": "users", "filter": {}}"#,
            ] {
                match connection.execute(&read_only_request(
                    query,
                    Some(ExecutionClassification::Read),
                )) {
                    Err(DbError::NotSupported(message)) => {
                        panic!("{query}: Required must be honoured, got NotSupported({message})")
                    }
                    Err(error) => {
                        let message = error.to_string();
                        assert!(
                            is_server_selection_failure(&message),
                            "{query}: a read must pass the ceiling and reach for the server: {message}"
                        );
                    }
                    Ok(_) => panic!("{query}: no server is listening, the read cannot succeed"),
                }
            }

            for script in [
                "var n = 1; db.users.find({a: 1});",
                "var n = 1; db.users.aggregate([{$match: {}}]);",
                "var n = 1; db.users.countDocuments({});",
            ] {
                let result = connection
                    .execute(&read_only_request(
                        script,
                        Some(ExecutionClassification::Read),
                    ))
                    .unwrap_or_else(|error| panic!("{script}: must run, got {error:?}"));
                let message = result
                    .metadata_extra
                    .as_ref()
                    .and_then(|extra| extra.get("script_failure"))
                    .and_then(|failure| failure["message"].as_str())
                    .unwrap_or_default()
                    .to_string();
                assert!(
                    is_server_selection_failure(&message),
                    "{script}: a read must pass the ceiling and reach for the server: {message}"
                );
            }
        }
    }
}

#[cfg(test)]
mod row_budget_tests {
    use super::*;

    #[test]
    fn unlimited_budget_keeps_every_row() {
        let mut budget = RowBudget::new(None);
        let mut rows = vec![1, 2, 3];
        assert!(!budget.retain(&mut rows));
        assert_eq!(rows, vec![1, 2, 3]);
        assert_eq!(budget.collect_cap(), None);
    }

    #[test]
    fn budget_is_shared_across_result_sets() {
        let mut budget = RowBudget::new(Some(3));
        let mut first = vec![1, 2];
        let mut second = vec![3, 4];
        let mut third = vec![5];
        assert!(!budget.retain(&mut first));
        assert!(budget.retain(&mut second));
        assert!(budget.retain(&mut third));
        assert_eq!(first, vec![1, 2]);
        assert_eq!(second, vec![3]);
        assert!(third.is_empty());
    }

    #[test]
    fn exact_fit_is_not_truncated() {
        let mut budget = RowBudget::new(Some(2));
        let mut rows = vec![1, 2];
        assert!(!budget.retain(&mut rows));
        let mut empty: Vec<i32> = Vec::new();
        assert!(!budget.retain(&mut empty));
    }

    #[test]
    fn zero_budget_drops_every_row_and_flags_only_non_empty_sets() {
        let mut budget = RowBudget::new(Some(0));
        let mut rows = vec![1];
        assert!(budget.retain(&mut rows));
        assert!(rows.is_empty());
        let mut empty: Vec<i32> = Vec::new();
        assert!(!budget.retain(&mut empty));
    }

    #[test]
    fn collect_cap_peeks_one_row_past_the_remaining_budget() {
        let mut budget = RowBudget::new(Some(5));
        assert_eq!(budget.collect_cap(), Some(6));
        let mut rows = vec![1, 2];
        budget.retain(&mut rows);
        assert_eq!(budget.collect_cap(), Some(4));
    }

    #[test]
    fn metadata_declares_request_row_limit() {
        assert!(
            MONGODB_METADATA
                .capabilities
                .contains(DriverCapabilities::REQUEST_ROW_LIMIT)
        );
    }

    #[test]
    fn script_statement_result_keeps_the_truncation_flag_beside_its_index() {
        let statement = dbflux_js::ScriptStatementResult {
            index: 1,
            documents: vec![serde_json::json!({"_id": 1}), serde_json::json!({"_id": 2})],
            counts: Default::default(),
        };
        let mut budget = RowBudget::new(Some(1));

        let result =
            script_statement_result(&statement, &mut budget, true, std::time::Duration::ZERO);

        assert_eq!(result.rows.len(), 1);
        assert!(result.rows_truncated());
        assert_eq!(
            result
                .metadata_extra
                .as_ref()
                .and_then(|metadata| metadata.get("script_statement_index")),
            Some(&serde_json::json!(1))
        );
    }

    #[test]
    fn script_scalar_replies_survive_an_exhausted_budget() {
        let count = dbflux_js::ScriptStatementResult {
            index: 2,
            documents: vec![serde_json::json!(42)],
            counts: Default::default(),
        };
        let mut budget = RowBudget::new(Some(0));

        let result = script_statement_result(&count, &mut budget, false, std::time::Duration::ZERO);

        assert_eq!(result.rows.len(), 1);
        assert!(!result.rows_truncated());
    }

    #[test]
    fn dropped_documents_do_not_add_columns() {
        let documents = vec![doc! { "_id": 1 }, doc! { "_id": 2, "extra": 1 }];
        let mut budget = RowBudget::new(Some(1));

        let result =
            bounded_documents_to_result(documents, &mut budget).expect("documents convert");

        assert_eq!(result.rows.len(), 1);
        let names: Vec<&str> = result
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        assert_eq!(names, vec!["_id"]);
        assert!(budget.dropped_rows());
    }

    #[test]
    fn dropped_script_documents_do_not_add_columns() {
        let statement = dbflux_js::ScriptStatementResult {
            index: 0,
            documents: vec![
                serde_json::json!({"_id": 1}),
                serde_json::json!({"_id": 2, "extra": 1}),
            ],
            counts: Default::default(),
        };
        let mut budget = RowBudget::new(Some(1));

        let result =
            script_statement_result(&statement, &mut budget, true, std::time::Duration::ZERO);

        assert_eq!(result.rows.len(), 1);
        assert!(result.rows_truncated());
        let names: Vec<&str> = result
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect();
        assert_eq!(names, vec!["_id"]);
    }

    #[test]
    fn only_script_reads_and_listings_return_rows() {
        for method in ["find", "aggregate", "getCollectionNames", "listCollections"] {
            assert!(script_method_returns_rows(method), "{method}");
        }
        for method in [
            "countDocuments",
            "insertOne",
            "insertMany",
            "updateMany",
            "deleteOne",
            "runCommand",
            "stats",
            "serverStatus",
            "unknownMethod",
        ] {
            assert!(!script_method_returns_rows(method), "{method}");
        }
    }
}
