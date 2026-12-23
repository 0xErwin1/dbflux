use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    DatabaseCategory, DbConfig, DbDriver, DbError, DbKind, DeploymentClass, DriverCapabilities,
    DriverFormDef, DriverKey, DriverMetadata, FormFieldKind, FormSection, FormTab, FormValues,
    Icon, MutationRequest, OrderByMode, PaginationStyle, PlaceholderStyle, QueryCapabilities,
    QueryGenError, QueryGenerator, QueryLanguage, ReadTemplateRequest, SelectQuery,
    SqlMutationGenerator, SyntaxInfo, TransferFamily, VisualQuerySpec, WhereOperator, field,
    field_password, field_required, with_default, with_help,
};

use dbflux_egress_http::EgressPolicy;

use crate::connection::CoordinatorConnection;
use crate::dialect::TRINO_DIALECT;
use crate::error_formatter::CoordinatorErrors;
use crate::product::{Product, TRINO};
use crate::protocol::{ProtocolClient, ProtocolSettings, validate_endpoint};

const DEFAULT_REQUEST_TIMEOUT_SECONDS: u64 = 30;
const MAX_REQUEST_TIMEOUT_SECONDS: u64 = i32::MAX as u64;

pub static METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| {
    coordinator_metadata(
        "trino",
        "Trino",
        "Distributed SQL query engine over its REST client protocol",
        Icon::Trino,
    )
});

pub(crate) fn trino_metadata() -> &'static DriverMetadata {
    &METADATA
}

/// The metadata every coordinator driver declares: a read-oriented SQL engine
/// whose writes and transactions depend on the connector behind each catalog.
/// Only the identity differs between products.
pub fn coordinator_metadata(
    id: &str,
    display_name: &str,
    description: &str,
    icon: Icon,
) -> DriverMetadata {
    DriverMetadata {
        id: id.to_string(),
        display_name: display_name.to_string(),
        description: description.to_string(),
        category: DatabaseCategory::Relational,
        transfer_family: TransferFamily::Incompatible,
        deployment_class: Some(DeploymentClass::SelfHosted),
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
                | DriverCapabilities::CHART_AUTHORING.bits()
                | DriverCapabilities::EXPORT_CSV.bits()
                | DriverCapabilities::EXPORT_JSON.bits()
                | DriverCapabilities::QUERY_CANCELLATION.bits()
                | DriverCapabilities::REQUEST_ROW_LIMIT.bits()
                | DriverCapabilities::PROVIDED_STREAM.bits(),
        ),
        default_port: Some(8080),
        uri_scheme: "http".to_string(),
        icon,
        syntax: Some(SyntaxInfo {
            identifier_quote: '"',
            string_quote: '\'',
            placeholder_style: PlaceholderStyle::QuestionMark,
            supports_schemas: true,
            default_schema: None,
            case_sensitive_identifiers: false,
            misreads_unknown_quoted_identifiers: false,
        }),
        query: Some(QueryCapabilities {
            pagination: vec![PaginationStyle::Offset],
            where_operators: vec![
                WhereOperator::Eq,
                WhereOperator::Ne,
                WhereOperator::Gt,
                WhereOperator::Gte,
                WhereOperator::Lt,
                WhereOperator::Lte,
                WhereOperator::Like,
                WhereOperator::Null,
                WhereOperator::In,
                WhereOperator::NotIn,
                WhereOperator::And,
                WhereOperator::Or,
                WhereOperator::Not,
            ],
            supports_order_by: true,
            order_by_mode: OrderByMode::AnyColumns,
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
            // The structured plan views call `Connection::query_plan`, which this
            // driver does not implement. `EXPLAIN` still runs as plain SQL.
            supports_explain: false,
            supports_explain_analyze: false,
            max_query_parameters: 0,
            max_order_by_columns: 0,
            max_group_by_columns: 0,
        }),
        // Writes depend on the connector behind each catalog, so the driver
        // declares no mutation, DDL or transaction contract.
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

pub static TRINO_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".to_string(),
        label: "Main".to_string(),
        sections: vec![
            FormSection {
                title: "Server".to_string(),
                icon: Some(dbflux_core::FormSectionIcon::Server),
                fields: vec![
                    with_default(
                        field_required(
                            "url",
                            "Coordinator URL",
                            FormFieldKind::Text,
                            "http://localhost:8080",
                        ),
                        "http://localhost:8080",
                    ),
                    with_help(
                        field("catalog", "Catalog", FormFieldKind::Text, "hive"),
                        "Optional. Leave empty to choose a catalog from the sidebar",
                    ),
                    with_help(
                        field("schema", "Schema", FormFieldKind::Text, "default"),
                        "Optional. Used for unqualified table names",
                    ),
                    with_default(
                        field(
                            "request_timeout_seconds",
                            "Request Timeout (seconds)",
                            FormFieldKind::Number,
                            "30",
                        ),
                        "30",
                    ),
                ],
            },
            FormSection {
                title: "Authentication".to_string(),
                icon: Some(dbflux_core::FormSectionIcon::Authentication),
                fields: vec![
                    with_default(
                        field_required("user", "User", FormFieldKind::Text, "dbflux"),
                        "dbflux",
                    ),
                    with_help(
                        field_password(),
                        "Optional. Stored securely; sent using HTTP Basic Auth, which needs an https:// URL",
                    ),
                ],
            },
        ],
    }],
});

/// The connection settings of a coordinator profile, whatever the product's
/// `DbConfig` variant looks like.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionSettings {
    pub url: String,
    pub user: String,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub request_timeout_seconds: Option<u64>,
}

impl ConnectionSettings {
    /// Reads and validates the connection form. A password needs an `https://`
    /// URL for every product.
    pub fn from_form(product: &Product, values: &FormValues) -> Result<Self, DbError> {
        let url = required_value(values, "url", "Coordinator URL")?;
        let endpoint =
            validate_endpoint(&url).map_err(|error| DbError::InvalidProfile(error.to_string()))?;
        if endpoint.scheme() != "https"
            && values
                .get("password")
                .is_some_and(|password| !password.is_empty())
        {
            return Err(DbError::InvalidProfile(format!(
                "A password requires an https:// URL: {}",
                product.insecure_transport_reason
            )));
        }
        Ok(Self {
            url,
            user: required_value(values, "user", "User")?,
            catalog: optional_value(values, "catalog"),
            schema: optional_value(values, "schema"),
            request_timeout_seconds: request_timeout(values)?,
        })
    }

    /// The form values that describe these settings; the password is never
    /// part of them.
    pub fn to_form(&self) -> FormValues {
        let mut values = HashMap::new();
        values.insert("url".to_string(), self.url.clone());
        values.insert("user".to_string(), self.user.clone());
        values.insert(
            "catalog".to_string(),
            self.catalog.clone().unwrap_or_default(),
        );
        values.insert(
            "schema".to_string(),
            self.schema.clone().unwrap_or_default(),
        );
        values.insert(
            "request_timeout_seconds".to_string(),
            self.request_timeout_seconds
                .unwrap_or(DEFAULT_REQUEST_TIMEOUT_SECONDS)
                .to_string(),
        );
        values
    }

    /// Connects as `profile` asks. A hop from the daemon means strict egress
    /// through it; without one, the profile's own `egress_tls` setting
    /// decides between the desktop's behaviour and strict egress.
    pub fn connect_profile(
        &self,
        product: &'static Product,
        profile: &dbflux_core::ConnectionProfile,
        password: Option<&SecretString>,
        hop: Option<Arc<dyn dbflux_core::StreamDialer>>,
    ) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
        let egress = match hop {
            Some(dialer) => EgressPolicy::through(dialer),
            None => EgressPolicy::from_settings(profile.connection_settings.as_ref())?,
        };
        self.connect(product, password, egress)
    }

    pub fn connect(
        &self,
        product: &'static Product,
        password: Option<&SecretString>,
        egress: EgressPolicy,
    ) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
        let errors = CoordinatorErrors::new(product);
        let timeout = self
            .request_timeout_seconds
            .unwrap_or(DEFAULT_REQUEST_TIMEOUT_SECONDS);
        if timeout == 0 || timeout > MAX_REQUEST_TIMEOUT_SECONDS {
            return Err(DbError::InvalidProfile(format!(
                "Request timeout must be between 1 and {MAX_REQUEST_TIMEOUT_SECONDS} seconds"
            )));
        }
        let endpoint =
            validate_endpoint(&self.url).map_err(|error| errors.into_connection_error(&error))?;
        egress.check_endpoint(&endpoint)?;
        let client = ProtocolClient::new(ProtocolSettings {
            flavor: product.flavor,
            endpoint: self.url.clone(),
            user: self.user.clone(),
            password: password.cloned(),
            catalog: self.catalog.clone(),
            schema: self.schema.clone(),
            timeout: Duration::from_secs(timeout),
            egress,
        })
        .map_err(|error| errors.into_connection_error(&error))?;
        let connection = CoordinatorConnection::new(client, product);
        connection
            .validate_connection()
            .map_err(|error| errors.into_connection_error(&error))?;
        Ok(Box::new(connection))
    }
}

pub struct TrinoDriver;

/// Whether strict egress accepts a coordinator URL.
pub fn check_strict_endpoint(url: &str) -> Result<(), DbError> {
    EgressPolicy::strict().check_url(url)
}

impl TrinoDriver {
    pub fn new() -> Self {
        Self
    }
}

impl Default for TrinoDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl DbDriver for TrinoDriver {
    fn daemon_egress_refusal(
        &self,
        profile: &dbflux_core::ConnectionProfile,
        mode: dbflux_core::DaemonEgressMode,
    ) -> Option<String> {
        dbflux_core::daemon_egress::gated_refusal(self, profile, mode, |hardened| {
            match &hardened.config {
                DbConfig::Trino { url, .. } => check_strict_endpoint(url),
                _ => Ok(()),
            }
        })
    }

    fn kind(&self) -> DbKind {
        DbKind::Trino
    }

    fn metadata(&self) -> &DriverMetadata {
        &METADATA
    }

    fn form_definition(&self) -> &DriverFormDef {
        &TRINO_FORM
    }

    fn driver_key(&self) -> DriverKey {
        "builtin:trino".into()
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let settings = ConnectionSettings::from_form(&TRINO, values)?;
        Ok(DbConfig::Trino {
            url: settings.url,
            user: settings.user,
            catalog: settings.catalog,
            schema: settings.schema,
            request_timeout_seconds: settings.request_timeout_seconds,
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        match config {
            DbConfig::Trino {
                url,
                user,
                catalog,
                schema,
                request_timeout_seconds,
            } => ConnectionSettings {
                url: url.clone(),
                user: user.clone(),
                catalog: catalog.clone(),
                schema: schema.clone(),
                request_timeout_seconds: *request_timeout_seconds,
            }
            .to_form(),
            _ => HashMap::new(),
        }
    }

    fn connect_with_secrets(
        &self,
        profile: &dbflux_core::ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
        let DbConfig::Trino {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        } = &profile.config
        else {
            return Err(DbError::InvalidProfile(
                "Expected Trino configuration".to_string(),
            ));
        };
        ConnectionSettings {
            url: url.clone(),
            user: user.clone(),
            catalog: catalog.clone(),
            schema: schema.clone(),
            request_timeout_seconds: *request_timeout_seconds,
        }
        .connect_profile(&TRINO, profile, password, None)
    }

    fn connect_with_transport(
        &self,
        profile: &dbflux_core::ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
        transport: Arc<dyn dbflux_core::StreamDialer>,
    ) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
        let DbConfig::Trino {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        } = &profile.config
        else {
            return Err(DbError::InvalidProfile(
                "Expected Trino configuration".to_string(),
            ));
        };
        ConnectionSettings {
            url: url.clone(),
            user: user.clone(),
            catalog: catalog.clone(),
            schema: schema.clone(),
            request_timeout_seconds: *request_timeout_seconds,
        }
        .connect_profile(&TRINO, profile, password, Some(transport))
    }

    fn test_connection(&self, profile: &dbflux_core::ConnectionProfile) -> Result<(), DbError> {
        self.connect(profile).map(|_| ())
    }
}

fn required_value(values: &FormValues, key: &str, label: &str) -> Result<String, DbError> {
    optional_value(values, key)
        .ok_or_else(|| DbError::InvalidProfile(format!("{label} is required")))
}

fn optional_value(values: &FormValues, key: &str) -> Option<String> {
    values
        .get(key)
        .map(|value| value.trim())
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn request_timeout(values: &FormValues) -> Result<Option<u64>, DbError> {
    let Some(text) = optional_value(values, "request_timeout_seconds") else {
        return Ok(None);
    };
    let timeout = text.parse::<u64>().map_err(|_| {
        DbError::InvalidProfile("Request timeout must be a whole number".to_string())
    })?;
    if timeout == 0 {
        return Err(DbError::InvalidProfile(
            "Request timeout must be greater than zero".to_string(),
        ));
    }
    if timeout > MAX_REQUEST_TIMEOUT_SECONDS {
        return Err(DbError::InvalidProfile(format!(
            "Request timeout must not exceed {MAX_REQUEST_TIMEOUT_SECONDS} seconds"
        )));
    }
    Ok(Some(timeout))
}

/// Offers read templates and visual SELECTs but never a mutation: what a
/// catalog accepts for writes depends on its connector.
pub(crate) struct ReadOnlyTrinoGenerator {
    inner: SqlMutationGenerator,
}

impl ReadOnlyTrinoGenerator {
    const fn new() -> Self {
        Self {
            inner: SqlMutationGenerator::new(&TRINO_DIALECT),
        }
    }
}

impl QueryGenerator for ReadOnlyTrinoGenerator {
    fn supported_categories(&self) -> &'static [dbflux_core::MutationCategory] {
        &[]
    }

    fn generate_mutation(
        &self,
        _mutation: &MutationRequest,
    ) -> Option<dbflux_core::GeneratedQuery> {
        None
    }

    fn generate_read_template(
        &self,
        request: &ReadTemplateRequest<'_>,
    ) -> Option<dbflux_core::GeneratedQuery> {
        self.inner.generate_read_template(request)
    }

    fn generate_select(
        &self,
        spec: &VisualQuerySpec,
    ) -> Result<Option<SelectQuery>, QueryGenError> {
        self.inner.generate_select(spec).map(|query| {
            query.map(|query| SelectQuery {
                sql: query.materialize_for_editor(&TRINO_DIALECT),
                params: Vec::new(),
            })
        })
    }

    fn materialize_select_for_editor(&self, query: &SelectQuery) -> String {
        query.sql.clone()
    }
}

pub(crate) static READ_ONLY_GENERATOR: ReadOnlyTrinoGenerator = ReadOnlyTrinoGenerator::new();

#[cfg(test)]
mod tests {
    use super::{
        MAX_REQUEST_TIMEOUT_SECONDS, METADATA, READ_ONLY_GENERATOR, TRINO_FORM, TrinoDriver,
    };
    use dbflux_core::{
        Comparator, DbConfig, DbDriver, DbError, DbKind, DriverCapabilities, FilterNode,
        FormValues, Icon, LiteralValue, PaginationStyle, Predicate, PredicateValue, Projection,
        QueryGenerator, SourceTable, VisualQuerySpec,
    };

    fn values(url: &str) -> FormValues {
        FormValues::from([
            ("url".to_string(), url.to_string()),
            ("user".to_string(), "alice".to_string()),
        ])
    }

    #[test]
    fn metadata_declares_the_trino_contract() {
        assert_eq!(METADATA.id, "trino");
        assert_eq!(METADATA.display_name, "Trino");
        assert_eq!(METADATA.default_port, Some(8080));
        assert_eq!(METADATA.uri_scheme, "http");
        assert!(matches!(METADATA.icon, Icon::Trino));
        for capability in [
            DriverCapabilities::MULTIPLE_DATABASES,
            DriverCapabilities::SCHEMAS,
            DriverCapabilities::QUERY_CANCELLATION,
            DriverCapabilities::REQUEST_ROW_LIMIT,
            DriverCapabilities::CHART_AUTHORING,
        ] {
            assert!(METADATA.capabilities.contains(capability));
        }
        let syntax = METADATA.syntax.as_ref().unwrap();
        assert_eq!(syntax.identifier_quote, '"');
        assert!(syntax.supports_schemas);
        assert!(!syntax.case_sensitive_identifiers);
        assert_eq!(
            METADATA.query.as_ref().unwrap().pagination,
            vec![PaginationStyle::Offset]
        );
    }

    #[test]
    fn metadata_makes_no_write_or_transaction_claims() {
        for capability in [
            DriverCapabilities::INSERT,
            DriverCapabilities::UPDATE,
            DriverCapabilities::DELETE,
            DriverCapabilities::TRANSACTIONS,
            DriverCapabilities::PREPARED_STATEMENTS,
            DriverCapabilities::MULTI_STATEMENT,
            DriverCapabilities::INSTANCE_METRICS,
            DriverCapabilities::INSTANCE_INSPECTOR,
        ] {
            assert!(!METADATA.capabilities.contains(capability));
        }
        assert!(METADATA.mutation.is_none());
        assert!(METADATA.ddl.is_none());
        assert!(METADATA.transactions.is_none());
    }

    #[test]
    fn form_declares_the_connection_fields() {
        for id in [
            "url",
            "catalog",
            "schema",
            "request_timeout_seconds",
            "user",
            "password",
        ] {
            assert!(TRINO_FORM.field(id).is_some(), "{id}");
        }
        assert!(TRINO_FORM.field("url").unwrap().required);
        assert!(TRINO_FORM.field("user").unwrap().required);
        assert!(!TRINO_FORM.field("catalog").unwrap().required);
        assert_eq!(
            TRINO_FORM.field("url").unwrap().default_value,
            "http://localhost:8080"
        );
    }

    #[test]
    fn config_round_trips_without_password() {
        let driver = TrinoDriver::new();
        let mut form = values("https://trino.example.com:8443");
        form.insert("catalog".to_string(), " hive ".to_string());
        form.insert("schema".to_string(), "web".to_string());
        form.insert("request_timeout_seconds".to_string(), "45".to_string());

        let config = driver.build_config(&form).unwrap();

        assert_eq!(
            config,
            DbConfig::Trino {
                url: "https://trino.example.com:8443".to_string(),
                user: "alice".to_string(),
                catalog: Some("hive".to_string()),
                schema: Some("web".to_string()),
                request_timeout_seconds: Some(45),
            }
        );
        let extracted = driver.extract_values(&config);
        assert!(!extracted.contains_key("password"));
        assert_eq!(extracted.get("catalog").map(String::as_str), Some("hive"));
        assert_eq!(extracted.get("schema").map(String::as_str), Some("web"));
        assert_eq!(
            extracted.get("request_timeout_seconds").map(String::as_str),
            Some("45")
        );
        assert_eq!(driver.kind(), DbKind::Trino);
    }

    #[test]
    fn empty_optional_fields_become_none() {
        let mut form = values("http://localhost:8080");
        form.insert("catalog".to_string(), "  ".to_string());

        let config = TrinoDriver::new().build_config(&form).unwrap();

        assert_eq!(
            config,
            DbConfig::Trino {
                url: "http://localhost:8080".to_string(),
                user: "alice".to_string(),
                catalog: None,
                schema: None,
                request_timeout_seconds: None,
            }
        );
    }

    #[test]
    fn refuses_a_url_with_embedded_credentials() {
        let error = TrinoDriver::new()
            .build_config(&values("https://alice:secret@trino.example.com"))
            .unwrap_err();

        let DbError::InvalidProfile(message) = error else {
            panic!("expected an invalid profile");
        };
        assert!(message.contains("user and password fields"));
        assert!(!message.contains("secret"));
    }

    #[test]
    fn refuses_a_password_over_plain_http() {
        let mut form = values("http://trino.example.com:8080");
        form.insert("password".to_string(), "hunter2".to_string());

        let error = TrinoDriver::new().build_config(&form).unwrap_err();

        let DbError::InvalidProfile(message) = error else {
            panic!("expected an invalid profile");
        };
        assert!(message.contains("https://"));
        assert!(!message.contains("hunter2"));
    }

    #[test]
    fn accepts_a_password_over_https_and_no_password_over_http() {
        let driver = TrinoDriver::new();
        let mut secure = values("https://trino.example.com");
        secure.insert("password".to_string(), "hunter2".to_string());
        assert!(driver.build_config(&secure).is_ok());

        let mut empty_password = values("http://localhost:8080");
        empty_password.insert("password".to_string(), String::new());
        assert!(driver.build_config(&empty_password).is_ok());
    }

    #[test]
    fn rejects_missing_fields_and_bad_timeouts() {
        let driver = TrinoDriver::new();
        assert!(driver.build_config(&FormValues::new()).is_err());
        let mut no_user = values("http://localhost:8080");
        no_user.remove("user");
        assert!(driver.build_config(&no_user).is_err());

        for timeout in [
            "0".to_string(),
            "soon".to_string(),
            (MAX_REQUEST_TIMEOUT_SECONDS + 1).to_string(),
        ] {
            let mut form = values("http://localhost:8080");
            form.insert("request_timeout_seconds".to_string(), timeout.clone());
            assert!(driver.build_config(&form).is_err(), "{timeout}");
        }
    }

    #[test]
    fn visual_select_uses_trino_quoting_and_offset_before_limit() {
        let spec = VisualQuerySpec {
            source: SourceTable {
                schema: Some("web".to_string()),
                table: "events".to_string(),
                alias: "events".to_string(),
            },
            projection: Projection::All,
            joins: Vec::new(),
            filter: Some(FilterNode::Predicate(Predicate {
                source_alias: "events".to_string(),
                column: "name".to_string(),
                comparator: Comparator::Eq,
                value: PredicateValue::Single(LiteralValue::Text("O'Reilly\\docs".to_string())),
                node_id: 0,
            })),
            group_by: Vec::new(),
            aggregates: Vec::new(),
            having: None,
            sort: Vec::new(),
            limit: Some(10),
            offset: 20,
        };

        let query = READ_ONLY_GENERATOR.generate_select(&spec).unwrap().unwrap();

        assert!(query.params.is_empty());
        assert!(query.sql.contains("'O''Reilly\\docs'"), "{}", query.sql);
        assert!(query.sql.contains("\"web\".\"events\""), "{}", query.sql);
        let offset = query.sql.find("OFFSET 20").unwrap();
        let limit = query.sql.find("LIMIT 10").unwrap();
        assert!(offset < limit, "{}", query.sql);
    }

    #[test]
    fn generator_offers_no_mutations() {
        assert!(READ_ONLY_GENERATOR.supported_categories().is_empty());
    }

    mod egress {
        use std::sync::Arc;

        use dbflux_core::{ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities};
        use dbflux_egress_http::testing::{TlsHop, reply};
        use serde_json::json;

        use crate::driver::{METADATA, TrinoDriver};
        use crate::protocol::tests::stub::{Reply, StubServer};

        fn profile(url: &str, egress_tls: Option<&str>) -> ConnectionProfile {
            let mut profile = ConnectionProfile::new(
                "trino",
                DbConfig::Trino {
                    url: url.to_string(),
                    user: "alice".to_string(),
                    catalog: None,
                    schema: None,
                    request_timeout_seconds: Some(10),
                },
            );
            if let Some(value) = egress_tls {
                profile.connection_settings = Some(
                    [(
                        crate::STRICT_EGRESS_TLS_SETTING.to_string(),
                        value.to_string(),
                    )]
                    .into(),
                );
            }
            profile
        }

        fn one_row() -> serde_json::Value {
            json!({ "columns": [{ "name": "_col0", "type": "integer" }], "data": [[1]] })
        }

        #[test]
        fn the_driver_takes_a_provided_stream_and_names_its_gate() {
            assert!(
                METADATA
                    .capabilities
                    .contains(DriverCapabilities::PROVIDED_STREAM)
            );
            assert_eq!(crate::STRICT_EGRESS_TLS_SETTING, "egress_tls");
        }

        #[test]
        fn a_strict_profile_refuses_http_even_on_loopback_and_without_a_password() {
            let server = StubServer::start(|_, _| Reply::json(one_row()));

            let error = TrinoDriver::new()
                .connect_with_secrets(&profile(server.base(), Some("true")), None, None)
                .err()
                .unwrap();

            assert!(error.to_string().contains("https://"), "{error}");
            assert!(server.requests().is_empty(), "nothing was sent");
        }

        #[test]
        fn a_flag_that_is_not_a_boolean_refuses_the_connection() {
            let server = StubServer::start(|_, _| Reply::json(one_row()));

            let error = TrinoDriver::new()
                .connect_with_secrets(&profile(server.base(), Some("yes")), None, None)
                .err()
                .unwrap();

            assert!(matches!(error, DbError::InvalidProfile(_)), "{error:?}");
            assert!(server.requests().is_empty());
        }

        #[test]
        fn a_desktop_profile_keeps_connecting_over_http() {
            let server = StubServer::start(|_, _| Reply::json(one_row()));

            for setting in [None, Some("false")] {
                TrinoDriver::new()
                    .connect_with_secrets(&profile(server.base(), setting), None, None)
                    .unwrap_or_else(|error| panic!("{setting:?}: {error}"));
            }
            assert_eq!(server.requests().len(), 2);
        }

        #[test]
        fn a_hop_connects_over_verified_tls_to_the_real_host() {
            let hop = TlsHop::trusted(
                &["trino.example.test"],
                Arc::new(|_| reply(200, &[], one_row().to_string().as_bytes())),
            );

            TrinoDriver::new()
                .connect_with_transport(
                    &profile("https://trino.example.test:8443", None),
                    None,
                    None,
                    hop.dialer.clone(),
                )
                .unwrap();

            assert_eq!(hop.dialed(), vec![("trino.example.test".to_string(), 8443)]);
            assert_eq!(
                hop.server_names(),
                vec![Some("trino.example.test".to_string())]
            );
        }

        #[test]
        fn a_hop_makes_the_connection_strict_whatever_the_profile_says() {
            let hop = TlsHop::trusted(
                &["trino.example.test"],
                Arc::new(|_| reply(200, &[], b"{}")),
            );

            let error = TrinoDriver::new()
                .connect_with_transport(
                    &profile("http://trino.example.test:8080", Some("false")),
                    None,
                    None,
                    hop.dialer.clone(),
                )
                .err()
                .unwrap();

            assert!(error.to_string().contains("https://"), "{error}");
            assert!(hop.dialed().is_empty());
        }

        #[test]
        fn a_certificate_nobody_trusts_is_refused_on_connect() {
            let hop = TlsHop::untrusted(
                &["trino.example.test"],
                Arc::new(|_| reply(200, &[], one_row().to_string().as_bytes())),
            );

            let error = TrinoDriver::new()
                .connect_with_transport(
                    &profile("https://trino.example.test:8443", None),
                    None,
                    None,
                    hop.dialer.clone(),
                )
                .err()
                .unwrap();

            assert!(
                error.to_string().to_lowercase().contains("certificate"),
                "{error}"
            );
            assert!(hop.requests().is_empty());
        }
    }
}
