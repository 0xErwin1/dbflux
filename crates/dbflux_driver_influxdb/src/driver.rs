//! InfluxDB driver implementation.
//!
//! Registers the driver with metadata and implements the `DbDriver` trait.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    Connection, ConnectionProfile, DatabaseCategory, DbConfig, DbDriver, DbError, DbKind,
    DriverCapabilities, DriverFormDef, DriverKey, DriverMetadata, FormFieldDef, FormFieldKind,
    FormSection, FormTab, FormValues, Icon, InfluxVersion, QueryLanguage, SelectOption,
    TransferFamily, field, field_required, when_field_equals, with_default, with_help,
};

use dbflux_egress_http::EgressPolicy;

use crate::connection::InfluxConnection;
use crate::http::{AuthCreds, HttpClient};

// ---------------------------------------------------------------------------
// Static metadata
// ---------------------------------------------------------------------------

/// Static metadata for the InfluxDB driver.
pub static INFLUXDB_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| DriverMetadata {
    id: "influxdb".into(),
    display_name: "InfluxDB".into(),
    description: "InfluxDB v1 and v2 time-series database with InfluxQL and Flux query support"
        .into(),
    category: DatabaseCategory::TimeSeries,
    transfer_family: TransferFamily::Incompatible,
    deployment_class: None,
    query_language: QueryLanguage::InfluxQuery,
    capabilities: DriverCapabilities::AUTHENTICATION
        | DriverCapabilities::PROVIDED_STREAM
        | DriverCapabilities::MULTIPLE_DATABASES
        | DriverCapabilities::PAGINATION
        | DriverCapabilities::EXPORT_CSV
        | DriverCapabilities::EXPORT_JSON
        | DriverCapabilities::CHART_AUTHORING
        | DriverCapabilities::INSTANCE_METRICS
        | DriverCapabilities::INSTANCE_INSPECTOR
        | DriverCapabilities::REQUEST_ROW_LIMIT,
    default_port: Some(8086),
    uri_scheme: "http".into(),
    icon: Icon::Influxdb,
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

/// Values of the `use_v2` version choice; `build_config` treats `"true"` as
/// v2, which keeps profiles saved by the former checkbox readable.
const V1_VALUE: &str = "false";
const V2_VALUE: &str = "true";

fn when_v1(field: FormFieldDef) -> FormFieldDef {
    when_field_equals(field, "use_v2", &[V1_VALUE])
}

fn when_v2(field: FormFieldDef) -> FormFieldDef {
    when_field_equals(field, "use_v2", &[V2_VALUE])
}

pub static INFLUXDB_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![
            FormSection {
                title: "Version".into(),
                icon: Some(dbflux_core::FormSectionIcon::Version),
                fields: vec![with_help(
                    with_default(
                        field(
                            "use_v2",
                            "Version",
                            FormFieldKind::Select {
                                options: vec![
                                    SelectOption::new(V1_VALUE, "v1"),
                                    SelectOption::new(V2_VALUE, "v2"),
                                ],
                            },
                            "",
                        ),
                        V2_VALUE,
                    ),
                    "v2 signs in with an API token and queries with Flux. v1 uses a user and password and InfluxQL.",
                )],
            },
            FormSection {
                title: "Connection".into(),
                icon: Some(dbflux_core::FormSectionIcon::Connection),
                fields: vec![
                    field_required("url", "URL", FormFieldKind::Text, "http://localhost:8086"),
                    when_v2(field("org", "Organization", FormFieldKind::Text, "my-org")),
                    when_v2(with_help(
                        field(
                            "bucket",
                            "Default bucket (optional)",
                            FormFieldKind::Text,
                            "my-bucket",
                        ),
                        "Pre-selects a bucket in the query editor. Leave blank to choose per-query from the dropdown.",
                    )),
                    when_v1(with_help(
                        field(
                            "database",
                            "Default database (optional)",
                            FormFieldKind::Text,
                            "mydb",
                        ),
                        "Pre-selects a database in the query editor. Leave blank to choose per-query from the dropdown.",
                    )),
                    when_v1(field(
                        "retention_policy",
                        "Retention Policy",
                        FormFieldKind::Text,
                        "autogen",
                    )),
                ],
            },
            FormSection {
                title: "Authentication".into(),
                icon: Some(dbflux_core::FormSectionIcon::Authentication),
                fields: vec![when_v1(field(
                    "user",
                    "User",
                    FormFieldKind::Text,
                    "optional",
                ))],
            },
        ],
    }],
});

// ---------------------------------------------------------------------------
// Driver struct
// ---------------------------------------------------------------------------

pub struct InfluxDriver;

impl InfluxDriver {
    pub fn new() -> Self {
        Self
    }
}

impl Default for InfluxDriver {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// DbDriver implementation
// ---------------------------------------------------------------------------

impl DbDriver for InfluxDriver {
    fn offline_language_service(&self) -> Option<&dyn dbflux_core::LanguageService> {
        Some(&crate::language_service::InfluxLanguageService)
    }

    fn daemon_egress_refusal(
        &self,
        profile: &ConnectionProfile,
        mode: dbflux_core::DaemonEgressMode,
    ) -> Option<String> {
        dbflux_core::daemon_egress::gated_refusal(self, profile, mode, |hardened| {
            match &hardened.config {
                DbConfig::InfluxDB { url, .. } => EgressPolicy::strict().check_url(url),
                _ => Ok(()),
            }
        })
    }

    fn kind(&self) -> DbKind {
        DbKind::InfluxDB
    }

    fn metadata(&self) -> &DriverMetadata {
        &INFLUXDB_METADATA
    }

    fn picker_rank(&self) -> u16 {
        0
    }

    fn form_definition(&self) -> &DriverFormDef {
        &INFLUXDB_FORM
    }

    fn driver_key(&self) -> DriverKey {
        "builtin:influxdb".into()
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let url = values
            .get("url")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| DbError::InvalidProfile("URL is required".to_string()))?
            .to_string();

        let use_v2 = values
            .get("use_v2")
            .map(|s| s.trim())
            .map(|s| s == "true" || s == "1")
            .unwrap_or(true);

        if use_v2 {
            // Bucket is now optional: empty means "no default, choose per-query".
            let bucket = values
                .get("bucket")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());

            let org = values
                .get("org")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());

            Ok(DbConfig::InfluxDB {
                version: InfluxVersion::V2,
                url,
                org,
                default_bucket: bucket,
                retention_policy: None,
                user: None,
                request_timeout_seconds: None,
            })
        } else {
            // Database is now optional: empty means "no default, choose per-query".
            let database = values
                .get("database")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());

            let retention_policy = values
                .get("retention_policy")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());

            let user = values
                .get("user")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
                .map(|s| s.to_string());

            Ok(DbConfig::InfluxDB {
                version: InfluxVersion::V1,
                url,
                org: None,
                default_bucket: database,
                retention_policy,
                user,
                request_timeout_seconds: None,
            })
        }
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        let DbConfig::InfluxDB {
            version,
            url,
            org,
            default_bucket,
            retention_policy,
            user,
            ..
        } = config
        else {
            return HashMap::new();
        };

        let mut values = HashMap::new();
        values.insert("url".to_string(), url.clone());

        match version {
            InfluxVersion::V2 => {
                values.insert("use_v2".to_string(), "true".to_string());
                if let Some(bucket) = default_bucket {
                    values.insert("bucket".to_string(), bucket.clone());
                }
                if let Some(org) = org {
                    values.insert("org".to_string(), org.clone());
                }
            }
            InfluxVersion::V1 => {
                values.insert("use_v2".to_string(), "false".to_string());
                if let Some(db) = default_bucket {
                    values.insert("database".to_string(), db.clone());
                }
                if let Some(rp) = retention_policy {
                    values.insert("retention_policy".to_string(), rp.clone());
                }
                if let Some(u) = user {
                    values.insert("user".to_string(), u.clone());
                }
            }
        }

        values
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        let egress = EgressPolicy::from_settings(profile.connection_settings.as_ref())?;
        connect_with_egress(profile, password, &egress)
    }

    fn connect_with_transport(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
        transport: Arc<dyn dbflux_core::StreamDialer>,
    ) -> Result<Box<dyn Connection>, DbError> {
        connect_with_egress(profile, password, &EgressPolicy::through(transport))
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        let conn = self.connect_with_secrets(profile, None, None)?;
        conn.ping()
    }

    fn secret_field_label(&self, values: &FormValues) -> Option<String> {
        // v2 carries an API token in the secret field; v1 carries a real password.
        let use_v2 = values
            .get("use_v2")
            .map(|s| s.as_str())
            .map(|s| s == "true" || s == "1")
            .unwrap_or(true);

        Some(if use_v2 {
            "API Token".to_string()
        } else {
            "Password".to_string()
        })
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

fn connect_with_egress(
    profile: &ConnectionProfile,
    password: Option<&SecretString>,
    egress: &EgressPolicy,
) -> Result<Box<dyn Connection>, DbError> {
    let DbConfig::InfluxDB {
        version,
        url,
        org,
        default_bucket,
        user,
        ..
    } = &profile.config
    else {
        return Err(DbError::InvalidProfile(
            "Expected InfluxDB configuration".to_string(),
        ));
    };

    let auth = build_auth_creds(user.as_deref(), *version, password)?;
    let default_language = default_language_for_version(*version);

    let http = HttpClient::with_egress(url.clone(), auth, *version, egress)
        .map_err(|e| DbError::connection_failed(e.to_string()))?;

    Ok(Box::new(InfluxConnection::new(
        http,
        *version,
        default_language,
        default_bucket.clone(),
        org.clone(),
    )))
}

/// Build the correct `AuthCreds` for the given version, optional username (v1 only),
/// and optional password/token secret.
fn build_auth_creds(
    user: Option<&str>,
    version: InfluxVersion,
    password: Option<&SecretString>,
) -> Result<AuthCreds, DbError> {
    use dbflux_core::secrecy::ExposeSecret;

    match version {
        InfluxVersion::V2 => {
            // For v2, the "password" field carries the API token.
            if let Some(token) = password {
                let token_str = token.expose_secret().to_string();
                if !token_str.is_empty() {
                    return Ok(AuthCreds::Token(token_str));
                }
            }

            Ok(AuthCreds::None)
        }
        InfluxVersion::V1 => {
            // For v1, both username and password are needed for HTTP Basic auth.
            // Anonymous (no creds) is supported for instances without auth enabled.
            let pw = password
                .map(|p| p.expose_secret().to_string())
                .unwrap_or_default();
            let user_str = user.unwrap_or("").to_string();

            if user_str.is_empty() && pw.is_empty() {
                Ok(AuthCreds::None)
            } else {
                Ok(AuthCreds::Basic {
                    user: user_str,
                    password: pw,
                })
            }
        }
    }
}

/// Default query language for a given InfluxDB version.
///
/// V1 only supports InfluxQL. V2 defaults to InfluxQL for backwards compatibility
/// (users can switch to Flux via the query mode control in the source context).
fn default_language_for_version(version: InfluxVersion) -> QueryLanguage {
    match version {
        InfluxVersion::V1 => QueryLanguage::InfluxQuery,
        InfluxVersion::V2 => QueryLanguage::InfluxQuery,
    }
}

// ---------------------------------------------------------------------------
// Tests (C.9.1 – C.9.3)
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{DbConfig, DbDriver, InfluxVersion};

    // C.9.1
    #[test]
    fn influxdb_metadata_category_is_time_series() {
        assert_eq!(INFLUXDB_METADATA.category, DatabaseCategory::TimeSeries);
    }

    #[test]
    fn influxdb_metadata_capabilities_include_expected_flags() {
        assert!(
            INFLUXDB_METADATA
                .capabilities
                .contains(DriverCapabilities::REQUEST_ROW_LIMIT)
        );
        assert!(
            INFLUXDB_METADATA
                .capabilities
                .contains(DriverCapabilities::AUTHENTICATION)
        );
        assert!(
            INFLUXDB_METADATA
                .capabilities
                .contains(DriverCapabilities::MULTIPLE_DATABASES)
        );
        assert!(
            INFLUXDB_METADATA
                .capabilities
                .contains(DriverCapabilities::PAGINATION)
        );
        assert!(
            INFLUXDB_METADATA
                .capabilities
                .contains(DriverCapabilities::EXPORT_CSV)
        );
        assert!(
            INFLUXDB_METADATA
                .capabilities
                .contains(DriverCapabilities::EXPORT_JSON)
        );
    }

    #[test]
    fn influxdb_metadata_advertises_chart_authoring() {
        assert!(
            INFLUXDB_METADATA
                .capabilities
                .contains(DriverCapabilities::CHART_AUTHORING),
            "CHART_AUTHORING must be advertised so the sidebar surfaces Dashboards / Saved Charts folders for Influx connections"
        );
    }

    #[test]
    fn influxdb_metadata_has_influxdb_icon() {
        assert_eq!(INFLUXDB_METADATA.icon, Icon::Influxdb);
    }

    // C.9.2 — build_config v2 with explicit bucket
    #[test]
    fn build_config_v2_produces_correct_config() {
        let driver = InfluxDriver::new();
        let mut values = HashMap::new();
        values.insert("url".to_string(), "http://localhost:8086".to_string());
        values.insert("use_v2".to_string(), "true".to_string());
        values.insert("bucket".to_string(), "my-bucket".to_string());
        values.insert("org".to_string(), "my-org".to_string());

        let config = driver.build_config(&values).expect("v2 config must build");
        let DbConfig::InfluxDB {
            version,
            url,
            org,
            default_bucket,
            ..
        } = config
        else {
            panic!("expected InfluxDB config");
        };

        assert_eq!(version, InfluxVersion::V2);
        assert_eq!(url, "http://localhost:8086");
        assert_eq!(default_bucket.as_deref(), Some("my-bucket"));
        assert_eq!(org.as_deref(), Some("my-org"));
    }

    // C.9.2 — build_config v2 without bucket → default_bucket is None
    #[test]
    fn build_config_v2_no_bucket_sets_default_bucket_none() {
        let driver = InfluxDriver::new();
        let mut values = HashMap::new();
        values.insert("url".to_string(), "http://localhost:8086".to_string());
        values.insert("use_v2".to_string(), "true".to_string());
        // No "bucket" key → bucket field is empty/absent.

        let config = driver
            .build_config(&values)
            .expect("v2 config must build without bucket");
        let DbConfig::InfluxDB { default_bucket, .. } = config else {
            panic!("expected InfluxDB config");
        };

        assert!(
            default_bucket.is_none(),
            "build_config with no bucket must produce default_bucket=None"
        );
    }

    // C.9.2 — build_config v1 with explicit database
    #[test]
    fn build_config_v1_produces_correct_config() {
        let driver = InfluxDriver::new();
        let mut values = HashMap::new();
        values.insert("url".to_string(), "http://localhost:8086".to_string());
        values.insert("use_v2".to_string(), "false".to_string());
        values.insert("database".to_string(), "mydb".to_string());

        let config = driver.build_config(&values).expect("v1 config must build");
        let DbConfig::InfluxDB {
            version,
            default_bucket,
            org,
            ..
        } = config
        else {
            panic!("expected InfluxDB config");
        };

        assert_eq!(version, InfluxVersion::V1);
        assert_eq!(default_bucket.as_deref(), Some("mydb"));
        assert!(org.is_none(), "v1 has no org");
    }

    // C.9.2 — build_config v1 without database → default_bucket is None
    #[test]
    fn build_config_v1_no_database_sets_default_bucket_none() {
        let driver = InfluxDriver::new();
        let mut values = HashMap::new();
        values.insert("url".to_string(), "http://localhost:8086".to_string());
        values.insert("use_v2".to_string(), "false".to_string());
        // No "database" key → omitted.

        let config = driver
            .build_config(&values)
            .expect("v1 config must build without database");
        let DbConfig::InfluxDB { default_bucket, .. } = config else {
            panic!("expected InfluxDB config");
        };

        assert!(
            default_bucket.is_none(),
            "build_config with no database must produce default_bucket=None"
        );
    }

    /// v1: when the form provides a username, it must be persisted into DbConfig
    /// so that the connection can perform HTTP Basic auth with both user and password.
    #[test]
    fn build_config_v1_persists_username() {
        let driver = InfluxDriver::new();
        let mut values = HashMap::new();
        values.insert("url".to_string(), "http://localhost:8086".to_string());
        values.insert("use_v2".to_string(), "false".to_string());
        values.insert("database".to_string(), "mydb".to_string());
        values.insert("user".to_string(), "admin".to_string());

        let config = driver.build_config(&values).expect("v1 config must build");
        let DbConfig::InfluxDB { user, .. } = config else {
            panic!("expected InfluxDB config");
        };

        assert_eq!(user.as_deref(), Some("admin"));
    }

    // C.9.3 — extract_values round-trips
    #[test]
    fn extract_values_round_trips_v2_config_with_bucket() {
        let driver = InfluxDriver::new();
        let config = DbConfig::InfluxDB {
            version: InfluxVersion::V2,
            url: "http://influx.example.com:8086".to_string(),
            org: Some("my-org".to_string()),
            default_bucket: Some("my-bucket".to_string()),
            retention_policy: None,
            user: None,
            request_timeout_seconds: None,
        };

        let values = driver.extract_values(&config);
        assert_eq!(
            values.get("url").map(|s| s.as_str()),
            Some("http://influx.example.com:8086")
        );
        assert_eq!(values.get("use_v2").map(|s| s.as_str()), Some("true"));
        assert_eq!(values.get("bucket").map(|s| s.as_str()), Some("my-bucket"));
        assert_eq!(values.get("org").map(|s| s.as_str()), Some("my-org"));
    }

    // C.9.3 — v2 config with no default bucket should not emit a "bucket" key
    #[test]
    fn extract_values_v2_no_bucket_omits_bucket_key() {
        let driver = InfluxDriver::new();
        let config = DbConfig::InfluxDB {
            version: InfluxVersion::V2,
            url: "http://influx.example.com:8086".to_string(),
            org: Some("my-org".to_string()),
            default_bucket: None,
            retention_policy: None,
            user: None,
            request_timeout_seconds: None,
        };

        let values = driver.extract_values(&config);
        assert_eq!(values.get("use_v2").map(|s| s.as_str()), Some("true"));
        assert!(
            !values.contains_key("bucket"),
            "bucket key must be absent when default_bucket is None"
        );
    }

    #[test]
    fn extract_values_round_trips_v1_config() {
        let driver = InfluxDriver::new();
        let config = DbConfig::InfluxDB {
            version: InfluxVersion::V1,
            url: "http://influx.example.com:8086".to_string(),
            org: None,
            default_bucket: Some("testdb".to_string()),
            retention_policy: Some("autogen".to_string()),
            user: Some("admin".to_string()),
            request_timeout_seconds: None,
        };

        let values = driver.extract_values(&config);
        assert_eq!(values.get("use_v2").map(|s| s.as_str()), Some("false"));
        assert_eq!(values.get("database").map(|s| s.as_str()), Some("testdb"));
        assert_eq!(
            values.get("retention_policy").map(|s| s.as_str()),
            Some("autogen")
        );
        assert_eq!(values.get("user").map(|s| s.as_str()), Some("admin"));
    }

    #[test]
    fn influxdb_form_version_is_a_v1_v2_choice_that_gates_its_fields() {
        let version_field = INFLUXDB_FORM
            .field("use_v2")
            .expect("use_v2 field must exist");
        let FormFieldKind::Select { options } = &version_field.kind else {
            panic!("use_v2 must be a select, drawn as a segmented control");
        };
        let option_values: Vec<&str> = options.iter().map(|option| option.value.as_str()).collect();
        assert_eq!(option_values, [V1_VALUE, V2_VALUE]);
        assert_eq!(version_field.default_value, V2_VALUE);

        let url_field = INFLUXDB_FORM.field("url").expect("url field must exist");
        assert!(url_field.required, "url must be required");
        assert!(
            url_field.enabled_when_field_equals.is_none(),
            "url must not be version-gated"
        );

        let gate_of = |field_id: &str| {
            let field = INFLUXDB_FORM
                .field(field_id)
                .unwrap_or_else(|| panic!("field '{}' must exist in INFLUXDB_FORM", field_id));
            field
                .enabled_when_field_equals
                .clone()
                .map(|gate| (gate.field, gate.values))
        };

        for v2_field_id in ["org", "bucket"] {
            assert_eq!(
                gate_of(v2_field_id),
                Some(("use_v2".to_string(), vec![V2_VALUE.to_string()])),
                "field '{v2_field_id}' must be enabled only for v2"
            );
        }

        for v1_field_id in ["database", "retention_policy", "user"] {
            assert_eq!(
                gate_of(v1_field_id),
                Some(("use_v2".to_string(), vec![V1_VALUE.to_string()])),
                "field '{v1_field_id}' must be enabled only for v1"
            );
        }

        for delegated_id in &["token", "password"] {
            assert!(
                INFLUXDB_FORM.field(delegated_id).is_none(),
                "field '{}' should NOT live in INFLUXDB_FORM (handled by the generic password section)",
                delegated_id
            );
        }
    }

    #[test]
    fn influxdb_form_bucket_is_optional_in_v2_mode() {
        let bucket_field = INFLUXDB_FORM
            .field("bucket")
            .expect("bucket field must exist");
        assert!(
            !bucket_field.required,
            "bucket must be optional for v2 connections (users choose per-query)"
        );
        assert!(
            bucket_field.help.is_some(),
            "bucket field must have help text explaining it pre-selects in the editor"
        );
    }

    #[test]
    fn influxdb_form_database_is_optional_in_v1_mode() {
        let db_field = INFLUXDB_FORM
            .field("database")
            .expect("database field must exist");
        assert!(
            !db_field.required,
            "database must be optional for v1 connections (users choose per-query)"
        );

        let rp_field = INFLUXDB_FORM
            .field("retention_policy")
            .expect("retention_policy field must exist");
        assert!(
            !rp_field.required,
            "retention_policy must be optional (v1 default is 'autogen')"
        );
    }

    #[test]
    fn influxdb_form_has_no_ssh_tab() {
        assert!(
            !INFLUXDB_FORM.supports_ssh(),
            "INFLUXDB_FORM must not include an SSH tab in Phase A"
        );
    }

    #[test]
    fn influxdb_form_use_v2_defaults_to_true() {
        let use_v2 = INFLUXDB_FORM
            .field("use_v2")
            .expect("use_v2 checkbox must exist");
        assert_eq!(
            use_v2.default_value, "true",
            "use_v2 must default to true (V2 is default)"
        );
    }

    #[test]
    fn driver_key_is_builtin_influxdb() {
        let driver = InfluxDriver::new();
        assert_eq!(driver.driver_key(), "builtin:influxdb");
    }

    // build_auth_creds — v1 Basic auth with username + password
    #[test]
    fn build_auth_creds_v1_basic_with_user_and_password() {
        let pw = dbflux_core::secrecy::SecretString::new("s3cret".into());
        let creds =
            build_auth_creds(Some("admin"), InfluxVersion::V1, Some(&pw)).expect("creds build");
        match creds {
            AuthCreds::Basic { user, password } => {
                assert_eq!(user, "admin");
                assert_eq!(password, "s3cret");
            }
            other => panic!("expected Basic auth, got {:?}", other),
        }
    }

    /// v1 without any credentials → anonymous (some InfluxDB v1 deployments allow it).
    #[test]
    fn build_auth_creds_v1_none_when_user_and_password_empty() {
        let creds = build_auth_creds(None, InfluxVersion::V1, None).expect("creds build");
        assert!(matches!(creds, AuthCreds::None));
    }

    /// v1 with only password (legacy single-secret setup) still produces Basic auth
    /// with empty username; InfluxDB may accept or reject depending on configuration.
    #[test]
    fn build_auth_creds_v1_basic_with_only_password() {
        let pw = dbflux_core::secrecy::SecretString::new("only-pw".into());
        let creds = build_auth_creds(None, InfluxVersion::V1, Some(&pw)).expect("creds build");
        match creds {
            AuthCreds::Basic { user, password } => {
                assert!(user.is_empty());
                assert_eq!(password, "only-pw");
            }
            other => panic!("expected Basic auth, got {:?}", other),
        }
    }

    /// v2 token path: ensures user field is ignored for v2 (token-only auth).
    #[test]
    fn build_auth_creds_v2_uses_token_ignores_user() {
        let tok = dbflux_core::secrecy::SecretString::new("influx-token".into());
        let creds =
            build_auth_creds(Some("ignored"), InfluxVersion::V2, Some(&tok)).expect("creds build");
        match creds {
            AuthCreds::Token(t) => assert_eq!(t, "influx-token"),
            other => panic!("expected Token auth, got {:?}", other),
        }
    }

    mod egress {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use dbflux_core::secrecy::SecretString;
        use dbflux_core::{
            ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, InfluxVersion,
        };
        use dbflux_egress_http::testing::{TlsHop, reply};

        use crate::driver::{INFLUXDB_METADATA, InfluxDriver};

        fn profile(url: &str, egress_tls: Option<&str>) -> ConnectionProfile {
            let mut profile = ConnectionProfile::new(
                "influx",
                DbConfig::InfluxDB {
                    version: InfluxVersion::V2,
                    url: url.to_string(),
                    org: Some("org".to_string()),
                    default_bucket: None,
                    retention_policy: None,
                    user: None,
                    request_timeout_seconds: None,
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

        fn token() -> SecretString {
            SecretString::new("secret-token".into())
        }

        /// A loopback HTTP server that counts the requests it answered.
        fn serve() -> (String, Arc<AtomicUsize>) {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
            let url = format!("http://{}", listener.local_addr().expect("address"));
            let requests = Arc::new(AtomicUsize::new(0));
            let counter = Arc::clone(&requests);
            std::thread::spawn(move || {
                for mut stream in listener.incoming().flatten() {
                    let mut buffer = [0_u8; 4096];
                    if stream.read(&mut buffer).unwrap_or(0) == 0 {
                        continue;
                    }
                    counter.fetch_add(1, Ordering::SeqCst);
                    stream
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
                        )
                        .ok();
                }
            });
            (url, requests)
        }

        #[test]
        fn the_driver_takes_a_provided_stream_and_names_its_gate() {
            assert!(
                INFLUXDB_METADATA
                    .capabilities
                    .contains(DriverCapabilities::PROVIDED_STREAM)
            );
            assert_eq!(crate::STRICT_EGRESS_TLS_SETTING, "egress_tls");
        }

        #[test]
        fn a_strict_profile_refuses_http_unconditionally() {
            let (url, requests) = serve();

            let error = InfluxDriver::new()
                .connect_with_secrets(&profile(&url, Some("true")), Some(&token()), None)
                .err()
                .unwrap();

            assert!(error.to_string().contains("https://"), "{error}");
            assert_eq!(requests.load(Ordering::SeqCst), 0);
        }

        #[test]
        fn a_strict_profile_refuses_a_url_it_cannot_read() {
            let error = InfluxDriver::new()
                .connect_with_secrets(&profile("not a url", Some("true")), Some(&token()), None)
                .err()
                .unwrap();

            assert!(error.to_string().contains("https://"), "{error}");
        }

        #[test]
        fn a_flag_that_is_not_a_boolean_refuses_the_connection() {
            let error = InfluxDriver::new()
                .connect_with_secrets(
                    &profile("http://127.0.0.1:1", Some("1")),
                    Some(&token()),
                    None,
                )
                .err()
                .unwrap();

            assert!(matches!(error, DbError::InvalidProfile(_)), "{error:?}");
        }

        #[test]
        fn a_desktop_profile_keeps_talking_http() {
            let (url, requests) = serve();

            for setting in [None, Some("false")] {
                let connection = InfluxDriver::new()
                    .connect_with_secrets(&profile(&url, setting), Some(&token()), None)
                    .unwrap_or_else(|error| panic!("{setting:?}: {error}"));
                connection.ping().expect("ping over http");
            }
            assert_eq!(requests.load(Ordering::SeqCst), 2);
        }

        #[test]
        fn a_hop_reaches_the_real_host_over_verified_tls_with_the_token() {
            let hop = TlsHop::trusted(
                &["influx.example.test"],
                Arc::new(|_| reply(200, &[], b"{}")),
            );

            let connection = InfluxDriver::new()
                .connect_with_transport(
                    &profile("https://influx.example.test:8086", None),
                    Some(&token()),
                    None,
                    hop.dialer.clone(),
                )
                .unwrap();
            connection.ping().unwrap();

            assert_eq!(
                hop.dialed(),
                vec![("influx.example.test".to_string(), 8086)]
            );
            assert_eq!(
                hop.server_names(),
                vec![Some("influx.example.test".to_string())]
            );
            let request = &hop.requests()[0];
            assert_eq!(request.path, "/api/v2/buckets");
            assert!(
                request
                    .headers
                    .iter()
                    .any(|(name, value)| name == "authorization" && value == "Token secret-token")
            );
        }

        #[test]
        fn a_hop_makes_the_connection_strict_whatever_the_profile_says() {
            let hop = TlsHop::trusted(
                &["influx.example.test"],
                Arc::new(|_| reply(200, &[], b"{}")),
            );

            let error = InfluxDriver::new()
                .connect_with_transport(
                    &profile("http://influx.example.test:8086", Some("false")),
                    Some(&token()),
                    None,
                    hop.dialer.clone(),
                )
                .err()
                .unwrap();

            assert!(error.to_string().contains("https://"), "{error}");
            assert!(hop.dialed().is_empty());
        }

        #[test]
        fn a_certificate_nobody_trusts_is_refused_on_the_first_request() {
            let hop = TlsHop::untrusted(
                &["influx.example.test"],
                Arc::new(|_| reply(200, &[], b"{}")),
            );
            let connection = InfluxDriver::new()
                .connect_with_transport(
                    &profile("https://influx.example.test:8086", None),
                    Some(&token()),
                    None,
                    hop.dialer.clone(),
                )
                .unwrap();

            let error = connection.ping().unwrap_err();

            assert!(
                error.to_string().to_lowercase().contains("certificate"),
                "{error}"
            );
            assert!(hop.requests().is_empty());
        }
    }
}
