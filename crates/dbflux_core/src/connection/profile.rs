use std::collections::HashMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::access::AccessKind;
use crate::config::app::GlobalOverrides;
use crate::connection::environment::{EnvironmentRef, EnvironmentRule};
use crate::connection::hook::{ConnectionHookBindings, ConnectionHooks};
use crate::driver::form::FormValues;
use crate::values::ValueRef;

/// Supported database types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DbKind {
    Postgres,
    SQLite,
    MySQL,
    MariaDB,
    MongoDB,
    Redis,
    DynamoDB,
    CloudWatchLogs,
    InfluxDB,
    SqlServer,
    Redshift,
    S3,
    ClickHouse,
    Turso,
    DuckDB,
    AwsSecrets,
    Trino,
    Presto,
}

impl DbKind {
    /// Every kind, in declaration order.
    pub const ALL: [DbKind; 18] = [
        DbKind::Postgres,
        DbKind::SQLite,
        DbKind::MySQL,
        DbKind::MariaDB,
        DbKind::MongoDB,
        DbKind::Redis,
        DbKind::DynamoDB,
        DbKind::CloudWatchLogs,
        DbKind::InfluxDB,
        DbKind::SqlServer,
        DbKind::Redshift,
        DbKind::S3,
        DbKind::ClickHouse,
        DbKind::Trino,
        DbKind::Turso,
        DbKind::DuckDB,
        DbKind::AwsSecrets,
        DbKind::Presto,
    ];

    pub fn display_name(&self) -> &'static str {
        match self {
            DbKind::Postgres => "PostgreSQL",
            DbKind::SQLite => "SQLite",
            DbKind::MySQL => "MySQL",
            DbKind::MariaDB => "MariaDB",
            DbKind::MongoDB => "MongoDB",
            DbKind::Redis => "Redis",
            DbKind::DynamoDB => "DynamoDB",
            DbKind::CloudWatchLogs => "CloudWatch Logs",
            DbKind::InfluxDB => "InfluxDB",
            DbKind::SqlServer => "SQL Server",
            DbKind::Redshift => "Amazon Redshift",
            DbKind::S3 => "Amazon S3",
            DbKind::ClickHouse => "ClickHouse",
            DbKind::Turso => "TursoDB",
            DbKind::DuckDB => "DuckDB",
            DbKind::AwsSecrets => "AWS Secrets",
            DbKind::Trino => "Trino",
            DbKind::Presto => "Presto",
        }
    }
}

/// InfluxDB API version.
///
/// Determines the authentication scheme and query API endpoint used by the driver.
/// V2 uses token-based auth and the Flux/InfluxQL v2 API; V1 uses username/password
/// and the InfluxQL v1 API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum InfluxVersion {
    V1,
    #[default]
    V2,
}

/// Returns `true` when the given SSL mode id string requires a root CA certificate.
///
/// Covers all known cert-requiring ids across every driver (Postgres, MySQL, MongoDB, Redis,
/// SQL Server). The UI uses this to decide whether to reveal the CA certificate path input.
pub fn ssl_mode_id_requires_root_cert(id: &str) -> bool {
    matches!(
        id,
        "verify-ca" | "verify-full" | "VERIFY_CA" | "VERIFY_IDENTITY" | "verify" | "required"
    )
}

/// Returns `true` when the given SSL mode id checks the server's certificate
/// chain and that it names the host: `verify-full` and `VERIFY_IDENTITY`. A
/// daemon that serves a database only over verified TLS accepts nothing weaker.
pub fn ssl_mode_id_verifies_server_identity(id: &str) -> bool {
    matches!(id, "verify-full" | "VERIFY_IDENTITY")
}

/// Returns `true` when the given SSL mode id string indicates an active (non-disabled,
/// non-preferred) SSL connection that warrants showing client certificate inputs.
///
/// Used by the UI to decide whether to show client cert / key path inputs.
pub fn ssl_mode_id_is_cert_active(id: &str) -> bool {
    !matches!(
        id,
        "disable" | "DISABLED" | "off" | "prefer" | "PREFERRED" | "allow" | ""
    )
}

/// Deserializes an SSL mode field that may be stored in either the new format
/// (`Option<String>` with a driver-native id like `"prefer"`) or the legacy format
/// (a bare enum variant name like `"Disable"`, `"VerifyCa"`, etc.).
///
/// On load, legacy enum variant names are normalised to the canonical Postgres id strings
/// so that subsequent saves write the new format.
/// Serde helper for the legacy Redis `tls` field. Used as `skip_serializing_if` so new
/// saves never include `tls: false` in the output.
fn is_false(value: &bool) -> bool {
    !*value
}

fn deserialize_ssl_mode_option<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw: Option<serde_json::Value> = Option::deserialize(deserializer)?;

    let Some(value) = raw else {
        return Ok(None);
    };

    let s = match &value {
        serde_json::Value::String(s) => s.clone(),
        // Numeric or boolean — shouldn't happen but be defensive.
        other => {
            return Err(serde::de::Error::custom(format!(
                "unexpected ssl_mode value: {other}"
            )));
        }
    };

    // Normalise legacy PascalCase enum variant names → canonical Postgres id strings.
    let normalised = match s.as_str() {
        "Disable" => "disable",
        "Allow" => "allow",
        "Prefer" => "prefer",
        "Require" => "require",
        "VerifyCa" => "verify-ca",
        "VerifyFull" => "verify-full",
        other => other,
    };

    Ok(Some(normalised.to_string()))
}

/// SSL/TLS mode for database connections.
///
/// Deprecated: new code should store SSL mode as `Option<String>` using the driver's native
/// id strings and use `ssl_mode_id_requires_root_cert` for cert-visibility decisions.
/// This enum is retained only for tests that were written against the old API.
#[deprecated(
    since = "0.0.0",
    note = "Use Option<String> ssl_mode with driver-native ids"
)]
#[allow(deprecated)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum SslMode {
    /// No SSL (unencrypted connection).
    Disable,

    /// Try SSL but also allow plain connections if the server doesn't support it.
    Allow,

    /// Try SSL, fall back to unencrypted if unavailable.
    #[default]
    Prefer,

    /// Require SSL (fail if server doesn't support it), but do not verify the certificate.
    Require,

    /// Require SSL and verify that the server certificate is signed by a trusted CA.
    VerifyCa,

    /// Require SSL, verify the CA, and also verify that the server hostname matches the certificate.
    VerifyFull,
}

#[allow(deprecated)]
impl SslMode {
    /// Returns the lowercase string id used in driver metadata and the UI segmented control.
    pub fn as_id(&self) -> &'static str {
        match self {
            SslMode::Disable => "disable",
            SslMode::Allow => "allow",
            SslMode::Prefer => "prefer",
            SslMode::Require => "require",
            SslMode::VerifyCa => "verify-ca",
            SslMode::VerifyFull => "verify-full",
        }
    }
}

/// Returns `true` when the given mode requires a root CA certificate to be provided.
///
/// Deprecated: use `ssl_mode_id_requires_root_cert` with string ids instead.
#[deprecated(
    since = "0.0.0",
    note = "Use ssl_mode_id_requires_root_cert(&str) instead"
)]
#[allow(deprecated)]
pub fn ssl_mode_requires_root_cert(mode: SslMode) -> bool {
    matches!(mode, SslMode::VerifyCa | SslMode::VerifyFull)
}

/// Maps a lowercase SSL mode id string to `SslMode`.
///
/// Deprecated: drivers now use `Option<String>` for ssl_mode; this helper is retained only
/// for backwards-compatible callers.
#[deprecated(since = "0.0.0", note = "Drivers now use Option<String> ssl_mode")]
#[allow(deprecated)]
pub fn ssl_mode_from_id(id: &str) -> Option<SslMode> {
    match id {
        "disable" => Some(SslMode::Disable),
        "allow" => Some(SslMode::Allow),
        "prefer" => Some(SslMode::Prefer),
        "require" => Some(SslMode::Require),
        "verify-ca" => Some(SslMode::VerifyCa),
        "verify-full" => Some(SslMode::VerifyFull),
        _ => None,
    }
}

/// SSH authentication method.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum SshAuthMethod {
    /// Authenticate using a private key file.
    /// The passphrase (if any) is stored in the keyring.
    PrivateKey {
        /// Path to the private key file. If `None`, uses SSH agent or default keys (~/.ssh/id_rsa).
        key_path: Option<PathBuf>,
    },

    /// Authenticate using a password.
    /// The password is stored in the keyring.
    Password,
}

impl Default for SshAuthMethod {
    fn default() -> Self {
        SshAuthMethod::PrivateKey { key_path: None }
    }
}

/// SSH tunnel configuration for connecting through a bastion host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SshTunnelConfig {
    /// SSH server hostname.
    pub host: String,

    /// SSH server port (typically 22).
    pub port: u16,

    /// SSH username.
    pub user: String,

    /// Authentication method (private key or password).
    #[serde(default)]
    pub auth_method: SshAuthMethod,

    /// Alias of a host in the user's SSH config that this tunnel references, if any.
    ///
    /// When this is `Some`, the alias is the only source of the target: it is resolved at
    /// connect time and `host`, `port` and `user` are never dialed from (A7). A resolution
    /// failure is an error, never a fallback to the stored values.
    #[serde(default)]
    pub ssh_config_host: Option<String>,
}

/// Saved SSH tunnel profile for reuse across connections.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SshTunnelProfile {
    pub id: Uuid,
    pub name: String,
    pub config: SshTunnelConfig,
    #[serde(default)]
    pub save_secret: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionMcpPolicyBinding {
    pub actor_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub role_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub policy_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionMcpGovernance {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub policy_bindings: Vec<ConnectionMcpPolicyBinding>,
}

impl SshTunnelProfile {
    pub fn new(name: impl Into<String>, config: SshTunnelConfig) -> Self {
        Self {
            id: Uuid::new_v4(),
            name: name.into(),
            config,
            save_secret: true,
        }
    }

    pub fn secret_ref(&self) -> String {
        crate::storage::secrets::ssh_tunnel_secret_ref(&self.id)
    }
}

/// Database-specific connection parameters.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum DbConfig {
    Postgres {
        #[serde(default)]
        use_uri: bool,
        #[serde(default)]
        uri: Option<String>,
        host: String,
        port: u16,
        user: String,
        database: String,
        /// SSL mode using the Postgres native sslmode identifier (e.g. `"prefer"`, `"verify-ca"`).
        ///
        /// Accepts both the new `Option<String>` format and legacy bare enum variant names
        /// (`"Prefer"`, `"VerifyCa"`) written by older versions.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_ssl_mode_option"
        )]
        ssl_mode: Option<String>,
        /// Path to the root CA certificate file for `verify-ca` / `verify-full` modes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_root_cert_path: Option<String>,
        /// Path to the client certificate file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_cert_path: Option<String>,
        /// Path to the client private key file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_key_path: Option<String>,
        ssh_tunnel: Option<SshTunnelConfig>,
        #[serde(default)]
        ssh_tunnel_profile_id: Option<Uuid>,
    },
    SQLite {
        path: PathBuf,
        /// Optional connection ID for in-memory databases.
        /// Without a connection ID, each connection to `:memory:` creates a new isolated database.
        /// With a connection ID, connections are pooled and shared.
        #[serde(default)]
        connection_id: Option<String>,
    },
    MySQL {
        #[serde(default)]
        use_uri: bool,
        #[serde(default)]
        uri: Option<String>,
        host: String,
        port: u16,
        user: String,
        database: Option<String>,
        /// SSL mode using the MySQL native ssl-mode identifier (e.g. `"PREFERRED"`, `"VERIFY_CA"`).
        ///
        /// Accepts both the new `Option<String>` format and legacy bare enum variant names
        /// (`"Prefer"`, `"VerifyCa"`) written by older versions.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_ssl_mode_option"
        )]
        ssl_mode: Option<String>,
        /// Path to the root CA certificate file for `VERIFY_CA` / `VERIFY_IDENTITY` modes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_root_cert_path: Option<String>,
        /// Path to the client certificate file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_cert_path: Option<String>,
        /// Path to the client private key file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_key_path: Option<String>,
        ssh_tunnel: Option<SshTunnelConfig>,
        #[serde(default)]
        ssh_tunnel_profile_id: Option<Uuid>,
    },
    MongoDB {
        /// When true, use `uri` field directly. When false, construct URI from host/port.
        #[serde(default)]
        use_uri: bool,
        /// Raw connection URI (used when use_uri=true).
        #[serde(default)]
        uri: Option<String>,
        /// Host (used when use_uri=false).
        host: String,
        /// Port (used when use_uri=false).
        port: u16,
        user: Option<String>,
        database: Option<String>,
        /// Authentication database (defaults to "admin" if user is specified).
        #[serde(default)]
        auth_database: Option<String>,
        /// SSL mode id: `"off"`, `"on"` (TLS without verification), or `"verify"` (TLS with cert verification).
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_ssl_mode_option"
        )]
        ssl_mode: Option<String>,
        /// Path to the root CA certificate file for `verify` mode.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_root_cert_path: Option<String>,
        /// Path to the client certificate file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_cert_path: Option<String>,
        /// Path to the client private key file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_key_path: Option<String>,
        ssh_tunnel: Option<SshTunnelConfig>,
        #[serde(default)]
        ssh_tunnel_profile_id: Option<Uuid>,
    },
    Redis {
        #[serde(default)]
        use_uri: bool,
        #[serde(default)]
        uri: Option<String>,
        host: String,
        port: u16,
        user: Option<String>,
        /// Redis logical database index.
        #[serde(default)]
        database: Option<u32>,
        /// Legacy TLS toggle from older versions. Read-only migration field: on load,
        /// when `ssl_mode` is `None`, `tls=true` is interpreted as `"on"` and `tls=false`
        /// as `"off"`. Never written by new saves (`skip_serializing_if`).
        #[serde(default, skip_serializing_if = "is_false")]
        tls: bool,
        /// SSL mode id: `"off"`, `"on"` (TLS without verification), or `"verify"` (TLS with cert verification).
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_ssl_mode_option"
        )]
        ssl_mode: Option<String>,
        /// Path to the root CA certificate file for `verify` mode.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_root_cert_path: Option<String>,
        /// Path to the client certificate file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_cert_path: Option<String>,
        /// Path to the client private key file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_key_path: Option<String>,
        ssh_tunnel: Option<SshTunnelConfig>,
        #[serde(default)]
        ssh_tunnel_profile_id: Option<Uuid>,
        /// Explicit deployment topology: `"standalone"`, `"cluster"`, or `"sentinel"`.
        /// Absent or empty means standalone-with-detection, the historical behavior
        /// where the driver probes `ROLE` / `INFO cluster` at connect time.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        topology: Option<String>,
        /// The Sentinel master/service name. Required when `topology` is `"sentinel"`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sentinel_master_name: Option<String>,
        /// Comma-separated extra seed `host:port` pairs, beyond the primary
        /// `host`/`port` above. Used as extra Cluster seed nodes when `topology` is
        /// `"cluster"`, or as extra Sentinel nodes when `topology` is `"sentinel"`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        additional_nodes: Option<String>,
    },
    DynamoDB {
        region: String,
        #[serde(default)]
        profile: Option<String>,
        #[serde(default)]
        endpoint: Option<String>,
        #[serde(default)]
        table: Option<String>,
    },
    CloudWatchLogs {
        region: String,
        #[serde(default)]
        profile: Option<String>,
        #[serde(default)]
        endpoint: Option<String>,
    },
    /// InfluxDB connection parameters.
    ///
    /// Supports both v1 (InfluxQL, user/password) and v2 (Flux/InfluxQL, token-based).
    /// `org` and `token` are v2-only; `retention_policy` is v1-only.
    ///
    /// `default_bucket` is optional: when absent the user selects a bucket (v2) or
    /// database (v1) per-query from the source-context dropdown. When set it is
    /// pre-selected in the editor but can always be overridden at query time.
    InfluxDB {
        version: InfluxVersion,
        /// HTTP endpoint, e.g. "http://localhost:8086".
        url: String,
        /// Organization name (v2 only; ignored for v1).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        org: Option<String>,
        /// Default bucket (v2) or database (v1) to pre-select in the query editor.
        ///
        /// This is optional: leaving it unset allows the token/credentials to access
        /// all buckets/databases and lets the user choose per-query from the dropdown.
        ///
        /// The `bucket_or_database` alias preserves backwards-compatibility with
        /// profiles serialized before this field was made optional.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            alias = "bucket_or_database"
        )]
        default_bucket: Option<String>,
        /// Retention policy name (v1 only; ignored for v2).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retention_policy: Option<String>,
        /// Username for HTTP Basic auth (v1 only; ignored for v2 which uses token).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        user: Option<String>,
        /// Request timeout override in seconds (both versions).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_timeout_seconds: Option<u64>,
    },
    SqlServer {
        #[serde(default)]
        use_uri: bool,
        #[serde(default)]
        uri: Option<String>,
        host: String,
        port: u16,
        user: String,
        #[serde(default)]
        database: Option<String>,
        /// Optional named SQL Server instance (e.g. `"SQLEXPRESS"`).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        instance: Option<String>,
        /// SQL Server encryption mode id: `"off"`, `"on"`, or `"required"`.
        ///
        /// Maps to tiberius `EncryptionLevel::Off`, `EncryptionLevel::On`, and
        /// `EncryptionLevel::Required`.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_ssl_mode_option"
        )]
        ssl_mode: Option<String>,
        /// When true, the server certificate is accepted without validation
        /// (equivalent to SqlServer's `TrustServerCertificate=true`).
        #[serde(default)]
        trust_server_certificate: bool,
        /// Path to a root CA certificate (PEM/DER) for certificate validation.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_root_cert_path: Option<String>,
        ssh_tunnel: Option<SshTunnelConfig>,
        #[serde(default)]
        ssh_tunnel_profile_id: Option<Uuid>,
    },
    /// Amazon Redshift, wire-compatible with PostgreSQL.
    Redshift {
        #[serde(default)]
        use_uri: bool,
        #[serde(default)]
        uri: Option<String>,
        host: String,
        port: u16,
        user: String,
        database: String,
        /// SSL mode using the Postgres native sslmode identifier (e.g. `"prefer"`, `"verify-ca"`).
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_ssl_mode_option"
        )]
        ssl_mode: Option<String>,
        /// Path to the root CA certificate file for `verify-ca` / `verify-full` modes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_root_cert_path: Option<String>,
        /// Path to the client certificate file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_cert_path: Option<String>,
        /// Path to the client private key file for mutual TLS.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ssl_client_key_path: Option<String>,
        ssh_tunnel: Option<SshTunnelConfig>,
        #[serde(default)]
        ssh_tunnel_profile_id: Option<Uuid>,
    },
    /// AWS S3 or an S3-compatible object-storage endpoint (Cloudflare R2, MinIO).
    ///
    /// Auth is either an AWS profile/SSO `AuthProfileRef` (`profile`) or static
    /// credentials (`access_key_id` + the connection's existing keyring-backed
    /// secret, resolved the same way a Postgres/MySQL password is — no new
    /// secret-storage mechanism). When both are set, `profile` takes
    /// precedence, mirroring the AWS SDK's own credential-provider ordering.
    S3 {
        /// AWS region, required by the SDK even against S3-compatible
        /// endpoints that otherwise ignore it.
        region: String,
        /// Profile/SSO auth-profile reference (a profile UUID as a string),
        /// bound to the `profile` `DRIVER_FORM` field declared as
        /// `FormFieldKind::AuthProfileRef`.
        #[serde(default)]
        profile: Option<String>,
        /// Static AWS access key id. Not sensitive on its own — stored in
        /// cleartext like `user` on other drivers.
        #[serde(default)]
        access_key_id: Option<String>,
        /// Custom endpoint URL for S3-compatible services. `None` uses the
        /// AWS SDK's default S3 endpoint resolution.
        #[serde(default)]
        endpoint: Option<String>,
        /// Force path-style addressing (`endpoint/bucket/key`) instead of
        /// virtual-hosted-style (`bucket.endpoint/key`). Required by most
        /// S3-compatible endpoints (MinIO) and some Cloudflare R2 setups.
        #[serde(default)]
        path_style: bool,
    },
    ClickHouse {
        url: String,
        user: String,
        database: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_timeout_seconds: Option<u64>,
    },
    /// Trino coordinator reached over its REST client protocol.
    Trino {
        url: String,
        user: String,
        /// Initial catalog, sent as `X-Trino-Catalog`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catalog: Option<String>,
        /// Initial schema, sent as `X-Trino-Schema`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        schema: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_timeout_seconds: Option<u64>,
    },
    /// Remote Turso endpoint; its auth token is only stored in the canonical keyring slot.
    Turso { url: String },
    /// Embedded DuckDB database, optionally with a DuckLake catalog attached.
    DuckDB {
        /// Database file; empty opens an in-memory database.
        path: PathBuf,
        /// DuckLake catalog attached on connect as `lake` and made the default
        /// database, e.g. `metadata.ducklake` or `postgres:dbname=lake`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ducklake_catalog: Option<String>,
        /// Where DuckLake writes its Parquet files, e.g. `s3://bucket/lake/`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ducklake_data_path: Option<String>,
        /// SQL run after opening, before the DuckLake attach (extensions,
        /// `CREATE SECRET ... (PROVIDER credential_chain)`, settings).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        init_sql: Option<String>,
    },
    /// AWS Secrets Manager and Systems Manager Parameter Store, browsed as
    /// two secret stores of one connection.
    ///
    /// Auth follows `S3`: an AWS profile/SSO `AuthProfileRef` (`profile`) or
    /// static credentials (`access_key_id` plus the connection's
    /// keyring-backed secret). When both are set, `profile` takes precedence.
    AwsSecrets {
        /// AWS region both services are reached in.
        region: String,
        /// Profile/SSO auth-profile reference (a profile UUID as a string),
        /// bound to the `profile` `DRIVER_FORM` field declared as
        /// `FormFieldKind::AuthProfileRef`.
        #[serde(default)]
        profile: Option<String>,
        /// Static AWS access key id, stored in cleartext like `user` on
        /// other drivers.
        #[serde(default)]
        access_key_id: Option<String>,
        /// Custom endpoint URL (for example a LocalStack instance). `None`
        /// uses the AWS SDK's default endpoint resolution.
        #[serde(default)]
        endpoint: Option<String>,
    },
    /// Generic config for external RPC drivers.
    External {
        kind: DbKind,
        #[serde(default)]
        values: FormValues,
    },
    /// Presto coordinator reached over its REST client protocol.
    ///
    /// Appended after `External` so the serialized variant indices of every
    /// earlier variant stay as they were.
    Presto {
        url: String,
        user: String,
        /// Initial catalog, sent as `X-Presto-Catalog`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        catalog: Option<String>,
        /// Initial schema, sent as `X-Presto-Schema`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        schema: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        request_timeout_seconds: Option<u64>,
    },
}

impl DbConfig {
    /// Returns the base database kind for this config.
    ///
    /// Note: For MySQL configs, this always returns `DbKind::MySQL`.
    /// Use `ConnectionProfile::kind()` to get the actual kind (MySQL vs MariaDB).
    pub fn kind(&self) -> DbKind {
        match self {
            DbConfig::Postgres { .. } => DbKind::Postgres,
            DbConfig::SQLite { .. } => DbKind::SQLite,
            DbConfig::MySQL { .. } => DbKind::MySQL,
            DbConfig::MongoDB { .. } => DbKind::MongoDB,
            DbConfig::Redis { .. } => DbKind::Redis,
            DbConfig::DynamoDB { .. } => DbKind::DynamoDB,
            DbConfig::CloudWatchLogs { .. } => DbKind::CloudWatchLogs,
            DbConfig::InfluxDB { .. } => DbKind::InfluxDB,
            DbConfig::SqlServer { .. } => DbKind::SqlServer,
            DbConfig::Redshift { .. } => DbKind::Redshift,
            DbConfig::S3 { .. } => DbKind::S3,
            DbConfig::ClickHouse { .. } => DbKind::ClickHouse,
            DbConfig::Trino { .. } => DbKind::Trino,
            DbConfig::Presto { .. } => DbKind::Presto,
            DbConfig::Turso { .. } => DbKind::Turso,
            DbConfig::DuckDB { .. } => DbKind::DuckDB,
            DbConfig::AwsSecrets { .. } => DbKind::AwsSecrets,
            DbConfig::External { kind, .. } => *kind,
        }
    }

    /// The one host this configuration dials, when the field alone decides it.
    ///
    /// `Some(host)` only when the driver connects to exactly the `host:port`
    /// this configuration names: no URI that can carry its own host list, no
    /// replica-set host list or SRV name, and no discovery, cluster or
    /// sentinel topology that can reach addresses the profile never names.
    /// `None` otherwise.
    ///
    /// Redis names its host in host mode with the standalone topology (absent,
    /// empty or `standalone`) and no additional seed nodes. A Cluster or
    /// Sentinel topology, extra nodes and a URI are `None`: they dial other
    /// addresses. A host-mode profile with no topology still lets the driver
    /// probe the server, and a server that answers as a cluster advertises
    /// node addresses the profile never names; a caller that must not dial
    /// them has to refuse that outcome itself, as the daemon's Redis driver
    /// does under strict egress. The match is exhaustive with no wildcard arm, so a driver
    /// added later must declare what it dials before a caller can trust it.
    pub fn single_dial_host(&self) -> Option<&str> {
        match self {
            DbConfig::Postgres { use_uri, host, .. }
            | DbConfig::MySQL { use_uri, host, .. }
            | DbConfig::SqlServer { use_uri, host, .. }
            | DbConfig::Redshift { use_uri, host, .. } => (!*use_uri).then_some(host.as_str()),
            DbConfig::MongoDB { use_uri, host, .. } => {
                let names_several_hosts = host.contains(',') || host.contains("://");
                (!*use_uri && !names_several_hosts).then_some(host.as_str())
            }
            DbConfig::Redis {
                use_uri,
                host,
                topology,
                additional_nodes,
                ..
            } => {
                let standalone = matches!(
                    topology.as_deref().map(str::trim),
                    None | Some("") | Some("standalone")
                );
                let no_extra_nodes = additional_nodes
                    .as_deref()
                    .is_none_or(|nodes| nodes.trim().is_empty());
                (!*use_uri && standalone && no_extra_nodes).then_some(host.as_str())
            }
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::External { .. } => None,
        }
    }

    pub fn default_postgres() -> Self {
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "localhost".to_string(),
            port: 5432,
            user: "postgres".to_string(),
            database: "postgres".to_string(),
            ssl_mode: Some("prefer".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        }
    }

    pub fn default_sqlite() -> Self {
        DbConfig::SQLite {
            path: PathBuf::new(),
            connection_id: None,
        }
    }

    pub fn default_mysql() -> Self {
        DbConfig::MySQL {
            use_uri: false,
            uri: None,
            host: "localhost".to_string(),
            port: 3306,
            user: "root".to_string(),
            database: None,
            ssl_mode: Some("PREFERRED".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        }
    }

    pub fn default_mongodb() -> Self {
        DbConfig::MongoDB {
            use_uri: false,
            uri: None,
            host: "localhost".to_string(),
            port: 27017,
            user: None,
            database: None,
            auth_database: None,
            ssl_mode: Some("off".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        }
    }

    pub fn default_redis() -> Self {
        DbConfig::Redis {
            use_uri: false,
            uri: None,
            host: "localhost".to_string(),
            port: 6379,
            user: None,
            database: Some(0),
            tls: false,
            ssl_mode: Some("off".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
            topology: None,
            sentinel_master_name: None,
            additional_nodes: None,
        }
    }

    pub fn default_dynamodb() -> Self {
        DbConfig::DynamoDB {
            region: "us-east-1".to_string(),
            profile: None,
            endpoint: None,
            table: None,
        }
    }

    pub fn default_influxdb() -> Self {
        DbConfig::InfluxDB {
            version: InfluxVersion::V2,
            url: "http://localhost:8086".to_string(),
            org: None,
            default_bucket: None,
            retention_policy: None,
            user: None,
            request_timeout_seconds: None,
        }
    }

    pub fn default_cloudwatch_logs() -> Self {
        DbConfig::CloudWatchLogs {
            region: "us-east-1".to_string(),
            profile: None,
            endpoint: None,
        }
    }

    pub fn default_sqlserver() -> Self {
        DbConfig::SqlServer {
            use_uri: false,
            uri: None,
            host: "localhost".to_string(),
            port: 1433,
            user: "sa".to_string(),
            database: None,
            instance: None,
            ssl_mode: Some("on".to_string()),
            trust_server_certificate: true,
            ssl_root_cert_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        }
    }

    pub fn default_redshift() -> Self {
        DbConfig::Redshift {
            use_uri: false,
            uri: None,
            host: "localhost".to_string(),
            port: 5439,
            user: "awsuser".to_string(),
            database: "dev".to_string(),
            ssl_mode: Some("prefer".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        }
    }

    pub fn default_s3() -> Self {
        DbConfig::S3 {
            region: "us-east-1".to_string(),
            profile: None,
            access_key_id: None,
            endpoint: None,
            path_style: false,
        }
    }

    pub fn default_aws_secrets() -> Self {
        DbConfig::AwsSecrets {
            region: "us-east-1".to_string(),
            profile: None,
            access_key_id: None,
            endpoint: None,
        }
    }

    pub fn default_turso() -> Self {
        DbConfig::Turso { url: String::new() }
    }

    pub fn default_duckdb() -> Self {
        DbConfig::DuckDB {
            path: PathBuf::new(),
            ducklake_catalog: None,
            ducklake_data_path: None,
            init_sql: None,
        }
    }

    pub fn default_clickhouse() -> Self {
        DbConfig::ClickHouse {
            url: "http://localhost:8123".to_string(),
            user: "default".to_string(),
            database: "default".to_string(),
            request_timeout_seconds: None,
        }
    }

    pub fn default_presto() -> Self {
        DbConfig::Presto {
            url: "http://localhost:8080".to_string(),
            user: "dbflux".to_string(),
            catalog: None,
            schema: None,
            request_timeout_seconds: None,
        }
    }

    pub fn default_trino() -> Self {
        DbConfig::Trino {
            url: "http://localhost:8080".to_string(),
            user: "dbflux".to_string(),
            catalog: None,
            schema: None,
            request_timeout_seconds: None,
        }
    }

    /// The SSL mode id the config carries, in its driver's own vocabulary, or
    /// `None` for a driver with no such setting or a profile that never set
    /// one.
    pub fn ssl_mode_id(&self) -> Option<&str> {
        match self {
            DbConfig::Postgres { ssl_mode, .. }
            | DbConfig::MySQL { ssl_mode, .. }
            | DbConfig::MongoDB { ssl_mode, .. }
            | DbConfig::Redis { ssl_mode, .. }
            | DbConfig::SqlServer { ssl_mode, .. }
            | DbConfig::Redshift { ssl_mode, .. } => ssl_mode.as_deref(),
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::External { .. } => None,
        }
    }

    pub fn ssh_tunnel(&self) -> Option<&SshTunnelConfig> {
        match self {
            DbConfig::Postgres { ssh_tunnel, .. }
            | DbConfig::MySQL { ssh_tunnel, .. }
            | DbConfig::MongoDB { ssh_tunnel, .. }
            | DbConfig::Redis { ssh_tunnel, .. }
            | DbConfig::SqlServer { ssh_tunnel, .. }
            | DbConfig::Redshift { ssh_tunnel, .. } => ssh_tunnel.as_ref(),
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::External { .. } => None,
        }
    }

    /// Returns the SSH tunnel profile ID referenced by this config, if any.
    pub fn ssh_tunnel_profile_id(&self) -> Option<Uuid> {
        match self {
            DbConfig::Postgres {
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::MySQL {
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::MongoDB {
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::Redis {
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::SqlServer {
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::Redshift {
                ssh_tunnel_profile_id,
                ..
            } => *ssh_tunnel_profile_id,
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::External { .. } => None,
        }
    }

    /// Assigns an inline SSH tunnel or a reusable SSH tunnel profile reference when supported.
    pub fn assign_ssh_tunnel(
        &mut self,
        ssh_tunnel: Option<SshTunnelConfig>,
        ssh_tunnel_profile_id: Option<Uuid>,
    ) {
        match self {
            DbConfig::Postgres {
                ssh_tunnel: tunnel,
                ssh_tunnel_profile_id: profile_id,
                ..
            }
            | DbConfig::MySQL {
                ssh_tunnel: tunnel,
                ssh_tunnel_profile_id: profile_id,
                ..
            }
            | DbConfig::MongoDB {
                ssh_tunnel: tunnel,
                ssh_tunnel_profile_id: profile_id,
                ..
            }
            | DbConfig::Redis {
                ssh_tunnel: tunnel,
                ssh_tunnel_profile_id: profile_id,
                ..
            }
            | DbConfig::SqlServer {
                ssh_tunnel: tunnel,
                ssh_tunnel_profile_id: profile_id,
                ..
            }
            | DbConfig::Redshift {
                ssh_tunnel: tunnel,
                ssh_tunnel_profile_id: profile_id,
                ..
            } => {
                *tunnel = ssh_tunnel;
                *profile_id = ssh_tunnel_profile_id;
            }
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::External { .. } => {}
        }
    }

    /// Whether this config has any SSH tunnel configured (inline or via profile reference).
    pub fn has_ssh_tunnel(&self) -> bool {
        match self {
            DbConfig::Postgres {
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::MySQL {
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::MongoDB {
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::Redis {
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::SqlServer {
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            }
            | DbConfig::Redshift {
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            } => ssh_tunnel.is_some() || ssh_tunnel_profile_id.is_some(),
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::External { .. } => false,
        }
    }

    /// Target host and port for tunnel forwarding. `None` for SQLite/external.
    pub fn host_port(&self) -> Option<(&str, u16)> {
        match self {
            DbConfig::Postgres { host, port, .. }
            | DbConfig::MySQL { host, port, .. }
            | DbConfig::MongoDB { host, port, .. }
            | DbConfig::Redis { host, port, .. }
            | DbConfig::SqlServer { host, port, .. }
            | DbConfig::Redshift { host, port, .. } => Some((host, *port)),
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::External { .. } => None,
        }
    }

    /// Rewrites host/port to a local tunnel endpoint and disables `use_uri`.
    pub fn redirect_to_tunnel(&mut self, tunnel_port: u16) {
        match self {
            DbConfig::Postgres {
                host,
                port,
                use_uri,
                ..
            }
            | DbConfig::MySQL {
                host,
                port,
                use_uri,
                ..
            }
            | DbConfig::MongoDB {
                host,
                port,
                use_uri,
                ..
            }
            | DbConfig::Redis {
                host,
                port,
                use_uri,
                ..
            }
            | DbConfig::SqlServer {
                host,
                port,
                use_uri,
                ..
            }
            | DbConfig::Redshift {
                host,
                port,
                use_uri,
                ..
            } => {
                *host = "127.0.0.1".to_string();
                *port = tunnel_port;
                *use_uri = false;
            }
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::External { .. } => {}
        }
    }

    /// Strips a password embedded in the URI for URI-mode configs.
    ///
    /// Returns the extracted password when one was present and updates the
    /// stored URI in-place to a sanitized form without the password.
    pub fn strip_uri_password(&mut self) -> Option<String> {
        if let DbConfig::ClickHouse { url, user, .. }
        | DbConfig::Trino { url, user, .. }
        | DbConfig::Presto { url, user, .. } = self
        {
            let (sanitized_uri, extracted_password) = strip_password_from_uri(url);
            if extracted_password.is_some() {
                if let Some(username) = uri_username(url) {
                    *user = username;
                }
                *url = strip_uri_userinfo(&sanitized_uri);
            }
            return extracted_password;
        }

        let (use_uri, uri) = match self {
            DbConfig::Postgres { use_uri, uri, .. }
            | DbConfig::MySQL { use_uri, uri, .. }
            | DbConfig::MongoDB { use_uri, uri, .. }
            | DbConfig::Redis { use_uri, uri, .. }
            | DbConfig::SqlServer { use_uri, uri, .. }
            | DbConfig::Redshift { use_uri, uri, .. } => (use_uri, uri),
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::External { .. } => {
                return None;
            }
        };

        if !*use_uri {
            return None;
        }

        let current_uri = uri.as_deref()?;

        let (sanitized_uri, extracted_password) = strip_password_from_uri(current_uri);

        if extracted_password.is_some() {
            *uri = Some(sanitized_uri);
        }

        extracted_password
    }

    /// Returns the database name for configs that support it.
    /// Returns `None` for SQLite, DynamoDB, and External configs.
    pub fn database(&self) -> Option<String> {
        match self {
            DbConfig::Postgres { database, .. } => Some(database.clone()),
            DbConfig::MySQL { database, .. } => database.clone(),
            DbConfig::MongoDB { database, .. } => database.clone(),
            DbConfig::Redis { database, .. } => database.map(|d| d.to_string()),
            DbConfig::SqlServer { database, .. } => database.clone(),
            DbConfig::Redshift { database, .. } => Some(database.clone()),
            DbConfig::SQLite { .. } => Some("main".to_string()),
            DbConfig::DuckDB { .. } | DbConfig::AwsSecrets { .. } => None,
            DbConfig::DynamoDB { .. } | DbConfig::CloudWatchLogs { .. } => None,
            DbConfig::InfluxDB { default_bucket, .. } => default_bucket.clone(),
            DbConfig::ClickHouse { database, .. } => Some(database.clone()),
            DbConfig::Trino { catalog, .. } | DbConfig::Presto { catalog, .. } => catalog.clone(),
            DbConfig::S3 { .. } | DbConfig::Turso { .. } => None,
            DbConfig::External { .. } => None,
        }
    }

    /// Returns the cloud region this connection is configured against, for the
    /// configs that carry one. Generic UI code uses it to pre-fill
    /// region-scoped forms without knowing which driver it is talking to.
    pub fn region(&self) -> Option<&str> {
        match self {
            DbConfig::DynamoDB { region, .. }
            | DbConfig::CloudWatchLogs { region, .. }
            | DbConfig::S3 { region, .. }
            | DbConfig::AwsSecrets { region, .. } => Some(region.as_str()),
            _ => None,
        }
    }

    /// Returns a new DbConfig with the database field updated.
    /// Returns `Err` if the database type doesn't support changing the database.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub fn with_database(self, database: &str) -> Result<Self, String> {
        match self {
            DbConfig::Postgres {
                use_uri,
                uri,
                host,
                port,
                user,
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            } => Ok(DbConfig::Postgres {
                use_uri,
                uri,
                host,
                port,
                user,
                database: database.to_string(),
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
            }),
            DbConfig::MySQL {
                use_uri,
                uri,
                host,
                port,
                user,
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            } => Ok(DbConfig::MySQL {
                use_uri,
                uri,
                host,
                port,
                user,
                database: Some(database.to_string()),
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
            }),
            DbConfig::MongoDB {
                use_uri,
                uri,
                host,
                port,
                user,
                auth_database,
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            } => Ok(DbConfig::MongoDB {
                use_uri,
                uri,
                host,
                port,
                user,
                database: Some(database.to_string()),
                auth_database,
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
            }),
            DbConfig::Redis {
                use_uri,
                uri,
                host,
                port,
                user,
                tls,
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
                topology,
                sentinel_master_name,
                additional_nodes,
                ..
            } => {
                let db_index: u32 = database
                    .parse()
                    .map_err(|_| "Invalid database index for Redis (must be a number 0-15)")?;
                Ok(DbConfig::Redis {
                    use_uri,
                    uri,
                    host,
                    port,
                    user,
                    database: Some(db_index),
                    tls,
                    ssl_mode,
                    ssl_root_cert_path,
                    ssl_client_cert_path,
                    ssl_client_key_path,
                    ssh_tunnel,
                    ssh_tunnel_profile_id,
                    topology,
                    sentinel_master_name,
                    additional_nodes,
                })
            }
            DbConfig::SqlServer {
                use_uri,
                uri,
                host,
                port,
                user,
                instance,
                ssl_mode,
                trust_server_certificate,
                ssl_root_cert_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            } => Ok(DbConfig::SqlServer {
                use_uri,
                uri,
                host,
                port,
                user,
                database: Some(database.to_string()),
                instance,
                ssl_mode,
                trust_server_certificate,
                ssl_root_cert_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
            }),
            DbConfig::Redshift {
                use_uri,
                uri,
                host,
                port,
                user,
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
                ..
            } => Ok(DbConfig::Redshift {
                use_uri,
                uri,
                host,
                port,
                user,
                database: database.to_string(),
                ssl_mode,
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ssh_tunnel,
                ssh_tunnel_profile_id,
            }),
            DbConfig::ClickHouse {
                url,
                user,
                request_timeout_seconds,
                ..
            } => Ok(DbConfig::ClickHouse {
                url,
                user,
                database: database.to_string(),
                request_timeout_seconds,
            }),
            // A schema belongs to its catalog, so it is kept only when the
            // catalog stays the same.
            DbConfig::Trino {
                url,
                user,
                catalog,
                schema,
                request_timeout_seconds,
            } => Ok(DbConfig::Trino {
                url,
                user,
                schema: schema.filter(|_| catalog.as_deref() == Some(database)),
                catalog: Some(database.to_string()),
                request_timeout_seconds,
            }),
            DbConfig::Presto {
                url,
                user,
                catalog,
                schema,
                request_timeout_seconds,
            } => Ok(DbConfig::Presto {
                url,
                user,
                schema: schema.filter(|_| catalog.as_deref() == Some(database)),
                catalog: Some(database.to_string()),
                request_timeout_seconds,
            }),
            _ => Err("Changing database is not supported for this database type".to_string()),
        }
    }
}

fn uri_username(uri: &str) -> Option<String> {
    let authority = uri.split_once("://")?.1.split(['/', '?', '#']).next()?;
    let userinfo = authority.rsplit_once('@')?.0;
    let username = userinfo.split_once(':')?.0;
    urlencoding::decode(username)
        .map(|username| username.into_owned())
        .ok()
}

fn strip_uri_userinfo(uri: &str) -> String {
    let Some((scheme, remainder)) = uri.split_once("://") else {
        return uri.to_string();
    };
    let authority_end = remainder.find(['/', '?', '#']).unwrap_or(remainder.len());
    let authority = &remainder[..authority_end];
    let suffix = &remainder[authority_end..];
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    format!("{scheme}://{host}{suffix}")
}

/// Removes an embedded password from a connection URI.
///
/// Returns `(sanitized_uri, extracted_password)` where `extracted_password` is
/// URL-decoded when possible.
pub(crate) fn strip_password_from_uri(uri: &str) -> (String, Option<String>) {
    let Some(scheme_end) = uri.find("://") else {
        return (uri.to_string(), None);
    };

    let prefix = &uri[..scheme_end + 3];
    let rest = &uri[scheme_end + 3..];

    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());

    let authority = &rest[..authority_end];
    let suffix = &rest[authority_end..];

    let Some(at_pos) = authority.rfind('@') else {
        return (uri.to_string(), None);
    };

    let userinfo = &authority[..at_pos];
    let host_port = &authority[at_pos + 1..];

    let Some(colon_pos) = userinfo.find(':') else {
        return (uri.to_string(), None);
    };

    let username = &userinfo[..colon_pos];
    let password = &userinfo[colon_pos + 1..];

    if password.is_empty() {
        return (uri.to_string(), None);
    }

    let decoded_password = urlencoding::decode(password)
        .map(|cow| cow.into_owned())
        .unwrap_or_else(|_| password.to_string());

    let sanitized_authority = if username.is_empty() {
        host_port.to_string()
    } else {
        format!("{}@{}", username, host_port)
    };

    (
        format!("{}{}{}", prefix, sanitized_authority, suffix),
        Some(decoded_password),
    )
}

/// How the sidebar lays out a relational connection's objects.
///
/// - `Advanced` — each schema groups its tables and views in folders, next
///   to its types, indexes, foreign keys and routines.
/// - `Compact` — no folders: each schema lists its tables, views, routines
///   and data types directly, and the instance views share one folder.
/// - `Simple` — only databases, schemas, and their tables and views.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NavigatorView {
    #[default]
    Advanced,
    Compact,
    Simple,
}

impl NavigatorView {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Advanced => "advanced",
            Self::Compact => "compact",
            Self::Simple => "simple",
        }
    }

    /// Parses a stored value; anything unknown is `Advanced`.
    pub fn from_storage_str(value: &str) -> Self {
        match value {
            "compact" => Self::Compact,
            "simple" => Self::Simple,
            _ => Self::Advanced,
        }
    }
}

/// Deployment environment a connection points at.
///
/// Purely descriptive: it drives the environment tag shown next to the
/// connection and never changes execution safety on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionEnvironment {
    Development,
    Staging,
    Production,
}

impl ConnectionEnvironment {
    pub const ALL: [ConnectionEnvironment; 3] = [
        ConnectionEnvironment::Development,
        ConnectionEnvironment::Staging,
        ConnectionEnvironment::Production,
    ];

    /// Stable identifier used for persistence and element ids.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Development => "development",
            Self::Staging => "staging",
            Self::Production => "production",
        }
    }

    /// Parses the identifier written by [`ConnectionEnvironment::as_str`].
    pub fn from_id(id: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|environment| environment.as_str() == id)
    }
}

/// Saved connection profile.
///
/// Persisted to disk as JSON. Passwords are stored separately in the
/// system keyring (if available) and referenced via `secret_ref()`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConnectionProfile {
    #[serde(skip)]
    pub runtime: super::ConnectionRuntime,
    /// Unique identifier for this profile.
    pub id: Uuid,

    /// User-defined name shown in the UI.
    pub name: String,

    /// The database type (e.g., MySQL vs MariaDB).
    ///
    /// This is the authoritative source for driver selection.
    /// For legacy profiles without this field, falls back to `config.kind()`.
    #[serde(default)]
    pub kind: Option<DbKind>,

    /// Driver identifier used to resolve the runtime driver implementation.
    ///
    /// For built-in drivers this is the stable ID (e.g., `postgres`, `sqlite`).
    /// For external RPC drivers this is a registry key derived from socket id
    /// (format: `rpc:<socket_id>`).
    ///
    /// Legacy profiles may not have this field. In that case we derive it from
    /// `kind` for backward compatibility.
    #[serde(default)]
    pub driver_id: Option<String>,

    /// Database-specific connection parameters.
    pub config: DbConfig,

    /// Whether to persist the password in the system keyring.
    #[serde(default)]
    pub save_password: bool,

    /// Per-connection overrides for global/driver-level settings
    /// (refresh policy, dangerous query checks, etc.).
    ///
    /// `None` means "use the driver-level (or global) defaults".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings_overrides: Option<GlobalOverrides>,

    /// Per-connection overrides for driver-owned schema settings
    /// (e.g. scan_batch_size, allow_flush).
    ///
    /// `None` means "use the driver-level defaults".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connection_settings: Option<FormValues>,

    /// Optional command hooks executed during connect/disconnect flow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hooks: Option<ConnectionHooks>,

    /// Optional references to globally defined hooks from config.json.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hook_bindings: Option<ConnectionHookBindings>,

    /// Optional reference to a saved proxy profile for this connection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub proxy_profile_id: Option<Uuid>,

    /// Optional reference to a global auth profile for SSO/cloud authentication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_profile_id: Option<Uuid>,

    /// Dynamic value references that override driver config fields at connect time.
    /// Keys are driver field names (e.g., "host", "password"), values are ValueRef.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub value_refs: HashMap<String, ValueRef>,

    /// Unified access method (replaces proxy_profile_id + ssh_tunnel_profile_id).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_kind: Option<AccessKind>,

    /// Per-connection MCP governance controls.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mcp_governance: Option<ConnectionMcpGovernance>,

    /// When `true`, the mutation policy resolves to read-only with
    /// `ReadOnlyReason::ProfileSetting`, which blocks data-grid edits, visual
    /// query builder mutations, schema-diff apply and SQL editor statements
    /// above `Read`. The MCP server reads it directly and denies every call
    /// above `Read` on the connection. Settable in Connection Manager.
    /// Defaults to `false`.
    #[serde(default)]
    pub read_only_flag: bool,

    /// Deployment environment this connection belongs to, if the user set one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment: Option<ConnectionEnvironment>,

    /// Custom environment this connection belongs to. When set it takes
    /// precedence over `environment`, which stays a built-in id so older
    /// readers of this JSON keep parsing it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_environment_id: Option<Uuid>,

    /// Safety rule set on this profile. It can only tighten the rule of the
    /// profile's environment, never loosen it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub environment_rule_override: Option<EnvironmentRule>,

    /// How the sidebar lays out this connection's objects.
    #[serde(default)]
    pub navigator_view: NavigatorView,

    /// Whether the sidebar lists every database on the server. When `false`,
    /// it lists only the database the connection is configured with.
    #[serde(default = "default_show_all_databases")]
    pub show_all_databases: bool,
}

fn default_show_all_databases() -> bool {
    true
}

impl ConnectionProfile {
    pub fn new(name: impl Into<String>, config: DbConfig) -> Self {
        let kind = config.kind();
        Self {
            id: Uuid::new_v4(),
            name: name.into(),
            kind: Some(kind),
            driver_id: Some(Self::builtin_driver_id_for_kind(kind).to_string()),
            config,
            save_password: true,
            settings_overrides: None,
            connection_settings: None,
            hooks: None,
            hook_bindings: None,
            proxy_profile_id: None,
            auth_profile_id: None,
            value_refs: HashMap::new(),
            access_kind: None,
            mcp_governance: None,
            read_only_flag: false,
            environment: None,
            custom_environment_id: None,
            environment_rule_override: None,
            navigator_view: NavigatorView::Advanced,
            runtime: Default::default(),
            show_all_databases: true,
        }
    }

    /// Creates a new profile with an explicit database kind.
    ///
    /// Use this when the kind differs from what `config.kind()` would return,
    /// such as MariaDB (which uses `DbConfig::MySQL` but `DbKind::MariaDB`).
    pub fn new_with_kind(name: impl Into<String>, kind: DbKind, config: DbConfig) -> Self {
        Self {
            id: Uuid::new_v4(),
            name: name.into(),
            kind: Some(kind),
            driver_id: Some(Self::builtin_driver_id_for_kind(kind).to_string()),
            config,
            save_password: false,
            settings_overrides: None,
            connection_settings: None,
            hooks: None,
            hook_bindings: None,
            proxy_profile_id: None,
            auth_profile_id: None,
            value_refs: HashMap::new(),
            access_kind: None,
            read_only_flag: false,
            environment: None,
            custom_environment_id: None,
            environment_rule_override: None,
            navigator_view: NavigatorView::Advanced,
            runtime: Default::default(),
            show_all_databases: true,
            mcp_governance: None,
        }
    }

    /// Creates a new profile with explicit database kind and driver id.
    pub fn new_with_driver(
        name: impl Into<String>,
        kind: DbKind,
        driver_id: impl Into<String>,
        config: DbConfig,
    ) -> Self {
        Self {
            id: Uuid::new_v4(),
            name: name.into(),
            kind: Some(kind),
            driver_id: Some(driver_id.into()),
            config,
            save_password: true,
            settings_overrides: None,
            connection_settings: None,
            hooks: None,
            hook_bindings: None,
            proxy_profile_id: None,
            auth_profile_id: None,
            value_refs: HashMap::new(),
            access_kind: None,
            mcp_governance: None,
            read_only_flag: false,
            environment: None,
            custom_environment_id: None,
            environment_rule_override: None,
            navigator_view: NavigatorView::Advanced,
            runtime: Default::default(),
            show_all_databases: true,
        }
    }

    /// Creates a profile preserving id, kind, and driver_id from stored data.
    ///
    /// This is the primary constructor used when loading profiles from a
    /// repository, where the id and driver_id must be preserved rather than
    /// generated fresh.
    #[allow(dead_code)]
    pub(crate) fn with_id_and_driver(
        id: Uuid,
        name: String,
        kind: DbKind,
        driver_id: String,
        config: DbConfig,
    ) -> Self {
        Self {
            id,
            name,
            kind: Some(kind),
            driver_id: Some(driver_id),
            config,
            save_password: true,
            settings_overrides: None,
            connection_settings: None,
            hooks: None,
            hook_bindings: None,
            proxy_profile_id: None,
            auth_profile_id: None,
            value_refs: HashMap::new(),
            access_kind: None,
            mcp_governance: None,
            read_only_flag: false,
            environment: None,
            custom_environment_id: None,
            environment_rule_override: None,
            navigator_view: NavigatorView::Advanced,
            runtime: Default::default(),
            show_all_databases: true,
        }
    }

    /// Returns the database kind for this profile.
    ///
    /// This is the authoritative source for driver selection.
    /// Use this instead of `config.kind()` when selecting drivers.
    pub fn kind(&self) -> DbKind {
        self.kind.unwrap_or_else(|| self.config.kind())
    }

    /// Sets the database kind explicitly.
    ///
    /// Use this when changing the kind (e.g., MySQL to MariaDB)
    /// without changing the underlying config.
    pub fn set_kind(&mut self, kind: DbKind) {
        self.kind = Some(kind);

        if self.driver_id.is_none() {
            self.driver_id = Some(Self::builtin_driver_id_for_kind(kind).to_string());
        }
    }

    /// Returns the runtime driver identifier used to resolve the driver.
    pub fn driver_id(&self) -> String {
        if let Some(driver_id) = &self.driver_id {
            return driver_id.clone();
        }

        Self::builtin_driver_id_for_kind(self.kind()).to_string()
    }

    /// Sets the runtime driver identifier explicitly.
    pub fn set_driver_id(&mut self, driver_id: impl Into<String>) {
        self.driver_id = Some(driver_id.into());
    }

    /// Deployment environment of this connection, `None` when unset.
    pub fn environment(&self) -> Option<ConnectionEnvironment> {
        self.environment
    }

    /// Environment the safety rules are looked up for: the custom
    /// environment when one is set, otherwise the built-in one.
    pub fn environment_ref(&self) -> Option<EnvironmentRef> {
        self.custom_environment_id
            .map(EnvironmentRef::Custom)
            .or(self.environment.map(EnvironmentRef::BuiltIn))
    }

    /// The built-in kind whose driver id is `driver_id`, for a driver this
    /// build may not have registered: a linked machine reports the id and the
    /// metadata of its profile's driver, and the profile still needs a kind.
    pub fn builtin_kind_for_driver_id(driver_id: &str) -> Option<DbKind> {
        DbKind::ALL
            .into_iter()
            .find(|kind| Self::builtin_driver_id_for_kind(*kind) == driver_id)
    }

    pub fn builtin_driver_id_for_kind(kind: DbKind) -> &'static str {
        match kind {
            DbKind::Postgres => "postgres",
            DbKind::SQLite => "sqlite",
            DbKind::MySQL => "mysql",
            DbKind::MariaDB => "mariadb",
            DbKind::MongoDB => "mongodb",
            DbKind::Redis => "redis",
            DbKind::DynamoDB => "dynamodb",
            DbKind::CloudWatchLogs => "cloudwatch",
            DbKind::InfluxDB => "influxdb",
            DbKind::SqlServer => "mssql",
            DbKind::Redshift => "redshift",
            DbKind::S3 => "s3",
            DbKind::ClickHouse => "clickhouse",
            DbKind::Trino => "trino",
            DbKind::Presto => "presto",
            DbKind::Turso => "turso",
            DbKind::DuckDB => "duckdb",
            DbKind::AwsSecrets => "aws_secrets",
        }
    }

    pub fn secret_ref(&self) -> String {
        crate::storage::secrets::connection_secret_ref(&self.id)
    }

    pub fn ssh_secret_ref(&self) -> String {
        crate::storage::secrets::ssh_secret_ref(&self.id)
    }

    /// Whether DBFlux must ask for the connection password before connecting:
    /// the driver authenticates with one, the keyring does not hold it, and no
    /// value source (environment, secret manager, parameter store, auth
    /// session field, stored literal) supplies it.
    pub fn requires_password_prompt(&self, driver_requires_password: bool) -> bool {
        driver_requires_password && !self.save_password && !self.value_refs.contains_key("password")
    }

    /// Whether the profile names a proxy to reach its database through.
    pub fn names_a_proxy(&self) -> bool {
        self.proxy_profile_id.is_some()
            || matches!(self.access_kind, Some(AccessKind::Proxy { .. }))
    }

    /// Whether the profile names an SSH tunnel to reach its database
    /// through, inline or by reference.
    pub fn names_an_ssh_tunnel(&self) -> bool {
        self.config.ssh_tunnel().is_some()
            || self.config.ssh_tunnel_profile_id().is_some()
            || matches!(self.access_kind, Some(AccessKind::Ssh { .. }))
    }

    /// Whether the profile reaches its database through managed access.
    pub fn names_managed_access(&self) -> bool {
        matches!(self.access_kind, Some(AccessKind::Managed { .. }))
    }

    /// The auth profile this connection signs in with: its managed access's
    /// own, or the connection's.
    pub fn selected_auth_profile_id(&self) -> Option<Uuid> {
        let of_access = match &self.access_kind {
            Some(AccessKind::Managed { params, .. }) => params
                .get("auth_profile_id")
                .and_then(|value| value.parse().ok()),
            _ => None,
        };
        of_access.or(self.auth_profile_id)
    }

    /// Returns true if this profile uses the new connect pipeline
    /// (has auth profile, value refs, or unified access method).
    pub fn uses_pipeline(&self) -> bool {
        self.auth_profile_id.is_some() || !self.value_refs.is_empty() || self.access_kind.is_some()
    }

    /// Returns an external auth profile name embedded in the driver config.
    ///
    /// This lets app-layer connection orchestration route profiles through the
    /// generic auth pipeline without matching on concrete driver names.
    pub fn external_auth_profile_name(&self) -> Option<&str> {
        match &self.config {
            DbConfig::CloudWatchLogs {
                profile: Some(profile),
                ..
            }
            | DbConfig::DynamoDB {
                profile: Some(profile),
                ..
            } => Some(profile.as_str()),
            _ => None,
        }
    }

    /// Derives an AccessKind from legacy fields (proxy_profile_id, ssh_tunnel_profile_id)
    /// for backward compatibility.
    pub fn legacy_access_kind(&self) -> AccessKind {
        if let Some(proxy_id) = self.proxy_profile_id {
            return AccessKind::Proxy {
                proxy_profile_id: proxy_id,
            };
        }

        match &self.config {
            DbConfig::Postgres {
                ssh_tunnel_profile_id: Some(id),
                ..
            }
            | DbConfig::MySQL {
                ssh_tunnel_profile_id: Some(id),
                ..
            }
            | DbConfig::MongoDB {
                ssh_tunnel_profile_id: Some(id),
                ..
            }
            | DbConfig::Redis {
                ssh_tunnel_profile_id: Some(id),
                ..
            }
            | DbConfig::SqlServer {
                ssh_tunnel_profile_id: Some(id),
                ..
            }
            | DbConfig::Redshift {
                ssh_tunnel_profile_id: Some(id),
                ..
            } => AccessKind::Ssh {
                ssh_tunnel_profile_id: *id,
            },
            _ => AccessKind::Direct,
        }
    }
}

/// SSL info captured during a successful connection test.
#[derive(Debug, Clone, Default)]
pub struct SslInfo {
    /// `true` when the connection is TLS-encrypted.
    pub active: bool,
    /// TLS cipher suite name (e.g. `"TLS_AES_256_GCM_SHA384"`), when known.
    pub cipher: Option<String>,
}

/// Enriched result returned by `DbDriver::test_connection_rich`.
///
/// All fields except `rtt_ms` are optional — drivers populate only what they
/// can observe. The UI collapses `None` fields and omits them from the banner.
#[derive(Debug, Clone, Default)]
pub struct TestConnectionResult {
    /// Engine display string (e.g. `"postgres 16.2"`, `"MySQL 8.0.35"`).
    pub engine: Option<String>,
    /// Round-trip time of the test ping in milliseconds.
    pub rtt_ms: Option<u64>,
    /// Server-side timestamp at the moment of the test (ISO-8601 string).
    pub server_time: Option<String>,
    /// SSL/TLS status of the connection.
    pub ssl: Option<SslInfo>,
}

impl TestConnectionResult {
    /// Format the banner body line that appears below "Connection successful".
    ///
    /// Fields are joined with ` · `. Returns an empty string when no optional
    /// fields are populated.
    pub fn format_body(&self) -> String {
        let mut parts: Vec<String> = Vec::new();

        if let Some(engine) = &self.engine {
            parts.push(engine.clone());
        }

        if let Some(rtt) = self.rtt_ms {
            parts.push(format!("{rtt} ms RTT"));
        }

        if let Some(server_time) = &self.server_time {
            parts.push(format!("server time {server_time}"));
        }

        if let Some(ssl) = &self.ssl
            && ssl.active
        {
            if let Some(cipher) = &ssl.cipher {
                parts.push(format!("SSL \u{00B7} {cipher}"));
            } else {
                parts.push("SSL".to_string());
            }
        }

        parts.join(" \u{00B7} ")
    }
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::*;
    use crate::RefreshPolicySetting;
    use crate::config::app::GlobalOverrides;
    use crate::driver::form::FormValues;
    use crate::values::ValueRef;

    fn sqlite_profile() -> ConnectionProfile {
        ConnectionProfile::new("test-sqlite", DbConfig::default_sqlite())
    }

    #[test]
    fn default_redshift_uses_port_5439_and_redshift_kind() {
        let config = DbConfig::default_redshift();

        let DbConfig::Redshift { port, .. } = &config else {
            panic!("expected DbConfig::Redshift");
        };
        assert_eq!(*port, 5439);
        assert_eq!(config.kind(), DbKind::Redshift);
        assert_eq!(DbKind::Redshift.display_name(), "Amazon Redshift");
        assert_eq!(
            ConnectionProfile::builtin_driver_id_for_kind(DbKind::Redshift),
            "redshift"
        );
    }

    #[test]
    fn default_clickhouse_uses_http_defaults_without_ssh() {
        let config = DbConfig::default_clickhouse();

        let DbConfig::ClickHouse {
            url,
            user,
            database,
            request_timeout_seconds,
        } = &config
        else {
            panic!("expected DbConfig::ClickHouse");
        };

        assert_eq!(url, "http://localhost:8123");
        assert_eq!(user, "default");
        assert_eq!(database, "default");
        assert_eq!(*request_timeout_seconds, None);
        assert_eq!(config.kind(), DbKind::ClickHouse);
        assert!(!config.has_ssh_tunnel());
        assert_eq!(config.host_port(), None);
        assert_eq!(config.database().as_deref(), Some("default"));
        assert_eq!(
            ConnectionProfile::builtin_driver_id_for_kind(DbKind::ClickHouse),
            "clickhouse"
        );
    }

    #[test]
    fn default_trino_uses_coordinator_defaults_without_ssh() {
        let config = DbConfig::default_trino();

        let DbConfig::Trino {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        } = &config
        else {
            panic!("expected DbConfig::Trino");
        };

        assert_eq!(url, "http://localhost:8080");
        assert_eq!(user, "dbflux");
        assert_eq!(*catalog, None);
        assert_eq!(*schema, None);
        assert_eq!(*request_timeout_seconds, None);
        assert_eq!(config.kind(), DbKind::Trino);
        assert_eq!(DbKind::Trino.display_name(), "Trino");
        assert!(!config.has_ssh_tunnel());
        assert_eq!(config.host_port(), None);
        assert_eq!(config.database(), None);
        assert_eq!(
            ConnectionProfile::builtin_driver_id_for_kind(DbKind::Trino),
            "trino"
        );
    }

    #[test]
    fn default_presto_uses_coordinator_defaults_without_ssh() {
        let config = DbConfig::default_presto();

        let DbConfig::Presto {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        } = &config
        else {
            panic!("expected DbConfig::Presto");
        };

        assert_eq!(url, "http://localhost:8080");
        assert_eq!(user, "dbflux");
        assert_eq!(*catalog, None);
        assert_eq!(*schema, None);
        assert_eq!(*request_timeout_seconds, None);
        assert_eq!(config.kind(), DbKind::Presto);
        assert_eq!(DbKind::Presto.display_name(), "Presto");
        assert!(!config.has_ssh_tunnel());
        assert_eq!(config.host_port(), None);
        assert_eq!(config.database(), None);
        assert_eq!(
            ConnectionProfile::builtin_driver_id_for_kind(DbKind::Presto),
            "presto"
        );
    }

    #[test]
    fn presto_with_database_sets_the_catalog() {
        let config = DbConfig::default_presto()
            .with_database("hive")
            .expect("Presto supports switching catalog");

        assert_eq!(config.database().as_deref(), Some("hive"));
    }

    #[test]
    fn trino_with_database_sets_the_catalog() {
        let config = DbConfig::default_trino()
            .with_database("hive")
            .expect("Trino supports switching catalog");

        assert_eq!(config.database().as_deref(), Some("hive"));
    }

    #[test]
    fn coordinator_with_database_keeps_the_schema_only_within_its_catalog() {
        let configs = [
            DbConfig::Trino {
                url: "http://localhost:8080".to_string(),
                user: "dbflux".to_string(),
                catalog: Some("tpch".to_string()),
                schema: Some("tiny".to_string()),
                request_timeout_seconds: None,
            },
            DbConfig::Presto {
                url: "http://localhost:8080".to_string(),
                user: "dbflux".to_string(),
                catalog: Some("tpch".to_string()),
                schema: Some("tiny".to_string()),
                request_timeout_seconds: None,
            },
        ];

        for config in configs {
            let same_catalog = config
                .clone()
                .with_database("tpch")
                .expect("coordinators support switching catalog");
            let other_catalog = config
                .with_database("memory")
                .expect("coordinators support switching catalog");

            let schema_of = |config: &DbConfig| match config {
                DbConfig::Trino { schema, .. } | DbConfig::Presto { schema, .. } => schema.clone(),
                _ => panic!("expected a coordinator config"),
            };
            assert_eq!(schema_of(&same_catalog).as_deref(), Some("tiny"));
            assert_eq!(schema_of(&other_catalog), None);
            assert_eq!(other_catalog.database().as_deref(), Some("memory"));
        }
    }

    #[test]
    fn ssh_tunnel_config_without_alias_field_deserializes_with_none() {
        // A tunnel config serialized before migration 044 carries no
        // `ssh_config_host` field; it must still deserialize.
        let json = r#"{
            "host": "bastion.example.com",
            "port": 22,
            "user": "deploy",
            "auth_method": "Password"
        }"#;

        let config: SshTunnelConfig =
            serde_json::from_str(json).expect("legacy tunnel config should deserialize");

        assert_eq!(config.ssh_config_host, None);
    }

    #[test]
    fn assign_ssh_tunnel_updates_and_clears_supported_configs() {
        let inline_tunnel = SshTunnelConfig {
            host: "bastion.example.com".to_string(),
            port: 2222,
            user: "dbflux".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        };
        let tunnel_profile_id = Uuid::from_u128(1);
        let mut configs = [
            DbConfig::default_postgres(),
            DbConfig::default_mysql(),
            DbConfig::default_mongodb(),
            DbConfig::default_redis(),
            DbConfig::default_sqlserver(),
            DbConfig::default_redshift(),
        ];

        for config in &mut configs {
            config.assign_ssh_tunnel(Some(inline_tunnel.clone()), None);
            assert!(matches!(
                config.ssh_tunnel(),
                Some(SshTunnelConfig { host, port, user, auth_method: SshAuthMethod::Password, .. })
                    if host == "bastion.example.com" && *port == 2222 && user == "dbflux"
            ));
            assert_eq!(config.ssh_tunnel_profile_id(), None);

            config.assign_ssh_tunnel(None, Some(tunnel_profile_id));
            assert!(config.ssh_tunnel().is_none());
            assert_eq!(config.ssh_tunnel_profile_id(), Some(tunnel_profile_id));

            config.assign_ssh_tunnel(None, None);
            assert!(config.ssh_tunnel().is_none());
            assert_eq!(config.ssh_tunnel_profile_id(), None);
        }
    }

    #[test]
    fn assign_ssh_tunnel_leaves_unsupported_configs_unchanged() {
        let tunnel = SshTunnelConfig {
            host: "bastion.example.com".to_string(),
            port: 2222,
            user: "dbflux".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        };
        let tunnel_profile_id = Uuid::from_u128(1);
        let mut configs = [
            DbConfig::default_sqlite(),
            DbConfig::default_dynamodb(),
            DbConfig::default_cloudwatch_logs(),
            DbConfig::default_influxdb(),
            DbConfig::default_s3(),
            DbConfig::default_clickhouse(),
            DbConfig::default_trino(),
            DbConfig::default_presto(),
            DbConfig::default_turso(),
            DbConfig::External {
                kind: DbKind::Postgres,
                values: FormValues::new(),
            },
        ];

        for config in &mut configs {
            let original = serde_json::to_string(config).expect("serialize original config");

            config.assign_ssh_tunnel(Some(tunnel.clone()), Some(tunnel_profile_id));

            assert_eq!(
                serde_json::to_string(config).expect("serialize assigned config"),
                original
            );
        }
    }

    #[test]
    fn turso_config_is_url_only_and_has_no_generic_tunnel_or_database_support() {
        let config = DbConfig::Turso {
            url: "https://example.turso.io".to_string(),
        };
        let encoded = serde_json::to_string(&config).expect("serialize");

        assert!(encoded.contains("https://example.turso.io"));
        assert!(!encoded.contains("token"));
        assert!(matches!(
            DbConfig::default_turso(),
            DbConfig::Turso { ref url } if url.is_empty()
        ));
        assert_eq!(config.kind(), DbKind::Turso);
        assert_eq!(DbKind::Turso.display_name(), "TursoDB");
        assert_eq!(
            ConnectionProfile::builtin_driver_id_for_kind(DbKind::Turso),
            "turso"
        );
        assert!(config.ssh_tunnel().is_none());
        assert!(config.ssh_tunnel_profile_id().is_none());
        assert!(!config.has_ssh_tunnel());
        assert!(config.host_port().is_none());
        assert!(config.database().is_none());
        assert!(config.with_database("other").is_err());
    }

    #[test]
    fn legacy_profile_deserializes_without_new_fields() {
        let json = r#"{
            "id": "00000000-0000-0000-0000-000000000001",
            "name": "old-pg",
            "config": {
                "Postgres": {
                    "host": "localhost",
                    "port": 5432,
                    "user": "pg",
                    "database": "mydb",
                    "ssl_mode": "Disable"
                }
            }
        }"#;

        let profile: ConnectionProfile = serde_json::from_str(json).unwrap();

        assert_eq!(profile.name, "old-pg");
        assert!(profile.settings_overrides.is_none());
        assert!(profile.connection_settings.is_none());
        assert!(profile.kind.is_none());
        assert!(profile.driver_id.is_none());
        assert!(profile.hooks.is_none());
        assert!(profile.hook_bindings.is_none());
        assert!(profile.auth_profile_id.is_none());
        assert!(profile.value_refs.is_empty());
        assert!(profile.access_kind.is_none());
        assert!(profile.mcp_governance.is_none());
        assert!(!profile.uses_pipeline());
    }

    #[test]
    fn profile_serde_roundtrip_with_overrides() {
        let mut profile = sqlite_profile();
        profile.settings_overrides = Some(GlobalOverrides {
            refresh_policy: Some(RefreshPolicySetting::Interval),
            refresh_interval_secs: Some(10),
            confirm_dangerous: Some(false),
            ..Default::default()
        });

        let mut settings = FormValues::new();
        settings.insert("scan_batch_size".to_string(), "500".to_string());
        profile.connection_settings = Some(settings);

        let json = serde_json::to_string(&profile).unwrap();
        let restored: ConnectionProfile = serde_json::from_str(&json).unwrap();

        assert_eq!(
            restored.settings_overrides.as_ref().unwrap().refresh_policy,
            Some(RefreshPolicySetting::Interval)
        );
        assert_eq!(
            restored
                .settings_overrides
                .as_ref()
                .unwrap()
                .refresh_interval_secs,
            Some(10)
        );
        assert_eq!(
            restored
                .settings_overrides
                .as_ref()
                .unwrap()
                .confirm_dangerous,
            Some(false)
        );
        assert_eq!(
            restored
                .connection_settings
                .as_ref()
                .unwrap()
                .get("scan_batch_size"),
            Some(&"500".to_string())
        );
        assert!(restored.hooks.is_none());
        assert!(restored.hook_bindings.is_none());
        assert!(restored.mcp_governance.is_none());
    }

    #[test]
    fn kind_falls_back_to_config_kind() {
        let json = r#"{
            "id": "00000000-0000-0000-0000-000000000002",
            "name": "legacy-pg",
            "config": {
                "Postgres": {
                    "host": "localhost",
                    "port": 5432,
                    "user": "pg",
                    "database": "db",
                    "ssl_mode": "Disable"
                }
            }
        }"#;

        let profile: ConnectionProfile = serde_json::from_str(json).unwrap();

        assert!(profile.kind.is_none());
        assert_eq!(profile.kind(), DbKind::Postgres);
    }

    #[test]
    fn every_kind_is_listed_and_found_by_its_builtin_driver_id() {
        // The match has no wildcard: a kind added to the enum must be named
        // here, which is what keeps `DbKind::ALL` complete.
        for kind in DbKind::ALL {
            match kind {
                DbKind::Postgres
                | DbKind::SQLite
                | DbKind::MySQL
                | DbKind::MariaDB
                | DbKind::MongoDB
                | DbKind::Redis
                | DbKind::DynamoDB
                | DbKind::CloudWatchLogs
                | DbKind::InfluxDB
                | DbKind::SqlServer
                | DbKind::Redshift
                | DbKind::S3
                | DbKind::ClickHouse
                | DbKind::Trino
                | DbKind::Turso
                | DbKind::DuckDB
                | DbKind::AwsSecrets
                | DbKind::Presto => {}
            }
            let id = ConnectionProfile::builtin_driver_id_for_kind(kind);
            assert_eq!(
                ConnectionProfile::builtin_kind_for_driver_id(id),
                Some(kind)
            );
        }
        assert_eq!(ConnectionProfile::builtin_kind_for_driver_id("rpc:x"), None);
    }

    #[test]
    fn driver_id_falls_back_to_builtin() {
        let json = r#"{
            "id": "00000000-0000-0000-0000-000000000003",
            "name": "legacy-redis",
            "config": {
                "Redis": {
                    "host": "localhost",
                    "port": 6379
                }
            }
        }"#;

        let profile: ConnectionProfile = serde_json::from_str(json).unwrap();

        assert!(profile.driver_id.is_none());
        assert_eq!(profile.driver_id(), "redis");
    }

    #[test]
    fn set_kind_populates_driver_id_when_none() {
        let json = r#"{
            "id": "00000000-0000-0000-0000-000000000004",
            "name": "legacy-mysql",
            "config": {
                "MySQL": {
                    "host": "localhost",
                    "port": 3306,
                    "user": "root",
                    "ssl_mode": "Disable"
                }
            }
        }"#;

        let mut profile: ConnectionProfile = serde_json::from_str(json).unwrap();

        assert!(profile.driver_id.is_none());

        profile.set_kind(DbKind::MariaDB);

        assert_eq!(profile.kind(), DbKind::MariaDB);
        assert_eq!(profile.driver_id(), "mariadb");
    }

    #[test]
    fn new_with_driver_sets_explicit_driver_id() {
        let profile = ConnectionProfile::new_with_driver(
            "custom-redis",
            DbKind::Redis,
            "rpc:my_redis",
            DbConfig::default_redis(),
        );

        assert_eq!(profile.kind(), DbKind::Redis);
        assert_eq!(profile.driver_id(), "rpc:my_redis");
        assert!(profile.settings_overrides.is_none());
        assert!(profile.connection_settings.is_none());
        assert!(profile.hooks.is_none());
        assert!(profile.hook_bindings.is_none());
        assert!(profile.mcp_governance.is_none());
    }

    #[test]
    fn dynamodb_config_kind_and_driver_id_fallback_work() {
        let json = r#"{
            "id": "00000000-0000-0000-0000-000000000099",
            "name": "legacy-dynamodb",
            "config": {
                "DynamoDB": {
                    "region": "us-east-1"
                }
            }
        }"#;

        let profile: ConnectionProfile =
            serde_json::from_str(json).expect("dynamodb profile should deserialize");

        assert_eq!(profile.kind(), DbKind::DynamoDB);
        assert_eq!(profile.driver_id(), "dynamodb");
    }

    #[test]
    fn dynamodb_profile_serde_roundtrip_preserves_optional_fields() {
        let profile = ConnectionProfile::new(
            "dynamo",
            DbConfig::DynamoDB {
                region: "us-west-2".to_string(),
                profile: Some("dev".to_string()),
                endpoint: Some("http://localhost:8000".to_string()),
                table: Some("users".to_string()),
            },
        );

        let json = serde_json::to_string(&profile).expect("serialize should succeed");
        let restored: ConnectionProfile =
            serde_json::from_str(&json).expect("deserialize should succeed");

        match restored.config {
            DbConfig::DynamoDB {
                region,
                profile,
                endpoint,
                table,
            } => {
                assert_eq!(region, "us-west-2");
                assert_eq!(profile.as_deref(), Some("dev"));
                assert_eq!(endpoint.as_deref(), Some("http://localhost:8000"));
                assert_eq!(table.as_deref(), Some("users"));
            }
            _ => panic!("expected DynamoDB config variant"),
        }
    }

    #[test]
    fn cloudwatch_config_kind_and_driver_id_fallback_work() {
        let json = r#"{
            "id": "00000000-0000-0000-0000-000000000100",
            "name": "legacy-cloudwatch",
            "config": {
                "CloudWatchLogs": {
                    "region": "us-east-1"
                }
            }
        }"#;

        let profile: ConnectionProfile =
            serde_json::from_str(json).expect("cloudwatch profile should deserialize");

        assert_eq!(profile.kind(), DbKind::CloudWatchLogs);
        assert_eq!(profile.driver_id(), "cloudwatch");
    }

    #[test]
    fn cloudwatch_profile_serde_roundtrip_preserves_optional_fields() {
        let profile = ConnectionProfile::new(
            "cloudwatch",
            DbConfig::CloudWatchLogs {
                region: "us-west-2".to_string(),
                profile: Some("dev".to_string()),
                endpoint: Some("http://localhost:4566".to_string()),
            },
        );

        let json = serde_json::to_string(&profile).expect("serialize should succeed");
        let restored: ConnectionProfile =
            serde_json::from_str(&json).expect("deserialize should succeed");

        match restored.config {
            DbConfig::CloudWatchLogs {
                region,
                profile,
                endpoint,
            } => {
                assert_eq!(region, "us-west-2");
                assert_eq!(profile.as_deref(), Some("dev"));
                assert_eq!(endpoint.as_deref(), Some("http://localhost:4566"));
            }
            _ => panic!("expected CloudWatch Logs config variant"),
        }
    }

    #[test]
    fn ssl_mode_defaults_to_prefer() {
        assert_eq!(SslMode::default(), SslMode::Prefer);
    }

    #[test]
    fn ssl_mode_from_id_maps_all_known_ids() {
        use super::ssl_mode_from_id;

        assert_eq!(ssl_mode_from_id("disable"), Some(SslMode::Disable));
        assert_eq!(ssl_mode_from_id("allow"), Some(SslMode::Allow));
        assert_eq!(ssl_mode_from_id("prefer"), Some(SslMode::Prefer));
        assert_eq!(ssl_mode_from_id("require"), Some(SslMode::Require));
        assert_eq!(ssl_mode_from_id("verify-ca"), Some(SslMode::VerifyCa));
        assert_eq!(ssl_mode_from_id("verify-full"), Some(SslMode::VerifyFull));
    }

    #[test]
    fn ssl_mode_from_id_returns_none_for_unknown() {
        use super::ssl_mode_from_id;

        assert_eq!(ssl_mode_from_id(""), None);
        assert_eq!(ssl_mode_from_id("DISABLE"), None);
        assert_eq!(ssl_mode_from_id("unknown"), None);
    }

    #[test]
    fn ssl_mode_as_id_round_trips_all_variants() {
        assert_eq!(SslMode::Disable.as_id(), "disable");
        assert_eq!(SslMode::Allow.as_id(), "allow");
        assert_eq!(SslMode::Prefer.as_id(), "prefer");
        assert_eq!(SslMode::Require.as_id(), "require");
        assert_eq!(SslMode::VerifyCa.as_id(), "verify-ca");
        assert_eq!(SslMode::VerifyFull.as_id(), "verify-full");
    }

    #[test]
    fn ssl_mode_from_id_round_trips_all_variants() {
        use super::ssl_mode_from_id;

        for mode in [
            SslMode::Disable,
            SslMode::Allow,
            SslMode::Prefer,
            SslMode::Require,
            SslMode::VerifyCa,
            SslMode::VerifyFull,
        ] {
            assert_eq!(
                ssl_mode_from_id(mode.as_id()),
                Some(mode),
                "round-trip failed for {mode:?}"
            );
        }
    }

    #[test]
    fn ssl_mode_requires_root_cert_is_true_for_verify_modes_only() {
        use super::ssl_mode_requires_root_cert;

        assert!(!ssl_mode_requires_root_cert(SslMode::Disable));
        assert!(!ssl_mode_requires_root_cert(SslMode::Allow));
        assert!(!ssl_mode_requires_root_cert(SslMode::Prefer));
        assert!(!ssl_mode_requires_root_cert(SslMode::Require));
        assert!(ssl_mode_requires_root_cert(SslMode::VerifyCa));
        assert!(ssl_mode_requires_root_cert(SslMode::VerifyFull));
    }

    #[test]
    fn ssl_mode_id_requires_root_cert_shows_picker_for_sqlserver_required() {
        assert!(ssl_mode_id_requires_root_cert("required"));
    }

    #[test]
    fn ssl_mode_id_requires_root_cert_keeps_other_driver_modes() {
        for id in [
            "verify-ca",
            "verify-full",
            "VERIFY_CA",
            "VERIFY_IDENTITY",
            "verify",
        ] {
            assert!(
                ssl_mode_id_requires_root_cert(id),
                "{id} must show the picker"
            );
        }
        for id in [
            "disable",
            "allow",
            "prefer",
            "require",
            "DISABLED",
            "PREFERRED",
            "REQUIRED",
            "off",
            "on",
            "",
        ] {
            assert!(
                !ssl_mode_id_requires_root_cert(id),
                "{id} must hide the picker"
            );
        }
    }

    #[test]
    fn strip_password_from_uri_extracts_and_sanitizes_credentials() {
        let (sanitized, password) =
            strip_password_from_uri("postgresql://alice:p%40ss@localhost:5432/app?sslmode=require");

        assert_eq!(
            sanitized,
            "postgresql://alice@localhost:5432/app?sslmode=require"
        );
        assert_eq!(password.as_deref(), Some("p@ss"));
    }

    #[test]
    fn strip_password_from_uri_keeps_uris_without_password() {
        let input = "postgresql://alice@localhost:5432/app";
        let (sanitized, password) = strip_password_from_uri(input);

        assert_eq!(sanitized, input);
        assert!(password.is_none());
    }

    #[test]
    fn strip_uri_password_updates_uri_mode_config_in_place() {
        let mut config = DbConfig::Redis {
            use_uri: true,
            uri: Some("redis://:sekret@localhost:6379/0".to_string()),
            host: String::new(),
            port: 6379,
            user: None,
            database: Some(0),
            tls: false,
            ssl_mode: Some("off".to_string()),
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
            topology: None,
            sentinel_master_name: None,
            additional_nodes: None,
        };

        let extracted = config.strip_uri_password();

        assert_eq!(extracted.as_deref(), Some("sekret"));
        assert!(matches!(
            config,
            DbConfig::Redis {
                uri: Some(ref uri), ..
            } if uri == "redis://localhost:6379/0"
        ));
    }

    #[test]
    fn strip_uri_password_moves_clickhouse_credentials_out_of_url() {
        let mut config = DbConfig::ClickHouse {
            url: "https://alice:p%40ss@clickhouse.example.com:8443".to_string(),
            user: "default".to_string(),
            database: "default".to_string(),
            request_timeout_seconds: None,
        };

        let extracted = config.strip_uri_password();

        assert_eq!(extracted.as_deref(), Some("p@ss"));
        assert!(matches!(
            config,
            DbConfig::ClickHouse { ref url, ref user, .. }
                if url == "https://clickhouse.example.com:8443" && user == "alice"
        ));
    }

    #[test]
    fn strip_uri_password_moves_presto_credentials_out_of_url() {
        let mut config = DbConfig::Presto {
            url: "https://alice:p%40ss@presto.example.com:8443".to_string(),
            user: "dbflux".to_string(),
            catalog: None,
            schema: None,
            request_timeout_seconds: None,
        };

        let extracted = config.strip_uri_password();

        assert_eq!(extracted.as_deref(), Some("p@ss"));
        assert!(matches!(
            config,
            DbConfig::Presto { ref url, ref user, .. }
                if url == "https://presto.example.com:8443" && user == "alice"
        ));
    }

    #[test]
    fn strip_uri_password_moves_trino_credentials_out_of_url() {
        let mut config = DbConfig::Trino {
            url: "https://alice:p%40ss@trino.example.com:8443".to_string(),
            user: "dbflux".to_string(),
            catalog: None,
            schema: None,
            request_timeout_seconds: None,
        };

        let extracted = config.strip_uri_password();

        assert_eq!(extracted.as_deref(), Some("p@ss"));
        assert!(matches!(
            config,
            DbConfig::Trino { ref url, ref user, .. }
                if url == "https://trino.example.com:8443" && user == "alice"
        ));
    }

    #[test]
    fn uses_pipeline_returns_true_with_auth_profile() {
        let mut profile = sqlite_profile();
        assert!(!profile.uses_pipeline());

        profile.auth_profile_id = Some(Uuid::new_v4());
        assert!(profile.uses_pipeline());
    }

    fn unsaved_password_profile() -> ConnectionProfile {
        let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
        profile.save_password = false;
        profile
    }

    #[test]
    fn password_prompt_required_when_password_is_neither_saved_nor_sourced() {
        assert!(unsaved_password_profile().requires_password_prompt(true));
    }

    #[test]
    fn password_prompt_not_required_when_driver_needs_no_password() {
        assert!(!unsaved_password_profile().requires_password_prompt(false));
    }

    #[test]
    fn password_prompt_not_required_when_password_is_saved() {
        let mut profile = unsaved_password_profile();
        profile.save_password = true;

        assert!(!profile.requires_password_prompt(true));
    }

    #[test]
    fn password_prompt_not_required_when_password_has_a_value_source() {
        let sources = [
            ValueRef::env("DB_PASS"),
            ValueRef::secret("aws-secrets-manager", "db/creds", None),
            ValueRef::parameter_with_key("aws-ssm", "/db/pass", None),
            ValueRef::auth("password"),
            ValueRef::literal("stored"),
        ];

        for source in sources {
            let mut profile = unsaved_password_profile();
            profile
                .value_refs
                .insert("password".to_string(), source.clone());

            assert!(
                !profile.requires_password_prompt(true),
                "a password sourced from {source:?} must not be prompted"
            );
        }
    }

    #[test]
    fn password_prompt_ignores_value_sources_of_other_fields() {
        let mut profile = unsaved_password_profile();
        profile
            .value_refs
            .insert("host".to_string(), ValueRef::env("DB_HOST"));

        assert!(profile.requires_password_prompt(true));
    }

    #[test]
    fn uses_pipeline_returns_true_with_value_refs() {
        let mut profile = sqlite_profile();

        profile
            .value_refs
            .insert("password".to_string(), ValueRef::env("DB_PASS"));
        assert!(profile.uses_pipeline());
    }

    #[test]
    fn profile_roundtrip_with_connection_mcp_governance() {
        let mut profile = sqlite_profile();
        profile.mcp_governance = Some(ConnectionMcpGovernance {
            enabled: true,
            policy_bindings: vec![ConnectionMcpPolicyBinding {
                actor_id: "agent-a".to_string(),
                role_ids: vec!["role-reader".to_string()],
                policy_ids: vec!["policy-read".to_string()],
            }],
        });

        let json = serde_json::to_string(&profile).expect("serialize should succeed");
        let restored: ConnectionProfile =
            serde_json::from_str(&json).expect("deserialize should succeed");

        let governance = restored
            .mcp_governance
            .expect("mcp governance should be present after roundtrip");
        assert!(governance.enabled);
        assert_eq!(governance.policy_bindings.len(), 1);
        assert_eq!(governance.policy_bindings[0].actor_id, "agent-a");
    }

    // --- InfluxVersion tests ---

    #[test]
    fn influx_version_default_is_v2() {
        assert_eq!(InfluxVersion::default(), InfluxVersion::V2);
    }

    #[test]
    fn influx_version_serde_roundtrip() {
        let v1 = InfluxVersion::V1;
        let v2 = InfluxVersion::V2;

        let v1_json = serde_json::to_string(&v1).expect("serialize V1");
        let v2_json = serde_json::to_string(&v2).expect("serialize V2");

        assert_eq!(v1_json, "\"v1\"");
        assert_eq!(v2_json, "\"v2\"");

        let v1_back: InfluxVersion = serde_json::from_str(&v1_json).expect("deserialize V1");
        let v2_back: InfluxVersion = serde_json::from_str(&v2_json).expect("deserialize V2");

        assert_eq!(v1_back, InfluxVersion::V1);
        assert_eq!(v2_back, InfluxVersion::V2);
    }

    // --- TestConnectionResult::format_body tests ---

    #[test]
    fn format_body_all_fields_present() {
        let result = super::TestConnectionResult {
            engine: Some("postgres 16.2".to_string()),
            rtt_ms: Some(4),
            server_time: Some("2026-05-09 12:21:34 UTC".to_string()),
            ssl: Some(super::SslInfo {
                active: true,
                cipher: Some("TLS_AES_256_GCM_SHA384".to_string()),
            }),
        };
        let body = result.format_body();
        assert!(body.contains("postgres 16.2"), "engine missing: {body}");
        assert!(body.contains("4 ms RTT"), "rtt missing: {body}");
        assert!(
            body.contains("2026-05-09 12:21:34 UTC"),
            "server_time missing: {body}"
        );
        assert!(
            body.contains("TLS_AES_256_GCM_SHA384"),
            "cipher missing: {body}"
        );
    }

    #[test]
    fn format_body_only_engine() {
        let result = super::TestConnectionResult {
            engine: Some("sqlite 3.45.0".to_string()),
            ..Default::default()
        };
        assert_eq!(result.format_body(), "sqlite 3.45.0");
    }

    #[test]
    fn format_body_only_rtt() {
        let result = super::TestConnectionResult {
            rtt_ms: Some(12),
            ..Default::default()
        };
        assert_eq!(result.format_body(), "12 ms RTT");
    }

    #[test]
    fn format_body_no_optional_fields_returns_empty() {
        let result = super::TestConnectionResult::default();
        assert_eq!(result.format_body(), "");
    }

    #[test]
    fn format_body_ssl_without_cipher() {
        let result = super::TestConnectionResult {
            ssl: Some(super::SslInfo {
                active: true,
                cipher: None,
            }),
            ..Default::default()
        };
        assert_eq!(result.format_body(), "SSL");
    }

    #[test]
    fn connection_environment_ids_round_trip() {
        for environment in super::ConnectionEnvironment::ALL {
            assert_eq!(
                super::ConnectionEnvironment::from_id(environment.as_str()),
                Some(environment)
            );
        }

        assert_eq!(super::ConnectionEnvironment::from_id("qa"), None);
    }

    #[test]
    fn profile_without_environment_deserializes_to_none_and_omits_it() {
        let profile = super::ConnectionProfile::new("local", super::DbConfig::default_postgres());
        let json = serde_json::to_value(&profile).expect("serialize profile");

        assert!(json.get("environment").is_none());

        let restored: super::ConnectionProfile =
            serde_json::from_value(json).expect("deserialize profile");
        assert_eq!(restored.environment(), None);
    }

    #[test]
    fn profile_without_custom_environment_or_override_omits_both() {
        let profile = ConnectionProfile::new("local", DbConfig::default_postgres());
        let json = serde_json::to_value(&profile).expect("serialize");

        assert!(json.get("custom_environment_id").is_none());
        assert!(json.get("environment_rule_override").is_none());
        assert_eq!(profile.environment_ref(), None);
    }

    #[test]
    fn custom_environment_takes_precedence_and_round_trips() {
        let mut profile = ConnectionProfile::new("local", DbConfig::default_postgres());
        let custom = Uuid::new_v4();
        profile.environment = Some(super::ConnectionEnvironment::Staging);
        profile.custom_environment_id = Some(custom);
        profile.environment_rule_override = Some(EnvironmentRule::BlockDestructive);

        let json = serde_json::to_value(&profile).expect("serialize");
        assert_eq!(json["environment"], "staging");
        assert_eq!(json["custom_environment_id"], custom.to_string());
        assert_eq!(json["environment_rule_override"], "block_destructive");

        let restored: ConnectionProfile = serde_json::from_value(json).expect("deserialize");
        assert_eq!(
            restored.environment_ref(),
            Some(EnvironmentRef::Custom(custom))
        );
        assert_eq!(
            restored.environment_rule_override,
            Some(EnvironmentRule::BlockDestructive)
        );

        profile.custom_environment_id = None;
        assert_eq!(
            profile.environment_ref(),
            Some(EnvironmentRef::BuiltIn(
                super::ConnectionEnvironment::Staging
            ))
        );
    }

    #[test]
    fn profile_environment_serializes_as_snake_case() {
        let mut profile =
            super::ConnectionProfile::new("prod", super::DbConfig::default_postgres());
        profile.environment = Some(super::ConnectionEnvironment::Production);

        let json = serde_json::to_value(&profile).expect("serialize profile");
        assert_eq!(json["environment"], "production");
    }

    fn with_host(mut config: DbConfig, new_host: &str, new_use_uri: bool) -> DbConfig {
        match &mut config {
            DbConfig::Postgres { host, use_uri, .. }
            | DbConfig::MySQL { host, use_uri, .. }
            | DbConfig::MongoDB { host, use_uri, .. }
            | DbConfig::Redis { host, use_uri, .. }
            | DbConfig::SqlServer { host, use_uri, .. }
            | DbConfig::Redshift { host, use_uri, .. } => {
                *host = new_host.to_string();
                *use_uri = new_use_uri;
            }
            _ => panic!("the config has no host"),
        }
        config
    }

    #[test]
    fn single_dial_host_names_the_host_of_every_single_host_driver() {
        for config in [
            DbConfig::default_postgres(),
            DbConfig::default_mysql(),
            DbConfig::default_mongodb(),
            DbConfig::default_sqlserver(),
            DbConfig::default_redshift(),
        ] {
            let config = with_host(config, "db.internal", false);
            assert_eq!(config.single_dial_host(), Some("db.internal"));
        }
    }

    #[test]
    fn single_dial_host_is_none_when_a_uri_supplies_the_hosts() {
        for config in [
            DbConfig::default_postgres(),
            DbConfig::default_mysql(),
            DbConfig::default_mongodb(),
            DbConfig::default_sqlserver(),
            DbConfig::default_redshift(),
        ] {
            let config = with_host(config, "127.0.0.1", true);
            assert_eq!(config.single_dial_host(), None);
        }
    }

    #[test]
    fn single_dial_host_is_none_for_a_mongodb_host_list_or_srv_name() {
        for host in [
            "one.internal,two.internal",
            "127.0.0.1:27017,127.0.0.2:27017",
            "mongodb+srv://cluster.example.net",
        ] {
            let config = with_host(DbConfig::default_mongodb(), host, false);
            assert_eq!(config.single_dial_host(), None, "{host}");
        }
    }

    #[test]
    fn single_dial_host_names_the_host_of_a_standalone_host_mode_redis() {
        for topology in [None, Some(""), Some("standalone"), Some(" standalone ")] {
            let mut config = with_host(DbConfig::default_redis(), "cache.internal", false);
            if let DbConfig::Redis { topology: slot, .. } = &mut config {
                *slot = topology.map(str::to_string);
            }
            assert_eq!(
                config.single_dial_host(),
                Some("cache.internal"),
                "{topology:?}"
            );
        }
    }

    #[test]
    fn single_dial_host_is_none_for_redis_that_dials_other_nodes() {
        for topology in ["cluster", "sentinel"] {
            let mut config = with_host(DbConfig::default_redis(), "127.0.0.1", false);
            if let DbConfig::Redis {
                topology: slot,
                additional_nodes,
                ..
            } = &mut config
            {
                *slot = Some(topology.to_string());
                *additional_nodes = Some("10.0.0.2:6379".to_string());
            }
            assert_eq!(config.single_dial_host(), None, "{topology}");

            if let DbConfig::Redis {
                additional_nodes, ..
            } = &mut config
            {
                *additional_nodes = None;
            }
            assert_eq!(
                config.single_dial_host(),
                None,
                "{topology} without extra nodes"
            );
        }

        let mut with_nodes = with_host(DbConfig::default_redis(), "127.0.0.1", false);
        if let DbConfig::Redis {
            additional_nodes, ..
        } = &mut with_nodes
        {
            *additional_nodes = Some("10.0.0.2:6379".to_string());
        }
        assert_eq!(
            with_nodes.single_dial_host(),
            None,
            "extra seed nodes are more than one host"
        );
    }

    #[test]
    fn single_dial_host_is_none_for_a_redis_uri() {
        let config = with_host(DbConfig::default_redis(), "cache.internal", true);
        assert_eq!(config.single_dial_host(), None);
    }

    #[test]
    fn single_dial_host_is_none_for_drivers_without_a_host_field() {
        for config in [
            DbConfig::default_sqlite(),
            DbConfig::default_clickhouse(),
            DbConfig::External {
                kind: DbKind::Postgres,
                values: FormValues::default(),
            },
            DbConfig::Turso {
                url: "libsql://127.0.0.1".to_string(),
            },
        ] {
            assert_eq!(config.single_dial_host(), None);
        }
    }
}
