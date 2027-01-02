//! The Supabase identity over the PostgreSQL implementation.
//!
//! Supabase is PostgreSQL, so this driver owns no connection code: like
//! MariaDB over the MySQL implementation, it registers its own metadata and
//! form and hands every connection to [`PostgresDriver`]. What it adds is
//! Supabase-aware: verified TLS by default, and a refusal of Supavisor's
//! transaction mode (port 6543), which breaks prepared statements and session
//! state, before any connection is attempted.

use std::sync::{Arc, LazyLock};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    Connection, ConnectionProfile, DaemonEgressMode, DbConfig, DbDriver, DbError, DbKind,
    DeploymentClass, DriverFormDef, DriverKey, DriverMetadata, FieldExportTransform, FormFieldKind,
    FormSection, FormSectionIcon, FormTab, FormValues, Icon, LocalAccess, StreamDialer,
    field_password, field_required, field_use_uri, when_checked, when_unchecked, with_default,
    with_help,
};
use postgres::config::SslMode;

use super::{
    METADATA, PostgresDriver, RdsIamEndpoint, parse_pg_sslmode, take_uri_tls_files, transport,
    uri_sslmode_value, uses_rds_iam, with_protocol_sslmode,
};

#[cfg(test)]
mod tests;

/// The port Supavisor's transaction mode listens on, on the dedicated and the
/// shared pooler alike.
pub const TRANSACTION_POOLER_PORT: u16 = 6543;

/// The libpq `sslmode` a Supabase connection is made with when nothing
/// declares one: the connection verifies both the chain and the host instead
/// of libpq's `prefer`, which accepts a plaintext fallback. Supabase signs its
/// certificates with its own CA, so the profile has to name the root
/// certificate downloaded from the project's Database Settings.
const DEFAULT_SSL_MODE: &str = "verify-full";

const TRANSACTION_MODE_MESSAGE: &str = "Supabase transaction mode (port 6543) is not supported: \
    the transaction pooler breaks prepared statements and session state. Connect directly to \
    db.<project-ref>.supabase.co:5432, or use the Supavisor session pooler at \
    aws-<index>-<region>.pooler.supabase.com:5432 with user postgres.<project-ref>. The project's \
    Connect dialog shows the exact host.";

const UNVERIFIED_KEYWORD_STRING_MESSAGE: &str = "This Supabase keyword connection string declares \
    no sslmode, and keyword strings cannot request the verify-full mode Supabase connections \
    default to. Use a postgresql:// URI, which is verified by default, or declare sslmode in the \
    string to choose another mode.";

const RDS_IAM_MESSAGE: &str = "RDS IAM authentication is not available for a Supabase connection. \
    Remove dbfluxAuth=rds-iam, or use a PostgreSQL connection for an Amazon RDS database.";

const UNREADABLE_URI_MESSAGE: &str = "The Supabase connection string cannot be read reliably, so \
    its port and TLS mode cannot be checked. Check its syntax, and percent-encode reserved \
    characters in the user and password, for example %3F for ? and %40 for @.";

const HOST_HELP: &str = "Direct connection: db.<project-ref>.supabase.co. Supavisor session \
    pooler: aws-<index>-<region>.pooler.supabase.com, with user postgres.<project-ref>. Copy the \
    host from the project's Connect dialog. \
    verify-full needs the root certificate from the project's Database Settings.";

const URI_HELP: &str = "A URI without sslmode connects with verify-full, which needs the root \
    certificate from the project's Database Settings: add sslrootcert=<path> to the URI.";

const PORT_HELP: &str = "Port 5432 for a direct connection and for the session pooler. Transaction \
    mode (port 6543) is not supported.";

/// Supabase driver metadata: the PostgreSQL capabilities under the
/// `supabase` identity.
pub static SUPABASE_METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| {
    postgres_metadata(
        "supabase",
        "Supabase",
        "Managed PostgreSQL with direct and Supavisor session connections".to_string(),
        Some(DeploymentClass::CloudManaged),
    )
});

/// Supabase connection form: the PostgreSQL fields with Supabase defaults,
/// without RDS IAM or an SSH tunnel.
pub static SUPABASE_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| DriverFormDef {
    tabs: vec![FormTab {
        id: "main".into(),
        label: "Main".into(),
        sections: vec![
            FormSection {
                title: "Server".into(),
                icon: Some(FormSectionIcon::Server),
                fields: vec![
                    field_use_uri(),
                    when_checked(
                        with_help(
                            field_required(
                                "uri",
                                "Connection URI",
                                FormFieldKind::Text,
                                "postgresql://postgres:<password>@db.<project-ref>.supabase.co:5432/postgres",
                            ),
                            URI_HELP,
                        ),
                        "use_uri",
                    ),
                    when_unchecked(
                        with_help(
                            field_required(
                                "host",
                                "Host",
                                FormFieldKind::Text,
                                "db.<project-ref>.supabase.co",
                            ),
                            HOST_HELP,
                        ),
                        "use_uri",
                    ),
                    when_unchecked(
                        with_default(
                            with_help(
                                field_required("port", "Port", FormFieldKind::Number, "5432"),
                                PORT_HELP,
                            ),
                            "5432",
                        ),
                        "use_uri",
                    ),
                    when_unchecked(
                        with_default(
                            field_required("database", "Database", FormFieldKind::Text, "postgres"),
                            "postgres",
                        ),
                        "use_uri",
                    ),
                ],
            },
            FormSection {
                title: "Authentication".into(),
                icon: Some(FormSectionIcon::Authentication),
                fields: vec![
                    when_unchecked(
                        with_default(
                            field_required("user", "User", FormFieldKind::Text, "postgres"),
                            "postgres",
                        ),
                        "use_uri",
                    ),
                    field_password(),
                ],
            },
        ],
    }],
});

/// PostgreSQL's metadata under another identity: the same behavior over the
/// wire, with its own id, name, description and deployment class.
fn postgres_metadata(
    id: &str,
    display_name: &str,
    description: String,
    deployment_class: Option<DeploymentClass>,
) -> DriverMetadata {
    DriverMetadata {
        id: id.into(),
        display_name: display_name.into(),
        description,
        category: METADATA.category,
        transfer_family: METADATA.transfer_family,
        deployment_class,
        query_language: METADATA.query_language.clone(),
        capabilities: METADATA.capabilities,
        default_port: METADATA.default_port,
        uri_scheme: METADATA.uri_scheme.clone(),
        icon: Icon::Supabase,
        syntax: METADATA.syntax.clone(),
        query: METADATA.query.clone(),
        mutation: METADATA.mutation.clone(),
        ddl: METADATA.ddl.clone(),
        transactions: METADATA.transactions.clone(),
        limits: METADATA.limits.clone(),
        ssl_modes: METADATA.ssl_modes,
        ssl_cert_fields: METADATA.ssl_cert_fields,
        classification_override: None,
        default_chunk_size: METADATA.default_chunk_size,
        supports_lock_timeout: METADATA.supports_lock_timeout,
        editor_profile: METADATA.editor_profile.clone(),
    }
}

/// The Supabase driver: the PostgreSQL implementation under its own identity.
pub struct SupabaseDriver(PostgresDriver);

impl SupabaseDriver {
    pub fn new() -> Self {
        Self(PostgresDriver::new())
    }
}

impl Default for SupabaseDriver {
    fn default() -> Self {
        Self::new()
    }
}

/// Whether a libpq keyword string (`host=... dbname=...`) declares an
/// `sslmode`. The connection stack parses it behind two different leading
/// modes: the last declaration wins, so only a string that declares none
/// reads back both. A string the stack cannot parse counts as declared, and
/// the connection refuses it with the stack's own error.
fn keyword_string_declares_sslmode(conn_string: &str) -> bool {
    [("disable", SslMode::Disable), ("require", SslMode::Require)]
        .into_iter()
        .any(|(name, leading)| {
            format!("sslmode={name} {conn_string}")
                .parse::<postgres::Config>()
                .map_or(true, |parsed| parsed.get_ssl_mode() != leading)
        })
}

/// `uri` with the Supabase TLS default: a URI that declares no `sslmode` gets
/// [`DEFAULT_SSL_MODE`], and a declared one is kept.
///
/// The stack's keyword syntax has no `verify-full`, so a keyword string that
/// declares no mode cannot be given the default. It is refused rather than
/// connected unverified.
fn with_declared_or_verified_tls(uri: &str) -> Result<String, DbError> {
    let is_uri = uri.starts_with("postgres://") || uri.starts_with("postgresql://");

    if !is_uri {
        if keyword_string_declares_sslmode(uri) {
            return Ok(uri.to_string());
        }
        return Err(invalid_profile(UNVERIFIED_KEYWORD_STRING_MESSAGE));
    }

    if uri_sslmode_value(uri)?.is_some() {
        return Ok(uri.to_string());
    }

    let separator = if uri.contains('?') { '&' } else { '?' };
    Ok(format!("{uri}{separator}sslmode={DEFAULT_SSL_MODE}"))
}

/// The URI a Supabase connection is made with, or why it is refused.
///
/// The port and the TLS mode are read by the stack's own parser from the
/// string the connection hands it, after the same rewrites: as written, a
/// libpq-only parameter would fail to parse, and a reserved character in the
/// password can hide the query from the stack. A string it cannot parse is
/// refused, so nothing connects unchecked.
fn supabase_uri(uri: &str) -> Result<String, DbError> {
    if RdsIamEndpoint::requested_in_uri(uri) {
        return Err(invalid_profile(RDS_IAM_MESSAGE));
    }

    // Read before the TLS default, so the pooler is named even when the
    // string would be refused for its TLS mode too.
    if stack_config(uri).is_some_and(|parsed| uses_transaction_pooler(&parsed)) {
        return Err(invalid_profile(TRANSACTION_MODE_MESSAGE));
    }

    if credentials_hide_the_query(uri) {
        return Err(invalid_profile(UNREADABLE_URI_MESSAGE));
    }

    let resolved = with_declared_or_verified_tls(uri)?;
    let parsed = stack_config(&resolved).ok_or_else(|| invalid_profile(UNREADABLE_URI_MESSAGE))?;

    if uses_transaction_pooler(&parsed) {
        return Err(invalid_profile(TRANSACTION_MODE_MESSAGE));
    }

    if let Some(declared) = uri_sslmode_value(&resolved)? {
        let expected = match parse_pg_sslmode(&declared).protocol_sslmode() {
            "disable" => SslMode::Disable,
            "prefer" => SslMode::Prefer,
            _ => SslMode::Require,
        };
        if parsed.get_ssl_mode() != expected {
            return Err(invalid_profile(UNREADABLE_URI_MESSAGE));
        }
    }

    Ok(resolved)
}

/// Whether the credentials of a URI contain an unencoded `?`. The stack reads
/// credentials up to the first `@`, so the query would start after them and
/// not at the first `?`, where a declared `sslmode` is looked for.
fn credentials_hide_the_query(uri: &str) -> bool {
    uri.split_once("://")
        .and_then(|(_, rest)| rest.split_once('@'))
        .is_some_and(|(credentials, _)| credentials.contains('?'))
}

/// The stack's reading of a connection string, after the rewrites every
/// connect path applies before handing it over.
fn stack_config(uri: &str) -> Option<postgres::Config> {
    take_uri_tls_files(&with_protocol_sslmode(uri))
        .0
        .parse()
        .ok()
}

fn uses_transaction_pooler(parsed: &postgres::Config) -> bool {
    parsed.get_ports().contains(&TRANSACTION_POOLER_PORT)
}

fn invalid_profile(message: &str) -> DbError {
    DbError::InvalidProfile(message.to_string())
}

/// The config a Supabase connection is made with, or why it is refused: the
/// transaction pooler, RDS IAM, and a TLS mode that cannot be established.
/// A config that stores no TLS mode gets [`DEFAULT_SSL_MODE`]. A stored one
/// is kept.
fn supabase_config(config: &DbConfig) -> Result<DbConfig, DbError> {
    let mut resolved = config.clone();
    let DbConfig::Postgres {
        use_uri,
        uri,
        port,
        ssl_mode,
        ..
    } = &mut resolved
    else {
        return Ok(resolved);
    };

    if !*use_uri {
        if *port == TRANSACTION_POOLER_PORT {
            return Err(invalid_profile(TRANSACTION_MODE_MESSAGE));
        }
        if ssl_mode.as_deref().is_none_or(str::is_empty) {
            *ssl_mode = Some(DEFAULT_SSL_MODE.to_string());
        }
    } else if let Some(uri) = uri {
        *uri = supabase_uri(uri)?;
    }

    Ok(resolved)
}

/// `profile` as every connect path and the daemon gate use it.
fn supabase_profile(profile: &ConnectionProfile) -> Result<ConnectionProfile, DbError> {
    if uses_rds_iam(profile) {
        return Err(invalid_profile(RDS_IAM_MESSAGE));
    }

    let mut resolved = profile.clone();
    resolved.config = supabase_config(&profile.config)?;
    Ok(resolved)
}

impl DbDriver for SupabaseDriver {
    fn kind(&self) -> DbKind {
        DbKind::Postgres
    }

    fn metadata(&self) -> &DriverMetadata {
        &SUPABASE_METADATA
    }

    fn picker_rank(&self) -> u16 {
        6
    }

    fn driver_key(&self) -> DriverKey {
        "builtin:supabase".into()
    }

    fn daemon_egress_refusal(
        &self,
        profile: &ConnectionProfile,
        mode: DaemonEgressMode,
    ) -> Option<String> {
        // A profile the driver never connects is refused in either mode.
        match supabase_profile(profile) {
            Ok(profile) => dbflux_core::daemon_egress::gated_refusal(
                self,
                &profile,
                mode,
                transport::preflight,
            ),
            Err(error) => Some(error.to_string()),
        }
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        let profile = supabase_profile(profile)?;
        let connection = self.0.open_connection(&profile, password, ssh_secret)?;
        Ok(Box::new(connection.with_metadata(&SUPABASE_METADATA)))
    }

    fn connect_with_transport(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
        dialer: Arc<dyn StreamDialer>,
    ) -> Result<Box<dyn Connection>, DbError> {
        let profile = supabase_profile(profile)?;
        let connection = transport::connect(&profile, password, dialer)?;
        Ok(Box::new(connection.with_metadata(&SUPABASE_METADATA)))
    }

    /// A profile the driver refuses keeps its own endpoint, so connecting still
    /// refuses it: the tunnel's local port would hide the pooler's.
    fn redirect_to_tunnel(&self, profile: &mut ConnectionProfile, port: u16) {
        if supabase_profile(profile).is_ok() {
            self.0.redirect_to_tunnel(profile, port);
        }
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        self.connect_with_secrets(profile, None, None)?.ping()
    }

    fn form_definition(&self) -> &DriverFormDef {
        &SUPABASE_FORM
    }

    /// The driver refuses RDS IAM, but an imported URI that requests it is
    /// still dropped unless allowed, so the rest of the connection imports.
    fn imported_local_access(&self, values: &FormValues) -> Vec<(&'static str, LocalAccess)> {
        self.0.imported_local_access(values)
    }

    fn export_field_transform(&self, field_id: &str, values: &FormValues) -> FieldExportTransform {
        self.0.export_field_transform(field_id, values)
    }

    fn new_connection_ssl_mode(&self) -> Option<&'static str> {
        Some(DEFAULT_SSL_MODE)
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let mut config = self.0.build_config(values)?;
        // Only checked: the saved profile keeps the URI as it was written.
        supabase_config(&config)?;
        if let DbConfig::Postgres { ssl_mode, .. } = &mut config {
            *ssl_mode = Some(DEFAULT_SSL_MODE.to_string());
        }
        Ok(config)
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        self.0.extract_values(config)
    }

    fn build_uri(&self, values: &FormValues, password: &str) -> Option<String> {
        self.0.build_uri(values, password)
    }

    fn with_database(&self, config: &DbConfig, database: &str) -> Option<DbConfig> {
        self.0.with_database(config, database)
    }

    fn parse_uri(&self, uri: &str) -> Option<FormValues> {
        let mut values = self.0.parse_uri(uri)?;
        // The Supabase form has no RDS IAM field to carry it.
        values.remove("rds_iam");
        Some(values)
    }
}
