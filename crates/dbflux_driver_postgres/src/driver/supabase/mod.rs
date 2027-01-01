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
    FormSection, FormSectionIcon, FormTab, FormValues, Icon, StreamDialer, field_password,
    field_required, field_use_uri, when_checked, when_unchecked, with_default, with_help,
};
use postgres::config::SslMode;

use super::{METADATA, PostgresDriver, transport, uri_sslmode_value};

#[cfg(test)]
mod tests;

/// The port Supavisor's transaction mode listens on, on the dedicated and the
/// shared pooler alike.
pub const TRANSACTION_POOLER_PORT: u16 = 6543;

/// The libpq `sslmode` a Supabase connection is made with when nothing
/// declares one. Supabase serves certificates for `*.supabase.co` and
/// `*.pooler.supabase.com`, so the connection verifies both the chain and
/// the host instead of libpq's `prefer`, which accepts a plaintext fallback.
const DEFAULT_SSL_MODE: &str = "verify-full";

const TRANSACTION_MODE_MESSAGE: &str = "Supabase transaction mode (port 6543) is not supported: \
    the transaction pooler breaks prepared statements and session state. Connect directly to \
    db.<project-ref>.supabase.co:5432, or use the Supavisor session pooler at \
    aws-0-<region>.pooler.supabase.com:5432 with user postgres.<project-ref>.";

const UNVERIFIED_KEYWORD_STRING_MESSAGE: &str = "This Supabase keyword connection string declares \
    no sslmode, and keyword strings cannot request the verify-full mode Supabase connections \
    default to. Use a postgresql:// URI, which is verified by default, or declare sslmode in the \
    string to choose another mode.";

const HOST_HELP: &str = "Direct connection: db.<project-ref>.supabase.co. Supavisor session \
    pooler: aws-0-<region>.pooler.supabase.com, with user postgres.<project-ref>.";

const PORT_HELP: &str = "5432 for a direct connection and for the session pooler. Transaction \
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
                        field_required(
                            "uri",
                            "Connection URI",
                            FormFieldKind::Text,
                            "postgresql://postgres:<password>@db.<project-ref>.supabase.co:5432/postgres",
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

/// Whether a profile addresses Supavisor's transaction pooler: a form profile
/// on its port, or a URI (or keyword string) the connection stack reads that
/// port from. A URI the stack cannot parse is left to the connection, which
/// refuses it before any dial.
fn is_transaction_mode(config: &DbConfig) -> bool {
    let DbConfig::Postgres {
        use_uri, uri, port, ..
    } = config
    else {
        return false;
    };

    if *use_uri {
        return uri
            .as_deref()
            .and_then(|uri| uri.parse::<postgres::Config>().ok())
            .is_some_and(|parsed| parsed.get_ports().contains(&TRANSACTION_POOLER_PORT));
    }

    *port == TRANSACTION_POOLER_PORT
}

fn reject_transaction_mode(config: &DbConfig) -> Result<(), DbError> {
    if is_transaction_mode(config) {
        return Err(DbError::InvalidProfile(
            TRANSACTION_MODE_MESSAGE.to_string(),
        ));
    }
    Ok(())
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

/// The profile's config with the Supabase TLS default: a URI that declares
/// no `sslmode` is connected with [`DEFAULT_SSL_MODE`]. A declared mode, and
/// a form profile, are left as they are.
///
/// The stack's keyword syntax has no `verify-full`, so a keyword string that
/// declares no mode cannot be given the default. It is refused rather than
/// connected unverified.
fn with_declared_or_verified_tls(
    profile: &ConnectionProfile,
) -> Result<ConnectionProfile, DbError> {
    let DbConfig::Postgres {
        use_uri: true,
        uri: Some(uri),
        ..
    } = &profile.config
    else {
        return Ok(profile.clone());
    };

    let is_uri = uri.starts_with("postgres://") || uri.starts_with("postgresql://");

    if !is_uri {
        if keyword_string_declares_sslmode(uri) {
            return Ok(profile.clone());
        }
        return Err(DbError::InvalidProfile(
            UNVERIFIED_KEYWORD_STRING_MESSAGE.to_string(),
        ));
    }

    if uri_sslmode_value(uri)?.is_some() {
        return Ok(profile.clone());
    }

    let mut upgraded = profile.clone();
    if let DbConfig::Postgres {
        uri: Some(slot), ..
    } = &mut upgraded.config
    {
        let separator = if uri.contains('?') { '&' } else { '?' };
        *slot = format!("{uri}{separator}sslmode={DEFAULT_SSL_MODE}");
    }
    Ok(upgraded)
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
        // Transaction mode is never servable, whatever the egress mode.
        reject_transaction_mode(&profile.config)
            .err()
            .map(|error| error.to_string())
            .or_else(|| {
                dbflux_core::daemon_egress::gated_refusal(self, profile, mode, transport::preflight)
            })
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        reject_transaction_mode(&profile.config)?;
        let profile = with_declared_or_verified_tls(profile)?;
        self.0.connect_with_secrets(&profile, password, ssh_secret)
    }

    fn connect_with_transport(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        ssh_secret: Option<&SecretString>,
        dialer: Arc<dyn StreamDialer>,
    ) -> Result<Box<dyn Connection>, DbError> {
        reject_transaction_mode(&profile.config)?;
        let profile = with_declared_or_verified_tls(profile)?;
        self.0
            .connect_with_transport(&profile, password, ssh_secret, dialer)
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        self.connect_with_secrets(profile, None, None)?.ping()
    }

    fn form_definition(&self) -> &DriverFormDef {
        &SUPABASE_FORM
    }

    fn export_field_transform(&self, field_id: &str, values: &FormValues) -> FieldExportTransform {
        self.0.export_field_transform(field_id, values)
    }

    fn new_connection_ssl_mode(&self) -> Option<&'static str> {
        Some(DEFAULT_SSL_MODE)
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let mut config = self.0.build_config(values)?;
        reject_transaction_mode(&config)?;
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
