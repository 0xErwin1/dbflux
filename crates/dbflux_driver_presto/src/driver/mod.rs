use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, DriverFormDef, DriverKey,
    DriverMetadata, FormValues, Icon,
};
use dbflux_driver_trino::protocol::ProtocolFlavor;
use dbflux_driver_trino::{ConnectionSettings, Product, TRINO_FORM, coordinator_metadata};

/// The `OFFSET` clause is off by default in Presto 0.300 and turned on per
/// statement with this session property.
const OFFSET_SESSION_PROPERTY: &str = "offset_clause_enabled";

pub static PRESTO: Product = Product {
    name: "Presto",
    kind: DbKind::Presto,
    flavor: ProtocolFlavor::PRESTO,
    metadata: presto_metadata,
    offset_session_property: Some(OFFSET_SESSION_PROPERTY),
    // Presto 0.300 reports a missing catalog, schema, table or column as
    // `SYNTAX_ERROR`.
    missing_objects_are_syntax_errors: true,
    insecure_transport_reason: "a password sent over plain HTTP would travel unencrypted",
};

pub static METADATA: LazyLock<DriverMetadata> = LazyLock::new(|| {
    coordinator_metadata(
        "presto",
        "Presto",
        "Distributed SQL query engine over its REST client protocol",
        Icon::Presto,
    )
});

fn presto_metadata() -> &'static DriverMetadata {
    &METADATA
}

pub static PRESTO_FORM: LazyLock<DriverFormDef> = LazyLock::new(|| TRINO_FORM.clone());

pub struct PrestoDriver;

impl PrestoDriver {
    pub fn new() -> Self {
        Self
    }
}

impl Default for PrestoDriver {
    fn default() -> Self {
        Self::new()
    }
}

impl DbDriver for PrestoDriver {
    fn daemon_egress_refusal(
        &self,
        profile: &ConnectionProfile,
        mode: dbflux_core::DaemonEgressMode,
    ) -> Option<String> {
        dbflux_core::daemon_egress::gated_refusal(self, profile, mode, |hardened| {
            match &hardened.config {
                DbConfig::Presto { url, .. } => dbflux_driver_trino::check_strict_endpoint(url),
                _ => Ok(()),
            }
        })
    }

    fn kind(&self) -> DbKind {
        DbKind::Presto
    }

    fn metadata(&self) -> &DriverMetadata {
        &METADATA
    }

    fn form_definition(&self) -> &DriverFormDef {
        &PRESTO_FORM
    }

    fn driver_key(&self) -> DriverKey {
        "builtin:presto".into()
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        let settings = ConnectionSettings::from_form(&PRESTO, values)?;
        Ok(DbConfig::Presto {
            url: settings.url,
            user: settings.user,
            catalog: settings.catalog,
            schema: settings.schema,
            request_timeout_seconds: settings.request_timeout_seconds,
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        match config {
            DbConfig::Presto {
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
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
        let DbConfig::Presto {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        } = &profile.config
        else {
            return Err(DbError::InvalidProfile(
                "Expected Presto configuration".to_string(),
            ));
        };
        ConnectionSettings {
            url: url.clone(),
            user: user.clone(),
            catalog: catalog.clone(),
            schema: schema.clone(),
            request_timeout_seconds: *request_timeout_seconds,
        }
        .connect_profile(&PRESTO, profile, password, None)
    }

    fn connect_with_transport(
        &self,
        profile: &ConnectionProfile,
        password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
        transport: Arc<dyn dbflux_core::StreamDialer>,
    ) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
        let DbConfig::Presto {
            url,
            user,
            catalog,
            schema,
            request_timeout_seconds,
        } = &profile.config
        else {
            return Err(DbError::InvalidProfile(
                "Expected Presto configuration".to_string(),
            ));
        };
        ConnectionSettings {
            url: url.clone(),
            user: user.clone(),
            catalog: catalog.clone(),
            schema: schema.clone(),
            request_timeout_seconds: *request_timeout_seconds,
        }
        .connect_profile(&PRESTO, profile, password, Some(transport))
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        self.connect(profile).map(|_| ())
    }
}

#[cfg(test)]
mod tests;
