//! The driver that opens sessions on a linked machine.

use std::sync::Arc;

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    Connection, ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, DriverCapabilities,
    DriverFormDef, DriverKey, DriverMetadata, FormValues,
};
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply};

use crate::connection::RemoteConnection;
use crate::errors::{server_error, transport_error};
use crate::session::{SessionState, Sessions};
use crate::transport::RemoteTransport;

/// What a link cannot serve, whatever the remote profile's driver declares.
fn unserved() -> DriverCapabilities {
    DriverCapabilities::QUERY_TIMEOUT
        | DriverCapabilities::KV_SCAN
        | DriverCapabilities::ROOT_SECTIONS
        | DriverCapabilities::DASHBOARD_SYNC
        | DriverCapabilities::DASHBOARD_IMPORT
        | DriverCapabilities::INSTANCE_METRICS
        | DriverCapabilities::INSTANCE_INSPECTOR
        | DriverCapabilities::CHART_AUTHORING
        | DriverCapabilities::METRIC_SERIES
        | DriverCapabilities::METRIC_CATALOG
        | DriverCapabilities::REGION_SWITCH
        | DriverCapabilities::BULK_INSERT
        | DriverCapabilities::DISABLE_FK_CHECKS
        | DriverCapabilities::SECRET_STORE
}

/// The local driver's metadata for a remote profile, without what a link
/// cannot serve or certify.
pub fn remote_metadata(local: &DriverMetadata) -> DriverMetadata {
    let mut metadata = local.clone();
    metadata.capabilities.remove(unserved());
    if let Some(transactions) = metadata.transactions.as_mut() {
        transactions.supports_read_only = false;
    }
    metadata
}

/// One machine's driver. The machine's profiles share it; the profile's own
/// driver supplies the metadata.
pub struct RemoteDriver {
    transport: Arc<dyn RemoteTransport>,
    machine_name: String,
    kind: DbKind,
    metadata: DriverMetadata,
    form: DriverFormDef,
    sessions: Arc<Sessions>,
}

impl RemoteDriver {
    pub fn new(
        transport: Arc<dyn RemoteTransport>,
        machine_name: String,
        kind: DbKind,
        local_metadata: &DriverMetadata,
        sessions: Arc<Sessions>,
    ) -> Self {
        Self {
            transport,
            machine_name,
            kind,
            metadata: remote_metadata(local_metadata),
            form: DriverFormDef { tabs: Vec::new() },
            sessions,
        }
    }

    #[allow(clippy::result_large_err)]
    fn open_session(&self, remote_profile_id: &str) -> Result<String, DbError> {
        let reply = self
            .transport
            .request(OperatorOp::OpenSession {
                profile_id: remote_profile_id.to_string(),
            })
            .map_err(|error| transport_error(&self.machine_name, error))?;

        match reply {
            OperatorReply::SessionOpened { session_id } => Ok(session_id),
            OperatorReply::Error { code, message, .. } => {
                Err(server_error(&self.machine_name, &code, &message))
            }
            _ => Err(DbError::ConnectionFailed(
                format!(
                    "{} answered the session request with a reply that does not belong to it",
                    self.machine_name
                )
                .into(),
            )),
        }
    }

    fn close_session(&self, session_id: String) {
        if let Err(error) = self
            .transport
            .request(OperatorOp::CloseSession { session_id })
        {
            log::debug!(
                "could not close a test session on {}: {error}",
                self.machine_name
            );
        }
    }
}

impl DbDriver for RemoteDriver {
    fn kind(&self) -> DbKind {
        self.kind
    }

    fn metadata(&self) -> &DriverMetadata {
        &self.metadata
    }

    fn driver_key(&self) -> DriverKey {
        format!("machine:{}", self.machine_name)
    }

    fn form_definition(&self) -> &DriverFormDef {
        &self.form
    }

    fn build_config(&self, values: &FormValues) -> Result<DbConfig, DbError> {
        Ok(DbConfig::External {
            kind: self.kind,
            values: values.clone(),
        })
    }

    fn extract_values(&self, config: &DbConfig) -> FormValues {
        match config {
            DbConfig::External { values, .. } => values.clone(),
            _ => FormValues::new(),
        }
    }

    fn connect_with_secrets(
        &self,
        profile: &ConnectionProfile,
        _password: Option<&SecretString>,
        _ssh_secret: Option<&SecretString>,
    ) -> Result<Box<dyn Connection>, DbError> {
        let origin = profile.runtime.origin.as_ref().ok_or_else(|| {
            DbError::InvalidProfile("a remote profile carries no machine origin".to_string())
        })?;
        if self.metadata.category != dbflux_core::DatabaseCategory::Relational {
            return Err(DbError::NotSupported(format!(
                "{} is a {} connection; only relational connections can be browsed over a link",
                profile.name, self.metadata.display_name
            )));
        }

        let session_id = self.open_session(&origin.profile_id)?;
        let state = Arc::new(SessionState::default());
        self.sessions.register(profile.id, &state);

        Ok(Box::new(RemoteConnection::new(
            self.transport.clone(),
            self.machine_name.clone(),
            session_id,
            self.kind,
            self.metadata.clone(),
            state,
        )))
    }

    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        let origin = profile.runtime.origin.as_ref().ok_or_else(|| {
            DbError::InvalidProfile("a remote profile carries no machine origin".to_string())
        })?;
        let session_id = self.open_session(&origin.profile_id)?;
        self.close_session(session_id);
        Ok(())
    }
}

#[cfg(test)]
mod tests;
