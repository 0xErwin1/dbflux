//! The driver that opens sessions on a linked machine.

use std::sync::Arc;

use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    Connection, ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, DriverCapabilities,
    DriverFormDef, DriverKey, DriverMetadata, FormValues,
};
use dbflux_driver_ipc::RpcClient;
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply};

use crate::confirm::ConfirmationPrompter;
use crate::connection;
use crate::errors::{server_error, transport_error};
use crate::session::Tunnel;
use crate::transport::RemoteTransport;

/// What the tunnel cannot carry, whatever the remote profile's driver
/// declares: the driver protocol has no request for them, and the machine's
/// statement timeout is its own.
fn unserved() -> DriverCapabilities {
    DriverCapabilities::QUERY_TIMEOUT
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

/// The metadata a machine reported for a profile's driver, without what the
/// tunnel cannot serve or certify.
pub fn remote_metadata(reported: &DriverMetadata) -> DriverMetadata {
    let mut metadata = reported.clone();
    metadata.capabilities.remove(unserved());
    if let Some(transactions) = metadata.transactions.as_mut() {
        transactions.supports_read_only = false;
    }
    metadata
}

/// One machine's driver, for one profile's driver. The metadata is what the
/// machine reported for it.
pub struct RemoteDriver {
    transport: Arc<dyn RemoteTransport>,
    machine_name: String,
    kind: DbKind,
    metadata: DriverMetadata,
    form: DriverFormDef,
    prompter: Option<Arc<dyn ConfirmationPrompter>>,
}

impl RemoteDriver {
    pub fn new(
        transport: Arc<dyn RemoteTransport>,
        machine_name: String,
        kind: DbKind,
        reported_metadata: &DriverMetadata,
        prompter: Option<Arc<dyn ConfirmationPrompter>>,
    ) -> Self {
        Self {
            transport,
            machine_name,
            kind,
            metadata: remote_metadata(reported_metadata),
            form: DriverFormDef { tabs: Vec::new() },
            prompter,
        }
    }

    /// Opens the machine's session for `profile` and the driver protocol's
    /// client over it.
    #[allow(clippy::result_large_err)]
    fn open_connection(
        &self,
        profile: &ConnectionProfile,
    ) -> Result<(String, dbflux_driver_ipc::IpcConnection), DbError> {
        let origin = profile.runtime.origin.as_ref().ok_or_else(|| {
            DbError::InvalidProfile("a remote profile carries no machine origin".to_string())
        })?;
        let session_id = self.open_session(&origin.profile_id)?;

        let tunnel = Tunnel::new(
            self.transport.clone(),
            self.machine_name.clone(),
            profile.name.clone(),
            profile.environment,
            session_id.clone(),
            self.prompter.clone(),
        );
        let opened = RpcClient::over_wire(Arc::new(tunnel))
            .map_err(DbError::from)
            .and_then(|client| {
                let opened = client.open_session("", None, None).map_err(DbError::from)?;
                connection::connect(Arc::new(client), opened)
            });

        match opened {
            Ok(connection) => Ok((session_id, connection)),
            Err(error) => {
                self.close_session(session_id);
                Err(error)
            }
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
        let (_, connection) = self.open_connection(profile)?;

        Ok(Box::new(connection))
    }

    /// Reaches the database through the machine, which a session alone does
    /// not: the machine opens its connection on the session's first use.
    fn test_connection(&self, profile: &ConnectionProfile) -> Result<(), DbError> {
        let (session_id, connection) = self.open_connection(profile)?;
        let reached = connection.ping();
        self.close_session(session_id);

        reached
    }
}

#[cfg(test)]
mod tests;
