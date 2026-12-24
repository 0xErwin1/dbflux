//! One machine's operator channel as a [`RemoteTransport`].

use std::sync::Arc;

use dbflux_core::{Connection, DbError};
use dbflux_driver_remote::{RemoteTransport, TransportError};
use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply, error_code};
use dbflux_machine_link::{ClientError, LinkError};

use super::MachinesHost;

/// Sends a machine's requests through the host's link. A request blocks the
/// calling thread until the machine answers, so it runs where a driver call
/// runs: on a background thread, never the UI's.
pub struct MachineTransport {
    host: Arc<MachinesHost>,
    machine_id: String,
}

impl MachineTransport {
    pub fn new(host: Arc<MachinesHost>, machine_id: impl Into<String>) -> Self {
        Self {
            host,
            machine_id: machine_id.into(),
        }
    }
}

impl RemoteTransport for MachineTransport {
    fn request(&self, op: OperatorOp) -> Result<OperatorReply, TransportError> {
        settle(futures::executor::block_on(
            self.host.request(&self.machine_id, op),
        ))
    }

    fn request_noticed(
        &self,
        op: OperatorOp,
    ) -> Result<(OperatorReply, Option<String>), TransportError> {
        settle(futures::executor::block_on(
            self.host.request_noticed(&self.machine_id, op),
        ))
    }
}

/// Asks the machine whether it still holds the session of a remote
/// connection. A session belongs to the link connection that opened it, so it
/// does not survive a reconnect, and the machine answers so; any other answer,
/// or none, is not proof that it ended. Blocks until the machine answers.
pub fn session_ended(connection: &dyn Connection) -> bool {
    matches!(
        connection.ping(),
        Err(DbError::ConnectionFailed(error))
            if error.code.as_deref() == Some(error_code::SESSION_NOT_FOUND)
    )
}

/// What a request on the host's runtime came back with, as the connection
/// reads it.
fn settle<T>(
    answered: Result<Result<T, LinkError>, tokio::task::JoinError>,
) -> Result<T, TransportError> {
    match answered {
        Ok(Ok(answer)) => Ok(answer),
        Ok(Err(error)) => Err(transport_error(error)),
        Err(error) => Err(TransportError::Failed(error.to_string())),
    }
}

pub(crate) fn transport_error(error: LinkError) -> TransportError {
    match error {
        LinkError::NotConnected => {
            TransportError::NotConnected("the link is not connected".to_string())
        }
        LinkError::Client(ClientError::CapabilityUnavailable { .. }) => {
            TransportError::CapabilityUnavailable(
                "the server is older than this desktop; update it to use this".to_string(),
            )
        }
        LinkError::Client(ClientError::RequestTimeout { after }) => {
            TransportError::Timeout(format!("no answer after {} seconds", after.as_secs()))
        }
        LinkError::Client(ClientError::Closed(reason)) => TransportError::NotConnected(reason),
        LinkError::Client(other) => TransportError::Failed(other.to_string()),
    }
}

#[cfg(test)]
mod tests;
