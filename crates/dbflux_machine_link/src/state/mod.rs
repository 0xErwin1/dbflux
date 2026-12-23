//! The state of one link, as the UI will observe it.

use std::fmt;
use std::time::Duration;

use dbflux_ipc::daemon_socket::OperatorCapability;

use crate::pin::PinProblem;

/// Why a machine cannot be reached right now. Every one is retried with
/// backoff, because none of them says the server's identity is wrong.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnreachableReason {
    /// `ssh` could not be started.
    Spawn(String),
    /// `ssh` ran and failed: the network, the credentials, the forced command.
    Ssh {
        exit_code: Option<i32>,
        /// What `ssh` printed, reduced to printable ASCII.
        detail: String,
    },
    /// The server answered, but the handshake did not complete.
    Handshake(String),
    /// A working connection ended.
    ConnectionLost(String),
}

impl fmt::Display for UnreachableReason {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Spawn(reason) => write!(formatter, "could not start ssh: {reason}"),
            Self::Ssh {
                exit_code: Some(code),
                detail,
            } => write!(formatter, "ssh exited with status {code}: {detail}"),
            Self::Ssh {
                exit_code: None,
                detail,
            } => write!(formatter, "ssh failed: {detail}"),
            Self::Handshake(reason) => write!(formatter, "{reason}"),
            Self::ConnectionLost(reason) => write!(formatter, "connection lost: {reason}"),
        }
    }
}

/// What a UI shows for a machine, and what it subscribes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkState {
    /// Dialing. `attempt` counts the tries since the last healthy connection.
    Connecting { attempt: u32 },
    /// Handshaken and ready.
    Connected {
        server_version: String,
        capabilities: Vec<OperatorCapability>,
        /// The server's random id from its hello; `None` for a server that
        /// sends none.
        server_id: Option<uuid::Uuid>,
        /// How the server restricts its connections; `None` for a server
        /// that reports no mode.
        egress_mode: Option<dbflux_core::DaemonEgressMode>,
    },
    /// Not reachable; the next attempt starts in `retry_in`.
    Unreachable {
        reason: UnreachableReason,
        attempt: u32,
        retry_in: Duration,
    },
    /// The pin cannot be trusted or the server's key does not match it. The
    /// link does not retry: a changed key is a hard stop (M2) and the user
    /// decides what to do.
    PinMismatch(PinProblem),
    /// The link was shut down.
    Stopped,
}

impl LinkState {
    pub fn is_connected(&self) -> bool {
        matches!(self, Self::Connected { .. })
    }
}

#[cfg(test)]
mod tests;
