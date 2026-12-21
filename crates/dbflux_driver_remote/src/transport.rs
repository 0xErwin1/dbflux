//! The seam between the connection and the link that carries it.

use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply};

/// Why a request did not get an answer from the machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransportError {
    /// The machine's link is not connected.
    NotConnected(String),
    /// The machine does not advertise what the operation needs.
    CapabilityUnavailable(String),
    /// The request was sent and no answer came in time.
    Timeout(String),
    /// The link or the protocol failed.
    Failed(String),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotConnected(reason)
            | Self::CapabilityUnavailable(reason)
            | Self::Timeout(reason)
            | Self::Failed(reason) => formatter.write_str(reason),
        }
    }
}

impl std::error::Error for TransportError {}

/// One machine's operator channel. A request blocks until the answer, so it
/// belongs on a background thread, never the UI's.
pub trait RemoteTransport: Send + Sync {
    fn request(&self, op: OperatorOp) -> Result<OperatorReply, TransportError>;

    /// Like [`Self::request`], and also the machine's `audit_unavailable`
    /// notice when its reply carried one: the action ran and its audit row
    /// could not be written. A transport that cannot read the notice says
    /// there is none.
    fn request_noticed(
        &self,
        op: OperatorOp,
    ) -> Result<(OperatorReply, Option<String>), TransportError> {
        self.request(op).map(|reply| (reply, None))
    }
}
