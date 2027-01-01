//! One agent's MCP stream to a linked machine.
//!
//! [`AgentStream`] is a connection of its own, beside the supervised operator
//! link and independent of it: the same pin check, the same `ssh`, a
//! handshake, and then `agent_session`, after which the machine reads every
//! byte as MCP. It is opened once and never reconnects, because an MCP session
//! does not survive its connection.

use std::fmt;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, BufReader, ReadBuf};

use crate::client::{ClientConfig, ClientError, start_agent_session};
use crate::connector::{Connector, Failure, Transport, TransportProcess, handshake_failure};
use crate::pin::{PinProblem, VerifiedPin};
use crate::record::MachineRecord;
use crate::service::LinksError;
use crate::state::UnreachableReason;

/// Why an agent session could not be opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentSessionError {
    /// The machine is not stored, is not enrolled, or cannot be read.
    Machine(LinksError),
    /// The pin cannot be trusted or the server's key does not match it.
    Pin(PinProblem),
    Unreachable(UnreachableReason),
    /// The handshake failed, or the machine does not offer agent sessions
    /// ([`ClientError::CapabilityUnavailable`]); nothing was asked of it then.
    Client(ClientError),
    /// The machine refused this client. `code` is one of
    /// `dbflux_ipc::daemon_socket::error_code`.
    Refused {
        code: String,
        message: String,
    },
}

impl fmt::Display for AgentSessionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Machine(error) => write!(formatter, "{error}"),
            Self::Pin(problem) => write!(formatter, "{problem}"),
            Self::Unreachable(reason) => write!(formatter, "{reason}"),
            Self::Client(error) => write!(formatter, "{error}"),
            Self::Refused { code, message } => write!(
                formatter,
                "the machine refused the agent session ({code}): {message}"
            ),
        }
    }
}

impl std::error::Error for AgentSessionError {}

impl From<ClientError> for AgentSessionError {
    fn from(error: ClientError) -> Self {
        Self::Client(error)
    }
}

/// The MCP byte stream of one agent. Dropping it ends its `ssh` process, which
/// ends the agent's session on the machine.
pub struct AgentStream {
    reader: BufReader<Box<dyn AsyncRead + Send + Unpin>>,
    writer: Box<dyn AsyncWrite + Send + Unpin>,
    _process: Box<dyn TransportProcess>,
    _pin: VerifiedPin,
}

impl AgentStream {
    /// Connects to `machine`, whose pin the caller has just verified, and turns
    /// the connection into `agent`'s MCP stream.
    pub(crate) async fn open(
        machine: &MachineRecord,
        pin: VerifiedPin,
        connector: &dyn Connector,
        config: &ClientConfig,
        agent: &str,
    ) -> Result<Self, AgentSessionError> {
        let Transport {
            reader,
            writer,
            process,
        } = connector
            .open(machine, pin.path())
            .await
            .map_err(|reason| AgentSessionError::Unreachable(UnreachableReason::Spawn(reason)))?;

        match start_agent_session(reader, writer, config, agent).await {
            Ok((reader, writer)) => Ok(Self {
                reader,
                writer,
                _process: process,
                _pin: pin,
            }),
            Err(AgentSessionError::Client(error @ ClientError::Io(_))) => {
                Err(match handshake_failure(error, process).await {
                    Failure::Pin(problem) => AgentSessionError::Pin(problem),
                    Failure::Unreachable(reason) => AgentSessionError::Unreachable(reason),
                })
            }
            Err(error) => Err(error),
        }
    }
}

impl AsyncRead for AgentStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.reader).poll_read(context, buffer)
    }
}

impl AsyncWrite for AgentStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.writer).poll_write(context, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.writer).poll_shutdown(context)
    }
}

#[cfg(test)]
mod tests;
