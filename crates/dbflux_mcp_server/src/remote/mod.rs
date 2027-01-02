//! Connections of linked machines, served beside the local ones.
//!
//! The embedder hands in a [`RemoteConnections`]; without one the server only
//! knows its local profiles.

mod approvals;
mod calls;
mod class;
mod listing;
mod relay;
mod session;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use dbflux_core::{ConnectionMcpGovernance, ConnectionOrigin};
use tokio::io::{AsyncRead, AsyncWrite};
use uuid::Uuid;

/// A connection of a linked machine that has saved MCP permissions here.
#[derive(Debug, Clone)]
pub struct RemoteConnection {
    pub origin: ConnectionOrigin,
    /// Identity of the machine's pinned link, or why the link cannot be used.
    /// A session is reused only while this value stays the same, so a machine
    /// that is linked again or pinned to another key gets a new one.
    pub link: Result<String, RemoteError>,
    pub governance: ConnectionMcpGovernance,
}

/// The byte stream of one agent's MCP session on a machine. Dropping it ends
/// the session.
pub trait RemoteIo: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> RemoteIo for T {}

pub type RemoteStream = Box<dyn RemoteIo>;

/// Why a linked machine cannot serve a call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemoteError {
    /// The machine is not linked, or its pin cannot be trusted.
    NotLinked(String),
    Unreachable(String),
    /// The machine is too old to serve an agent.
    Unsupported(String),
    /// The machine refused this client.
    Refused {
        code: String,
        message: String,
    },
    /// This desktop could not read what it knows about its machines.
    Unreadable(String),
}

impl fmt::Display for RemoteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotLinked(reason) => write!(formatter, "the machine is not linked: {reason}"),
            Self::Unreachable(reason) => write!(formatter, "the machine is unreachable: {reason}"),
            Self::Unsupported(reason) => write!(
                formatter,
                "the machine is too old to serve AI clients: {reason}"
            ),
            Self::Refused { code, message } => write!(
                formatter,
                "the machine refused this AI client ({code}): {message}"
            ),
            Self::Unreadable(reason) => write!(
                formatter,
                "the linked machine connections cannot be read: {reason}"
            ),
        }
    }
}

impl std::error::Error for RemoteError {}

/// What the server needs from the embedder to reach linked machines. Dropping
/// a future returned here cancels the work it was doing.
#[async_trait]
pub trait RemoteConnections: Send + Sync {
    /// Every connection of a linked machine with saved permissions, read now:
    /// the server asks again for each call and keeps no answer.
    async fn connections(&self) -> Result<Vec<RemoteConnection>, RemoteError>;

    /// Opens `client_id`'s MCP stream to a linked machine.
    async fn open_session(
        &self,
        machine_id: &str,
        client_id: &str,
    ) -> Result<RemoteStream, RemoteError>;
}

/// The linked machines of one server: the embedder's connections, the open
/// sessions and the approvals machines are waiting on. All of it ends with the
/// server.
pub(crate) struct RemoteProxy {
    connections: Arc<dyn RemoteConnections>,
    sessions: session::Sessions,
    pending: approvals::MachinePendings,
    /// The machine of every connection seen since the server started, by this
    /// desktop's id, once the permissions were read at all. It only tells what
    /// to answer when a connection is missing; it never allows anything.
    seen: Mutex<Option<HashMap<Uuid, String>>>,
}

/// What is known about an id that cannot be looked up now.
enum Seen {
    /// The connection of this machine.
    Machine(String),
    /// No machine is known to have it.
    No,
    /// The permissions were never read.
    Unknown,
}

impl RemoteProxy {
    pub(crate) fn new(connections: Arc<dyn RemoteConnections>) -> Self {
        Self {
            connections,
            sessions: session::Sessions::default(),
            pending: approvals::MachinePendings::default(),
            seen: Mutex::new(None),
        }
    }

    fn seen_machines(&self) -> MutexGuard<'_, Option<HashMap<Uuid, String>>> {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn seen(&self, local_id: Uuid) -> Seen {
        match self.seen_machines().as_ref() {
            None => Seen::Unknown,
            Some(seen) => seen
                .get(&local_id)
                .map_or(Seen::No, |machine| Seen::Machine(machine.clone())),
        }
    }

    /// The connections with saved permissions as they are now. Sessions of
    /// machines that can no longer be used are closed on the way.
    async fn current(&self) -> Result<Vec<RemoteConnection>, RemoteError> {
        let connections = self.connections.connections().await?;
        self.sessions.retain_usable(&connections);
        self.seen_machines()
            .get_or_insert_default()
            .extend(connections.iter().map(|connection| {
                (
                    connection.origin.local_profile_id(),
                    connection.origin.machine_name.clone(),
                )
            }));
        Ok(connections)
    }

    async fn find(&self, local_id: Uuid) -> Result<Option<RemoteConnection>, RemoteError> {
        Ok(self
            .current()
            .await?
            .into_iter()
            .find(|connection| connection.origin.local_profile_id() == local_id))
    }
}

impl RemoteConnection {
    /// Whether `client_id` may use this connection right now. The setting that
    /// turns MCP on by default is for local profiles and is never consulted.
    fn allows(&self, client_id: &str) -> bool {
        self.link.is_ok()
            && self.governance.enabled
            && self
                .governance
                .policy_bindings
                .iter()
                .any(|binding| binding.actor_id == client_id)
    }
}
