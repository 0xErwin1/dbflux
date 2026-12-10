//! The daemon's configuration file (C2', C4, C11).
//!
//! The daemon needs three things no other DBFlux process has:
//!
//! - Which OS user stands for which trusted client. The trusted clients
//!   themselves live in `dbflux.db` (`cfg_trusted_clients`), but a uid is an
//!   operating-system fact the database does not know, and giving one database
//!   column an OS meaning would tie a portable `dbflux.db` to one machine. The map
//!   therefore lives in the daemon's own declarative file.
//! - Which uid is the operator, so an agent can never be it (C4).
//! - The connection limits (C11) and whether commands the operator copied in as
//!   hooks may run (M7).
//!
//! Everything is refused unless it is exactly one uid to exactly one client id,
//! and the refusals are typed so a test can name them and an operator can read
//! them.

use std::collections::BTreeSet;
use std::fmt;
use std::path::{Path, PathBuf};

use dbflux_ipc::daemon_socket::{DaemonSocketError, UidIdentityMap, current_uid};
use dbflux_mcp_server::daemon::DaemonLimits;
use serde::Deserialize;

/// The socket directory C10' fixes when the configuration does not name one.
pub(crate) const DEFAULT_SOCKET_DIRECTORY: &str = "/run/dbflux";
/// One agent user opens what its client needs; the cap is small on purpose.
pub(crate) const DEFAULT_MAX_CONNECTIONS_PER_UID: usize = 2;
/// Fifteen minutes of silence ends an agent connection (C11).
pub(crate) const DEFAULT_IDLE_TIMEOUT_SECONDS: u64 = 900;

/// How this daemon was started, which decides part of what it must refuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DaemonMode {
    /// Production: systemd's socket activation created the socket, the daemon
    /// runs as its own user and adopts the descriptor (C10).
    SocketActivated,
    /// Development and tests: the daemon binds the socket itself as the calling
    /// user, which is never how production runs.
    Development { socket_directory: PathBuf },
}

impl DaemonMode {
    /// Whether an agent may run as the daemon's own user.
    ///
    /// It never may in production: the point of one OS user per agent is that the
    /// kernel-attested uid separates agents from the daemon and from each other.
    /// A development machine has one user, so the development mode accepts its own
    /// uid and says so where it is enabled.
    fn allows_agent_as_daemon_uid(&self) -> bool {
        matches!(self, Self::Development { .. })
    }
}

/// The validated settings a daemon starts with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonSettings {
    socket_directory: PathBuf,
    identities: UidIdentityMap,
    limits: DaemonLimits,
    hooks_enabled: bool,
}

impl DaemonSettings {
    /// Reads and validates the configuration file.
    ///
    /// The daemon's own uid is compared against the map here, before any socket
    /// is bound and before `dbflux.db` is opened: a refused configuration must
    /// leave nothing behind (C4).
    pub fn load(path: &Path, mode: &DaemonMode) -> Result<Self, DaemonStartupError> {
        let text = std::fs::read_to_string(path).map_err(|source| {
            DaemonStartupError::ConfigUnreadable {
                path: path.to_path_buf(),
                source,
            }
        })?;
        let raw: RawDaemonConfig =
            toml::from_str(&text).map_err(|source| DaemonStartupError::ConfigInvalid {
                path: path.to_path_buf(),
                message: source.to_string(),
            })?;

        let socket_directory = match mode {
            DaemonMode::SocketActivated => raw.socket_directory,
            DaemonMode::Development { socket_directory } => socket_directory.clone(),
        };

        Self::validate(
            socket_directory,
            raw.operator_uid,
            raw.agents,
            raw.limits,
            mode,
            current_uid(),
        )
    }

    /// The part of [`Self::load`] that has no filesystem in it: every uid-collapse
    /// refusal the daemon makes at startup.
    fn validate(
        socket_directory: PathBuf,
        operator_uid: u32,
        agents: Vec<RawAgent>,
        limits: RawDaemonLimits,
        mode: &DaemonMode,
        daemon_uid: u32,
    ) -> Result<Self, DaemonStartupError> {
        if agents.is_empty() {
            return Err(DaemonStartupError::EmptyIdentityMap);
        }

        let mut identities = UidIdentityMap::default();
        let mut agent_uids = BTreeSet::new();
        for agent in agents {
            if agent.uid == operator_uid {
                return Err(DaemonStartupError::AgentUidIsOperatorUid { uid: agent.uid });
            }
            if agent.uid == daemon_uid && !mode.allows_agent_as_daemon_uid() {
                return Err(DaemonStartupError::AgentUidIsDaemonUid { uid: agent.uid });
            }
            identities
                .register(agent.uid, agent.client_id)
                .map_err(|source| DaemonStartupError::IdentityMap { source })?;
            agent_uids.insert(agent.uid);
        }

        let max_connections_per_uid = limits.max_connections_per_uid;
        let idle_timeout = std::time::Duration::from_secs(limits.idle_timeout_seconds);

        Ok(Self {
            socket_directory,
            identities,
            limits: DaemonLimits::new(max_connections_per_uid, idle_timeout),
            hooks_enabled: limits.hooks,
        })
    }

    pub fn socket_directory(&self) -> &Path {
        &self.socket_directory
    }

    /// The one place a peer uid becomes a client id.
    pub fn identities(&self) -> &UidIdentityMap {
        &self.identities
    }

    pub fn limits(&self) -> &DaemonLimits {
        &self.limits
    }

    /// Whether profiles copied into the daemon may run their hooks (M7).
    pub fn hooks_enabled(&self) -> bool {
        self.hooks_enabled
    }
}

/// A daemon configuration the daemon refuses to start with (C2', C4).
#[derive(Debug)]
#[non_exhaustive]
pub enum DaemonStartupError {
    ConfigUnreadable {
        path: PathBuf,
        source: std::io::Error,
    },
    ConfigInvalid {
        path: PathBuf,
        message: String,
    },
    EmptyIdentityMap,
    AgentUidIsOperatorUid {
        uid: u32,
    },
    AgentUidIsDaemonUid {
        uid: u32,
    },
    IdentityMap {
        source: DaemonSocketError,
    },
}

impl fmt::Display for DaemonStartupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ConfigUnreadable { path, source } => write!(
                formatter,
                "cannot read the daemon configuration {}: {source}",
                path.display()
            ),
            Self::ConfigInvalid { path, message } => write!(
                formatter,
                "the daemon configuration {} is not valid: {message}",
                path.display()
            ),
            Self::EmptyIdentityMap => write!(
                formatter,
                "the daemon configuration maps no agent uid to a client id, so no agent could ever \
                 connect; refusing to start"
            ),
            Self::AgentUidIsOperatorUid { uid } => write!(
                formatter,
                "agent uid {uid} is also the operator uid; an agent must never be able to act as \
                 the operator, so the daemon refuses to start"
            ),
            Self::AgentUidIsDaemonUid { uid } => write!(
                formatter,
                "agent uid {uid} is the daemon's own uid; an agent that runs as the daemon proves \
                 nothing about its identity and could open dbflux.db itself, so the daemon refuses \
                 to start"
            ),
            Self::IdentityMap { source } => write!(
                formatter,
                "the daemon's uid to client-id map is refused: {source}"
            ),
        }
    }
}

impl std::error::Error for DaemonStartupError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ConfigUnreadable { source, .. } => Some(source),
            Self::IdentityMap { source } => Some(source),
            _ => None,
        }
    }
}

/// The configuration file as it is written, before any check.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDaemonConfig {
    /// Kept so an operator does not have to edit the file for a development run.
    #[serde(default = "default_socket_directory")]
    socket_directory: PathBuf,
    operator_uid: u32,
    #[serde(default)]
    limits: RawDaemonLimits,
    #[serde(default)]
    agents: Vec<RawAgent>,
}

fn default_socket_directory() -> PathBuf {
    PathBuf::from(DEFAULT_SOCKET_DIRECTORY)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDaemonLimits {
    #[serde(default = "default_max_connections_per_uid")]
    max_connections_per_uid: usize,
    #[serde(default = "default_idle_timeout_seconds")]
    idle_timeout_seconds: u64,
    /// Hooks are commands, so they stay off unless the operator writes `true`
    /// (M7).
    #[serde(default)]
    hooks: bool,
}

impl Default for RawDaemonLimits {
    fn default() -> Self {
        Self {
            max_connections_per_uid: default_max_connections_per_uid(),
            idle_timeout_seconds: default_idle_timeout_seconds(),
            hooks: false,
        }
    }
}

fn default_max_connections_per_uid() -> usize {
    DEFAULT_MAX_CONNECTIONS_PER_UID
}

fn default_idle_timeout_seconds() -> u64 {
    DEFAULT_IDLE_TIMEOUT_SECONDS
}

/// One agent user and the single trusted client it stands for.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAgent {
    uid: u32,
    client_id: String,
}
