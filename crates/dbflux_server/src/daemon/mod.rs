//! `dbflux-server daemon`: the long-lived process that owns `dbflux.db` (C2', C3, C10).
//!
//! The daemon is the only process that opens its `dbflux.db`, and it serves agents
//! the MCP tools over the agent socket. What it serves is the existing MCP server
//! with the existing governance stack: the policy engine, the approval queue and
//! the audit trail all run here, against this database (C3). The one thing the
//! daemon adds is identity: the client id of a connection is the one its
//! kernel-attested uid maps to, never one the client states (C2').
//!
//! Startup is fail-closed and ordered: the configuration is validated (a refused
//! configuration must leave no socket and no database behind), then the socket is
//! adopted from systemd or bound for development, and only then is storage opened.

mod config;

use std::fmt;

use dbflux_ipc::daemon_socket::{
    DaemonSocketError, DaemonSocketOptions, PeerPolicy, SocketDirectoryPolicy,
    adopt_daemon_listener, bind_daemon_listener, current_uid, take_inherited_agent_listener,
    verify_socket_directory,
};
use dbflux_mcp_server::daemon::{DaemonLimits, DaemonServer};
use dbflux_mcp_server::state::ServerState;

pub use config::{DaemonMode, DaemonSettings, DaemonStartupError};

use crate::args::DaemonArgs;

/// The name the agent socket has on disk and in socket activation.
const AGENT_SOCKET_NAME: &str = "agent";

/// Runs the daemon until it is told to stop, and returns the process exit code.
pub fn run_and_report(args: DaemonArgs) -> i32 {
    match run(args) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("dbflux-server: {error}");
            2
        }
    }
}

/// Runs the daemon. Returns only when the accept loop fails or the runtime cannot
/// be built.
pub fn run(args: DaemonArgs) -> Result<(), DaemonError> {
    let mode = match &args.dev_bind {
        Some(directory) => DaemonMode::Development {
            socket_directory: directory.clone(),
        },
        None => DaemonMode::SocketActivated,
    };

    let settings = DaemonSettings::load(&args.config, &mode)?;

    // The inherited descriptors are taken, marked close-on-exec, the unserved ones
    // closed and the activation variables cleared *now*, while this is the only
    // thread in the process: clearing the environment is unsafe once another thread
    // could read it.
    let inherited = match &mode {
        DaemonMode::SocketActivated => {
            Some(take_inherited_agent_listener().map_err(DaemonError::Socket)?)
        }
        DaemonMode::Development { .. } => None,
    };

    let runtime =
        tokio::runtime::Runtime::new().map_err(|source| DaemonError::Runtime { source })?;
    runtime.block_on(serve(settings, mode, inherited))
}

/// Serves the agent socket until the listener fails.
///
/// `inherited` is the descriptor socket activation passed in, already prepared; it
/// is `None` for a development run, which binds its own socket.
async fn serve(
    settings: DaemonSettings,
    mode: DaemonMode,
    inherited: Option<std::os::unix::net::UnixListener>,
) -> Result<(), DaemonError> {
    let daemon_uid = current_uid();
    let directory_policy = match &mode {
        // C10': the unit owns the socket directory, so only root may own it.
        DaemonMode::SocketActivated => SocketDirectoryPolicy::root_owned(),
        // A development machine has one user, which owns the directory it binds.
        DaemonMode::Development { .. } => SocketDirectoryPolicy::new([daemon_uid]),
    };

    let directory = verify_socket_directory(settings.socket_directory(), &directory_policy)?;

    let listener = match &mode {
        DaemonMode::SocketActivated => {
            let Some(inherited) = inherited else {
                return Err(DaemonError::Startup(DaemonStartupError::MissingAgentGroup));
            };
            // The unit gives the socket its group and the configuration names that
            // group, so adoption checks it against what the daemon was told instead
            // of believing the socket file (C10').
            let Some(spec) = settings.adopted_spec(daemon_uid) else {
                return Err(DaemonError::Startup(DaemonStartupError::MissingAgentGroup));
            };
            adopt_daemon_listener(inherited, &directory, &spec).await?
        }
        DaemonMode::Development { .. } => {
            log::warn!(
                "binding the agent socket in {} for development; this mode is not for production",
                settings.socket_directory().display()
            );
            bind_daemon_listener(
                &directory,
                &DaemonSocketOptions::new(AGENT_SOCKET_NAME, daemon_uid),
            )
            .await?
        }
    };

    log::info!(
        "dbflux-server daemon listening on {} for {} agent uid(s)",
        listener.socket_path().display(),
        settings.identities().len()
    );

    // Storage is opened only now that the socket is verified, so a refused
    // configuration or a foreign socket creates nothing to clean up.
    let mut state = ServerState::for_daemon(None).map_err(DaemonError::Storage)?;
    state.hooks_enabled = settings.hooks_enabled();

    let policy = PeerPolicy::from_identity_map(settings.identities());
    let limits: DaemonLimits = settings.limits().clone();
    let server = DaemonServer::new(state, limits);

    server
        .accept_peers(&listener, &policy, settings.identities())
        .await
        .map_err(DaemonError::Socket)
}

/// Why the daemon could not start or could not keep serving.
#[derive(Debug)]
#[non_exhaustive]
pub enum DaemonError {
    Startup(DaemonStartupError),
    Runtime { source: std::io::Error },
    Socket(DaemonSocketError),
    Storage(String),
}

impl From<DaemonStartupError> for DaemonError {
    fn from(error: DaemonStartupError) -> Self {
        Self::Startup(error)
    }
}

impl From<DaemonSocketError> for DaemonError {
    fn from(error: DaemonSocketError) -> Self {
        Self::Socket(error)
    }
}

impl fmt::Display for DaemonError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Startup(error) => write!(formatter, "{error}"),
            Self::Runtime { source } => {
                write!(formatter, "cannot start the daemon runtime: {source}")
            }
            Self::Socket(error) => write!(formatter, "the agent socket failed: {error}"),
            Self::Storage(message) => {
                write!(formatter, "cannot open the daemon storage: {message}")
            }
        }
    }
}

impl std::error::Error for DaemonError {}

#[cfg(test)]
mod tests;
