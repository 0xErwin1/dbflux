//! Argument parsing for `dbflux-server`.

use clap::{Args, Parser, Subcommand};
#[cfg(feature = "mcp")]
use dbflux_cli::McpArgs;
use dbflux_cli::{Command, ExportArgs, QueryArgs, RunArgs};
use std::path::PathBuf;

/// Top-level arguments of `dbflux-server`.
///
/// The headless subcommands are `dbflux_cli`'s own, so `query`, `run`, `export`
/// and `mcp` accept exactly the arguments the desktop binary accepts; this parser
/// only gives them their names and adds the daemon and the store commands, both
/// of which need a unix system and answer with a refusal elsewhere. There is no
/// GUI arm: `--gui`,
/// a script path and an invocation with no subcommand are all usage errors,
/// because this binary never opens or focuses a window.
#[derive(Debug, Parser)]
#[command(
    name = "dbflux-server",
    version,
    about = "Run DBFlux headless commands, or the headless daemon, without the desktop application"
)]
pub struct ServerCli {
    /// The command to run.
    #[command(subcommand)]
    pub command: ServerCommand,
}

/// One invocation of `dbflux-server`.
#[derive(Debug, Subcommand)]
pub enum ServerCommand {
    /// Run the long-lived daemon that owns dbflux.db and serves agents.
    Daemon(DaemonArgs),

    /// Manage the daemon's encrypted secret store.
    #[cfg(unix)]
    Store(StoreArgs),

    /// Manage the daemon's encrypted secret store. This platform cannot run
    /// it: the passphrase prompt reads the terminal through unix termios.
    #[cfg(not(unix))]
    Store,

    /// Register, list or remove the trusted clients the daemon serves agents as.
    #[cfg(unix)]
    TrustClient(TrustClientArgs),

    /// Manage the daemon's trusted clients. This platform cannot run it: the
    /// daemon's identity checks use unix credentials.
    #[cfg(not(unix))]
    TrustClient,

    /// Run DBFlux as an MCP (Model Context Protocol) server for AI clients.
    #[cfg(feature = "mcp")]
    Mcp(McpArgs),

    /// Run one statement against a saved profile and print its result.
    Query(QueryArgs),

    /// Run a script file against a saved profile, printing each result in order.
    Run(RunArgs),

    /// Run one statement and write its result to a file.
    Export(ExportArgs),
}

impl ServerCommand {
    /// Runs the invocation and returns the process exit code.
    pub fn run(self) -> i32 {
        match self {
            #[cfg(unix)]
            Self::Daemon(arguments) => crate::daemon::run_and_report(arguments),
            #[cfg(not(unix))]
            Self::Daemon(_) => {
                eprintln!(
                    "dbflux-server daemon requires a unix system: the agent socket is a unix domain socket"
                );
                1
            }
            #[cfg(unix)]
            Self::Store(arguments) => crate::store::run_store_command(arguments.command),
            #[cfg(not(unix))]
            Self::Store => {
                eprintln!(
                    "dbflux-server store requires a unix system: the passphrase prompt reads \
                     the terminal through unix termios"
                );
                1
            }
            #[cfg(unix)]
            Self::TrustClient(arguments) => crate::trust::run(arguments.command),
            #[cfg(not(unix))]
            Self::TrustClient => {
                std::io::Write::write_all(
                    &mut std::io::stderr(),
                    b"dbflux-server trust-client requires a unix system: the daemon identifies \
                      agents by their unix credentials\n",
                )
                .ok();
                1
            }
            #[cfg(feature = "mcp")]
            Self::Mcp(arguments) => crate::run_headless(Command::Mcp(arguments)),
            Self::Query(arguments) => crate::run_headless(Command::Query(arguments)),
            Self::Run(arguments) => crate::run_headless(Command::Run(arguments)),
            Self::Export(arguments) => crate::run_headless(Command::Export(arguments)),
        }
    }

    /// The `dbflux_cli` command this invocation is, for every command the desktop
    /// binary runs too.
    ///
    /// `dbflux_cli` owns those argument shapes, which is why this enum only names
    /// them: the mapping is checked against the desktop parser in
    /// `args::tests`.
    pub fn into_headless(self) -> Option<Command> {
        match self {
            Self::Daemon(_) => None,
            #[cfg(unix)]
            Self::Store(_) => None,
            #[cfg(not(unix))]
            Self::Store => None,
            #[cfg(unix)]
            Self::TrustClient(_) => None,
            #[cfg(not(unix))]
            Self::TrustClient => None,
            #[cfg(feature = "mcp")]
            Self::Mcp(arguments) => Some(Command::Mcp(arguments)),
            Self::Query(arguments) => Some(Command::Query(arguments)),
            Self::Run(arguments) => Some(Command::Run(arguments)),
            Self::Export(arguments) => Some(Command::Export(arguments)),
        }
    }
}

/// Arguments of `dbflux-server daemon`.
#[derive(Debug, Args)]
pub struct DaemonArgs {
    /// Configuration file: the socket directory, the operator uid and the
    /// uid → client-id map the agent socket is authorized against.
    #[arg(long, value_name = "PATH", default_value = DEFAULT_DAEMON_CONFIG)]
    pub config: PathBuf,

    /// DEVELOPMENT AND TESTS ONLY — NOT FOR PRODUCTION. Bind the agent socket in
    /// DIR as the calling user instead of adopting the socket systemd passed in.
    /// The production uid separation (a root-owned socket owned by the daemon, one
    /// OS user per agent) is not in effect in this mode, and an agent running as
    /// the daemon's own user is accepted.
    #[arg(long, value_name = "DIR")]
    pub dev_bind: Option<PathBuf>,
}

/// Where the daemon reads its identity map and limits from when nothing else is
/// given.
pub const DEFAULT_DAEMON_CONFIG: &str = "/etc/dbflux/daemon.toml";

#[cfg(test)]
mod tests;

/// `dbflux-server store`: the encrypted secret store's own commands.
///
/// Unix only: the commands read their passphrase from a terminal through
/// unix termios, so the types do not exist on other platforms, where the
/// `store` subcommand answers with a refusal instead.
#[cfg(unix)]
#[derive(Debug, Args)]
pub struct StoreArgs {
    #[command(subcommand)]
    pub command: StoreCommand,
}

/// One command over the encrypted secret store. The secret itself is never an
/// argument: it is read from a terminal or from a named file descriptor.
#[cfg(unix)]
#[derive(Debug, Subcommand)]
pub enum StoreCommand {
    /// Create an empty encrypted store, asking for the passphrase on a
    /// terminal or reading it from the unit's credential.
    Init(StoreInitArgs),

    /// Add or replace one named secret, bound to the profile it belongs to.
    Set(StoreSetArgs),

    /// Remove one named secret bound to a profile: the offline revocation of
    /// a credential, for a daemon that is down or an operator without the
    /// desktop. It works while the daemon runs; the store's file lock orders
    /// the two writers.
    Remove(StoreRemoveArgs),

    /// List the entries the store holds, as profile id and name. Never a
    /// value.
    List(StoreListArgs),
}

/// Arguments of `dbflux-server store init`.
#[cfg(unix)]
#[derive(Debug, Args)]
pub struct StoreInitArgs {
    /// Path of the store file to create.
    #[arg(long, value_name = "PATH", default_value = crate::store::DEFAULT_STORE_PATH)]
    pub store: PathBuf,

    /// Read the passphrase from the unit's credential,
    /// $CREDENTIALS_DIRECTORY/dbflux-store.passphrase, instead of a terminal,
    /// and succeed without changing anything when the store already exists.
    #[arg(long)]
    pub from_credential: bool,

    /// Argon2id memory cost of the passphrase key, in MiB (1 to 1024). The cost
    /// is written into the store's header, so a store opens with the cost it was
    /// created with.
    #[arg(long, value_name = "MIB", default_value_t = DEFAULT_KDF_MEMORY_MIB)]
    pub kdf_memory_mib: u32,

    /// Argon2id passes over that memory (1 to 16).
    #[arg(long, value_name = "N", default_value_t = DEFAULT_KDF_ITERATIONS)]
    pub kdf_iterations: u32,

    /// Argon2id lanes (1 to 8).
    #[arg(long, value_name = "N", default_value_t = DEFAULT_KDF_PARALLELISM)]
    pub kdf_parallelism: u32,
}

/// The defaults of the `--kdf-*` flags: the cost `store init` has always
/// written, 64 MiB, 3 passes and 1 lane.
#[cfg(unix)]
const DEFAULT_KDF_MEMORY_MIB: u32 = 64;
#[cfg(unix)]
const DEFAULT_KDF_ITERATIONS: u32 = 3;
#[cfg(unix)]
const DEFAULT_KDF_PARALLELISM: u32 = 1;

#[cfg(unix)]
impl StoreInitArgs {
    /// The Argon2id cost the flags ask for, checked against the store's
    /// bounds before anything is prompted or written. A refusal names the
    /// flags and their ranges.
    pub fn argon2_params(&self) -> Result<crate::store::Argon2Params, crate::store::StoreError> {
        use crate::store::{Argon2Params, StoreError};

        let flag_ranges = format!(
            "--kdf-memory-mib 1..={}, --kdf-iterations 1..={}, --kdf-parallelism 1..={}",
            Argon2Params::MAX_MEMORY_KIB / 1024,
            Argon2Params::MAX_TIME_COST,
            Argon2Params::MAX_PARALLELISM
        );
        let refused = |reason: String| StoreError::UnsupportedParameters {
            reason: format!("{reason}; the accepted values are {flag_ranges}"),
        };

        let max_memory_mib = Argon2Params::MAX_MEMORY_KIB / 1024;
        if self.kdf_memory_mib == 0 || self.kdf_memory_mib > max_memory_mib {
            return Err(refused(format!(
                "memory cost {} MiB is outside 1..={max_memory_mib}",
                self.kdf_memory_mib
            )));
        }
        let memory_kib = self.kdf_memory_mib * 1024;
        let params = Argon2Params::new(memory_kib, self.kdf_iterations, self.kdf_parallelism);
        match params.validate() {
            Ok(()) => Ok(params),
            Err(StoreError::UnsupportedParameters { reason }) => Err(refused(reason)),
            Err(other) => Err(other),
        }
    }
}

/// Arguments of `dbflux-server store set`.
#[cfg(unix)]
#[derive(Debug, Args)]
pub struct StoreSetArgs {
    /// Name of the secret entry.
    pub name: String,

    /// The profile id the entry is bound to; an entry moved to another profile
    /// does not open.
    #[arg(long, value_name = "ID")]
    pub profile: String,

    /// Read the secret from file descriptor FD instead of the terminal.
    #[arg(long, value_name = "FD")]
    pub fd: Option<i32>,

    /// Path of the store file.
    #[arg(long, value_name = "PATH", default_value = crate::store::DEFAULT_STORE_PATH)]
    pub store: PathBuf,
}

/// Arguments of `dbflux-server store remove`.
#[cfg(unix)]
#[derive(Debug, Args)]
pub struct StoreRemoveArgs {
    /// Name of the secret entry to remove.
    pub name: String,

    /// The profile id the entry is bound to.
    #[arg(long, value_name = "ID")]
    pub profile: String,

    /// Path of the store file.
    #[arg(long, value_name = "PATH", default_value = crate::store::DEFAULT_STORE_PATH)]
    pub store: PathBuf,
}

/// Arguments of `dbflux-server store list`.
#[cfg(unix)]
#[derive(Debug, Args)]
pub struct StoreListArgs {
    /// Only the entries bound to this profile id.
    #[arg(long, value_name = "ID")]
    pub profile: Option<String>,

    /// Path of the store file.
    #[arg(long, value_name = "PATH", default_value = crate::store::DEFAULT_STORE_PATH)]
    pub store: PathBuf,
}

/// `dbflux-server trust-client`: the trusted clients in the daemon's `dbflux.db`.
///
/// Run it as the `dbflux` user. The daemon serves an agent only when the client
/// id its uid maps to is registered here (C2').
#[cfg(unix)]
#[derive(Debug, Args)]
pub struct TrustClientArgs {
    #[command(subcommand)]
    pub command: TrustClientCommand,
}

/// One command over the trusted clients.
#[cfg(unix)]
#[derive(Debug, Subcommand)]
pub enum TrustClientCommand {
    /// Register a client id as a trusted client, or update its name.
    Add(TrustClientAddArgs),

    /// List the trusted clients: client id, active or inactive, and name.
    List,

    /// Remove a trusted client.
    Remove(TrustClientRemoveArgs),
}

/// Arguments of `dbflux-server trust-client add`.
#[cfg(unix)]
#[derive(Debug, Args)]
pub struct TrustClientAddArgs {
    /// The client id the daemon derives for the agent: the `client_id` of its
    /// `[[agents]]` entry in daemon.toml.
    pub client_id: String,

    /// A display name; defaults to the client id.
    #[arg(long, value_name = "NAME")]
    pub name: Option<String>,
}

/// Arguments of `dbflux-server trust-client remove`.
#[cfg(unix)]
#[derive(Debug, Args)]
pub struct TrustClientRemoveArgs {
    /// The client id to remove.
    pub client_id: String,
}
