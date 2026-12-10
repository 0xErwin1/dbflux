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
/// only gives them their names and adds the daemon. There is no GUI arm: `--gui`,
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
