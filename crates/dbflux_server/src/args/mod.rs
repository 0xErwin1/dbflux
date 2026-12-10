//! Argument parsing for `dbflux-server`.

use clap::Parser;
use dbflux_cli::Command;

/// Top-level arguments of `dbflux-server`.
///
/// The subcommands are `dbflux_cli`'s own, so `query`, `run`, `export` and `mcp`
/// accept exactly the arguments the desktop binary accepts. There is no GUI arm:
/// `--gui`, a script path and an invocation with no subcommand are all usage
/// errors, because this binary never opens or focuses a window.
#[derive(Debug, Parser)]
#[command(
    name = "dbflux-server",
    version,
    about = "Run DBFlux headless commands without the desktop application"
)]
pub struct ServerCli {
    /// The command to run.
    #[command(subcommand)]
    pub command: Command,
}

#[cfg(test)]
mod tests;
