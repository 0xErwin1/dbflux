//! Command-line surface of the `dbflux` binary.
//!
//! Owns argument parsing and every command that does not need a window.
//! Launching the GUI is left to the binary through [`Dispatch::RunGui`],
//! which keeps gpui out of this crate.

mod commands;
mod interface;
mod launcher;

pub use commands::{
    Command, ConnectionArgs, ExportArgs, FormatName, QueryArgs, RunArgs, StatementSource,
};
#[cfg(feature = "mcp")]
pub use commands::{McpArgs, McpCommand};
pub use interface::{Dispatch, Runnable};

pub use clap::Parser;
use std::path::PathBuf;

/// Top-level arguments. With no subcommand, each `PATH` opens a script in the
/// running instance, and no arguments at all focus it (or start the GUI).
#[derive(Debug, Parser)]
#[command(
    name = "dbflux",
    version,
    about,
    args_conflicts_with_subcommands = true
)]
pub struct Cli {
    /// Internal: run the GUI in this process (used when spawning).
    #[arg(long, hide = true)]
    pub gui: bool,

    /// Scripts to open in the running instance. An instance that does not
    /// answer within 5 seconds is reported as unresponsive and left running.
    #[arg(value_name = "PATH")]
    pub paths: Vec<PathBuf>,

    #[command(subcommand)]
    pub command: Option<Command>,
}

impl Cli {
    /// Runs the selected action. Precedence: subcommand, `--gui`, `PATH`s,
    /// then focus-or-start.
    pub fn run(self) -> Dispatch {
        if let Some(command) = self.command {
            return command.run();
        }

        if self.gui {
            return Dispatch::RunGui;
        }

        if !self.paths.is_empty() {
            return Dispatch::Exit(launcher::open_or_spawn(&self.paths));
        }

        launcher::focus_or_start()
    }
}
