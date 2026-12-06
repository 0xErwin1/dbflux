#[cfg(feature = "mcp")]
mod mcp;
#[cfg(feature = "mcp")]
pub use mcp::{McpArgs, McpCommand};

use clap::Subcommand;

use super::interface::{Dispatch, Runnable};

/// Subcommands that run without opening a window.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run DBFlux as an MCP (Model Context Protocol) server for AI clients.
    #[cfg(feature = "mcp")]
    #[command(after_help = mcp::MCP_SECURITY_NOTICE)]
    Mcp(McpArgs),
}

impl Runnable for Command {
    fn run(self) -> Dispatch {
        match self {
            #[cfg(feature = "mcp")]
            Command::Mcp(args) => args.run(),
        }
    }
}
