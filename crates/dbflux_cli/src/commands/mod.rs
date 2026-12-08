mod headless;
#[cfg(feature = "mcp")]
mod mcp;
pub use headless::{ConnectionArgs, ExportArgs, FormatName, QueryArgs, RunArgs, StatementSource};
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

    /// Run one statement against a saved profile and print its result.
    #[command(after_help = headless::QUERY_HELP)]
    Query(QueryArgs),

    /// Run a script file against a saved profile, printing each result in order.
    #[command(after_help = headless::RUN_HELP)]
    Run(RunArgs),

    /// Run one statement and write its result to a file.
    #[command(after_help = headless::EXPORT_HELP)]
    Export(ExportArgs),
}

impl Runnable for Command {
    fn run(self) -> Dispatch {
        match self {
            #[cfg(feature = "mcp")]
            Command::Mcp(args) => args.run(),
            Command::Query(args) => Dispatch::Exit(headless::run_job_on_process(args.into_job())),
            Command::Run(args) => Dispatch::Exit(headless::run_job_on_process(args.into_job())),
            Command::Export(args) => Dispatch::Exit(headless::run_job_on_process(args.into_job())),
        }
    }
}
