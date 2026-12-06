use clap::{Args, Subcommand};
use std::path::PathBuf;

use crate::interface::{Dispatch, Runnable};
use dbflux_app::mcp_command::{run_approvals_command, run_mcp_command};

/// Options for `dbflux mcp`.
#[derive(Debug, Args)]
#[command(subcommand_negates_reqs = true, args_conflicts_with_subcommands = true)]
pub struct McpArgs {
    /// Identifier for this AI client; must match a trusted client in MCP settings.
    #[arg(long, required = true)]
    pub client_id: Option<String>,

    /// Override config directory (default: ~/.local/share/dbflux).
    #[arg(long)]
    pub config_dir: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Option<McpCommand>,
}

/// Subcommands of `dbflux mcp`.
#[derive(Debug, Subcommand)]
pub enum McpCommand {
    /// Watch the shared approval queue (see `dbflux mcp approvals watch --help`).
    #[command(disable_help_flag = true)]
    Approvals {
        /// Arguments passed to the approvals command, starting with `watch`.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

impl Runnable for McpArgs {
    fn run(self) -> Dispatch {
        match (self.command, self.client_id) {
            (Some(McpCommand::Approvals { args }), _) => {
                Dispatch::Exit(run_approvals_command(&args))
            }
            (None, Some(client_id)) => Dispatch::Exit(run_mcp_command(client_id, self.config_dir)),
            (None, None) => {
                eprintln!("error: --client-id is required");
                Dispatch::Exit(2)
            }
        }
    }
}

pub(super) const MCP_SECURITY_NOTICE: &str = "\
Example:
  dbflux mcp --client-id claude-desktop

Security notice:
  Authentication is process-identity only. --client-id is a shared identifier,
  not a cryptographic credential. Any local process that knows the client ID
  can connect. Do not expose this server beyond localhost without an additional
  authentication layer (P3 roadmap item).";
