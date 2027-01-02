use std::path::PathBuf;

/// Runs the MCP server on stdio until the client disconnects; returns the exit code.
pub fn run_mcp_command(client_id: String, config_dir: Option<PathBuf>) -> i32 {
    let mcp_args = dbflux_mcp_server::McpServerArgs {
        client_id,
        config_dir,
    };
    let drivers = crate::AppState::build_builtin_drivers();

    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("Failed to create tokio runtime: {}", e);
            return 1;
        }
    };

    match rt.block_on(dbflux_mcp_server::run_mcp_server(mcp_args, drivers, None)) {
        Ok(_) => 0,
        Err(e) => {
            eprintln!("MCP server error: {}", e);
            1
        }
    }
}

/// Runs `dbflux mcp approvals <args>`; `args` are the words after `approvals`.
pub fn run_approvals_command(args: &[String]) -> i32 {
    dbflux_mcp_server::approvals_watch::run_approvals_command(args)
}
