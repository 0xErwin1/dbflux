mod app_control;
pub mod approvals_watch;
pub mod connection_cache;
#[cfg(unix)]
pub mod daemon;
mod error_messages;
mod execution;
pub mod governance;
mod handlers;
mod helper;
pub mod remote;
pub mod server;
pub mod state;
#[cfg(feature = "telemetry")]
mod telemetry_usage;
pub mod tools;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use dbflux_core::DbDriver;

use rmcp::{ServiceExt, transport::stdio};

use crate::remote::RemoteConnections;
use crate::server::DbFluxServer;
use crate::state::ServerState;

#[cfg(test)]
mod tests;

/// The stdio server's default log filter. rmcp's own per-request frames are
/// logged at the debug level of the `rmcp::service` target and quote the full
/// request and result payloads, so that target is capped at `warn` while every
/// other diagnostic keeps its level. Its transport logs a frame it cannot parse,
/// whole, at the debug level too, so that target is capped the same way.
const STDIO_LOG_FILTER: &str = "debug,hyper=warn,rmcp::service=warn,rmcp::transport::async_rw=warn";

#[derive(Debug, Clone)]
pub struct McpServerArgs {
    pub client_id: String,
    pub config_dir: Option<PathBuf>,
}

/// Serves `drivers`, keyed by driver id, on stdio. The caller owns the list of
/// built-in drivers (`dbflux_app`), so there is only one. `remote_connections`
/// adds the connections of linked machines.
pub async fn run_mcp_server(
    args: McpServerArgs,
    drivers: HashMap<String, Arc<dyn DbDriver>>,
    remote_connections: Option<Arc<dyn RemoteConnections>>,
) -> anyhow::Result<()> {
    use dbflux_core::observability::tracing_bridge::{BridgeConfig, FmtWriter, init_tracing};

    let log_path = resolve_mcp_log_path();
    let fmt_writer = FmtWriter::NonBlockingFile(log_path);

    let bridge_config = BridgeConfig {
        include_audit_layer: true,
        fmt_writer,
        env_filter_default: STDIO_LOG_FILTER,
        ..BridgeConfig::default()
    };

    let bridge_handle = match init_tracing(bridge_config) {
        Ok(h) => Some(h),
        Err(err) => {
            eprintln!("dbflux-mcp-server: failed to initialize tracing: {err}");
            None
        }
    };

    log::info!("dbflux-mcp-server starting, client_id={}", args.client_id);

    let state = ServerState::new(args.client_id.clone(), args.config_dir, drivers)
        .map_err(|e| anyhow::anyhow!("Failed to initialize MCP server: {}", e))?;

    // Install the audit sink into the bridge so tracing events are routed
    // to the audit database.  The clone shares the underlying SQLite
    // connection with the service held by McpRuntime.
    if let Some(ref handle) = bridge_handle {
        let audit_clone = state.runtime.read().await.audit_service().clone();
        if let Err(err) = handle.install_sink(Arc::new(audit_clone)) {
            log::warn!("Failed to install audit bridge sink: {err}");
        }
    }

    log::info!("dbflux-mcp-server initialized");

    let shutdown_state = state.clone();
    let server = match remote_connections {
        Some(connections) => DbFluxServer::new(state).with_remote_connections(connections),
        None => DbFluxServer::new(state),
    };

    let service = server.serve(stdio()).await?;

    log::info!("dbflux-mcp-server ready");

    let service_result = service.waiting().await;

    if let Err(error) = DbFluxServer::disconnect_all(shutdown_state).await {
        eprintln!("dbflux-mcp-server: failed to drain connections on shutdown: {error}");
    }

    log::info!("dbflux-mcp-server shutting down");

    if let Some(handle) = bridge_handle {
        use dbflux_core::observability::tracing_bridge::ShutdownError;
        match handle.shutdown() {
            Ok(()) => {}
            Err(ShutdownError::DrainTimeout {
                remaining_in_flight,
            }) => {
                eprintln!(
                    "dbflux-mcp-server: audit bridge shutdown timed out, dropped {} in-flight events",
                    remaining_in_flight
                );
            }
            Err(ShutdownError::JoinPanic) => {
                eprintln!("dbflux-mcp-server: audit bridge drain thread panicked during shutdown");
            }
        }
    }

    service_result?;
    Ok(())
}

fn resolve_mcp_log_path() -> PathBuf {
    if let Ok(data_dir) = dbflux_storage::paths::data_dir() {
        let logs_dir = data_dir.join("logs");
        return logs_dir.join("dbflux_mcp.log");
    }
    std::env::temp_dir().join("dbflux_mcp.log")
}
