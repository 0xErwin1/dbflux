//! `dbflux_app` — Pure domain modules for DBFlux.
//!
//! This crate contains modules with no GPUI dependency, making them usable
//! from both the main application and external tools/servers.

pub mod access_manager;
pub mod access_write;
pub mod app_state;
pub mod auth_provider_registry;
pub mod aws_config_reflect_migration;
pub mod config_loader;
pub mod diagnostics;
pub mod headless;
pub mod history_manager_sqlite;
pub mod hook_executor;
pub mod keymap;
pub mod machine_links;
#[cfg(feature = "mcp")]
pub mod mcp_command;
pub mod metric_catalog_cache;
#[cfg(all(feature = "mcp", any(test, feature = "test-support")))]
pub mod pending_store_probe;
pub mod portability;
pub mod proxy;
pub mod remote_dashboard_cache;
pub mod rpc_services;
pub mod secret_provider_registry;
pub mod sync;
#[cfg(feature = "telemetry")]
pub mod telemetry;
pub mod updates;

pub use access_manager::AppAccessManager;
pub use app_state::{AppState, ConnectionPasswordPrompt};
#[cfg(feature = "mcp")]
pub use app_state::{DecisionClaim, SnapshotTicket};
pub use auth_provider_registry::{AuthProviderRegistry, RegistryAuthProviderWrapper};
pub use hook_executor::CompositeExecutor;
pub use metric_catalog_cache::{MetricCatalogCache, MetricsPageView};
pub use remote_dashboard_cache::RemoteDashboardCache;
pub use rpc_services::{ExternalDriverDiagnostic, ExternalDriverStage};
pub use secret_provider_registry::SecretProviderRegistry;
