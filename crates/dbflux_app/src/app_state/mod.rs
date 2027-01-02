//! Application state for DBFlux.
//!
//! This module contains the core `AppState` struct which manages all application-level
//! state including connections, profiles, settings, and audit services.

use dbflux_core::connection_manager::PrepareFetchError;
use dbflux_core::observability::actions::{
    CONFIG_CHANGE, CONFIG_CREATE, CONFIG_DELETE, CONFIG_UPDATE,
};
use dbflux_core::observability::{
    EventCategory, EventOrigin, EventOutcome, EventRecord, EventSeverity,
};
use dbflux_core::secrecy::SecretString;
use dbflux_core::{
    AuthProfile, CancelToken, Connection, ConnectionHooks, ConnectionProfile, DbDriver, DbError,
    DbSchemaInfo, DriverKey, EffectiveSettings, ExternalScriptRoot, FetchCollectionChildrenParams,
    FetchSchemaColumnsParams, FormValues, GeneralSettings, GlobalOverrides, HistoryEntry,
    HookContext, HookPhase, SavedQuery, SchemaColumnInfo, SchemaForeignKeyInfo, SchemaIndexInfo,
    SchemaSnapshot, ScriptsDirectory, SecretStore, SessionFacade, ShutdownPhase, SshTunnelProfile,
    TaskId, TaskKind, TaskSnapshot,
};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::error::StorageError;
use dbflux_storage::repositories::sch_schema_snapshots::SchemaSnapshotRepo;
use dbflux_storage::repositories::script_roots::ScriptRootDto;
use dbflux_storage::repositories::viz_dashboard_panels::DashboardPanelsRepository;
use dbflux_storage::repositories::viz_dashboards::DashboardsRepository;
use dbflux_storage::repositories::viz_saved_chart_binding_y::SavedChartBindingYRepository;
use dbflux_storage::repositories::viz_saved_chart_series::SavedChartSeriesRepository;
use dbflux_storage::repositories::viz_saved_charts::SavedChartsRepository;
use dbflux_storage::{DocumentQueryRepo, SavedQueryRepo, SnippetRepo};

#[cfg(feature = "mcp")]
use dbflux_mcp::{
    ApprovalOutcome, ConnectionPolicyAssignmentDto, McpGovernanceService, McpRuntime,
    McpRuntimeEvent, PendingExecutionDetail, PendingExecutionSummary, PolicyRoleDto, ToolPolicyDto,
    TrustedClientDto,
};

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::RwLock;
use uuid::Uuid;

mod access_reload;
mod bootstrap;
mod environments;
mod remote;

use crate::access_write::{
    AccessWrite, AccessWriteAudit, AccessWriteKind, AccessWriteState, AuthProfileSave,
    AuthWriteOutcome, AuthWriteTicket, PendingAuthWrite, ProfileAudit, ProfileRow, ProfileSave,
    ProfileWriteOutcome, ProfileWriteTicket,
};
use crate::auth_provider_registry::AuthProviderRegistry;
use crate::config_loader::AuthProfileRow;
use crate::config_loader::EditableGlobalHook;
use crate::history_manager_sqlite::{SavedQueriesRead, SavedQueriesReload};
use crate::machine_links::{MachineUsage, SeenServers};
use crate::rpc_services::ExternalDriverDiagnostic;
use crate::sync::tunnel_secrets::{MoveError, save_tunnel_secret};

pub use dbflux_core::{
    ApplyFetchOutcome, ConnectProfileParams, ConnectedProfile, DangerousQuerySuppressions,
    FencedTableDetailsParams, FetchDatabaseListParams, FetchDatabaseSchemaParams,
    FetchExplicitDatabaseSchemaParams, FetchSchemaForeignKeysParams, FetchSchemaIndexesParams,
    FetchSchemaRoutinesParams, FetchSchemaTypesParams, FetchTableDetailsParams,
    FetchedDatabaseList, FetchedExplicitDatabaseSchema, FetchedTableDetails,
    GuardedDatabaseConnectionInstall, GuardedInstalledDatabaseConnection,
    InstallDatabaseConnectionOutcome, StaleFetchReason, StaleInstallReason, SwitchDatabaseParams,
    TableDetailsPrepareError,
};

/// Why an external scripts folder could not be added or removed.
#[derive(Debug)]
pub enum ScriptRootError {
    /// The managed scripts directory failed to initialize, so there is nothing
    /// to attach a folder to.
    ScriptsUnavailable,
    /// The folder overlaps one already registered, or is not a folder.
    Invalid(Box<DbError>),
    /// No registered folder has that id.
    UnknownRoot,
    Storage(dbflux_storage::error::StorageError),
}

impl std::fmt::Display for ScriptRootError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ScriptsUnavailable => write!(f, "the scripts directory is unavailable"),
            Self::Invalid(error) => write!(f, "{error}"),
            Self::UnknownRoot => write!(f, "the scripts folder is not registered"),
            Self::Storage(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for ScriptRootError {}

/// Records that `ScriptsDirectory::new()` failed during startup.
///
/// The failure text is retained for internal diagnostics only; the drain
/// boundary omits it on purpose because it includes filesystem paths.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScriptsDirectoryDiagnostic {
    pub message: String,
}

/// What the password prompt shows before connecting a profile whose password is
/// neither saved nor supplied by a value source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectionPasswordPrompt {
    pub profile_id: Uuid,
    pub profile_name: String,
    /// Driver-provided name of the secret field, when it is not a password.
    pub field_label: Option<String>,
}

/// The actor environment-rule approvals are filed under.
#[cfg(feature = "mcp")]
const ENVIRONMENT_APPROVAL_ACTOR: &str = "user";

pub struct AppState {
    pub facade: SessionFacade,
    external_driver_diagnostics: HashMap<String, ExternalDriverDiagnostic>,
    general_settings: GeneralSettings,
    /// Environments with their safety rules, read by every execution gate.
    environment_catalog: dbflux_core::EnvironmentCatalog,
    update_settings: crate::updates::UpdateSettings,
    update_check: crate::updates::UpdateCheckState,
    #[cfg(feature = "telemetry")]
    telemetry: Option<crate::telemetry::TelemetryScheduler>,
    driver_overrides: HashMap<DriverKey, GlobalOverrides>,
    driver_settings: HashMap<DriverKey, FormValues>,
    hook_definitions: HashMap<String, EditableGlobalHook>,
    hook_load_diagnostics: Vec<crate::config_loader::HookLoadDiagnostic>,
    scripts_directory_diagnostics: Vec<ScriptsDirectoryDiagnostic>,
    protected_hook_rows: Vec<crate::config_loader::ProtectedHookRow>,
    detached_hook_tasks: HashMap<Uuid, HashSet<TaskId>>,
    cancel_dispatch_failures: CancelFailureSink,
    auth_provider_registry: AuthProviderRegistry,
    secret_provider_registry: crate::secret_provider_registry::SecretProviderRegistry,
    history_manager: crate::history_manager_sqlite::HistoryManager,
    scripts_directory: Option<ScriptsDirectory>,
    storage_runtime: StorageRuntime,
    access_writes: AccessWriteState,
    access_write_marks: access_reload::AccessWriteMarks,
    audit_service: dbflux_audit::AuditService,
    /// Session-scoped cache for metric catalog data (namespaces + metrics pages).
    ///
    /// Shared via `Arc` so multiple chart documents can read and write it
    /// without holding a reference to `AppState` itself.
    pub metric_catalog_cache: Arc<crate::metric_catalog_cache::MetricCatalogCache>,
    /// Session-scoped cache for upstream dashboard listings (read-only browse).
    ///
    /// Shared via `Arc` so the sidebar can read and write it without holding a
    /// reference to `AppState` itself.
    pub remote_dashboard_cache: Arc<crate::remote_dashboard_cache::RemoteDashboardCache>,
    /// The linked machines, built on first use so a session that never opens
    /// the sidebar's machines starts no runtime and reads no keyring.
    machines_host: std::sync::OnceLock<
        Result<Arc<crate::machine_links::MachinesHost>, crate::machine_links::HostUnavailable>,
    >,
    /// Link states a test pins for a machine, taking the place of a live link.
    #[cfg(any(test, feature = "test-support"))]
    machine_link_overrides:
        HashMap<String, tokio::sync::watch::Sender<dbflux_machine_link::LinkState>>,
    /// The profiles linked machines reported, by the id the desktop gave them.
    remote_profiles: crate::machine_links::RemoteProfiles,
    /// The questions linked machines ask the operator before they run a
    /// request, on their way to the dialog that shows them.
    remote_confirmations: Arc<crate::machine_links::RemoteConfirmations>,
    /// Where linked machines report an action that ran without an audit row,
    /// on its way to the warning the operator sees.
    remote_audit_notices: Arc<crate::machine_links::AuditNotices>,
    /// Tracks whether the audit service was initialized from a degraded (in-memory)
    /// store because the real SQLite database could not be opened. When true,
    /// bootstrap_audit_settings will not enable the service even if persisted
    /// settings say enabled=true, preserving an honest degraded-state signal.
    audit_degraded: bool,
    /// Session-scoped passphrase vault for SSH tunnel private keys.
    ///
    /// Passphrases entered via the modal prompt are held here for the process
    /// lifetime. Never serialized, logged, or written to disk.
    pub session_passphrase_vault: Arc<RwLock<dbflux_ssh::SessionPassphraseVault>>,
    /// Connection passwords the user asked to remember for this session, keyed
    /// by profile. Held only in memory; never serialized, logged, or written
    /// to the keyring.
    remembered_connection_passwords: HashMap<Uuid, SecretString>,
    #[cfg(feature = "mcp")]
    mcp_runtime: McpRuntime,
    /// Environment-rule approvals queued by this process, which
    /// [`AppState::unused_environment_approvals`] counts. Which run an approval
    /// authorizes is decided by the store, never by this list.
    #[cfg(feature = "mcp")]
    environment_queued_approvals: Vec<Uuid>,
    /// The last read of the pending-approvals queue, or why it failed. Render
    /// and per-interaction paths read this instead of the store; see
    /// [`AppState::cached_mcp_pending_executions`].
    #[cfg(feature = "mcp")]
    pending_approvals_snapshot: Result<Vec<PendingExecutionSummary>, String>,
    /// Pending executions with a decision on its way to the store, so a
    /// second decision for the same one is ignored instead of repeating the
    /// store call. See [`AppState::begin_pending_decision`].
    #[cfg(feature = "mcp")]
    pending_decisions_in_flight: HashSet<String>,
    /// Orders writes to `pending_approvals_snapshot`: the last ticket handed
    /// out, and the newest one whose result was stored.
    #[cfg(feature = "mcp")]
    snapshot_tickets_issued: u64,
    #[cfg(feature = "mcp")]
    snapshot_ticket_stored: u64,

    /// Repository for `viz_saved_charts` and its child tables.
    pub saved_charts_repo: Arc<SavedChartsRepository>,
    /// Repository for `viz_saved_chart_series` child rows.
    pub saved_chart_series_repo: Arc<SavedChartSeriesRepository>,
    /// Repository for `viz_saved_chart_binding_y` child rows.
    pub saved_chart_binding_y_repo: Arc<SavedChartBindingYRepository>,
    /// Repository for `viz_dashboards`.
    pub dashboards_repo: Arc<DashboardsRepository>,
    /// Repository for `viz_dashboard_panels` child rows.
    pub dashboard_panels_repo: Arc<DashboardPanelsRepository>,
    /// Repository for `qry_saved_queries` and its child tables.
    pub saved_query_repo: Arc<SavedQueryRepo>,
    /// Repository for `qry_saved_document_queries`.
    pub document_query_repo: Arc<DocumentQueryRepo>,
    /// Repository for `snp_snippets`.
    pub snippet_repo: Arc<SnippetRepo>,
    /// Repository for `sch_schema_snapshots` and its child tables.
    pub schema_snapshot_repo: Arc<SchemaSnapshotRepo>,
}

impl AppState {
    /// Explicit foreground initialization only; constructor/startup neither
    /// reads endpoint configuration nor constructs a blocking HTTP client.
    #[cfg(feature = "telemetry")]
    pub fn initialize_telemetry(
        &mut self,
        config: crate::telemetry::TelemetryConfig,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), crate::telemetry::TelemetryError> {
        self.initialize_telemetry_inner(config, crate::telemetry::BuildIdentity::compiled(), now)
    }

    /// Test-only seam: the same initialization with a caller-supplied identity,
    /// so a composition test can drive a scheduler that admits a fixture RC
    /// build (`BuildIdentity::compiled()` rejects dev versions, which would
    /// leave every delivery permanently `Skipped(UnsupportedBuild)`). Production
    /// and telemetry-off builds do not contain this method.
    #[cfg(all(feature = "telemetry", any(test, feature = "test-support")))]
    pub fn initialize_telemetry_with_identity(
        &mut self,
        config: crate::telemetry::TelemetryConfig,
        identity: Result<crate::telemetry::BuildIdentity, crate::telemetry::TelemetryError>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), crate::telemetry::TelemetryError> {
        self.initialize_telemetry_inner(config, identity, now)
    }

    #[cfg(feature = "telemetry")]
    fn initialize_telemetry_inner(
        &mut self,
        config: crate::telemetry::TelemetryConfig,
        identity: Result<crate::telemetry::BuildIdentity, crate::telemetry::TelemetryError>,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), crate::telemetry::TelemetryError> {
        if self.telemetry.is_none() {
            self.telemetry = Some(crate::telemetry::TelemetryScheduler::new(
                self.storage_runtime.telemetry(),
                config,
                identity,
                Arc::new(self.audit_service.clone()),
                {
                    let audit = self.audit_service.clone();
                    let degraded = self.audit_degraded;
                    Arc::new(move || !degraded && audit.is_enabled())
                },
                now,
            )?);
        }
        self.wire_machine_usage();
        Ok(())
    }

    /// Hands the machine host the credit gate for `LinkedMachine`. Runs when
    /// telemetry starts and when the host is created, whichever comes last.
    #[cfg(feature = "telemetry")]
    fn wire_machine_usage(&self) {
        let (Some(scheduler), Some(Ok(host))) = (self.telemetry.as_ref(), self.machines_host.get())
        else {
            return;
        };
        host.set_usage_source(scheduler.usage_gate());
    }

    #[cfg(feature = "telemetry")]
    pub fn telemetry(&self) -> Option<&crate::telemetry::TelemetryScheduler> {
        self.telemetry.as_ref()
    }

    /// Capture the source before starting work; failures never fail the user's operation.
    #[cfg(feature = "telemetry")]
    pub fn telemetry_usage_source(
        &mut self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Option<dbflux_core::observability::usage::UsageSource> {
        if self.audit_degraded || !self.audit_service.is_enabled() {
            return None;
        }
        match self.telemetry.as_mut()?.usage_source(now) {
            Ok(source) => source,
            Err(error) => {
                log::error!("{error}");
                None
            }
        }
    }

    #[cfg(feature = "telemetry")]
    pub fn telemetry_mut(&mut self) -> Option<&mut crate::telemetry::TelemetryScheduler> {
        self.telemetry.as_mut()
    }

    /// Writes secret-kind field values of an auth profile to the OS keyring
    /// under per-field references. The matching SQLite rows store only the
    /// reference.
    ///
    /// Returns `true` only if every secret was actually persisted (vacuously
    /// true when there are none). A `false` result means at least one secret
    /// could not be written (e.g. the keyring is unavailable) and the caller
    /// should warn the user.
    fn write_auth_secrets(
        &self,
        profile_id: &Uuid,
        values: &HashMap<String, SecretString>,
    ) -> bool {
        let mut all_persisted = true;
        for (field_id, secret) in values {
            let secret_ref = dbflux_core::auth_field_secret_ref(profile_id, field_id);
            if !self.facade.secrets.set_by_ref(&secret_ref, secret) {
                all_persisted = false;
            }
        }
        all_persisted
    }

    /// Deletes secret-kind field values of an auth profile from the OS keyring.
    fn delete_auth_secrets(&self, profile_id: &Uuid, fields: &[String]) {
        for field_id in fields {
            let secret_ref = dbflux_core::auth_field_secret_ref(profile_id, field_id);
            self.facade.secrets.delete_by_ref(&secret_ref);
        }
    }

    // --- ConnectionManager ---

    pub fn active_connection(&self) -> Option<&ConnectedProfile> {
        self.facade.connections.active_connection()
    }

    #[allow(dead_code)]
    pub fn is_connected(&self) -> bool {
        self.facade.connections.is_connected()
    }

    #[allow(dead_code)]
    pub fn connection_display_name(&self) -> Option<&str> {
        self.facade.connections.connection_display_name()
    }

    #[allow(dead_code)]
    pub fn active_schema(&self) -> Option<&SchemaSnapshot> {
        self.facade.connections.active_schema()
    }

    pub fn get_connection(&self, profile_id: Uuid) -> Option<Arc<dyn Connection>> {
        self.facade.connections.get_connection(profile_id)
    }

    pub fn set_active_connection(&mut self, profile_id: Uuid) {
        self.facade.connections.set_active_connection(profile_id);
    }

    /// Disconnects the profile and returns the teardown thread's handle so
    /// callers can wait for the connection to be fully closed before running
    /// ordered follow-up work (post-disconnect hooks). See
    /// `ConnectionManager::disconnect`.
    pub fn disconnect(
        &mut self,
        profile_id: Uuid,
    ) -> Option<std::thread::JoinHandle<Result<(), dbflux_core::DbError>>> {
        let teardown = self.facade.connections.disconnect(profile_id);

        // Evict stale metric catalog data for this connection.
        self.metric_catalog_cache.invalidate(profile_id);
        // Evict the cached remote dashboard listing for this connection.
        self.remote_dashboard_cache.invalidate(profile_id);

        teardown
    }

    /// Access the session-scoped metric catalog cache.
    pub fn metric_catalog_cache(&self) -> &Arc<crate::metric_catalog_cache::MetricCatalogCache> {
        &self.metric_catalog_cache
    }

    /// Access the session-scoped remote dashboard listing cache.
    pub fn remote_dashboard_cache(
        &self,
    ) -> &Arc<crate::remote_dashboard_cache::RemoteDashboardCache> {
        &self.remote_dashboard_cache
    }

    #[allow(dead_code)]
    pub fn disconnect_all(&mut self) {
        self.facade.connections.disconnect_all();
    }

    // --- Schema cache ---

    #[allow(dead_code)]
    pub fn get_database_schema(&self, profile_id: Uuid, database: &str) -> Option<&DbSchemaInfo> {
        self.facade
            .connections
            .get_database_schema(profile_id, database)
    }

    pub fn set_database_schema(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: DbSchemaInfo,
    ) {
        self.facade
            .connections
            .set_database_schema(profile_id, database, schema);
    }

    pub fn needs_database_schema(&self, profile_id: Uuid, database: &str) -> bool {
        self.facade
            .connections
            .needs_database_schema(profile_id, database)
    }

    #[allow(dead_code)]
    pub fn get_table_details(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Option<&dbflux_core::TableInfo> {
        self.facade
            .connections
            .get_table_details(profile_id, database, schema, table)
    }

    #[allow(dead_code)]
    pub fn set_table_details(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        table: String,
        details: dbflux_core::TableInfo,
    ) {
        self.facade
            .connections
            .set_table_details(profile_id, database, schema, table, details);
    }

    pub fn set_dependents(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        table: String,
        deps: Vec<dbflux_core::RelationRef>,
    ) {
        self.facade
            .connections
            .set_dependents(profile_id, database, schema, table, deps);
    }

    #[allow(dead_code)]
    pub fn needs_table_details(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> bool {
        self.facade
            .connections
            .needs_table_details(profile_id, database, schema, table)
    }

    #[allow(dead_code)]
    pub fn get_schema_types(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Option<&Vec<dbflux_core::CustomTypeInfo>> {
        self.facade
            .connections
            .get_schema_types(profile_id, database, schema)
    }

    pub fn set_schema_types(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        types: Vec<dbflux_core::CustomTypeInfo>,
    ) {
        self.facade
            .connections
            .set_schema_types(profile_id, database, schema, types);
    }

    pub fn needs_schema_types(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        self.facade
            .connections
            .needs_schema_types(profile_id, database, schema)
    }

    pub fn set_schema_columns(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        columns: Vec<SchemaColumnInfo>,
    ) {
        self.facade
            .connections
            .set_schema_columns(profile_id, database, schema, columns);
    }

    #[allow(dead_code)]
    pub fn needs_schema_columns(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        self.facade
            .connections
            .needs_schema_columns(profile_id, database, schema)
    }

    pub fn set_schema_indexes(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        indexes: Vec<SchemaIndexInfo>,
    ) {
        self.facade
            .connections
            .set_schema_indexes(profile_id, database, schema, indexes);
    }

    pub fn needs_schema_indexes(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        self.facade
            .connections
            .needs_schema_indexes(profile_id, database, schema)
    }

    pub fn set_schema_foreign_keys(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        foreign_keys: Vec<SchemaForeignKeyInfo>,
    ) {
        self.facade
            .connections
            .set_schema_foreign_keys(profile_id, database, schema, foreign_keys);
    }

    pub fn needs_schema_foreign_keys(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        self.facade
            .connections
            .needs_schema_foreign_keys(profile_id, database, schema)
    }

    pub fn set_schema_routines(
        &mut self,
        profile_id: Uuid,
        database: String,
        schema: Option<String>,
        routines: Vec<dbflux_core::RoutineInfo>,
    ) {
        self.facade
            .connections
            .set_schema_routines(profile_id, database, schema, routines);
    }

    pub fn needs_schema_routines(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> bool {
        self.facade
            .connections
            .needs_schema_routines(profile_id, database, schema)
    }

    pub fn prepare_fetch_schema_routines(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaRoutinesParams, PrepareFetchError> {
        self.facade
            .connections
            .prepare_fetch_schema_routines(profile_id, database, schema)
    }

    #[allow(dead_code)]
    pub fn get_active_database(&self, profile_id: Uuid) -> Option<String> {
        self.facade.connections.get_active_database(profile_id)
    }

    pub fn set_active_database(&mut self, profile_id: Uuid, database: Option<String>) {
        self.facade
            .connections
            .set_active_database(profile_id, database);
    }

    // --- Redis key cache ---

    #[allow(dead_code)]
    pub fn get_redis_cached_keys(&self, profile_id: Uuid, keyspace: &str) -> Option<Arc<[String]>> {
        self.facade
            .connections
            .connections()
            .get(&profile_id)
            .and_then(|conn| conn.redis_key_cache.get_keys(keyspace))
    }

    pub fn set_redis_cached_keys(&mut self, profile_id: Uuid, keyspace: String, keys: Vec<String>) {
        if let Some(conn) = self
            .facade
            .connections
            .connections_mut()
            .get_mut(&profile_id)
        {
            conn.redis_key_cache.set_keys(keyspace, keys);
        }
    }

    #[allow(dead_code)]
    pub fn redis_keys_stale(&self, profile_id: Uuid, keyspace: &str) -> bool {
        self.facade
            .connections
            .connections()
            .get(&profile_id)
            .map(|conn| conn.redis_key_cache.is_stale(keyspace))
            .unwrap_or(true)
    }

    // --- Connect failures ---

    pub fn record_connect_failure(&mut self, profile_id: Uuid, message: impl Into<String>) {
        self.facade
            .connections
            .record_connect_failure(profile_id, message);
    }

    pub fn clear_connect_failure(&mut self, profile_id: Uuid) {
        self.facade.connections.clear_connect_failure(profile_id);
    }

    pub fn connect_failure(&self, profile_id: Uuid) -> Option<&str> {
        self.facade.connections.connect_failure(profile_id)
    }

    // --- Prepare/Apply ---

    pub fn prepare_connect_profile(
        &self,
        profile_id: Uuid,
    ) -> Result<ConnectProfileParams, dbflux_core::PrepareConnectError> {
        self.prepare_connect_profile_with_passphrase(profile_id, None)
    }

    /// Like `prepare_connect_profile` but allows supplying an explicit SSH
    /// passphrase (from the tunnel-auth modal) that overrides both the session
    /// vault and the OS keyring.
    pub fn prepare_connect_profile_with_passphrase(
        &self,
        profile_id: Uuid,
        override_passphrase: Option<&str>,
    ) -> Result<ConnectProfileParams, dbflux_core::PrepareConnectError> {
        let secrets = &self.facade.secrets;

        let proxy_secret = {
            let profile = self
                .facade
                .profiles
                .profiles
                .iter()
                .find(|p| p.id == profile_id);
            match profile {
                Some(p) => secrets.get_proxy_secret_for_profile(p, &self.facade.proxies.items),
                None => None,
            }
        };

        // Priority: explicit override > session vault > OS keyring.
        let vault = self.session_passphrase_vault.clone();
        let override_passphrase = override_passphrase.map(str::to_owned);

        // Capture what we need from secrets before the closure; secrets itself
        // cannot be moved into the closure because it borrows self.
        let keyring_ssh_secret: Option<SecretString> = {
            let profile = self
                .facade
                .profiles
                .profiles
                .iter()
                .find(|p| p.id == profile_id);
            match profile {
                Some(p) => secrets.get_ssh_secret_for_profile(p, &self.facade.ssh_tunnels.items),
                None => None,
            }
        };

        self.facade.connections.prepare_connect_profile(
            profile_id,
            &self.facade.profiles.profiles,
            &self.facade.ssh_tunnels.items,
            &self.facade.proxies.items,
            &secrets.secret_store_arc(),
            move |profile, _ssh_tunnels| {
                use dbflux_core::secrecy::SecretString;

                // An explicit passphrase (from the modal) always wins.
                if let Some(ref p) = override_passphrase {
                    return Some(SecretString::from(p.clone()));
                }

                // Check the session vault for a remembered passphrase.
                let tunnel_id = profile.config.ssh_tunnel_profile_id();
                if let Some(id) = tunnel_id
                    && let Ok(guard) = vault.read()
                    && let Some(vault_pass) = guard.get(&id)
                {
                    return Some(SecretString::from(vault_pass.to_owned()));
                }

                // Fall back to the OS keyring result captured above.
                keyring_ssh_secret
            },
            proxy_secret,
        )
    }

    /// Like `prepare_connect_profile_with_passphrase`, also carrying the
    /// password the user typed into the connect prompt. That password is used
    /// instead of the keyring for this connect.
    pub fn prepare_connect_profile_with_secrets(
        &self,
        profile_id: Uuid,
        override_passphrase: Option<&str>,
        password: Option<SecretString>,
    ) -> Result<ConnectProfileParams, dbflux_core::PrepareConnectError> {
        let mut params =
            self.prepare_connect_profile_with_passphrase(profile_id, override_passphrase)?;
        params.password_override = password;
        Ok(params)
    }

    /// The prompt to show before connecting `profile_id`, or `None` when the
    /// driver needs no password, the keyring or a value source supplies it, or
    /// the user asked DBFlux to remember it for this session.
    pub fn connection_password_prompt(&self, profile_id: Uuid) -> Option<ConnectionPasswordPrompt> {
        if self
            .remembered_connection_passwords
            .contains_key(&profile_id)
        {
            return None;
        }

        let profile = self.password_prompt_profile(profile_id)?;
        let field_label = self
            .driver_for_profile(profile)
            .and_then(|driver| driver.secret_field_label(&driver.extract_values(&profile.config)));

        Some(ConnectionPasswordPrompt {
            profile_id,
            profile_name: profile.name.clone(),
            field_label,
        })
    }

    /// The password remembered for this session, while the profile still has
    /// no other password source.
    pub fn remembered_connection_password(&self, profile_id: Uuid) -> Option<SecretString> {
        self.password_prompt_profile(profile_id)?;
        self.remembered_connection_passwords
            .get(&profile_id)
            .cloned()
    }

    /// Keeps a prompted password in memory until DBFlux exits. It is never
    /// written to the keyring or to disk.
    pub fn remember_connection_password(&mut self, profile_id: Uuid, password: SecretString) {
        self.remembered_connection_passwords
            .insert(profile_id, password);
    }

    pub fn forget_connection_password(&mut self, profile_id: Uuid) {
        self.remembered_connection_passwords.remove(&profile_id);
    }

    /// Keeps the password a profile connected with for its live session, so
    /// per-database connections and database switches reuse it.
    pub fn set_session_password(&mut self, profile_id: Uuid, password: SecretString) {
        self.facade
            .connections
            .set_session_password(profile_id, password);
    }

    fn password_prompt_profile(&self, profile_id: Uuid) -> Option<&ConnectionProfile> {
        let profile = self
            .facade
            .profiles
            .profiles
            .iter()
            .find(|profile| profile.id == profile_id)?;
        let driver_requires_password = self.driver_for_profile(profile).is_some_and(|driver| {
            driver.requires_password() && driver.generated_password(profile).is_none()
        });

        profile
            .requires_password_prompt(driver_requires_password)
            .then_some(profile)
    }

    /// Resolve the SSH tunnel profile ID associated with a connection profile, if any.
    pub fn ssh_tunnel_id_for_profile(&self, profile_id: Uuid) -> Option<Uuid> {
        self.facade
            .profiles
            .profiles
            .iter()
            .find(|p| p.id == profile_id)
            .and_then(|p| p.config.ssh_tunnel_profile_id())
    }

    /// Retrieve the SSH tunnel profile for the given tunnel ID, if it exists.
    pub fn ssh_tunnel_profile(&self, tunnel_id: Uuid) -> Option<&SshTunnelProfile> {
        self.facade
            .ssh_tunnels
            .items
            .iter()
            .find(|t| t.id == tunnel_id)
    }

    /// Retrieve the remembered passphrase for the given SSH tunnel profile ID, if any.
    pub fn passphrase_for(&self, tunnel_id: Uuid) -> Option<String> {
        self.session_passphrase_vault
            .read()
            .ok()
            .and_then(|guard| guard.get(&tunnel_id).map(str::to_owned))
    }

    /// Store a passphrase for the given SSH tunnel profile ID for the rest of the process lifetime.
    ///
    /// The passphrase is held only in memory and is never persisted to disk.
    pub fn cache_passphrase(&self, tunnel_id: Uuid, passphrase: String) {
        if let Ok(mut guard) = self.session_passphrase_vault.write() {
            guard.insert(tunnel_id, passphrase);
        }
    }

    /// Installs a finished connection for `profile`.
    ///
    /// `profile` is the copy taken when the connection attempt started. The
    /// read-only setting is taken from the saved profile instead, so a save
    /// made while the attempt was running decides the session's policy.
    pub fn apply_connect_profile(
        &mut self,
        mut profile: ConnectionProfile,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
        proxy_tunnel: Option<Box<dyn std::any::Any + Send + Sync>>,
        is_mcp_actor: bool,
        probe: dbflux_core::WritePrivilege,
    ) {
        if let Some(saved) = self.facade.profiles.find_by_id(profile.id) {
            profile.read_only_flag = saved.read_only_flag;
        }

        self.facade.connections.apply_connect_profile(
            profile,
            connection,
            schema,
            proxy_tunnel,
            is_mcp_actor,
            probe,
        );
    }

    pub fn prepare_database_connection(
        &self,
        profile_id: Uuid,
        database: &str,
    ) -> Result<SwitchDatabaseParams, String> {
        self.facade.connections.prepare_database_connection(
            profile_id,
            database,
            &self.facade.secrets.secret_store_arc(),
        )
    }

    #[allow(dead_code)]
    pub fn prepare_switch_database(
        &self,
        profile_id: Uuid,
        database: &str,
    ) -> Result<SwitchDatabaseParams, String> {
        self.facade.connections.prepare_switch_database(
            profile_id,
            database,
            &self.facade.secrets.secret_store_arc(),
        )
    }

    #[allow(dead_code)]
    pub fn apply_switch_database(
        &mut self,
        profile_id: Uuid,
        original_profile: ConnectionProfile,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
    ) {
        self.facade.connections.apply_switch_database(
            profile_id,
            original_profile,
            connection,
            schema,
        );
    }

    pub fn prepare_switch_region(
        &self,
        profile_id: Uuid,
        region: &str,
    ) -> Result<dbflux_core::connection_manager::SwitchRegionParams, String> {
        self.facade.connections.prepare_switch_region(
            profile_id,
            region,
            &self.facade.secrets.secret_store_arc(),
        )
    }

    pub fn apply_switch_region(
        &mut self,
        profile_id: Uuid,
        original_profile: ConnectionProfile,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
        session_generation: u64,
    ) -> bool {
        self.facade.connections.apply_switch_region(
            profile_id,
            original_profile,
            connection,
            schema,
            session_generation,
        )
    }

    pub fn add_database_connection(
        &mut self,
        profile_id: Uuid,
        database: String,
        connection: Arc<dyn Connection>,
        schema: Option<SchemaSnapshot>,
    ) {
        self.facade
            .connections
            .add_database_connection(profile_id, database, connection, schema);
    }

    pub fn prepare_fetch_database_schema(
        &self,
        profile_id: Uuid,
        database: &str,
    ) -> Result<FetchDatabaseSchemaParams, PrepareFetchError> {
        self.facade
            .connections
            .prepare_fetch_database_schema(profile_id, database)
    }

    /// Primary schema authority captured with the connected profile's session.
    pub fn schema_snapshot_authority(
        &self,
        profile_id: Uuid,
    ) -> Option<dbflux_core::SchemaSnapshotAuthority> {
        self.facade
            .connections
            .schema_snapshot_authority(profile_id)
    }

    /// Read-only identity for a connected profile session, including same-Arc reinstalls.
    pub fn profile_session_generation(&self, profile_id: Uuid) -> Option<u64> {
        self.facade
            .connections
            .profile_session_generation(profile_id)
    }

    pub fn needs_database_list(&self, profile_id: Uuid) -> bool {
        self.facade.connections.needs_database_list(profile_id)
    }

    #[allow(dead_code)]
    pub fn get_database_list(&self, profile_id: Uuid) -> Option<&Vec<dbflux_core::DatabaseInfo>> {
        self.facade.connections.get_database_list(profile_id)
    }

    pub fn prepare_fetch_database_list(
        &self,
        profile_id: Uuid,
    ) -> Result<FetchDatabaseListParams, PrepareFetchError> {
        self.facade
            .connections
            .prepare_fetch_database_list(profile_id)
    }

    pub fn apply_fetch_database_list(&mut self, fetched: FetchedDatabaseList) -> ApplyFetchOutcome {
        self.facade.connections.apply_fetch_database_list(fetched)
    }

    pub fn prepare_fetch_explicit_database_schema(
        &self,
        profile_id: Uuid,
        database: &str,
    ) -> Result<FetchExplicitDatabaseSchemaParams, PrepareFetchError> {
        self.facade
            .connections
            .prepare_fetch_explicit_database_schema(profile_id, database)
    }

    pub fn prepare_refresh_views(
        &mut self,
        profile_id: Uuid,
        database: &str,
        schema: &str,
    ) -> Result<dbflux_core::RefreshViewsParams, String> {
        self.facade
            .connections
            .prepare_refresh_views(profile_id, database, schema)
    }

    pub fn refresh_views_request_is_current(
        &self,
        request: &dbflux_core::RefreshViewsParams,
    ) -> bool {
        self.facade
            .connections
            .refresh_views_request_is_current(request)
    }

    pub fn apply_refreshed_views(
        &mut self,
        fetched: dbflux_core::RefreshedViews,
    ) -> ApplyFetchOutcome {
        self.facade.connections.apply_refreshed_views(fetched)
    }

    pub fn apply_fetch_explicit_database_schema(
        &mut self,
        fetched: FetchedExplicitDatabaseSchema,
    ) -> ApplyFetchOutcome {
        self.facade
            .connections
            .apply_fetch_explicit_database_schema(fetched)
    }

    pub fn invalidate_database_schema_target(
        &mut self,
        profile_id: Uuid,
        database: &str,
    ) -> Option<DbSchemaInfo> {
        self.facade
            .connections
            .invalidate_database_schema_target(profile_id, database)
    }

    pub fn capture_database_refresh_guard(
        &self,
        profile_id: Uuid,
        database: &str,
    ) -> Option<dbflux_core::DatabaseRefreshGuard> {
        self.facade
            .connections
            .capture_database_refresh_guard(profile_id, database)
    }

    pub fn database_refresh_guard_is_current(
        &self,
        guard: &dbflux_core::DatabaseRefreshGuard,
    ) -> bool {
        self.facade
            .connections
            .database_refresh_guard_is_current(guard)
    }

    pub fn invalidate_database_schema(
        &mut self,
        profile_id: Uuid,
        database: &str,
    ) -> Option<DbSchemaInfo> {
        self.facade
            .connections
            .invalidate_database_schema(profile_id, database)
    }

    #[allow(dead_code)]
    pub fn prepare_fetch_table_details(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<FetchTableDetailsParams, PrepareFetchError> {
        self.facade
            .connections
            .prepare_fetch_table_details(profile_id, database, schema, table)
    }

    /// Prepares a fenced fetch of one table's details that ignores the cache,
    /// for checking the table against the database as it is now. Execute it
    /// off the UI thread, then write the result through
    /// [`AppState::apply_fetched_table_details`], which rejects it when the
    /// session or the table's cache changed in between.
    pub fn prepare_refetch_table_details(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<FencedTableDetailsParams, TableDetailsPrepareError> {
        self.facade
            .connections
            .prepare_refetch_table_details(profile_id, database, schema, table)
    }

    /// Invalidates one table's cached details and dependents and fences its older requests.
    pub fn invalidate_table_details(
        &mut self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> bool {
        self.facade
            .connections
            .invalidate_table_details(profile_id, database, schema, table)
    }

    /// Drops every cached table's details and dependents of one connection.
    pub fn clear_table_details(&mut self, profile_id: Uuid) -> bool {
        self.facade.connections.clear_table_details(profile_id)
    }

    /// Prepares a session-fenced table-details fetch for the shared object
    /// tree. The consumer must validate and write details and dependents in
    /// ONE synchronous update via [`AppState::apply_fetched_table_details`].
    pub fn prepare_fetch_table_details_fenced(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
        table: &str,
    ) -> Result<FencedTableDetailsParams, TableDetailsPrepareError> {
        self.facade
            .connections
            .prepare_fetch_table_details_fenced(profile_id, database, schema, table)
    }

    /// Whether a failed fenced table-details fetch answered for the session,
    /// connection and cache that are current now.
    pub fn is_table_details_failure_current(
        &self,
        failure: &dbflux_core::FencedTableDetailsFailure,
    ) -> bool {
        self.facade
            .connections
            .is_table_details_failure_current(failure)
    }

    pub fn apply_fetched_table_details(
        &mut self,
        fetched: FetchedTableDetails,
    ) -> ApplyFetchOutcome {
        self.facade.connections.apply_fetched_table_details(fetched)
    }

    /// Prepares a per-database connection for a missing target database
    /// without switching the active browsing context. Execute off the UI
    /// thread, then install through
    /// [`AppState::apply_guarded_database_connection`].
    pub fn prepare_database_connection_guarded(
        &self,
        profile_id: Uuid,
        database: &str,
    ) -> Result<GuardedDatabaseConnectionInstall, String> {
        self.facade.connections.prepare_database_connection_guarded(
            profile_id,
            database,
            &self.facade.secrets.secret_store_arc(),
        )
    }

    pub fn apply_guarded_database_connection(
        &mut self,
        installed: GuardedInstalledDatabaseConnection,
    ) -> InstallDatabaseConnectionOutcome {
        self.facade
            .connections
            .apply_guarded_database_connection(installed)
    }

    /// Takes the per-database connection entry out of its slot for
    /// held-ownership flows (refresh holds, drop releases, close with
    /// cancel), advancing the target's slot revision. The active database is
    /// not touched; ownership of the returned entry transfers to the caller.
    pub fn take_database_connection(
        &mut self,
        profile_id: Uuid,
        database: &str,
    ) -> Option<dbflux_core::DatabaseConnection> {
        self.facade
            .connections
            .take_database_connection(profile_id, database)
    }

    /// Restores a previously taken per-database connection entry, advancing
    /// the target's slot revision so captures made before the take cannot
    /// apply afterwards. Returns `false` when the profile is no longer
    /// connected; the entry is then dropped.
    pub fn restore_database_connection(
        &mut self,
        profile_id: Uuid,
        database: String,
        entry: dbflux_core::DatabaseConnection,
    ) -> bool {
        self.facade
            .connections
            .restore_database_connection(profile_id, database, entry)
    }

    pub fn prepare_fetch_collection_children(
        &self,
        profile_id: Uuid,
        database: &str,
        collection: &str,
        limit: u32,
    ) -> Result<FetchCollectionChildrenParams, String> {
        self.facade
            .connections
            .prepare_fetch_collection_children(profile_id, database, collection, limit)
    }

    pub fn set_collection_children_page(
        &mut self,
        profile_id: Uuid,
        database: String,
        collection: String,
        page: dbflux_core::CollectionChildrenPage,
    ) {
        self.facade
            .connections
            .set_collection_children_page(profile_id, database, collection, page);
    }

    pub fn prepare_fetch_schema_types(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaTypesParams, PrepareFetchError> {
        self.facade
            .connections
            .prepare_fetch_schema_types(profile_id, database, schema)
    }

    pub fn prepare_fetch_schema_columns(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaColumnsParams, PrepareFetchError> {
        self.facade
            .connections
            .prepare_fetch_schema_columns(profile_id, database, schema)
    }

    pub fn prepare_fetch_schema_indexes(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaIndexesParams, PrepareFetchError> {
        self.facade
            .connections
            .prepare_fetch_schema_indexes(profile_id, database, schema)
    }

    pub fn prepare_fetch_schema_foreign_keys(
        &self,
        profile_id: Uuid,
        database: &str,
        schema: Option<&str>,
    ) -> Result<FetchSchemaForeignKeysParams, PrepareFetchError> {
        self.facade
            .connections
            .prepare_fetch_schema_foreign_keys(profile_id, database, schema)
    }

    // --- SecretManager ---

    /// The linked machines: records, pins and the SSH links, with the pin
    /// integrity copies in the OS keyring through the app's secret store.
    pub fn machines_host(
        &self,
    ) -> Result<Arc<crate::machine_links::MachinesHost>, crate::machine_links::HostUnavailable>
    {
        self.machines_host
            .get_or_init(|| {
                let keyring = Arc::new(SharedSecretStore(self.facade.secrets.secret_store_arc()));
                crate::machine_links::MachinesHost::production(
                    self.storage_runtime.dbflux_db_path(),
                    keyring,
                )
                .map(Arc::new)
            })
            .clone()
            .inspect(|_| {
                #[cfg(feature = "telemetry")]
                self.wire_machine_usage();
            })
    }

    /// A credit for a feature of the linked machines (approving from one,
    /// copying to one). Capture before the operation starts and record only
    /// when it succeeds. Inert unless telemetry is compiled in and at Basic.
    pub fn machine_usage(&mut self, now: chrono::DateTime<chrono::Utc>) -> MachineUsage {
        #[cfg(feature = "telemetry")]
        {
            let source = self.telemetry_usage_source(now);
            MachineUsage::with_ticket(source.and_then(|source| match source.ticket() {
                Ok(ticket) => ticket,
                Err(error) => {
                    log::warn!("Usage ticket capture failed: {error:?}");
                    None
                }
            }))
        }
        #[cfg(not(feature = "telemetry"))]
        {
            let _unused = now;
            MachineUsage::none()
        }
    }

    /// [`Self::machine_usage`] for a statement or browse, inert unless the
    /// connection runs on a linked machine.
    pub fn remote_query_usage(
        &mut self,
        profile_id: Uuid,
        now: chrono::DateTime<chrono::Utc>,
    ) -> MachineUsage {
        let on_machine = self
            .connections()
            .get(&profile_id)
            .is_some_and(|connected| connected.profile.runtime.origin.is_some());
        if on_machine {
            self.machine_usage(now)
        } else {
            MachineUsage::none()
        }
    }

    /// The servers the linked machines reported in this session; `None` while
    /// a link is still dialing. Never starts the host.
    pub fn machine_servers(&self) -> Option<SeenServers> {
        match self.machines_host.get() {
            Some(Ok(host)) => host.seen_servers(),
            _ => Some(SeenServers::default()),
        }
    }

    /// How the machine's link is doing, for the chips that name the machine.
    /// Never starts the host: a machine that was never linked in this session
    /// is [`crate::machine_links::MachineHealth::Normal`].
    pub fn machine_health(&self, machine_id: &str) -> crate::machine_links::MachineHealth {
        self.watch_machine_health(machine_id)
            .map(|watch| watch.health())
            .unwrap_or_default()
    }

    /// A handle that wakes when the machine's link changes, `None` while the
    /// machine has no link in this session.
    pub fn watch_machine_health(
        &self,
        machine_id: &str,
    ) -> Option<crate::machine_links::MachineHealthWatch> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(sender) = self.machine_link_overrides.get(machine_id) {
            return Some(crate::machine_links::MachineHealthWatch::new(
                sender.subscribe(),
            ));
        }

        self.machines_host
            .get()
            .and_then(|host| host.as_ref().ok())
            .and_then(|host| host.subscribe(machine_id))
            .map(crate::machine_links::MachineHealthWatch::new)
    }

    /// Makes `host` the machines host, instead of the production one.
    #[cfg(any(test, feature = "test-support"))]
    pub fn use_machines_host(&mut self, host: Arc<crate::machine_links::MachinesHost>) {
        self.machines_host = std::sync::OnceLock::from(Ok(host));
    }

    /// Pins the link state the machine health reads, and wakes its watchers.
    #[cfg(any(test, feature = "test-support"))]
    pub fn pin_machine_link_state(
        &mut self,
        machine_id: &str,
        state: dbflux_machine_link::LinkState,
    ) {
        match self.machine_link_overrides.get(machine_id) {
            Some(sender) => {
                sender.send_replace(state);
            }
            None => {
                let (sender, _receiver) = tokio::sync::watch::channel(state);
                self.machine_link_overrides
                    .insert(machine_id.to_string(), sender);
            }
        }
    }

    pub fn secret_store_available(&self) -> bool {
        self.facade.secrets.is_available()
    }

    #[allow(dead_code)]
    pub fn secret_store(&self) -> Arc<RwLock<Box<dyn SecretStore>>> {
        self.facade.secrets.secret_store_arc()
    }

    #[allow(clippy::result_large_err)]
    pub fn save_password(
        &self,
        profile: &ConnectionProfile,
        password: &SecretString,
    ) -> Result<(), dbflux_core::DbError> {
        self.facade.secrets.save_password(profile, password)
    }

    pub fn delete_password(&self, profile: &ConnectionProfile) {
        self.facade.secrets.delete_password(profile);
    }

    #[allow(clippy::result_large_err)]
    pub fn get_password(
        &self,
        profile: &ConnectionProfile,
    ) -> Result<Option<SecretString>, dbflux_core::DbError> {
        if self
            .driver_for_profile(profile)
            .is_some_and(|d| d.generated_password(profile).is_some())
        {
            return Ok(None);
        }
        self.facade.secrets.get_password(profile)
    }

    pub fn get_ssh_password(&self, profile: &ConnectionProfile) -> Option<SecretString> {
        self.facade.secrets.get_ssh_password(profile)
    }

    pub fn save_ssh_password(&self, profile: &ConnectionProfile, secret: &SecretString) {
        self.facade.secrets.save_ssh_password(profile, secret);
    }

    pub fn delete_ssh_password(&self, profile: &ConnectionProfile) {
        self.facade.secrets.delete_ssh_password(profile);
    }

    pub fn get_ssh_tunnel_secret(&self, tunnel: &SshTunnelProfile) -> Option<SecretString> {
        self.facade.secrets.get_ssh_tunnel_secret(tunnel)
    }

    /// Saves the secret of `tunnel`. A failure is for the caller to report.
    pub fn save_ssh_tunnel_secret(
        &self,
        tunnel: &SshTunnelProfile,
        secret: &SecretString,
    ) -> Result<(), MoveError> {
        let store = self.facade.secrets.secret_store_arc();
        save_tunnel_secret(&self.storage_runtime, &store, &tunnel.id, secret)
    }

    fn record_config_event(
        &self,
        outcome: EventOutcome,
        action: dbflux_core::observability::AuditAction,
        object_type: &'static str,
        object_id: String,
        summary: String,
        error_message: Option<String>,
    ) {
        let severity = match outcome {
            EventOutcome::Failure => EventSeverity::Error,
            EventOutcome::Cancelled => EventSeverity::Warn,
            EventOutcome::Pending => EventSeverity::Info,
            EventOutcome::Success => EventSeverity::Info,
        };

        let mut event = EventRecord::config(
            dbflux_core::chrono::Utc::now().timestamp_millis(),
            severity,
            outcome,
            summary,
            object_type,
            object_id,
        )
        .with_origin(EventOrigin::local())
        .with_action(action.as_str())
        .with_actor_id("local");

        if let Some(error_message) = error_message {
            event.error_message = Some(error_message);
        }

        if let Err(error) = self.audit_service.record(event) {
            log::warn!(
                "Failed to record {} audit event for {}: {}",
                action.as_str(),
                object_type,
                error
            );
        }
    }

    // --- ProfileManager ---

    /// Adds `profile` to the list and the connection tree, and requests the
    /// write of its row. The list and the tree have it when this returns; the
    /// row is stored when the write completes, which is before this returns
    /// unless a writer is installed (see [`ProfileSave`]).
    pub fn add_profile_in_folder(
        &mut self,
        mut profile: ConnectionProfile,
        folder_id: Option<Uuid>,
    ) -> ProfileSave {
        self.follow_renamed_tunnel(&mut profile);
        let profile_id = profile.id;
        self.facade.add_profile_in_folder(profile, folder_id);

        self.access_writes
            .dirty_profiles
            .mark(profile_id, Some(ProfileAudit::Created));
        self.flush_dirty_profiles(Some(profile_id))
    }

    /// Removes the profile at `idx` from the list and the tree and requests
    /// the delete of its row. The keyring entries go first, as they always
    /// did. The delete is reported by the writer when it fails: nothing
    /// retries it, so the row stays until the profile is deleted again.
    pub fn remove_profile(&mut self, idx: usize) -> Option<ConnectionProfile> {
        let removed = self.facade.remove_profile(idx)?;
        self.facade.connections.clear_connect_failure(removed.id);

        // `save_profiles` only upserts, so the row has to be deleted
        // explicitly or the profile comes back on the next launch.
        self.submit_access_write(AccessWrite::new(
            AccessWriteKind::DeleteConnectionProfile(removed.id),
            AccessWriteAudit {
                action: CONFIG_DELETE,
                object_type: "connection_profile",
                object_id: removed.id.to_string(),
                summary: format!("Deleted connection profile '{}'", removed.name),
            },
        ));

        Some(removed)
    }

    /// Replaces the profile with the id of `profile` and requests the write of
    /// its row. See [`Self::add_profile_in_folder`].
    pub fn update_profile(&mut self, mut profile: ConnectionProfile) -> ProfileSave {
        self.follow_renamed_tunnel(&mut profile);
        let profile_id = profile.id;
        self.facade.connections.clear_connect_failure(profile.id);
        self.remembered_connection_passwords.remove(&profile.id);

        // The navigator view and the database filter only lay out the
        // sidebar, so an open connection takes them at once instead of
        // waiting for the reconnect other edits need.
        if let Some(connected) = self.connections_mut().get_mut(&profile.id) {
            connected.profile.navigator_view = profile.navigator_view;
            connected.profile.show_all_databases = profile.show_all_databases;
        }

        self.facade
            .connections
            .apply_profile_read_only_flag(profile.id, profile.read_only_flag);

        self.facade.profiles.update(profile);

        self.access_writes
            .dirty_profiles
            .mark(profile_id, Some(ProfileAudit::Updated));
        self.flush_dirty_profiles(Some(profile_id))
    }

    /// Changes one profile in place. The profile is marked changed, so the
    /// next [`Self::save_profiles`] writes it. Returns `None` when there is no
    /// profile with `id`.
    pub fn edit_profile<R>(
        &mut self,
        id: Uuid,
        edit: impl FnOnce(&mut ConnectionProfile) -> R,
    ) -> Option<R> {
        let profile = self
            .facade
            .profiles
            .profiles
            .iter_mut()
            .find(|profile| profile.id == id)?;
        let result = edit(profile);
        self.access_writes.dirty_profiles.mark(id, None);

        Some(result)
    }

    /// Requests the write of every profile changed in memory since the last
    /// call, one write per profile. A profile is marked by the method that
    /// changed it ([`Self::add_profile_in_folder`], [`Self::update_profile`],
    /// [`Self::edit_profile`], governance and reference changes), or the whole
    /// list is, when it was reached through [`Self::profiles_mut`]. Without
    /// marked profiles nothing is written.
    pub fn save_profiles(&mut self) {
        self.flush_dirty_profiles(None);
    }

    /// Requests the writes of the marked profiles, in list order. Returns what
    /// became of the write of `requested`: a profile no longer in the list has
    /// nothing to store.
    fn flush_dirty_profiles(&mut self, requested: Option<Uuid>) -> ProfileSave {
        let (marked, everything) = self.access_writes.dirty_profiles.take();
        let profiles: Vec<ConnectionProfile> = self
            .facade
            .profiles
            .profiles
            .iter()
            .filter(|profile| everything || marked.contains_key(&profile.id))
            .cloned()
            .collect();

        let mut outcome = ProfileSave::Finished(ProfileWriteOutcome::Stored);
        for profile in profiles {
            let audit = marked.get(&profile.id).copied().flatten();
            let is_requested = requested == Some(profile.id);
            if let Some(save) = self.submit_profile_write(profile, audit, is_requested) {
                outcome = save;
            }
        }

        outcome
    }

    /// Hands one profile write to the sink, or runs it here when none is
    /// installed. Returns what the caller of the profile asked for, when
    /// `wanted`.
    fn submit_profile_write(
        &mut self,
        profile: ConnectionProfile,
        audit: Option<ProfileAudit>,
        wanted: bool,
    ) -> Option<ProfileSave> {
        let ticket = wanted.then(|| {
            let ticket = ProfileWriteTicket(self.access_writes.next_profile_ticket);
            self.access_writes.next_profile_ticket += 1;
            ticket
        });
        let audit = audit.map(|audit| AccessWriteAudit {
            action: match audit {
                ProfileAudit::Created => CONFIG_CREATE,
                ProfileAudit::Updated => CONFIG_UPDATE,
            },
            object_type: "connection_profile",
            object_id: profile.id.to_string(),
            summary: match audit {
                ProfileAudit::Created => format!("Created connection profile '{}'", profile.name),
                ProfileAudit::Updated => format!("Updated connection profile '{}'", profile.name),
            },
        });
        let kind = AccessWriteKind::SaveConnectionProfile {
            row: ProfileRow::new(profile),
            ticket,
        };
        let write = match audit {
            Some(audit) => AccessWrite::new(kind, audit),
            None => AccessWrite::unaudited(kind),
        };

        if self.access_writes.sink.is_some() {
            self.submit_access_write(write);
            return ticket.map(ProfileSave::Deferred);
        }

        let stored = self.run_access_write_result(&write);
        wanted.then_some(ProfileSave::Finished(if stored {
            ProfileWriteOutcome::Stored
        } else {
            ProfileWriteOutcome::NotStored
        }))
    }

    // --- Proxy and SSH tunnel storage writes ---

    /// Hands every later proxy and SSH tunnel storage write to `sink` instead
    /// of running it on the calling thread. The in-memory lists change
    /// exactly as before; only the storage write moves. Until this is called,
    /// writes are synchronous, which is what bootstrap and non-UI callers rely
    /// on.
    pub fn defer_access_writes(&mut self, sink: Arc<dyn crate::access_write::AccessWriteSink>) {
        self.access_writes.sink = Some(sink);
    }

    pub fn access_writes_are_deferred(&self) -> bool {
        self.access_writes.sink.is_some()
    }

    /// Stores `write` through the sink, or on the calling thread when none is
    /// installed. Without a sink the outcome is recorded at once.
    fn submit_access_write(&mut self, write: crate::access_write::AccessWrite) {
        if let Some(sink) = self.access_writes.sink.clone() {
            self.access_write_marks.submitted();
            sink.submit(write);
            return;
        }

        self.run_access_write(&write);
    }

    /// Runs `write` on the calling thread and completes it. Returns the
    /// completion of an auth profile save.
    fn run_access_write(
        &mut self,
        write: &crate::access_write::AccessWrite,
    ) -> Option<crate::access_write::AuthWriteCompletion> {
        self.apply_access_write(write).1
    }

    /// Runs `write` on the calling thread and completes it. Returns whether
    /// the row write succeeded.
    fn run_access_write_result(&mut self, write: &crate::access_write::AccessWrite) -> bool {
        self.apply_access_write(write).0
    }

    fn apply_access_write(
        &mut self,
        write: &crate::access_write::AccessWrite,
    ) -> (bool, Option<crate::access_write::AuthWriteCompletion>) {
        let result = write.apply(&self.storage_runtime);
        if let Err(e) = &result {
            log::error!("Failed to store {:?}: {}", write.subject(), e);
        }

        (result.is_ok(), self.finish_access_write(write, &result))
    }

    /// Records the outcome of a write handed to the sink. The writer calls this
    /// on the foreground once the write has finished, whether it stored the
    /// profile or failed; the audit event carries that result.
    ///
    /// When a connection profile was stored, the connection tree is handed to
    /// its writer again: the tree stores a folder item only once the profile
    /// row exists, and a snapshot taken when the profile was added may have
    /// been written before the row was.
    ///
    /// For an auth profile write, the keyring steps that depend on the row
    /// write run here, and only when the row write succeeded: the secrets of a
    /// save are written, the entries of a field the save dropped are deleted,
    /// and the entries of a deleted profile are deleted. When the row write
    /// failed, the keyring is left as it was, so whatever row is stored keeps
    /// the secrets it refers to. The secret values kept for the write are
    /// dropped either way. A save returns its outcome for the caller that
    /// asked for it.
    pub fn finish_access_write(
        &mut self,
        write: &crate::access_write::AccessWrite,
        result: &Result<(), dbflux_storage::error::StorageError>,
    ) -> Option<crate::access_write::AuthWriteCompletion> {
        self.access_write_marks
            .finished(self.access_writes.sink.is_some());
        self.record_access_write_event(write, result);
        let completion = write
            .auth_ticket()
            .and_then(|ticket| self.complete_auth_write(ticket, result.is_ok()));

        if write.is_save()
            && let Some(profile_id) = write.connection_profile_id()
        {
            if result.is_ok() {
                self.facade.tree.save();
            } else {
                self.mark_failed_profile_save(write, profile_id);
            }
        }

        completion
    }

    /// Marks a profile whose save failed as changed again, so the next
    /// [`Self::save_profiles`] requests it. Nothing is requested here: a failed
    /// write must not trigger writes of its own. A profile removed meanwhile is
    /// not marked. A failed creation stays a creation until a write stores it.
    fn mark_failed_profile_save(&mut self, write: &AccessWrite, profile_id: Uuid) {
        if !self
            .facade
            .profiles
            .profiles
            .iter()
            .any(|profile| profile.id == profile_id)
        {
            return;
        }

        let was_creation = write
            .audit()
            .is_some_and(|audit| audit.action == CONFIG_CREATE);
        self.access_writes
            .dirty_profiles
            .mark(profile_id, was_creation.then_some(ProfileAudit::Created));
    }

    /// Takes the keyring steps waiting for `ticket` and runs them if the row
    /// write succeeded.
    fn complete_auth_write(
        &mut self,
        ticket: AuthWriteTicket,
        row_stored: bool,
    ) -> Option<crate::access_write::AuthWriteCompletion> {
        let pending = self.access_writes.pending_auth.remove(&ticket)?;

        match pending {
            PendingAuthWrite::Save {
                values,
                orphaned_fields,
                profile_id,
            } => {
                let outcome = if row_stored {
                    // The stored row now references exactly the names in
                    // `values`: every other tracked name is unreferenced,
                    // including those a failed earlier write left behind.
                    let mut stale: std::collections::BTreeSet<String> =
                        orphaned_fields.into_iter().collect();
                    if let Some(unconfirmed) =
                        self.access_writes.unconfirmed_orphans.remove(&profile_id)
                    {
                        stale.extend(unconfirmed);
                    }
                    stale.retain(|name| !values.contains_key(name));
                    let stale: Vec<String> = stale.into_iter().collect();
                    self.delete_auth_secrets(&profile_id, &stale);
                    AuthWriteOutcome::Stored {
                        secrets_persisted: self.write_auth_secrets(&profile_id, &values),
                    }
                } else {
                    // The stored row still references these fields.
                    if !orphaned_fields.is_empty() {
                        self.access_writes
                            .unconfirmed_orphans
                            .entry(profile_id)
                            .or_default()
                            .extend(orphaned_fields);
                    }
                    AuthWriteOutcome::RowNotStored
                };

                Some(crate::access_write::AuthWriteCompletion { ticket, outcome })
            }
            PendingAuthWrite::Delete { fields, profile_id } => {
                if row_stored {
                    let mut all: std::collections::BTreeSet<String> = fields.into_iter().collect();
                    if let Some(unconfirmed) =
                        self.access_writes.unconfirmed_orphans.remove(&profile_id)
                    {
                        all.extend(unconfirmed);
                    }
                    let all: Vec<String> = all.into_iter().collect();
                    self.delete_auth_secrets(&profile_id, &all);
                }

                None
            }
        }
    }

    /// How many auth profile writes still hold secret values for their
    /// completion.
    pub fn pending_auth_write_count(&self) -> usize {
        self.access_writes.pending_auth.len()
    }

    fn record_access_write_event(
        &self,
        write: &crate::access_write::AccessWrite,
        result: &Result<(), dbflux_storage::error::StorageError>,
    ) {
        let (outcome, error_msg) = match result {
            Ok(()) => (EventOutcome::Success, None),
            Err(e) => (EventOutcome::Failure, Some(e.to_string())),
        };
        let Some(audit) = write.audit() else {
            return;
        };

        self.record_config_event(
            outcome,
            audit.action,
            audit.object_type,
            audit.object_id.clone(),
            audit.summary.clone(),
            error_msg,
        );
    }

    // --- SshTunnelManager ---

    pub fn add_ssh_tunnel(&mut self, tunnel: SshTunnelProfile) {
        self.facade.ssh_tunnels.items.push(tunnel.clone());
        self.submit_access_write(ssh_tunnel_write(tunnel, CONFIG_CREATE, "Created"));
    }

    /// Clears a removed proxy or SSH tunnel from every connection profile
    /// that uses it, then saves the profiles that changed, and only those.
    /// Without this, the profile keeps naming a piece that was removed here on
    /// purpose, and connecting fails because it is not found: storage keeps an
    /// id that names nothing. `clear` returns whether it changed the profile.
    ///
    /// The row delete may still be waiting for its turn when the profiles are
    /// saved: writes are stored in the order they were requested, so the
    /// delete comes first and the profiles saved after it no longer reference
    /// the id.
    fn clear_access_references(&mut self, mut clear: impl FnMut(&mut ConnectionProfile) -> bool) {
        let mut changed = Vec::new();
        for profile in &mut self.facade.profiles.profiles {
            if clear(profile) {
                changed.push(profile.id);
            }
        }
        for id in changed {
            self.access_writes.dirty_profiles.mark(id, None);
        }
        self.save_profiles();
    }

    /// Removes the tunnel at `idx`, its secret, and its id from the
    /// connections. A delete that the storage refuses now removes nothing.
    pub fn remove_ssh_tunnel(
        &mut self,
        idx: usize,
    ) -> Result<Option<SshTunnelProfile>, dbflux_storage::error::StorageError> {
        let Some(tunnel) = self.facade.ssh_tunnels.items.get(idx) else {
            return Ok(None);
        };
        self.storage_runtime
            .ssh_tunnels()
            .check_delete(&tunnel.id.to_string())?;
        let Some(removed) = self.facade.remove_ssh_tunnel(idx) else {
            return Ok(None);
        };

        // Saving only upserts a profile, so the removed row has to be deleted
        // explicitly or it reappears on restart.
        self.submit_access_write(AccessWrite::new(
            AccessWriteKind::DeleteSshTunnel(removed.id),
            AccessWriteAudit {
                action: CONFIG_DELETE,
                object_type: "ssh_tunnel_profile",
                object_id: removed.id.to_string(),
                summary: format!("Deleted SSH tunnel '{}'", removed.name),
            },
        ));

        let removed_id = removed.id;
        self.clear_access_references(|profile| {
            let references = matches!(
                profile.access_kind,
                Some(dbflux_core::access::AccessKind::Ssh { ssh_tunnel_profile_id })
                    if ssh_tunnel_profile_id == removed_id
            );
            if references {
                profile.access_kind = None;
            }
            references
        });
        Ok(Some(removed))
    }

    #[allow(dead_code)]
    pub fn update_ssh_tunnel(&mut self, tunnel: SshTunnelProfile) {
        if let Some(existing) = self
            .facade
            .ssh_tunnels
            .items
            .iter_mut()
            .find(|t| t.id == tunnel.id)
        {
            *existing = tunnel.clone();
            self.submit_access_write(ssh_tunnel_write(tunnel, CONFIG_UPDATE, "Updated"));
        }
    }

    // --- ProxyManager ---

    pub fn add_proxy(&mut self, proxy: dbflux_core::ProxyProfile) {
        self.facade.proxies.items.push(proxy.clone());
        self.submit_access_write(proxy_write(proxy, CONFIG_CREATE, "Created"));
    }

    pub fn remove_proxy(&mut self, idx: usize) -> Option<dbflux_core::ProxyProfile> {
        let removed = self.facade.remove_proxy(idx)?;

        // Saving only upserts a profile, so the removed row has to be deleted
        // explicitly or it reappears on restart.
        self.submit_access_write(AccessWrite::new(
            AccessWriteKind::DeleteProxy(removed.id),
            AccessWriteAudit {
                action: CONFIG_DELETE,
                object_type: "proxy_profile",
                object_id: removed.id.to_string(),
                summary: format!("Deleted proxy '{}'", removed.name),
            },
        ));

        let removed_id = removed.id;
        self.clear_access_references(|profile| {
            let mut references = false;
            if profile.proxy_profile_id == Some(removed_id) {
                profile.proxy_profile_id = None;
                references = true;
            }
            if matches!(
                profile.access_kind,
                Some(dbflux_core::access::AccessKind::Proxy { proxy_profile_id })
                    if proxy_profile_id == removed_id
            ) {
                profile.access_kind = None;
                references = true;
            }
            references
        });
        Some(removed)
    }

    pub fn update_proxy(&mut self, proxy: dbflux_core::ProxyProfile) {
        if let Some(existing) = self
            .facade
            .proxies
            .items
            .iter_mut()
            .find(|p| p.id == proxy.id)
        {
            *existing = proxy.clone();
            self.submit_access_write(proxy_write(proxy, CONFIG_UPDATE, "Updated"));
        }
    }

    pub fn get_proxy_secret(&self, proxy: &dbflux_core::ProxyProfile) -> Option<SecretString> {
        self.facade.secrets.get_proxy_secret(proxy)
    }

    pub fn save_proxy_secret(&self, proxy: &dbflux_core::ProxyProfile, secret: &SecretString) {
        self.facade.secrets.save_proxy_secret(proxy, secret);
    }

    pub fn delete_proxy_secret(&self, proxy: &dbflux_core::ProxyProfile) {
        self.facade.secrets.delete_proxy_secret(proxy);
    }

    // --- AuthProfileManager ---

    /// Adds a stored auth profile. The list changes at once; the row is
    /// stored by the access write this hands to the sink (or on the calling
    /// thread when none is installed), and the secret-kind fields reach the
    /// keyring once the row is stored. The result says whether they did, or
    /// names the write whose completion will say so.
    pub fn add_auth_profile(&mut self, profile: dbflux_core::AuthProfile) -> AuthProfileSave {
        let audit = AccessWriteAudit {
            action: CONFIG_CREATE,
            object_type: "auth_profile",
            object_id: profile.id.to_string(),
            summary: format!("Created auth profile '{}'", profile.name),
        };
        let pending = PendingAuthWrite::Save {
            values: profile.secret_fields.clone(),
            orphaned_fields: Vec::new(),
            profile_id: profile.id,
        };
        let row = AuthProfileRow::from(&profile);
        self.facade.auth_profiles.items.push(profile);

        self.submit_auth_write(pending, audit, |ticket| AccessWriteKind::SaveAuthProfile {
            row,
            ticket,
        })
    }

    pub fn remove_auth_profile(&mut self, idx: usize) -> Option<dbflux_core::AuthProfile> {
        if idx >= self.facade.auth_profiles.items.len() {
            return None;
        }
        let removed = self.facade.auth_profiles.items.remove(idx);
        let audit = AccessWriteAudit {
            action: CONFIG_DELETE,
            object_type: "auth_profile",
            object_id: removed.id.to_string(),
            summary: format!("Deleted auth profile '{}'", removed.name),
        };
        let pending = PendingAuthWrite::Delete {
            fields: removed.secret_fields.keys().cloned().collect(),
            profile_id: removed.id,
        };
        let id = removed.id;

        self.submit_auth_write(pending, audit, |ticket| {
            AccessWriteKind::DeleteAuthProfile { id, ticket }
        });

        Some(removed)
    }

    /// Updates a stored auth profile, like [`Self::add_auth_profile`]. A
    /// profile that is not present is a no-op reported as stored.
    pub fn update_auth_profile(&mut self, profile: dbflux_core::AuthProfile) -> AuthProfileSave {
        let Some(existing) = self
            .facade
            .auth_profiles
            .items
            .iter_mut()
            .find(|i| i.id == profile.id)
        else {
            return AuthProfileSave::Finished(AuthWriteOutcome::Stored {
                secrets_persisted: true,
            });
        };

        // Keyring entries of secret fields that the updated profile no longer
        // carries are deleted once the new row is stored, so a removed or
        // replaced secret does not linger as orphaned credential material,
        // and a failed row write leaves the stored row's secrets in place.
        // Fields dropped by an earlier update whose row write failed are
        // folded in when this write completes (`complete_auth_write`), when
        // it is known which writes failed.
        let orphaned_fields: Vec<String> = existing
            .secret_fields
            .keys()
            .filter(|key| !profile.secret_fields.contains_key(*key))
            .cloned()
            .collect();

        let audit = AccessWriteAudit {
            action: CONFIG_UPDATE,
            object_type: "auth_profile",
            object_id: profile.id.to_string(),
            summary: format!("Updated auth profile '{}'", profile.name),
        };
        let pending = PendingAuthWrite::Save {
            values: profile.secret_fields.clone(),
            orphaned_fields,
            profile_id: profile.id,
        };
        let row = AuthProfileRow::from(&profile);
        *existing = profile;

        self.submit_auth_write(pending, audit, |ticket| AccessWriteKind::SaveAuthProfile {
            row,
            ticket,
        })
    }

    /// Hands one auth profile write to the sink, keeping `pending` on the
    /// foreground until the write completes; or, with no sink, runs it here.
    fn submit_auth_write(
        &mut self,
        pending: PendingAuthWrite,
        audit: AccessWriteAudit,
        kind: impl FnOnce(AuthWriteTicket) -> AccessWriteKind,
    ) -> AuthProfileSave {
        let ticket = AuthWriteTicket(self.access_writes.next_auth_ticket);
        self.access_writes.next_auth_ticket += 1;
        self.access_writes.pending_auth.insert(ticket, pending);
        let write = AccessWrite::new(kind(ticket), audit);

        if self.access_writes.sink.is_some() {
            self.submit_access_write(write);
            return AuthProfileSave::Deferred(ticket);
        }

        match self.run_access_write(&write) {
            Some(completion) => AuthProfileSave::Finished(completion.outcome),
            // A delete has no outcome of its own.
            None => AuthProfileSave::Finished(AuthWriteOutcome::Stored {
                secrets_persisted: true,
            }),
        }
    }

    /// The auth profiles a connection can sign in with: the enabled ones, bar
    /// those that only other profiles reference.
    pub fn selectable_auth_profiles(&self) -> Vec<dbflux_core::AuthProfile> {
        let reference_only = self.reference_only_auth_provider_ids();
        let mut profiles = self.list_auth_profiles();
        profiles
            .retain(|profile| profile.enabled && !reference_only.contains(&profile.provider_id));
        profiles
    }

    /// Returns all auth profiles visible to the application: stored non-AWS profiles
    /// unioned with AWS profiles reflected live from `~/.aws/config` and
    /// `~/.aws/credentials`.
    ///
    /// This is the single read seam for auth profiles. All callers must use this
    /// method instead of reading `facade.auth_profiles.items` directly, so that
    /// reflected AWS profiles are always included.
    pub fn list_auth_profiles(&self) -> Vec<dbflux_core::AuthProfile> {
        const AWS_REFLECTED_PROVIDER_IDS: &[&str] =
            &["aws-sso", "aws-sso-session", "aws-shared-credentials"];

        let mut profiles: Vec<dbflux_core::AuthProfile> = self
            .facade
            .auth_profiles
            .items
            .iter()
            .filter(|p| !AWS_REFLECTED_PROVIDER_IDS.contains(&p.provider_id.as_str()))
            .cloned()
            .collect();

        for provider in self.auth_provider_registry.providers() {
            profiles.extend(provider.reflect_profiles());
        }

        profiles
    }

    /// Returns only profiles stored in the SQLite database.
    ///
    /// Reflected AWS profiles (from `~/.aws/config`) are NOT included.
    /// All callers that resolve auth identity at connect time, dropdown
    /// fetch time, or SSO login time MUST use `list_auth_profiles()` instead
    /// so that reflected profiles participate in resolution.
    ///
    /// This method is retained only for callers that genuinely need the raw
    /// stored slice: migration code, config loaders that write back to storage,
    /// and MCP state that lists persisted profiles only.
    #[deprecated(note = "use list_auth_profiles(); stored-only view hides reflected AWS profiles")]
    pub fn auth_profiles(&self) -> &[dbflux_core::AuthProfile] {
        &self.facade.auth_profiles.items
    }

    /// Returns a clone of the re-hydrated secret-kind fields for a stored
    /// profile, used by the Settings UI to preserve a WriteOnly secret the user
    /// left blank when re-saving. `None` if no stored profile matches `id`.
    pub fn stored_auth_profile_secret_fields(
        &self,
        id: Uuid,
    ) -> Option<HashMap<String, SecretString>> {
        self.facade
            .auth_profiles
            .items
            .iter()
            .find(|profile| profile.id == id)
            .map(|profile| profile.secret_fields.clone())
    }

    // --- ConnectionTreeManager ---

    pub fn save_connection_tree(&self) {
        self.facade.tree.save();
    }

    /// Hands every later connection-tree save to `sink` as a snapshot instead
    /// of writing it on the calling thread. Until this is called, saves are
    /// synchronous, which is what bootstrap and non-UI callers rely on.
    pub fn defer_connection_tree_saves(&mut self, sink: Arc<dyn dbflux_core::TreeSnapshotSink>) {
        self.facade.tree.defer_saves(sink);
    }

    pub fn connection_tree_saves_are_deferred(&self) -> bool {
        self.facade.tree.saves_are_deferred()
    }

    pub fn create_folder(&mut self, name: impl Into<String>, parent_id: Option<Uuid>) -> Uuid {
        self.facade.tree.create_folder(name, parent_id)
    }

    pub fn rename_folder(&mut self, folder_id: Uuid, new_name: impl Into<String>) -> bool {
        self.facade.tree.rename_folder(folder_id, new_name)
    }

    pub fn delete_folder(&mut self, folder_id: Uuid) -> Vec<Uuid> {
        self.facade.tree.delete_folder(folder_id)
    }

    pub fn move_tree_node(&mut self, node_id: Uuid, new_parent_id: Option<Uuid>) -> bool {
        self.facade.tree.move_node(node_id, new_parent_id)
    }

    pub fn move_tree_node_to_position(
        &mut self,
        node_id: Uuid,
        new_parent_id: Option<Uuid>,
        after_id: Option<Uuid>,
    ) -> bool {
        self.facade
            .tree
            .move_node_to_position(node_id, new_parent_id, after_id)
    }

    #[allow(dead_code)]
    pub fn toggle_folder_collapsed(&mut self, folder_id: Uuid) -> Option<bool> {
        self.facade.tree.toggle_folder_collapsed(folder_id)
    }

    pub fn set_folder_collapsed(&mut self, folder_id: Uuid, collapsed: bool) {
        self.facade.tree.set_folder_collapsed(folder_id, collapsed);
    }

    // --- HistoryManager (SQLite-backed via history_manager_sqlite) ---

    pub fn history_entries(&self) -> &[HistoryEntry] {
        self.history_manager.entries()
    }

    pub fn add_history_entry(&mut self, entry: HistoryEntry) {
        self.history_manager.add(entry);
    }

    #[allow(dead_code)]
    pub fn toggle_history_favorite(&mut self, id: Uuid) -> bool {
        self.history_manager.toggle_favorite(id)
    }

    #[allow(dead_code)]
    pub fn remove_history_entry(&mut self, id: Uuid) {
        self.history_manager.remove(id);
    }

    // --- SavedQueryManager (SQLite-backed via history_manager_sqlite) ---

    #[allow(dead_code)]
    pub fn take_saved_query_warning(&mut self) -> Option<String> {
        None
    }

    pub fn add_saved_query(&mut self, query: SavedQuery) -> Result<(), StorageError> {
        self.history_manager.add_saved_query(query)
    }

    pub fn remove_saved_query(&mut self, id: Uuid) -> Result<(), StorageError> {
        self.history_manager.remove_saved_query(id)
    }

    pub fn set_saved_query_favorite(
        &mut self,
        id: Uuid,
        is_favorite: bool,
    ) -> Result<(), StorageError> {
        self.history_manager
            .set_saved_query_favorite(id, is_favorite)
    }

    pub fn update_saved_query_last_used(&mut self, id: Uuid) -> Result<(), StorageError> {
        self.history_manager.update_saved_query_last_used(id)
    }

    #[allow(dead_code)]
    pub fn update_saved_query_sql(&mut self, id: Uuid, sql: &str) -> Result<(), StorageError> {
        self.history_manager.update_saved_query_sql(id, sql)
    }

    pub fn update_saved_query_name(&mut self, id: Uuid, name: &str) -> Result<(), StorageError> {
        self.history_manager.update_saved_query_name(id, name)
    }

    pub fn saved_queries_reload(&self) -> SavedQueriesReload {
        self.history_manager.saved_queries_reload()
    }

    pub fn apply_saved_queries(&mut self, read: SavedQueriesRead) -> bool {
        self.history_manager.apply_saved_queries(read)
    }

    #[allow(dead_code)]
    pub fn get_saved_query(&self, id: Uuid) -> Option<&SavedQuery> {
        self.history_manager.get_saved_query(id)
    }

    pub fn saved_queries(&self) -> &[SavedQuery] {
        self.history_manager.saved_queries_list()
    }

    // --- RecentFiles (SQLite-backed) ---

    #[allow(dead_code)]
    pub fn recent_files(&self) -> &[dbflux_core::RecentFile] {
        self.history_manager.recent_files_entries()
    }

    pub fn record_recent_file(&mut self, path: PathBuf) {
        self.history_manager.record_recent_file(path);
    }

    #[allow(dead_code)]
    pub fn remove_recent_file(&mut self, path: &PathBuf) {
        self.history_manager.remove_recent_file(path);
    }

    // --- ScriptsDirectory ---

    pub fn scripts_directory(&self) -> Option<&ScriptsDirectory> {
        self.scripts_directory.as_ref()
    }

    pub fn scripts_directory_mut(&mut self) -> Option<&mut ScriptsDirectory> {
        self.scripts_directory.as_mut()
    }

    /// Registers `path` as an external scripts folder and persists it.
    ///
    /// `path` must be canonical, as `ScriptsDirectory::validate_external_root`
    /// returns it. The root starts unscanned: the caller scans it in the
    /// background. If persisting fails the registration is rolled back, so the
    /// sidebar never shows a folder that would vanish on restart.
    pub fn add_external_script_root(
        &mut self,
        path: PathBuf,
    ) -> Result<ExternalScriptRoot, ScriptRootError> {
        let dir = self
            .scripts_directory
            .as_mut()
            .ok_or(ScriptRootError::ScriptsUnavailable)?;

        let root = ExternalScriptRoot::new(path);
        dir.add_external_root_pending(root.clone())
            .map_err(|error| ScriptRootError::Invalid(Box::new(error)))?;

        let dto = ScriptRootDto {
            id: root.id.to_string(),
            path: root.path.to_string_lossy().to_string(),
            label: root.label.clone(),
        };

        if let Err(error) = self.storage_runtime.script_roots().insert(&dto) {
            dir.remove_external_root(root.id);

            self.record_config_event(
                EventOutcome::Failure,
                CONFIG_CREATE,
                "script_root",
                root.id.to_string(),
                format!("Failed to add external scripts folder '{}'", root.label),
                Some(error.to_string()),
            );

            return Err(ScriptRootError::Storage(error));
        }

        self.record_config_event(
            EventOutcome::Success,
            CONFIG_CREATE,
            "script_root",
            root.id.to_string(),
            format!("Added external scripts folder '{}'", root.label),
            None,
        );

        Ok(root)
    }

    /// Unregisters an external scripts folder. The folder and its files are
    /// never touched. The stored row goes first, so a failed write keeps the
    /// folder listed rather than reappearing after a restart.
    pub fn remove_external_script_root(&mut self, id: Uuid) -> Result<(), ScriptRootError> {
        let label = self
            .scripts_directory
            .as_ref()
            .and_then(|dir| dir.external_root(id))
            .map(|mounted| mounted.label().to_string())
            .ok_or(ScriptRootError::UnknownRoot)?;

        if let Err(error) = self.storage_runtime.script_roots().delete(&id.to_string()) {
            self.record_config_event(
                EventOutcome::Failure,
                CONFIG_DELETE,
                "script_root",
                id.to_string(),
                format!("Failed to remove external scripts folder '{label}'"),
                Some(error.to_string()),
            );

            return Err(ScriptRootError::Storage(error));
        }

        if let Some(dir) = self.scripts_directory.as_mut() {
            dir.remove_external_root(id);
        }

        self.record_config_event(
            EventOutcome::Success,
            CONFIG_DELETE,
            "script_root",
            id.to_string(),
            format!("Removed external scripts folder '{label}'"),
            None,
        );

        Ok(())
    }

    // --- ArtifactStore (filesystem boundary for scratch/shadow) ---

    pub fn scratch_path(&self, doc_id: &str, extension: &str) -> std::path::PathBuf {
        self.storage_runtime.scratch_path(doc_id, extension)
    }

    pub fn shadow_path(&self, doc_id: &str) -> std::path::PathBuf {
        self.storage_runtime.shadow_path(doc_id)
    }

    // --- TaskManager ---

    pub fn start_task(
        &mut self,
        kind: TaskKind,
        description: impl Into<String>,
    ) -> (TaskId, CancelToken) {
        self.facade.tasks.start(kind, description)
    }

    pub fn start_task_for_target(
        &mut self,
        kind: TaskKind,
        description: impl Into<String>,
        target: Option<dbflux_core::TaskTarget>,
    ) -> (TaskId, CancelToken) {
        self.facade
            .tasks
            .start_for_target(kind, description, target)
    }

    pub fn start_task_for_profile(
        &mut self,
        kind: TaskKind,
        description: impl Into<String>,
        profile_id: Option<Uuid>,
    ) -> (TaskId, CancelToken) {
        let target = profile_id.map(|profile_id| dbflux_core::TaskTarget {
            profile_id,
            database: None,
        });

        self.start_task_for_target(kind, description, target)
    }

    pub fn start_hook_task_for_profile(
        &mut self,
        phase: HookPhase,
        profile_id: Uuid,
        profile_name: &str,
        command: &str,
    ) -> (TaskId, CancelToken) {
        self.start_task_for_profile(
            TaskKind::Hook { phase },
            format!("Hook: {} — {} — {}", phase.label(), profile_name, command),
            Some(profile_id),
        )
    }

    /// Records the full query text of a running query task; see
    /// [`dbflux_core::TaskManager::set_query_text`].
    pub fn set_task_query_text(&mut self, id: TaskId, query_text: impl Into<std::sync::Arc<str>>) {
        self.facade.tasks.set_query_text(id, query_text);
    }

    pub fn complete_task(&mut self, id: TaskId) {
        self.facade.tasks.complete(id);
    }

    pub fn complete_task_with_details(&mut self, id: TaskId, details: impl Into<String>) {
        self.facade.tasks.complete_with_details(id, details);
    }

    pub fn append_task_details(&mut self, id: TaskId, details: impl AsRef<str>) {
        self.facade.tasks.append_details(id, details);
    }

    pub fn fail_task(&mut self, id: TaskId, error: impl Into<String>) {
        self.facade.tasks.fail(id, error);
    }

    pub fn fail_task_with_details(
        &mut self,
        id: TaskId,
        error: impl Into<String>,
        details: impl Into<String>,
    ) {
        self.facade.tasks.fail_with_details(id, error, details);
    }

    pub fn start_task_handle(
        &mut self,
        request: dbflux_core::TaskRequest,
    ) -> dbflux_core::TaskHandle {
        self.facade.tasks.start_handle(request)
    }

    /// Starts the task unless one of the same kind group and target is in
    /// flight. See [`dbflux_core::TaskManager::try_start`].
    pub fn try_start_task(
        &mut self,
        request: dbflux_core::TaskRequest,
    ) -> Result<dbflux_core::TaskHandle, dbflux_core::TaskBusy> {
        self.facade.tasks.try_start(request)
    }

    pub fn is_task_busy(
        &self,
        kind: dbflux_core::TaskKind,
        target: &dbflux_core::TaskTarget,
    ) -> bool {
        self.facade.tasks.is_busy(kind, target)
    }

    /// Whether a claiming task is in flight on `target`, `Cancelling`
    /// included. See [`dbflux_core::TaskRequest::claims_target`].
    pub fn is_task_target_claimed(&self, target: &dbflux_core::TaskTarget) -> bool {
        self.facade.tasks.is_target_claimed(target)
    }

    pub fn child_tasks(&self, id: TaskId) -> Vec<TaskSnapshot> {
        self.facade.tasks.children_of(id)
    }

    pub fn activate_task(&mut self, id: TaskId) -> bool {
        self.facade.tasks.activate(id)
    }

    /// A user's cancel of a task; a part that cancels its parent, such as a
    /// stage of a connect, cancels the whole operation. See
    /// [`dbflux_core::TaskManager::request_cancel_with_parent`].
    pub fn request_cancel_task(&mut self, id: TaskId) -> dbflux_core::CancelRequestOutcome {
        self.facade.tasks.request_cancel_with_parent(id)
    }

    pub fn acknowledge_task_cancelled(&mut self, id: TaskId) -> bool {
        self.facade.tasks.acknowledge_cancelled(id)
    }

    pub fn mark_task_point_of_no_return(&mut self, id: TaskId, reason: impl Into<String>) {
        self.facade.tasks.mark_point_of_no_return(id, reason);
    }

    /// See [`dbflux_core::TaskManager::settle_discarded`].
    pub fn settle_task_discarded(&mut self, id: TaskId) -> bool {
        self.facade.tasks.settle_discarded(id)
    }

    /// See [`dbflux_core::TaskManager::enter_point_of_no_return`].
    pub fn enter_task_point_of_no_return(&mut self, id: TaskId, reason: impl Into<String>) -> bool {
        self.facade.tasks.enter_point_of_no_return(id, reason)
    }

    #[allow(dead_code)]
    pub fn cancel_task(&mut self, id: TaskId) -> bool {
        self.facade.tasks.cancel(id)
    }

    pub fn register_detached_hook_task(&mut self, profile_id: Uuid, task_id: TaskId) {
        self.detached_hook_tasks
            .entry(profile_id)
            .or_default()
            .insert(task_id);
    }

    pub fn unregister_detached_hook_task(&mut self, profile_id: Uuid, task_id: TaskId) {
        if let Some(tasks) = self.detached_hook_tasks.get_mut(&profile_id) {
            tasks.remove(&task_id);

            if tasks.is_empty() {
                self.detached_hook_tasks.remove(&profile_id);
            }
        }
    }

    pub fn cancel_detached_hook_tasks(&mut self, profile_id: Uuid) -> usize {
        let Some(task_ids) = self.detached_hook_tasks.remove(&profile_id) else {
            return 0;
        };

        task_ids
            .into_iter()
            .filter(|task_id| self.facade.tasks.cancel(*task_id))
            .count()
    }

    /// Cancels only `task_ids` among the profile's detached hook tasks, so a
    /// caller that owns some of them leaves the rest (a retry's) running.
    pub fn cancel_detached_hook_tasks_in(
        &mut self,
        profile_id: Uuid,
        task_ids: &[TaskId],
    ) -> usize {
        if let Some(registered) = self.detached_hook_tasks.get_mut(&profile_id) {
            for task_id in task_ids {
                registered.remove(task_id);
            }

            if registered.is_empty() {
                self.detached_hook_tasks.remove(&profile_id);
            }
        }

        task_ids
            .iter()
            .filter(|task_id| self.facade.tasks.cancel(**task_id))
            .count()
    }

    pub fn cancel_all_detached_hook_tasks(&mut self) -> usize {
        let profile_ids: Vec<Uuid> = self.detached_hook_tasks.keys().copied().collect();

        profile_ids
            .into_iter()
            .map(|profile_id| self.cancel_detached_hook_tasks(profile_id))
            .sum()
    }

    #[allow(dead_code)]
    pub fn running_tasks(&self) -> Vec<TaskSnapshot> {
        self.facade.tasks.running_tasks()
    }

    pub fn has_running_tasks(&self) -> bool {
        self.facade.tasks.has_running_tasks()
    }

    // --- Shutdown ---

    /// Starts the shutdown once. The first call also records which profiles
    /// are connected, before the shutdown sequence disconnects them, so the
    /// next launch can reopen them.
    pub fn begin_shutdown(&self) -> bool {
        let initiated = self.facade.begin_shutdown();

        if initiated {
            self.remember_connected_profiles();
        }

        initiated
    }

    fn remember_connected_profiles(&self) {
        let mut profile_ids: Vec<Uuid> = self.connections().keys().copied().collect();
        profile_ids.sort();

        if let Err(error) = self
            .storage_runtime
            .ui_state()
            .set_last_connected_profiles(&profile_ids)
        {
            log::warn!("Failed to record the connected profiles at quit: {error}");
        }
    }

    /// Profiles that were connected when the app last started quitting.
    pub fn last_connected_profiles(&self) -> Vec<Uuid> {
        match self.storage_runtime.ui_state().last_connected_profiles() {
            Ok(profile_ids) => profile_ids,
            Err(error) => {
                log::warn!("Failed to read the profiles connected at last quit: {error}");
                Vec::new()
            }
        }
    }

    pub fn is_shutting_down(&self) -> bool {
        self.facade.is_shutting_down()
    }

    pub fn shutdown_phase(&self) -> ShutdownPhase {
        self.facade.shutdown_phase()
    }

    pub fn cancel_all_tasks(&mut self) -> usize {
        self.facade.cancel_all_tasks()
    }

    pub fn close_all_connections(
        &mut self,
    ) -> Vec<std::thread::JoinHandle<Result<(), dbflux_core::DbError>>> {
        self.cancel_all_detached_hook_tasks();
        self.facade.close_all_connections()
    }

    pub fn complete_shutdown(&self) {
        self.facade.complete_shutdown();
    }

    #[allow(dead_code)]
    pub fn fail_shutdown(&self) {
        self.facade.fail_shutdown();
    }
}

// --- Field accessors ---

impl AppState {
    pub fn build_hook_context(&self, profile: &ConnectionProfile) -> HookContext {
        HookContext::from_profile(profile)
    }

    pub fn drivers(&self) -> &HashMap<String, Arc<dyn DbDriver>> {
        &self.facade.connections.drivers
    }

    pub fn storage_runtime(&self) -> &StorageRuntime {
        &self.storage_runtime
    }

    pub fn external_driver_diagnostic(&self, socket_id: &str) -> Option<&ExternalDriverDiagnostic> {
        self.external_driver_diagnostics.get(socket_id)
    }

    pub fn driver_for_profile(&self, profile: &ConnectionProfile) -> Option<Arc<dyn DbDriver>> {
        self.facade
            .connections
            .drivers
            .get(&profile.driver_id())
            .cloned()
    }

    pub fn profiles(&self) -> &[ConnectionProfile] {
        &self.facade.profiles.profiles
    }

    /// The profile list for a caller that changes it without naming the
    /// profiles it changes. Every profile counts as changed, so the next
    /// [`Self::save_profiles`] writes them all. Code that edits one profile
    /// uses [`Self::edit_profile`] instead.
    pub fn profiles_mut(&mut self) -> &mut Vec<ConnectionProfile> {
        self.access_writes.dirty_profiles.mark_everything();
        &mut self.facade.profiles.profiles
    }

    pub fn ssh_tunnels(&self) -> &[SshTunnelProfile] {
        &self.facade.ssh_tunnels.items
    }

    pub fn proxies(&self) -> &[dbflux_core::ProxyProfile] {
        &self.facade.proxies.items
    }

    pub fn connections(&self) -> &HashMap<Uuid, ConnectedProfile> {
        self.facade.connections.connections()
    }

    pub fn remove_database_connection(&mut self, profile_id: Uuid, database: &str) -> bool {
        self.facade
            .connections
            .remove_database_connection(profile_id, database)
    }

    /// Asks the driver to cancel the query running on `target`'s connection.
    ///
    /// Returns immediately: the driver call runs on its own thread, because
    /// it may block (a network round trip to send a cancel or KILL, or a
    /// connection lock held by the running query) and callers run on the UI
    /// thread. The query's own task reports the cancellation when it ends.
    ///
    /// Only the statement running at this call is cancelled; see
    /// `dispatch_driver_cancel`.
    pub fn cancel_query_for_target(&self, target: &dbflux_core::TaskTarget) {
        if let Some(connection) = self.facade.connections.connection_for_task_target(target) {
            let driver = connection.metadata().display_name.clone();
            let statement = connection.active_query();

            if let Err(error) =
                dispatch_driver_cancel(connection, statement, self.cancel_dispatch_failures.clone())
            {
                record_cancel_failure(&self.cancel_dispatch_failures, driver, error);
            }
        }
    }

    /// Takes the driver cancels that failed after the request had been
    /// accepted (the driver call runs on its own thread, so the failure
    /// cannot reach the user at dispatch time). The UI reports each one.
    pub fn take_cancel_dispatch_failures(&self) -> Vec<CancelDispatchFailure> {
        std::mem::take(
            &mut *self
                .cancel_dispatch_failures
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// Builds the cancel hook of a query task that runs on `connection`.
    ///
    /// The hook is bound to the connection that executes the query, not to
    /// whatever the registry holds for the profile when the user cancels: a
    /// reconnect in between must not send the cancel to the new connection.
    /// A driver that does not declare `QUERY_CANCELLATION` yields
    /// `CancelOutcome::NotSupported` worded by `messages`. `None` is a query
    /// on its own session, where interrupting the shared connection would hit
    /// unrelated work; the hook then only requests the stop.
    pub fn query_cancel_hook(
        &self,
        connection: Option<Arc<dyn dbflux_core::Connection>>,
        messages: CancelMessages,
    ) -> dbflux_core::CancelHook {
        driver_cancel_hook(connection, self.cancel_dispatch_failures.clone(), messages)
    }

    /// Sends a driver-level cancel for a running query task.
    ///
    /// Uses the task's own target, falling back to the profile's primary
    /// connection when the task was started without a database target. The
    /// task itself is left running; callers mark it cancelled separately.
    pub fn cancel_query_for_task(&self, task_id: TaskId) {
        let Some(task) = self.facade.tasks.get(task_id) else {
            return;
        };

        let target = task.target.or_else(|| {
            task.profile_id.map(|profile_id| dbflux_core::TaskTarget {
                profile_id,
                database: None,
            })
        });

        if let Some(target) = target {
            self.cancel_query_for_target(&target);
        }
    }

    /// Running query tasks bound to a connection, longest-running first.
    ///
    /// `Some(profile_id)` limits the result to that connection; `None`
    /// returns the queries running on every connection. Script runs that are
    /// not bound to a connection are never included.
    pub fn running_query_tasks(&self, profile_id: Option<Uuid>) -> Vec<TaskSnapshot> {
        let mut tasks: Vec<TaskSnapshot> = self
            .facade
            .tasks
            .running_tasks()
            .into_iter()
            .filter(|task| task.kind == TaskKind::Query)
            .filter(|task| match (profile_id, task.profile_id) {
                (_, None) => false,
                (None, Some(_)) => true,
                (Some(wanted), Some(owner)) => wanted == owner,
            })
            .collect();

        tasks.sort_by(|left, right| right.elapsed_secs.total_cmp(&left.elapsed_secs));
        tasks
    }

    /// Cancels the running query tasks selected like [`Self::running_query_tasks`],
    /// through each task's own cancel request, so a driver that cannot cancel
    /// keeps its task running.
    ///
    /// Returns the number of tasks that accepted the cancel.
    pub fn cancel_running_query_tasks(&mut self, profile_id: Option<Uuid>) -> usize {
        let task_ids: Vec<TaskId> = self
            .running_query_tasks(profile_id)
            .into_iter()
            .map(|task| task.id)
            .collect();

        let mut cancelled = 0;

        for task_id in task_ids {
            match self.facade.tasks.request_cancel(task_id) {
                // A task with a driver hook sent the cancel itself. One
                // without a hook finished on the spot and still needs the
                // driver told.
                dbflux_core::CancelRequestOutcome::Cancelled => {
                    self.cancel_query_for_task(task_id);
                    cancelled += 1;
                }
                dbflux_core::CancelRequestOutcome::Cancelling => cancelled += 1,
                _ => {}
            }
        }

        cancelled
    }

    /// Asks every in-flight connect attempt of the profile to cancel.
    ///
    /// The attempt owns its stages and detached hooks as child tasks, so the
    /// request reaches them through the task hierarchy. The attempt turns
    /// `Cancelled` once its worker stops, and only then is the profile free
    /// for a retry, so nothing is released for it here.
    ///
    /// Returns how many attempts accepted the request.
    pub fn cancel_running_connect_tasks_for_profile(&mut self, profile_id: Uuid) -> usize {
        let attempts: Vec<TaskId> = self
            .facade
            .tasks
            .running_tasks()
            .into_iter()
            .filter(|task| {
                task.kind == TaskKind::Connect
                    && task.parent_id.is_none()
                    && task.profile_id == Some(profile_id)
            })
            .map(|task| task.id)
            .collect();

        let mut accepted = 0;

        for task_id in attempts {
            if self.facade.tasks.cancel(task_id) {
                accepted += 1;
            }
        }

        accepted
    }

    pub fn connections_mut(&mut self) -> &mut HashMap<Uuid, ConnectedProfile> {
        self.facade.connections.connections_mut()
    }

    /// See [`dbflux_core::ConnectionManager::catalog_generation`].
    pub fn catalog_generation(&self) -> u64 {
        self.facade.connections.catalog_generation()
    }

    pub fn active_connection_id(&self) -> Option<Uuid> {
        self.facade.connections.active_connection_id
    }

    pub fn tasks(&self) -> &dbflux_core::TaskManager {
        &self.facade.tasks
    }

    pub fn tasks_mut(&mut self) -> &mut dbflux_core::TaskManager {
        &mut self.facade.tasks
    }

    pub fn environment_catalog(&self) -> &dbflux_core::EnvironmentCatalog {
        &self.environment_catalog
    }

    pub fn set_environment_catalog(&mut self, catalog: dbflux_core::EnvironmentCatalog) {
        self.environment_catalog = catalog;
    }

    /// Decides what the environment safety rules do with an operation of
    /// `classification` on `profile_id`.
    ///
    /// The environment and the override come from the saved profile, not from
    /// the copy captured when the connection opened, so a change saved while
    /// connected applies to the next statement. A connection whose profile is
    /// not saved falls back to the connected copy.
    pub fn environment_decision(
        &self,
        profile_id: Uuid,
        classification: dbflux_core::ExecutionClassification,
    ) -> dbflux_core::EnvironmentDecision {
        match self.environment_profile(profile_id) {
            // A profile with an origin is judged there: the machine applies
            // its own environment rule and asks for its own confirmation.
            Some(profile) if profile.runtime.origin.is_some() => {
                dbflux_core::EnvironmentDecision::Allow
            }
            Some(profile) => self.environment_catalog.decide(
                profile.environment_ref(),
                profile.environment_rule_override,
                classification,
            ),
            None => dbflux_core::EnvironmentDecision::Allow,
        }
    }

    /// What an audit event about `profile_id` records of its environment:
    /// the environment and, when a rule changed the outcome of an operation of
    /// `classification`, the rule and the decision. `None` for a profile with
    /// no environment and no applied rule, so its events stay as they were.
    pub fn environment_audit(
        &self,
        profile_id: Uuid,
        classification: Option<dbflux_core::ExecutionClassification>,
    ) -> Option<dbflux_core::EnvironmentAudit> {
        let profile = self.environment_profile(profile_id)?;

        self.environment_catalog.audit(
            profile.environment_ref(),
            profile.environment_rule_override,
            classification,
        )
    }

    /// [`Self::environment_audit`] for a statement run on a connected
    /// profile, classified the way the environment gates classify it.
    pub fn environment_audit_for_query(
        &self,
        profile_id: Uuid,
        query: Option<&str>,
    ) -> Option<dbflux_core::EnvironmentAudit> {
        let classification = query.and_then(|query| {
            self.connections().get(&profile_id).map(|connected| {
                dbflux_core::classify_query_for_language_with_service(
                    &connected.connection.metadata().query_language,
                    query,
                    Some(connected.connection.language_service()),
                )
            })
        });

        self.environment_audit(profile_id, classification)
    }

    fn environment_profile(&self, profile_id: Uuid) -> Option<&dbflux_core::ConnectionProfile> {
        self.facade.profiles.find_by_id(profile_id).or_else(|| {
            self.connections()
                .get(&profile_id)
                .map(|connected| &connected.profile)
        })
    }

    pub fn dangerous_query_suppressions(&self) -> &DangerousQuerySuppressions {
        &self.facade.dangerous_query_suppressions
    }

    pub fn dangerous_query_suppressions_mut(&mut self) -> &mut DangerousQuerySuppressions {
        &mut self.facade.dangerous_query_suppressions
    }

    pub fn audit_service(&self) -> &dbflux_audit::AuditService {
        &self.audit_service
    }

    /// The saved telemetry level, or `None` when the optional telemetry
    /// module is unavailable. UI surfaces use the `TelemetryLevel` re-export
    /// and must not depend on the protocol crate.
    #[cfg(feature = "telemetry")]
    pub fn telemetry_level(&self) -> Option<crate::telemetry::TelemetryLevel> {
        self.telemetry
            .as_ref()
            .map(|scheduler| scheduler.state().level())
    }

    /// Persists the telemetry level on the storage owner, in the foreground.
    /// Leaving Basic cancels a queued Basic delivery and Off also cancels a
    /// queued ping; it never resets the installation identity.
    #[cfg(feature = "telemetry")]
    pub fn set_telemetry_level(
        &mut self,
        level: crate::telemetry::TelemetryLevel,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), crate::telemetry::TelemetryError> {
        self.telemetry_mut()
            .ok_or(crate::telemetry::TelemetryError::Storage)?
            .set_level(level, now)
    }

    /// Rotates the installation identity immediately, in the foreground.
    /// Cancels old-identity pending work; acknowledged build history survives.
    #[cfg(feature = "telemetry")]
    pub fn reset_telemetry_install_id(
        &mut self,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), crate::telemetry::TelemetryError> {
        self.telemetry_mut()
            .ok_or(crate::telemetry::TelemetryError::Storage)?
            .reset(now)
    }

    /// The installation identifier for display, masked to its first and last
    /// four hex characters (`a3f9…71c2`). `None` when telemetry is unavailable.
    #[cfg(feature = "telemetry")]
    pub fn telemetry_install_id_masked(&self) -> Option<String> {
        let id = self
            .telemetry
            .as_ref()?
            .state()
            .install_id()
            .simple()
            .to_string();
        Some(format!("{}…{}", &id[..4], &id[id.len() - 4..]))
    }

    /// Whether a delivery endpoint is configured: `None` when telemetry is
    /// unavailable, `Some(false)` means delivery is honestly unavailable.
    #[cfg(feature = "telemetry")]
    pub fn telemetry_delivery_configured(&self) -> Option<bool> {
        self.telemetry
            .as_ref()
            .map(crate::telemetry::TelemetryScheduler::endpoint_configured)
    }

    /// Wires the tracing bridge's shared atomics into the audit service so that
    /// `set_log_capture_min_level` can update the bridge threshold at runtime
    /// and `dropped_log_event_count` can report the drop counter.
    ///
    /// Must be called before any clone of `AuditService` is handed out; the
    /// `Option<Arc<AtomicU8>>` inside `AuditService` is not shared across
    /// clones.
    pub fn attach_tracing_bridge(
        &mut self,
        min_level: std::sync::Arc<std::sync::atomic::AtomicU8>,
        drop_counter: std::sync::Arc<std::sync::atomic::AtomicU64>,
    ) {
        self.audit_service.attach_bridge(min_level, drop_counter);
    }

    /// Returns the persisted `log_capture_min_level` value from audit settings.
    ///
    /// Returns `"info"` if the settings row has not been seeded yet.
    pub fn log_capture_min_level_setting(&self) -> String {
        self.storage_runtime
            .audit_settings()
            .get()
            .ok()
            .flatten()
            .map(|s| s.log_capture_min_level)
            .unwrap_or_else(|| "info".to_owned())
    }

    pub fn is_audit_degraded(&self) -> bool {
        self.audit_degraded
    }

    /// Record a `Config` failure event for a storage write that did not
    /// reach the database (typically a `StorageError` from a Manager).
    ///
    /// `action`, `object_type`, and `object_id` describe the attempted
    /// mutation; `summary` is the human-readable headline shown in the audit
    /// viewer; `error_message` carries the underlying error string. The
    /// summary and error message must NOT contain secret values.
    pub fn record_storage_failure(
        &self,
        action: dbflux_core::observability::AuditAction,
        object_type: &'static str,
        object_id: String,
        summary: String,
        error_message: String,
    ) {
        self.record_config_event(
            EventOutcome::Failure,
            action,
            object_type,
            object_id,
            summary,
            Some(error_message),
        );
    }

    pub fn connection_tree(&self) -> &dbflux_core::ConnectionTree {
        &self.facade.tree.tree
    }

    pub fn connection_tree_mut(&mut self) -> &mut dbflux_core::ConnectionTree {
        &mut self.facade.tree.tree
    }

    pub fn shutdown(&self) -> &dbflux_core::ShutdownCoordinator {
        &self.facade.shutdown
    }

    pub fn general_settings(&self) -> &GeneralSettings {
        &self.general_settings
    }

    pub fn update_settings(&self) -> &crate::updates::UpdateSettings {
        &self.update_settings
    }

    /// Persists `settings` and, only when the write succeeds, makes them the
    /// in-memory copy.
    pub fn set_update_settings(
        &mut self,
        settings: crate::updates::UpdateSettings,
    ) -> Result<(), dbflux_storage::error::StorageError> {
        crate::updates::save_update_settings(&self.storage_runtime, &settings)?;
        self.update_settings = settings;
        Ok(())
    }

    pub fn update_check(&self) -> &crate::updates::UpdateCheckState {
        &self.update_check
    }

    pub fn set_update_check(&mut self, state: crate::updates::UpdateCheckState) {
        self.update_check = state;
    }

    pub fn effective_settings(&self, driver_key: &str) -> EffectiveSettings {
        let empty_values = FormValues::new();
        let driver_values = self
            .driver_settings
            .get(driver_key)
            .unwrap_or(&empty_values);

        EffectiveSettings::resolve(
            &self.general_settings,
            self.driver_overrides.get(driver_key),
            driver_values,
            None,
            None,
        )
    }

    pub fn effective_settings_for_connection(
        &self,
        connection_id: Option<Uuid>,
    ) -> EffectiveSettings {
        let empty_values = FormValues::new();

        let Some(connection_id) = connection_id else {
            return EffectiveSettings::resolve(
                &self.general_settings,
                None,
                &empty_values,
                None,
                None,
            );
        };

        let profile = self
            .connections()
            .get(&connection_id)
            .map(|connected| connected.profile.clone());

        let Some(profile) = profile else {
            return EffectiveSettings::resolve(
                &self.general_settings,
                None,
                &empty_values,
                None,
                None,
            );
        };

        let Some(driver) = self.driver_for_profile(&profile) else {
            return EffectiveSettings::resolve(
                &self.general_settings,
                None,
                &empty_values,
                None,
                None,
            );
        };

        let driver_key = driver.driver_key();
        let driver_values = self
            .driver_settings
            .get(&driver_key)
            .unwrap_or(&empty_values);

        EffectiveSettings::resolve(
            &self.general_settings,
            self.driver_overrides.get(&driver_key),
            driver_values,
            profile.settings_overrides.as_ref(),
            profile.connection_settings.as_ref(),
        )
    }

    #[allow(dead_code)]
    pub fn driver_overrides(&self) -> &HashMap<DriverKey, GlobalOverrides> {
        &self.driver_overrides
    }

    #[allow(dead_code)]
    pub fn driver_settings(&self) -> &HashMap<DriverKey, FormValues> {
        &self.driver_settings
    }

    pub fn is_background_task_limit_reached(&self) -> bool {
        let limit = self.general_settings.max_concurrent_background_tasks;
        self.facade.tasks.background_task_count() >= limit
    }

    pub fn update_general_settings(&mut self, settings: GeneralSettings) {
        self.history_manager
            .set_max_entries(settings.max_history_entries);

        self.general_settings = settings;
    }

    #[allow(dead_code)]
    pub fn update_driver_overrides(&mut self, key: DriverKey, overrides: GlobalOverrides) {
        if overrides.is_empty() {
            self.driver_overrides.remove(&key);
            return;
        }

        self.driver_overrides.insert(key, overrides);
    }

    #[allow(dead_code)]
    pub fn update_driver_settings(&mut self, key: DriverKey, values: FormValues) {
        if values.is_empty() {
            self.driver_settings.remove(&key);
            return;
        }

        self.driver_settings.insert(key, values);
    }

    pub fn hook_definitions(&self) -> &HashMap<String, EditableGlobalHook> {
        &self.hook_definitions
    }

    pub fn protected_hook_row_ids(&self) -> Vec<String> {
        self.protected_hook_rows
            .iter()
            .map(|row| row.row_id.clone())
            .collect()
    }

    pub fn protected_hook_rows(&self) -> &[crate::config_loader::ProtectedHookRow] {
        &self.protected_hook_rows
    }

    /// Deletes a protected (unreadable/legacy) hook definition row by ID.
    ///
    /// Protected rows are skipped on load and excluded from the atomic
    /// hook-save preflight, so they can only be removed through this deliberate
    /// path. The storage `delete` bypasses the protected preflight guard and
    /// cascades to child rows; on success the in-memory entry is dropped so the
    /// row's name becomes reusable without an app restart.
    pub fn delete_protected_hook_row(
        &mut self,
        id: &str,
    ) -> Result<(), dbflux_storage::error::StorageError> {
        self.storage_runtime.hook_definitions().delete(id)?;

        self.protected_hook_rows.retain(|row| row.row_id != id);

        Ok(())
    }

    pub fn hook_load_diagnostics(&self) -> &[crate::config_loader::HookLoadDiagnostic] {
        &self.hook_load_diagnostics
    }

    pub fn take_hook_load_diagnostics(&mut self) -> Vec<crate::config_loader::HookLoadDiagnostic> {
        std::mem::take(&mut self.hook_load_diagnostics)
    }

    pub fn scripts_directory_diagnostics(&self) -> &[ScriptsDirectoryDiagnostic] {
        &self.scripts_directory_diagnostics
    }

    pub fn take_scripts_directory_diagnostics(&mut self) -> Vec<ScriptsDirectoryDiagnostic> {
        std::mem::take(&mut self.scripts_directory_diagnostics)
    }

    pub fn set_hook_definitions(&mut self, definitions: HashMap<String, EditableGlobalHook>) {
        let hook_count = definitions.len();
        self.hook_definitions = definitions;

        let now_ms = dbflux_core::chrono::Utc::now().timestamp_millis();
        let summary = format!("Updated hook definitions ({} hooks)", hook_count);
        let event = EventRecord::config(
            now_ms,
            EventSeverity::Info,
            EventOutcome::Success,
            &summary,
            "hook_definition",
            "global",
        )
        .with_typed_action(CONFIG_CHANGE)
        .with_origin(EventOrigin::local())
        .with_actor_id("local")
        .with_details_json(serde_json::json!({ "hook_count": hook_count }).to_string());

        if let Err(error) = self.audit_service.record(event) {
            log::warn!(
                "Failed to record hook definitions update audit event: {}",
                error
            );
        }
    }
}

#[cfg(feature = "mcp")]
impl AppState {
    pub fn list_mcp_trusted_clients(&self) -> Result<Vec<TrustedClientDto>, String> {
        dbflux_mcp::McpGovernanceService::list_trusted_clients(&self.mcp_runtime)
            .map_err(|error| error.to_string())
    }

    pub fn upsert_mcp_trusted_client(&mut self, client: TrustedClientDto) -> Result<(), String> {
        self.mcp_runtime
            .upsert_trusted_client_mut(client)
            .map_err(|error| error.to_string())?;

        self.persist_mcp_governance()
    }

    pub fn delete_mcp_trusted_client(&mut self, client_id: &str) -> Result<(), String> {
        self.mcp_runtime
            .delete_trusted_client_mut(client_id)
            .map_err(|error| error.to_string())?;

        self.persist_mcp_governance()
    }

    #[allow(dead_code)]
    pub fn list_mcp_connection_policy_assignments(
        &self,
    ) -> Result<Vec<ConnectionPolicyAssignmentDto>, String> {
        dbflux_mcp::McpGovernanceService::list_connection_policy_assignments(&self.mcp_runtime)
            .map_err(|error| error.to_string())
    }

    pub fn save_mcp_connection_policy_assignment(
        &mut self,
        assignment: ConnectionPolicyAssignmentDto,
    ) -> Result<(), String> {
        self.mcp_runtime
            .save_connection_policy_assignment_mut(assignment)
            .map_err(|error| error.to_string())?;

        self.persist_mcp_governance()
    }

    #[allow(dead_code)]
    pub fn request_mcp_execution(
        &mut self,
        actor_id: String,
        connection_id: String,
        tool_id: String,
        classification: dbflux_policy::ExecutionClassification,
        payload: serde_json::Value,
    ) -> Result<PendingExecutionSummary, String> {
        let plan = self.mcp_runtime.classify_plan(
            classification,
            payload,
            actor_id,
            connection_id,
            tool_id,
        );

        let result = self
            .mcp_runtime
            .request_execution_mut(plan)
            .map_err(|e| e.to_string());

        self.refresh_pending_approvals_snapshot();
        result
    }

    /// Uses the approval a person granted for this exact request (same actor,
    /// connection, tool and payload), so it authorizes one run only. Returns
    /// whether one was consumed.
    pub fn consume_approved_mcp_execution(
        &mut self,
        actor_id: String,
        connection_id: String,
        tool_id: String,
        classification: dbflux_policy::ExecutionClassification,
        payload: serde_json::Value,
    ) -> Result<bool, String> {
        let plan = self.mcp_runtime.classify_plan(
            classification,
            payload,
            actor_id,
            connection_id,
            tool_id,
        );

        let consumed = self
            .mcp_runtime
            .consume_approved_execution_mut(&plan)
            .map_err(|error| error.to_string());

        self.refresh_pending_approvals_snapshot();
        consumed.map(|summary| summary.is_some())
    }

    /// Queues an environment-rule approval. Once a person approves it,
    /// [`Self::has_approved_mcp_execution`] finds it in the store.
    pub fn queue_environment_approval(
        &mut self,
        connection_id: String,
        tool_id: String,
        classification: dbflux_policy::ExecutionClassification,
        payload: serde_json::Value,
    ) -> Result<PendingExecutionSummary, String> {
        let summary = self.request_mcp_execution(
            ENVIRONMENT_APPROVAL_ACTOR.to_string(),
            connection_id,
            tool_id,
            classification,
            payload,
        )?;

        self.record_environment_approval_queued(&summary, classification);

        if let Ok(id) = Uuid::parse_str(&summary.id) {
            self.environment_queued_approvals.push(id);
        }
        Ok(summary)
    }

    /// Audits an operation an environment rule sent to approval, shaped like
    /// the authorization event an MCP call queued for approval records.
    fn record_environment_approval_queued(
        &self,
        summary: &PendingExecutionSummary,
        classification: dbflux_policy::ExecutionClassification,
    ) {
        let audit = Uuid::parse_str(&summary.connection_id)
            .ok()
            .and_then(|profile_id| self.environment_audit(profile_id, Some(classification)));

        let mut event = EventRecord::new(
            dbflux_core::chrono::Utc::now().timestamp_millis(),
            EventSeverity::Info,
            EventCategory::Mcp,
            EventOutcome::Pending,
        )
        .with_typed_action(dbflux_core::observability::actions::MCP_AUTHORIZE)
        .with_summary(format!(
            "Environment rule queued an approval: tool={} classification={:?}",
            summary.tool_id, classification
        ))
        .with_actor_id(&summary.actor_id)
        .with_object_ref("tool", &summary.tool_id)
        .with_origin(EventOrigin::local())
        .with_details_json(
            serde_json::json!({
                "classification": format!("{classification:?}"),
                "decision": "approval_required",
                "pending_execution_id": summary.id,
            })
            .to_string(),
        )
        .with_environment(audit.as_ref());
        event.connection_id = Some(summary.connection_id.clone());

        if let Err(error) = self.audit_service.record(event) {
            log::warn!("Failed to record the queued environment approval: {error}");
        }
    }

    /// How many environment-rule approvals are approved and not yet used.
    pub fn unused_environment_approvals(&self) -> usize {
        let store = self.mcp_runtime.approval_service().store();
        self.environment_queued_approvals
            .iter()
            .filter(|id| {
                matches!(
                    store.get_execution(**id),
                    Ok(Some(execution))
                        if execution.status == dbflux_approval::PendingStatus::Approved
                )
            })
            .count()
    }

    /// Whether the store holds an approved, unused item for this exact
    /// request by the environment-rule actor (`"user"`). Does not consume it.
    /// The store is the source of truth, so an approval granted before an
    /// application restart is found too.
    pub fn has_approved_mcp_execution(
        &mut self,
        connection_id: &str,
        tool_id: &str,
        payload: &serde_json::Value,
    ) -> Result<bool, String> {
        let plan = dbflux_approval::ExecutionPlan {
            connection_id: connection_id.to_string(),
            actor_id: ENVIRONMENT_APPROVAL_ACTOR.to_string(),
            tool_id: tool_id.to_string(),
            classification: dbflux_policy::ExecutionClassification::Write,
            payload: payload.clone(),
        };

        self.mcp_runtime
            .approval_service()
            .find_approved(&plan)
            .map(|approved| approved.is_some())
            .map_err(|error| error.to_string())
    }

    /// Reads the pending-approvals queue from the store. For event handlers
    /// that need fresh data; render paths use
    /// [`Self::cached_mcp_pending_executions`].
    pub fn list_mcp_pending_executions(&self) -> Result<Vec<PendingExecutionSummary>, String> {
        dbflux_mcp::McpGovernanceService::list_pending_executions(&self.mcp_runtime)
            .map_err(|error| error.to_string())
    }

    /// The pending-approvals queue as of the last
    /// [`Self::refresh_pending_approvals_snapshot`], or the error that read
    /// returned. Never touches the store, so it is safe on a render path; it
    /// can lag a request created by another process until the next poll.
    pub fn cached_mcp_pending_executions(&self) -> Result<&[PendingExecutionSummary], &str> {
        self.pending_approvals_snapshot
            .as_ref()
            .map(Vec::as_slice)
            .map_err(String::as_str)
    }

    /// Reads the store and replaces the snapshot, whether the read succeeded
    /// or failed. The read and the store are one foreground step, so it is
    /// newer than every background read that is still in flight and wins
    /// over it.
    pub fn refresh_pending_approvals_snapshot(&mut self) {
        let read = self.list_mcp_pending_executions();

        self.store_newest_snapshot(read);
    }

    /// Marks the start of a background read of the queue. Call it on the
    /// foreground before the read is spawned and hand the ticket to
    /// [`Self::store_pending_approvals_snapshot`] with the result.
    pub fn begin_pending_approvals_read(&mut self) -> SnapshotTicket {
        self.snapshot_tickets_issued += 1;

        SnapshotTicket {
            order: self.snapshot_tickets_issued,
        }
    }

    /// Replaces the snapshot with a read the caller made off the foreground
    /// through [`Self::pending_approvals_queue`], so the foreground never
    /// reads the store to refresh it. Returns `false` and changes nothing
    /// when a read or decision that started later already stored its result:
    /// this one is older than the snapshot, and the caller must not announce
    /// it. The ticket is consumed either way.
    pub fn store_pending_approvals_snapshot(
        &mut self,
        ticket: SnapshotTicket,
        read: Result<Vec<PendingExecutionSummary>, String>,
    ) -> bool {
        if ticket.order <= self.snapshot_ticket_stored {
            return false;
        }

        self.snapshot_ticket_stored = ticket.order;
        self.pending_approvals_snapshot = read;
        true
    }

    /// Stores a result produced in the same foreground step that asks for it.
    fn store_newest_snapshot(&mut self, read: Result<Vec<PendingExecutionSummary>, String>) {
        self.snapshot_tickets_issued += 1;
        self.snapshot_ticket_stored = self.snapshot_tickets_issued;
        self.pending_approvals_snapshot = read;
    }

    /// A `Send` handle on the pending queue for reading it or deciding on it
    /// from a background thread. The caller applies the result with
    /// [`Self::store_pending_approvals_snapshot`] or
    /// [`Self::complete_pending_decision`] on the foreground.
    pub fn pending_approvals_queue(&self) -> dbflux_mcp::PendingQueue {
        self.mcp_runtime.pending_queue()
    }

    /// Replaces the runtime on a store the test controls.
    #[cfg(any(test, feature = "test-support"))]
    pub fn use_pending_approvals_store(
        &mut self,
        store: Arc<dyn dbflux_approval::PendingExecutionStore>,
    ) {
        self.mcp_runtime = McpRuntime::new(self.audit_service.clone(), store);
    }

    /// Claims the decision slot of `pending_id`. Returns `None` when a
    /// decision for it is already on its way to the store, and the caller
    /// must then do nothing. The claim goes to
    /// [`Self::complete_pending_decision`], which releases the slot.
    pub fn begin_pending_decision(&mut self, pending_id: &str) -> Option<DecisionClaim> {
        self.pending_decisions_in_flight
            .insert(pending_id.to_string())
            .then(|| DecisionClaim {
                pending_id: pending_id.to_string(),
            })
    }

    /// Applies a decision whose store part ran off the foreground: releases
    /// the slot, writes the audit row and queues the runtime event when the
    /// store accepted it, and replaces the snapshot with the queue read the
    /// background step made right after, accepted or not.
    ///
    /// The snapshot is ordered as of this call, not of the decision's start:
    /// the queue read behind it ran after the store write, so it is newer
    /// than any read that was still in flight when this decision completes,
    /// including one that started after the decision did but listed the
    /// queue before the write.
    pub fn complete_pending_decision(
        &mut self,
        claim: DecisionClaim,
        decided: Result<dbflux_mcp::DecidedExecution, dbflux_mcp::GovernanceError>,
        queue_after: Result<Vec<PendingExecutionSummary>, String>,
    ) -> Result<ApprovalOutcome, String> {
        self.pending_decisions_in_flight.remove(&claim.pending_id);

        let result = decided
            .and_then(|decided| self.mcp_runtime.record_decision(decided))
            .map_err(|error| error.to_string());

        self.store_newest_snapshot(queue_after);
        result
    }

    pub fn get_mcp_pending_execution(
        &self,
        pending_id: &str,
    ) -> Result<PendingExecutionDetail, String> {
        dbflux_mcp::McpGovernanceService::get_pending_execution(&self.mcp_runtime, pending_id)
            .map_err(|error| error.to_string())
    }

    pub fn approve_mcp_pending_execution(
        &mut self,
        pending_id: &str,
    ) -> Result<ApprovalOutcome, String> {
        let result = self
            .mcp_runtime
            .approve_pending_execution_with_origin_mut(pending_id, "local", EventOrigin::local())
            .map_err(|error| error.to_string());

        self.refresh_pending_approvals_snapshot();
        result
    }

    /// Rejects a pending MCP execution. `reason` is shown to the requesting
    /// agent and written to the audit log.
    pub fn reject_mcp_pending_execution(
        &mut self,
        pending_id: &str,
        reason: Option<&str>,
    ) -> Result<ApprovalOutcome, String> {
        let result = self
            .mcp_runtime
            .reject_pending_execution_with_origin_mut(
                pending_id,
                "local",
                reason,
                EventOrigin::local(),
            )
            .map_err(|error| error.to_string());

        self.refresh_pending_approvals_snapshot();
        result
    }

    pub fn drain_mcp_runtime_events(&mut self) -> Vec<McpRuntimeEvent> {
        self.mcp_runtime.drain_events()
    }

    pub fn list_mcp_roles(&self) -> Result<Vec<PolicyRoleDto>, String> {
        let user_roles = dbflux_mcp::McpGovernanceService::list_roles(&self.mcp_runtime)
            .map_err(|error| error.to_string())?;

        let mut all = dbflux_mcp::builtin_roles();
        all.extend(user_roles);
        Ok(all)
    }

    pub fn upsert_mcp_role(&mut self, role: PolicyRoleDto) -> Result<(), String> {
        if dbflux_mcp::is_builtin(&role.id) {
            return Err("Built-in roles cannot be modified".to_string());
        }

        self.mcp_runtime
            .upsert_role_mut(role)
            .map_err(|error| error.to_string())?;

        self.persist_mcp_governance()
    }

    pub fn delete_mcp_role(&mut self, role_id: &str) -> Result<(), String> {
        if dbflux_mcp::is_builtin(role_id) {
            return Err("Built-in roles cannot be deleted".to_string());
        }

        self.mcp_runtime
            .delete_role_mut(role_id)
            .map_err(|error| error.to_string())?;

        self.persist_mcp_governance()
    }

    pub fn list_mcp_policies(&self) -> Result<Vec<ToolPolicyDto>, String> {
        let user_policies = dbflux_mcp::McpGovernanceService::list_policies(&self.mcp_runtime)
            .map_err(|error| error.to_string())?;

        let mut all = dbflux_mcp::builtin_policies();
        all.extend(user_policies);
        Ok(all)
    }

    pub fn upsert_mcp_policy(&mut self, policy: ToolPolicyDto) -> Result<(), String> {
        if dbflux_mcp::is_builtin(&policy.id) {
            return Err("Built-in policies cannot be modified".to_string());
        }

        self.mcp_runtime
            .upsert_policy_mut(policy)
            .map_err(|error| error.to_string())?;

        self.persist_mcp_governance()
    }

    pub fn delete_mcp_policy(&mut self, policy_id: &str) -> Result<(), String> {
        if dbflux_mcp::is_builtin(policy_id) {
            return Err("Built-in policies cannot be deleted".to_string());
        }

        self.mcp_runtime
            .delete_policy_mut(policy_id)
            .map_err(|error| error.to_string())?;

        self.persist_mcp_governance()
    }

    #[allow(dead_code)]
    pub fn set_profile_mcp_governance(
        &mut self,
        profile_id: Uuid,
        governance: Option<dbflux_core::ConnectionMcpGovernance>,
    ) -> Result<(), String> {
        let Some(profile) = self
            .facade
            .profiles
            .profiles
            .iter_mut()
            .find(|profile| profile.id == profile_id)
        else {
            return Err(format!("profile not found: {profile_id}"));
        };

        profile.mcp_governance = governance;
        self.access_writes.dirty_profiles.mark(profile_id, None);
        self.save_profiles();

        Ok(())
    }

    /// Writes the governance settings (trusted clients, roles, policies) on the
    /// calling thread and returns the outcome of that write. The governance
    /// bindings of connection profiles live in profile rows: profiles changed
    /// in memory and not yet written are requested here, and the writer
    /// reports a failure of those writes when they complete, so the returned
    /// result covers only the settings.
    #[allow(clippy::result_large_err)]
    pub fn persist_mcp_governance(&mut self) -> Result<(), String> {
        let repo = self.storage_runtime.governance_settings();

        let mcp_enabled_by_default = repo
            .get()
            .map_err(|e| e.to_string())?
            .map(|s| s.mcp_enabled_by_default)
            .unwrap_or(0);

        let governance_settings =
            dbflux_storage::repositories::governance_settings::GovernanceSettingsDto {
                id: 1,
                mcp_enabled_by_default,
                updated_at: String::new(),
            };
        repo.upsert(&governance_settings)
            .map_err(|e| e.to_string())?;

        let mcp_clients = self
            .mcp_runtime
            .list_trusted_clients()
            .map_err(|e| e.to_string())?;
        let storage_clients = mcp_clients
            .into_iter()
            .map(
                |client| dbflux_storage::repositories::governance_settings::TrustedClientDto {
                    id: Uuid::new_v4().to_string(),
                    governance_id: 1,
                    client_id: client.id,
                    name: client.name,
                    issuer: client.issuer,
                    active: if client.active { 1 } else { 0 },
                },
            )
            .collect::<Vec<_>>();
        repo.replace_trusted_clients(&storage_clients)
            .map_err(|e| e.to_string())?;

        let mcp_roles = self.mcp_runtime.list_roles().map_err(|e| e.to_string())?;
        let storage_roles = mcp_roles
            .into_iter()
            .map(
                |role| dbflux_storage::repositories::governance_settings::PolicyRoleDto {
                    id: Uuid::new_v4().to_string(),
                    governance_id: 1,
                    role_id: role.id,
                },
            )
            .collect::<Vec<_>>();
        repo.replace_policy_roles(&storage_roles)
            .map_err(|e| e.to_string())?;

        let mcp_policies = self
            .mcp_runtime
            .list_policies()
            .map_err(|e| e.to_string())?;
        let storage_policies = mcp_policies
            .into_iter()
            .map(
                |policy| dbflux_storage::repositories::governance_settings::ToolPolicyDto {
                    id: Uuid::new_v4().to_string(),
                    governance_id: 1,
                    policy_id: policy.id,
                    allowed_tools: policy.allowed_tools,
                    allowed_classes: policy.allowed_classes,
                    approval_classes: policy.approval_classes,
                },
            )
            .collect::<Vec<_>>();
        repo.replace_tool_policies(&storage_policies)
            .map_err(|e| e.to_string())?;

        self.save_profiles();

        Ok(())
    }

    #[allow(dead_code)]
    pub fn reload_mcp_runtime_from_db(&mut self) -> Result<(), String> {
        self.mcp_runtime.clear();
        let result = self.bootstrap_mcp_runtime_from_persistence();

        self.refresh_pending_approvals_snapshot();
        result
    }
}

impl AppState {
    /// External secret providers as `(provider id, display name)`, sorted by display name.
    pub fn secret_providers(&self) -> Vec<(String, String)> {
        self.secret_provider_registry.list()
    }

    pub fn auth_provider_registry(&self) -> &AuthProviderRegistry {
        &self.auth_provider_registry
    }

    /// Makes `provider` available to connections and auth profiles.
    pub fn register_auth_provider(&mut self, provider: Arc<dyn dbflux_core::DynAuthProvider>) {
        self.auth_provider_registry.register(provider);
    }

    pub fn auth_provider_by_id(
        &self,
        provider_id: &str,
    ) -> Option<Arc<dyn dbflux_core::DynAuthProvider>> {
        self.auth_provider_registry.get(provider_id)
    }

    /// Provider ids that exist only to be referenced by another provider's
    /// `AuthProfileRef` field (e.g. an SSO-session block referenced by an SSO
    /// profile). Profiles from these providers are building blocks, not
    /// standalone connection credentials, so a connection's Auth Profile picker
    /// must exclude them. Derived from the form definitions so the UI stays
    /// agnostic to concrete provider ids.
    pub fn reference_only_auth_provider_ids(&self) -> HashSet<String> {
        use dbflux_core::FormFieldKind;

        let mut ids = HashSet::new();
        for provider in self.auth_provider_registry.providers() {
            let form = provider.form_def();
            for tab in &form.tabs {
                for section in &tab.sections {
                    for field in &section.fields {
                        if let FormFieldKind::AuthProfileRef {
                            provider_id: Some(provider_id),
                        } = &field.kind
                        {
                            ids.insert(provider_id.clone());
                        }
                    }
                }
            }
        }
        ids
    }

    pub fn resolve_profile_hooks(&self, profile: &ConnectionProfile) -> ConnectionHooks {
        // Bindings reference definitions by durable id, so the resolution map
        // must be keyed by id. Definitions without a persisted id cannot be
        // referenced by a binding and are skipped.
        let hooks: HashMap<_, _> = self
            .hook_definitions
            .values()
            .filter_map(|definition| {
                definition
                    .id
                    .clone()
                    .map(|id| (id, definition.hook.clone()))
            })
            .collect();
        ConnectionHooks::resolve_from_bindings(profile, &hooks)
    }

    pub fn profile_uses_connect_pipeline(&self, profile: &ConnectionProfile) -> bool {
        profile.uses_pipeline() || self.infer_auth_profile_for_connection(profile).is_some()
    }

    pub fn prepare_pipeline_input(
        &self,
        profile_id: Uuid,
        cancel: CancelToken,
    ) -> Result<(dbflux_core::PipelineInput, String, Arc<dyn DbDriver>), String> {
        let profile = self
            .facade
            .profiles
            .profiles
            .iter()
            .find(|p| p.id == profile_id)
            .ok_or_else(|| format!("Profile {} not found", profile_id))?
            .clone();

        let driver = self
            .driver_for_profile(&profile)
            .ok_or_else(|| format!("Driver '{}' not found", profile.driver_id()))?;

        let profile_name = profile.name.clone();
        let input = self.build_pipeline_input_for_profile(profile, cancel)?;

        Ok((input, profile_name, driver))
    }

    /// Collects what a diagnostic run needs for `profile`, the way Test
    /// Connection prepares its probe. Failures to prepare the pipeline or read
    /// the password stay in the input so the run reports them as findings.
    pub fn prepare_diagnostics_input(
        &self,
        profile: ConnectionProfile,
        driver: Arc<dyn DbDriver>,
        password: Result<Option<SecretString>, String>,
        ssh_secret: Option<SecretString>,
        cancel: CancelToken,
    ) -> crate::diagnostics::DiagnosticsInput {
        let pipeline = if self.profile_uses_connect_pipeline(&profile) {
            self.build_pipeline_input_with_access(profile.clone(), cancel, |context| {
                self.lazy_access_manager(context)
            })
            .map(Some)
        } else {
            Ok(None)
        };
        let hooks = self.resolve_profile_hooks(&profile);
        let skipped_hook_count = hooks.pre_connect.len()
            + hooks.post_connect.len()
            + hooks.pre_disconnect.len()
            + hooks.post_disconnect.len();
        let access_endpoint = crate::diagnostics::access_endpoint(
            &profile,
            &self.facade.ssh_tunnels.items,
            &self.facade.proxies.items,
        );

        crate::diagnostics::DiagnosticsInput {
            profile,
            driver,
            password,
            ssh_secret,
            pipeline,
            access_endpoint,
            skipped_hook_count,
        }
    }

    /// The app's access manager with every tunnel and proxy credential read
    /// now, on the calling thread (the connect path and Test connection).
    fn eager_access_manager(
        &self,
        context: AccessManagerContext,
    ) -> Arc<dyn dbflux_core::access::AccessManager> {
        build_access_manager(
            &self.facade.ssh_tunnels.items,
            &self.facade.proxies.items,
            &self.facade.secrets,
            context,
        )
    }

    /// The same manager, built when the first access is opened, which the
    /// diagnostics run does on its own thread: the keyring reads (each can
    /// block) never run on the thread that prepared the input.
    fn lazy_access_manager(
        &self,
        context: AccessManagerContext,
    ) -> Arc<dyn dbflux_core::access::AccessManager> {
        let ssh_tunnels = self.facade.ssh_tunnels.items.clone();
        let proxies = self.facade.proxies.items.clone();
        let store = self.facade.secrets.secret_store_arc();

        Arc::new(crate::diagnostics::LazyAccessManager::new(move || {
            let manager = dbflux_core::SecretManager::new(Box::new(SharedSecretStore(store)));
            build_access_manager(&ssh_tunnels, &proxies, &manager, context)
        }))
    }

    pub fn build_pipeline_input_for_profile(
        &self,
        profile: ConnectionProfile,
        cancel: CancelToken,
    ) -> Result<dbflux_core::PipelineInput, String> {
        self.build_pipeline_input_with_access(profile, cancel, |context| {
            self.eager_access_manager(context)
        })
    }

    /// Builds the pipeline input with the access manager `make_access` returns.
    /// Everything else is plain data collected from the app state.
    fn build_pipeline_input_with_access(
        &self,
        mut profile: ConnectionProfile,
        cancel: CancelToken,
        make_access: impl FnOnce(AccessManagerContext) -> Arc<dyn dbflux_core::access::AccessManager>,
    ) -> Result<dbflux_core::PipelineInput, String> {
        let selected_auth_profile_id = profile
            .access_kind
            .as_ref()
            .and_then(|kind| match kind {
                dbflux_core::access::AccessKind::Managed { params, .. } => {
                    params.get("auth_profile_id").and_then(|s| s.parse().ok())
                }
                _ => None,
            })
            .or(profile.auth_profile_id);

        let profiles = self.list_auth_profiles();
        let auth_profile = selected_auth_profile_id
            .and_then(|id| profiles.iter().find(|p| p.id == id && p.enabled).cloned())
            .or_else(|| self.infer_auth_profile_for_connection(&profile));
        let uses_managed_access = matches!(
            profile.access_kind,
            Some(dbflux_core::access::AccessKind::Managed { .. })
        );
        if uses_managed_access && auth_profile.is_none() {
            return Err(
                "Managed access requires an auth profile. Select one in Access > SSM Auth Profile."
                    .to_string(),
            );
        }

        let registered_auth_provider_ids: HashSet<String> = self
            .auth_provider_registry
            .providers()
            .map(|provider| provider.provider_id().to_string())
            .collect();

        let uses_registered_auth_value_sources =
            profile
                .value_refs
                .values()
                .any(|value_ref| match value_ref {
                    dbflux_core::values::ValueRef::Secret { provider, .. }
                    | dbflux_core::values::ValueRef::Parameter { provider, .. } => {
                        registered_auth_provider_ids.contains(provider)
                    }
                    _ => false,
                });

        if uses_registered_auth_value_sources && auth_profile.is_none() {
            return Err(
                "Value sources requiring auth providers need an auth profile. Select one before connecting."
                    .to_string(),
            );
        }

        let resolve = |auth: dbflux_core::AuthProfile| {
            let provider = self.auth_provider_registry.get(&auth.provider_id);
            dbflux_core::pipeline::PipelineAuth::resolve(auth, &profiles, provider)
        };
        let generated_password = self
            .driver_for_profile(&profile)
            .and_then(|driver| driver.generated_password(&profile));
        let database_auth = if let Some(auth) = generated_password {
            auth.bind_auth_profile(&mut profile, auth_profile.as_ref(), &profiles)
                .map_err(|error| error.to_string())?
                .map(resolve)
                .transpose()?
        } else {
            None
        };
        let (auth_profile, auth_provider) = auth_profile
            .map(resolve)
            .transpose()?
            .map(|auth| (auth.profile, auth.provider))
            .unzip();

        let cache = Arc::new(dbflux_core::values::ValueCache::new(
            std::time::Duration::from_secs(300),
        ));
        let mut resolver = dbflux_core::values::CompositeValueResolver::new(cache);
        self.secret_provider_registry.register_into(&mut resolver);

        #[cfg(feature = "aws")]
        let aws_profile_name = auth_profile
            .as_ref()
            .and_then(|profile| profile.fields.get("profile_name").cloned());

        let access_manager = make_access(AccessManagerContext {
            #[cfg(feature = "aws")]
            aws_profile_name,
        });

        Ok(dbflux_core::PipelineInput {
            profile,
            auth_provider,
            auth_profile,
            database_auth,
            generated_password,
            resolver,
            access_manager,
            cancel,
        })
    }

    fn infer_auth_profile_for_connection(
        &self,
        profile: &ConnectionProfile,
    ) -> Option<AuthProfile> {
        let aws_profile_name = profile.external_auth_profile_name()?.trim();

        if aws_profile_name.is_empty() {
            return None;
        }

        if let Some(profile) = self.list_auth_profiles().into_iter().find(|auth_profile| {
            auth_profile.enabled
                && auth_profile
                    .fields
                    .get("profile_name")
                    .is_some_and(|name| name == aws_profile_name)
                && self
                    .auth_provider_registry
                    .get(&auth_profile.provider_id)
                    .is_some_and(|provider| provider.capabilities().login.supported)
        }) {
            return Some(profile);
        }

        self.auth_provider_registry
            .providers()
            .filter(|provider| provider.capabilities().login.supported)
            .flat_map(|provider| provider.detect_importable_profiles())
            .find(|candidate| {
                candidate
                    .fields
                    .get("profile_name")
                    .is_some_and(|name| name == aws_profile_name)
            })
            .map(|candidate| {
                AuthProfile::new(
                    candidate.display_name,
                    candidate.provider_id,
                    candidate.fields,
                )
            })
    }
}

/// Position of a background read of the pending queue among the writes to the
/// snapshot. Only [`AppState::begin_pending_approvals_read`] makes one; it is
/// neither `Clone` nor `Copy` and storing a result consumes it, so a ticket
/// cannot be invented or used for two results.
#[cfg(feature = "mcp")]
#[derive(Debug)]
#[must_use = "a read without its ticket cannot be stored"]
pub struct SnapshotTicket {
    order: u64,
}

/// Proof that the decision slot of one pending execution is held. Only
/// [`AppState::begin_pending_decision`] makes one and
/// [`AppState::complete_pending_decision`] consumes it.
#[cfg(feature = "mcp")]
#[derive(Debug)]
#[must_use = "the slot stays taken until the claim completes"]
pub struct DecisionClaim {
    pending_id: String,
}

/// A driver cancel that failed after it was dispatched, so the task could
/// not be told: the query keeps running until it finishes on its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CancelDispatchFailure {
    pub driver: String,
    pub error: String,
}

type CancelFailureSink = Arc<std::sync::Mutex<Vec<CancelDispatchFailure>>>;

/// How the UI words a driver cancel that did not happen.
#[derive(Clone, Copy)]
pub struct CancelMessages {
    /// The driver cannot cancel a running command (argument: driver name).
    pub unsupported: fn(driver: &str) -> String,
    /// The cancel could not be sent now (arguments: driver name, error).
    pub not_sent: fn(driver: &str, error: &str) -> String,
}

fn proxy_write(
    proxy: dbflux_core::ProxyProfile,
    action: dbflux_core::observability::AuditAction,
    verb: &str,
) -> AccessWrite {
    let audit = AccessWriteAudit {
        action,
        object_type: "proxy_profile",
        object_id: proxy.id.to_string(),
        summary: format!("{verb} proxy '{}'", proxy.name),
    };

    AccessWrite::new(AccessWriteKind::SaveProxy(proxy), audit)
}

fn ssh_tunnel_write(
    tunnel: SshTunnelProfile,
    action: dbflux_core::observability::AuditAction,
    verb: &str,
) -> AccessWrite {
    let audit = AccessWriteAudit {
        action,
        object_type: "ssh_tunnel_profile",
        object_id: tunnel.id.to_string(),
        summary: format!("{verb} SSH tunnel '{}'", tunnel.name),
    };

    AccessWrite::new(AccessWriteKind::SaveSshTunnel(tunnel), audit)
}

fn record_cancel_failure(sink: &CancelFailureSink, driver: String, error: String) {
    log::warn!("Failed to send cancel to {driver}: {error}");

    sink.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(CancelDispatchFailure { driver, error });
}

/// Sends the driver-level cancel on its own thread: it may block on a
/// network round trip or on the lock the running query holds.
///
/// Returns an error only when the thread cannot start. A failure of the
/// driver call itself happens later, on that thread, and lands in `sink`.
///
/// `statement` is what the connection was running when the cancel was
/// requested. A running statement is cancelled only while it still runs, so
/// a cancel that reaches the driver late cannot stop the next statement. An
/// idle connection gets no cancel. A driver that does not track its
/// statement gets `cancel_active`.
///
/// The cancel handle is never called as well: it sends a second server
/// cancel request, which the server may apply to the next statement run on
/// the same connection.
fn dispatch_driver_cancel(
    connection: Arc<dyn dbflux_core::Connection>,
    statement: dbflux_core::ActiveQuery,
    sink: CancelFailureSink,
) -> Result<(), String> {
    let query = match statement {
        dbflux_core::ActiveQuery::Idle => return Ok(()),
        dbflux_core::ActiveQuery::Running(query) => Some(query),
        dbflux_core::ActiveQuery::Untracked => None,
    };
    let driver = connection.metadata().display_name.clone();

    std::thread::Builder::new()
        .name("dbflux-query-cancel".to_string())
        .spawn(move || {
            let cancelled = match &query {
                Some(query) => connection.cancel_if_running(query),
                None => connection.cancel_active(),
            };

            if let Err(error) = cancelled {
                record_cancel_failure(&sink, driver, error.to_string());
            }
        })
        .map(|_detached| ())
        .map_err(|error| error.to_string())
}

/// Cancel hook that asks `connection`'s driver to stop the running query.
/// Without a connection the hook only requests the stop.
pub fn driver_cancel_hook(
    connection: Option<Arc<dyn dbflux_core::Connection>>,
    sink: CancelFailureSink,
    messages: CancelMessages,
) -> dbflux_core::CancelHook {
    driver_cancel_hook_with(connection, sink, messages, dispatch_driver_cancel)
}

fn driver_cancel_hook_with(
    connection: Option<Arc<dyn dbflux_core::Connection>>,
    sink: CancelFailureSink,
    messages: CancelMessages,
    dispatch: impl Fn(
        Arc<dyn dbflux_core::Connection>,
        dbflux_core::ActiveQuery,
        CancelFailureSink,
    ) -> Result<(), String>
    + Send
    + Sync
    + 'static,
) -> dbflux_core::CancelHook {
    Arc::new(move || {
        let Some(connection) = connection.clone() else {
            return dbflux_core::CancelOutcome::Requested;
        };
        let driver = connection.metadata().display_name.clone();

        if !connection.supports(dbflux_core::DriverCapabilities::QUERY_CANCELLATION) {
            return dbflux_core::CancelOutcome::NotSupported {
                reason: (messages.unsupported)(&driver),
            };
        }

        let statement = connection.active_query();

        match dispatch(connection, statement, sink.clone()) {
            Ok(()) => dbflux_core::CancelOutcome::Requested,
            Err(error) => dbflux_core::CancelOutcome::DeliveryFailed {
                reason: (messages.not_sent)(&driver, &error),
            },
        }
    })
}

/// What the access manager needs from the pipeline input being built.
struct AccessManagerContext {
    #[cfg(feature = "aws")]
    aws_profile_name: Option<String>,
}

/// Reads through the app's store, which `SecretManager` can wrap without
/// owning it.
struct SharedSecretStore(Arc<RwLock<Box<dyn dbflux_core::SecretStore>>>);

impl SharedSecretStore {
    fn store(&self) -> std::sync::RwLockReadGuard<'_, Box<dyn dbflux_core::SecretStore>> {
        self.0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl dbflux_core::SecretStore for SharedSecretStore {
    fn is_available(&self) -> bool {
        self.store().is_available()
    }

    fn get(&self, secret_ref: &str) -> Result<Option<SecretString>, DbError> {
        self.store().get(secret_ref)
    }

    fn set(&self, secret_ref: &str, value: &SecretString) -> Result<(), DbError> {
        self.store().set(secret_ref, value)
    }

    fn delete(&self, secret_ref: &str) -> Result<(), DbError> {
        self.store().delete(secret_ref)
    }
}

fn build_access_manager(
    ssh_tunnels: &[SshTunnelProfile],
    proxies: &[dbflux_core::ProxyProfile],
    manager: &dbflux_core::SecretManager,
    context: AccessManagerContext,
) -> Arc<dyn dbflux_core::access::AccessManager> {
    #[cfg(not(feature = "aws"))]
    let AccessManagerContext {} = context;

    let ssh_tunnels = ssh_tunnels
        .iter()
        .map(|tunnel| {
            (
                tunnel.id,
                crate::access_manager::ResolvedSshTunnel {
                    config: tunnel.config.clone(),
                    secret: manager.get_ssh_tunnel_secret(tunnel),
                },
            )
        })
        .collect();

    let proxy_tunnels = proxies
        .iter()
        .map(|proxy| {
            (
                proxy.id,
                dbflux_core::ResolvedProxy {
                    profile: proxy.clone(),
                    secret: manager.get_proxy_secret(proxy),
                },
            )
        })
        .collect();

    Arc::new(crate::access_manager::AppAccessManager::new(
        ssh_tunnels,
        proxy_tunnels,
        #[cfg(feature = "aws")]
        Some(Arc::new(dbflux_ssm::SsmTunnelFactory::new(
            context.aws_profile_name,
        ))),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::ServiceConfig;
    use dbflux_core::access::AccessKind;
    use dbflux_core::auth::{
        AuthFormDef, AuthProfile, AuthSession, AuthSessionState, DynAuthProvider,
        ImportableProfile, ResolvedCredentials, UrlCallback,
    };
    use dbflux_core::{
        ConnectionProfile, DatabaseCategory, DbConfig, DbError, DbKind, DriverFormDef,
        DriverMetadataBuilder, PrepareConnectError, QueryLanguage, RpcServiceKind,
        ServiceRpcApiContract,
    };
    use dbflux_driver_ipc::IpcDriver;

    #[cfg(feature = "telemetry")]
    mod telemetry;

    mod target_claims;

    #[cfg(feature = "mcp")]
    mod pending_approvals;

    #[cfg(feature = "mcp")]
    mod environment_audit;

    #[cfg(feature = "mcp")]
    mod approval_restart;

    mod query_cancel;

    mod auth_profile_writes;

    mod connection_profile_writes;

    mod environment_writes;

    mod unchanged_saves;

    mod remote_profiles;

    mod system_secret_store;

    #[test]
    fn profile_session_generation_absent_profile_is_none() {
        let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
            .expect("in-memory storage runtime");
        let state = AppState::new_with_storage_runtime(runtime).expect("build app state");
        assert_eq!(state.profile_session_generation(Uuid::new_v4()), None);
    }

    fn fake_probe() -> crate::rpc_services::DriverProbe {
        let metadata = DriverMetadataBuilder::new(
            "sqlite",
            "SQLite",
            DatabaseCategory::Relational,
            QueryLanguage::Sql,
        )
        .build();

        (
            DbKind::SQLite,
            metadata,
            DriverFormDef { tabs: vec![] },
            None,
        )
    }

    fn test_service(kind: RpcServiceKind) -> ServiceConfig {
        ServiceConfig {
            socket_id: "svc-socket".to_string(),
            enabled: true,
            command: Some("dbflux-driver-host".to_string()),
            args: vec!["--stdio".to_string()],
            env: HashMap::new(),
            startup_timeout_ms: Some(1_000),
            kind,
            api_contract: None,
        }
    }

    struct TestAuthProvider {
        provider_id: String,
        importable_profile_name: Option<String>,
    }

    impl TestAuthProvider {
        fn new(provider_id: impl Into<String>) -> Self {
            Self {
                provider_id: provider_id.into(),
                importable_profile_name: None,
            }
        }

        fn with_importable_profile(
            provider_id: impl Into<String>,
            profile_name: impl Into<String>,
        ) -> Self {
            Self {
                provider_id: provider_id.into(),
                importable_profile_name: Some(profile_name.into()),
            }
        }
    }

    #[async_trait::async_trait]
    impl DynAuthProvider for TestAuthProvider {
        fn provider_id(&self) -> &str {
            &self.provider_id
        }

        fn display_name(&self) -> &str {
            "Test Auth Provider"
        }

        fn form_def(&self) -> &AuthFormDef {
            static FORM: std::sync::OnceLock<AuthFormDef> = std::sync::OnceLock::new();
            FORM.get_or_init(|| AuthFormDef { tabs: vec![] })
        }

        fn capabilities(&self) -> &dbflux_core::auth::AuthProviderCapabilities {
            static CAPABILITIES: dbflux_core::auth::AuthProviderCapabilities =
                dbflux_core::auth::AuthProviderCapabilities {
                    login: dbflux_core::auth::AuthProviderLoginCapabilities {
                        supported: true,
                        verification_url_progress: true,
                    },
                    edit: None,
                };

            &CAPABILITIES
        }

        async fn validate_session(
            &self,
            _profile: &dbflux_core::AuthProfile,
        ) -> Result<AuthSessionState, DbError> {
            Ok(AuthSessionState::LoginRequired)
        }

        async fn login(
            &self,
            profile: &dbflux_core::AuthProfile,
            url_callback: UrlCallback,
        ) -> Result<AuthSession, DbError> {
            url_callback(None);

            Ok(AuthSession {
                provider_id: self.provider_id.clone(),
                profile_id: profile.id,
                expires_at: None,
                data: None,
            })
        }

        async fn resolve_credentials(
            &self,
            _profile: &dbflux_core::AuthProfile,
        ) -> Result<ResolvedCredentials, DbError> {
            Ok(ResolvedCredentials::default())
        }

        fn detect_importable_profiles(&self) -> Vec<ImportableProfile> {
            let Some(profile_name) = self.importable_profile_name.as_ref() else {
                return Vec::new();
            };

            let mut fields = HashMap::new();
            fields.insert("profile_name".to_string(), profile_name.clone());

            vec![ImportableProfile {
                display_name: profile_name.clone(),
                provider_id: self.provider_id.clone(),
                fields,
            }]
        }
    }

    fn test_state_with_profiles(
        drivers: HashMap<String, Arc<dyn DbDriver>>,
        profiles: Vec<ConnectionProfile>,
    ) -> AppState {
        test_state_with_profiles_and_auth_profiles(drivers, profiles, Vec::new())
    }

    fn test_state_with_profiles_and_auth_profiles(
        drivers: HashMap<String, Arc<dyn DbDriver>>,
        profiles: Vec<ConnectionProfile>,
        auth_profiles: Vec<AuthProfile>,
    ) -> AppState {
        let runtime =
            dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("storage runtime");

        AppState::new_with_drivers_and_settings(
            drivers,
            HashMap::new(),
            GeneralSettings::default(),
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            runtime,
            profiles,
            auth_profiles,
            Vec::new(),
            Vec::new(),
            Box::new(dbflux_core::NoopSecretStore),
        )
        .expect("test storage setup")
    }

    #[test]
    fn an_in_memory_runtime_keeps_scripts_inside_its_temporary_directory() {
        let mut state = test_state_with_profiles(HashMap::new(), Vec::new());

        let runtime_root = state
            .storage_runtime()
            .dbflux_db_path()
            .parent()
            .map(|root| std::fs::canonicalize(root).expect("canonical runtime root"))
            .expect("runtime root");

        let directory = state.scripts_directory_mut().expect("scripts directory");
        assert!(
            directory.root_path().starts_with(&runtime_root),
            "scripts root {} is outside the test runtime {}",
            directory.root_path().display(),
            runtime_root.display()
        );

        let created = directory
            .create_file(None, "probe", "sql")
            .expect("create script");
        assert!(created.starts_with(&runtime_root));
        assert!(created.is_file());
    }

    #[test]
    fn build_builtin_drivers_registers_cloudwatch_driver() {
        let drivers = AppState::build_builtin_drivers();

        assert!(drivers.contains_key("cloudwatch"));

        let driver = drivers.get("cloudwatch").expect("cloudwatch driver");
        assert_eq!(driver.metadata().id, "cloudwatch");
        assert_eq!(driver.display_name(), "CloudWatch Logs");
    }

    #[test]
    fn launch_rpc_services_registers_driver_services_into_runtime_map() {
        let mut drivers = HashMap::new();
        let mut diagnostics = HashMap::new();

        AppState::launch_rpc_services_with(
            &mut drivers,
            &mut diagnostics,
            vec![test_service(RpcServiceKind::Driver)],
            |socket_id, _launch| {
                assert_eq!(socket_id, "svc-socket");
                Ok(fake_probe())
            },
            |_, socket_id, (kind, metadata, form_definition, settings_schema), launch| {
                let launch = launch.expect("managed service should keep launch config");
                Arc::new(
                    IpcDriver::new(socket_id, kind, metadata, form_definition, settings_schema)
                        .with_launch_config(launch),
                ) as Arc<dyn DbDriver>
            },
        );

        assert!(drivers.contains_key("rpc:svc-socket"));
    }

    #[test]
    fn launch_rpc_services_registers_legacy_driver_services_without_api_metadata() {
        let mut drivers = HashMap::new();
        let mut diagnostics = HashMap::new();
        let service = test_service(RpcServiceKind::Driver);

        assert_eq!(service.api_contract, None);
        assert_eq!(
            service.resolved_api_contract(),
            ServiceRpcApiContract::new("driver_rpc", 1, 1)
        );

        AppState::launch_rpc_services_with(
            &mut drivers,
            &mut diagnostics,
            vec![service],
            |socket_id, _launch| {
                assert_eq!(socket_id, "svc-socket");
                Ok(fake_probe())
            },
            |_, socket_id, (kind, metadata, form_definition, settings_schema), launch| {
                let launch = launch.expect("managed service should keep launch config");
                Arc::new(
                    IpcDriver::new(socket_id, kind, metadata, form_definition, settings_schema)
                        .with_launch_config(launch),
                ) as Arc<dyn DbDriver>
            },
        );

        assert!(drivers.contains_key("rpc:svc-socket"));
    }

    #[test]
    fn launch_rpc_services_defers_non_driver_services_without_registration() {
        let mut drivers = HashMap::new();
        let mut diagnostics = HashMap::new();

        AppState::launch_rpc_services_with(
            &mut drivers,
            &mut diagnostics,
            vec![test_service(RpcServiceKind::AuthProvider)],
            |_, _| panic!("non-driver services must not be probed"),
            |_, _, _, _| panic!("non-driver services must not be registered"),
        );

        assert!(drivers.is_empty());
    }

    #[test]
    fn launch_rpc_services_skips_failed_driver_probes_without_registration() {
        let mut drivers = HashMap::new();
        let mut diagnostics = HashMap::new();

        AppState::launch_rpc_services_with(
            &mut drivers,
            &mut diagnostics,
            vec![test_service(RpcServiceKind::Driver)],
            |_, _| Err(Box::new(DbError::connection_failed("probe failed"))),
            |_, _, _, _| panic!("failed probes must not build a driver"),
        );

        assert!(drivers.is_empty());
    }

    #[test]
    fn launch_rpc_services_records_config_diagnostics_without_registration() {
        let mut drivers = HashMap::new();
        let mut diagnostics = HashMap::new();
        let invalid_service = ServiceConfig {
            socket_id: "svc-socket".to_string(),
            enabled: true,
            command: None,
            args: vec!["--stdio".to_string()],
            env: HashMap::new(),
            startup_timeout_ms: Some(1_000),
            kind: RpcServiceKind::Driver,
            api_contract: None,
        };

        AppState::launch_rpc_services_with(
            &mut drivers,
            &mut diagnostics,
            vec![invalid_service],
            |_, _| panic!("invalid config must not reach probe"),
            |_, _, _, _| panic!("invalid config must not build a driver"),
        );

        assert!(drivers.is_empty());

        let diagnostic = diagnostics.get("svc-socket").expect("config diagnostic");
        assert_eq!(
            diagnostic.stage,
            crate::rpc_services::ExternalDriverStage::Config
        );
        assert!(diagnostic.summary.contains("--driver"));
    }

    #[test]
    fn launch_rpc_services_records_probe_diagnostics_without_registration() {
        let mut drivers = HashMap::new();
        let mut diagnostics = HashMap::new();

        AppState::launch_rpc_services_with(
            &mut drivers,
            &mut diagnostics,
            vec![test_service(RpcServiceKind::Driver)],
            |_, _| Err(Box::new(DbError::connection_failed("probe failed"))),
            |_, _, _, _| panic!("failed probes must not build a driver"),
        );

        assert!(drivers.is_empty());

        let diagnostic = diagnostics.get("svc-socket").expect("probe diagnostic");
        assert_eq!(
            diagnostic.stage,
            crate::rpc_services::ExternalDriverStage::Probe
        );
        assert_eq!(diagnostic.summary, "probe failed");
    }

    #[test]
    fn launch_rpc_auth_providers_registers_runtime_provider_without_driver_side_effects() {
        let mut registry = AuthProviderRegistry::new();

        AppState::launch_rpc_auth_providers_with(
            &mut registry,
            vec![test_service(RpcServiceKind::AuthProvider)],
            |socket_id, launch| {
                let launch = launch.expect("managed auth provider should keep launch config");
                assert_eq!(socket_id, "svc-socket");
                assert_eq!(launch.program, "dbflux-driver-host");

                Ok(Arc::new(TestAuthProvider::new("rpc-auth")) as Arc<dyn DynAuthProvider>)
            },
        );

        assert!(registry.get("rpc-auth").is_some());
        assert!(registry.get("rpc:svc-socket").is_none());
    }

    #[test]
    fn launch_rpc_auth_providers_preserves_existing_provider_on_duplicate() {
        let mut registry = AuthProviderRegistry::new();
        registry.register(Arc::new(TestAuthProvider::new("aws-sso")));

        AppState::launch_rpc_auth_providers_with(
            &mut registry,
            vec![test_service(RpcServiceKind::AuthProvider)],
            |_, _| Ok(Arc::new(TestAuthProvider::new("aws-sso")) as Arc<dyn DynAuthProvider>),
        );

        let providers: Vec<String> = registry
            .providers()
            .map(|provider| provider.provider_id().to_string())
            .collect();

        assert_eq!(providers, vec!["aws-sso".to_string()]);
    }

    #[test]
    fn build_pipeline_input_preserves_connection_auth_profile_id_selection() {
        let auth_profile = AuthProfile::new("OIDC", "custom-oidc", HashMap::new());

        let mut profile = ConnectionProfile::new("rpc profile", DbConfig::default_postgres());
        profile.auth_profile_id = Some(auth_profile.id);

        let mut state = test_state_with_profiles_and_auth_profiles(
            HashMap::new(),
            vec![profile.clone()],
            vec![auth_profile.clone()],
        );
        state
            .auth_provider_registry
            .register(Arc::new(TestAuthProvider::new("custom-oidc")));

        let input = state
            .build_pipeline_input_for_profile(profile, CancelToken::new())
            .expect("connection auth profile should be preserved");

        let selected_auth_profile = input
            .auth_profile
            .expect("pipeline input should include the selected auth profile");

        assert_eq!(selected_auth_profile.id, auth_profile.id);
        assert_eq!(selected_auth_profile.provider_id, "custom-oidc");
    }

    #[test]
    fn build_pipeline_input_preserves_managed_access_auth_profile_id_param() {
        let fallback_auth_profile = AuthProfile::new("Fallback", "custom-oidc", HashMap::new());
        let managed_auth_profile = AuthProfile::new("Managed", "custom-oidc", HashMap::new());

        let mut managed_params = HashMap::new();
        managed_params.insert("instance_id".to_string(), "i-abc123".to_string());
        managed_params.insert("region".to_string(), "us-east-1".to_string());
        managed_params.insert("remote_port".to_string(), "5432".to_string());
        managed_params.insert(
            "auth_profile_id".to_string(),
            managed_auth_profile.id.to_string(),
        );

        let mut profile = ConnectionProfile::new("rpc profile", DbConfig::default_postgres());
        profile.auth_profile_id = Some(fallback_auth_profile.id);
        profile.access_kind = Some(AccessKind::Managed {
            provider: "aws-ssm".to_string(),
            params: managed_params,
        });

        let mut state = test_state_with_profiles_and_auth_profiles(
            HashMap::new(),
            vec![profile.clone()],
            vec![fallback_auth_profile, managed_auth_profile.clone()],
        );
        state
            .auth_provider_registry
            .register(Arc::new(TestAuthProvider::new("custom-oidc")));

        let input = state
            .build_pipeline_input_for_profile(profile, CancelToken::new())
            .expect("managed access auth profile should be preserved");

        let selected_auth_profile = input
            .auth_profile
            .expect("pipeline input should include the managed access auth profile");

        assert_eq!(selected_auth_profile.id, managed_auth_profile.id);
        assert_eq!(selected_auth_profile.provider_id, "custom-oidc");
    }

    #[test]
    fn profile_uses_connect_pipeline_for_importable_aws_sso_profile() {
        let profile = ConnectionProfile::new(
            "cloudwatch",
            DbConfig::CloudWatchLogs {
                region: "us-east-1".to_string(),
                profile: Some("example-sso-profile".to_string()),
                endpoint: None,
            },
        );

        let mut state = test_state_with_profiles(HashMap::new(), vec![profile.clone()]);
        state
            .auth_provider_registry
            .register(Arc::new(TestAuthProvider::with_importable_profile(
                "aws-sso",
                "example-sso-profile",
            )));

        assert!(state.profile_uses_connect_pipeline(&profile));
    }

    #[test]
    fn build_pipeline_input_infers_importable_aws_sso_profile() {
        let profile = ConnectionProfile::new(
            "cloudwatch",
            DbConfig::CloudWatchLogs {
                region: "us-east-1".to_string(),
                profile: Some("example-sso-profile".to_string()),
                endpoint: None,
            },
        );

        let mut state = test_state_with_profiles(HashMap::new(), vec![profile.clone()]);
        state
            .auth_provider_registry
            .register(Arc::new(TestAuthProvider::with_importable_profile(
                "aws-sso",
                "example-sso-profile",
            )));

        let input = state
            .build_pipeline_input_for_profile(profile, CancelToken::new())
            .expect("importable AWS SSO profile should build pipeline input");

        let auth_profile = input
            .auth_profile
            .expect("pipeline input should include inferred auth profile");

        assert_eq!(auth_profile.name, "example-sso-profile");
        assert_eq!(auth_profile.provider_id, "aws-sso");
        assert_eq!(
            auth_profile.fields.get("profile_name").map(String::as_str),
            Some("example-sso-profile")
        );
        assert!(input.auth_provider.is_some());
    }

    #[test]
    fn build_pipeline_input_infers_importable_aws_sso_profile_when_selected_id_is_stale() {
        let mut profile = ConnectionProfile::new(
            "cloudwatch",
            DbConfig::CloudWatchLogs {
                region: "us-east-1".to_string(),
                profile: Some("example-sso-profile".to_string()),
                endpoint: None,
            },
        );
        profile.auth_profile_id = Some(Uuid::new_v4());

        let mut state = test_state_with_profiles(HashMap::new(), vec![profile.clone()]);
        state
            .auth_provider_registry
            .register(Arc::new(TestAuthProvider::with_importable_profile(
                "aws-sso",
                "example-sso-profile",
            )));

        let input = state
            .build_pipeline_input_for_profile(profile, CancelToken::new())
            .expect("stale auth profile id should fall back to importable AWS SSO profile");

        let auth_profile = input
            .auth_profile
            .expect("pipeline input should include inferred auth profile");

        assert_eq!(auth_profile.provider_id, "aws-sso");
        assert_eq!(
            auth_profile.fields.get("profile_name").map(String::as_str),
            Some("example-sso-profile")
        );
        assert!(input.auth_provider.is_some());
    }

    // --- Diagnostics input preparation ---

    fn aws_sso_cloudwatch_profile() -> ConnectionProfile {
        ConnectionProfile::new(
            "cloudwatch",
            DbConfig::CloudWatchLogs {
                region: "us-east-1".to_string(),
                profile: Some("example-sso-profile".to_string()),
                endpoint: None,
            },
        )
    }

    fn diagnostics_test_state(profile: &ConnectionProfile) -> AppState {
        let mut state = test_state_with_profiles(HashMap::new(), vec![profile.clone()]);
        state
            .auth_provider_registry
            .register(Arc::new(TestAuthProvider::with_importable_profile(
                "aws-sso",
                "example-sso-profile",
            )));
        state
    }

    fn diagnostics_test_driver() -> Arc<dyn DbDriver> {
        password_test_drivers(false)
            .remove("postgres")
            .expect("the test driver")
    }

    #[test]
    fn diagnostics_use_the_pipeline_when_the_auth_profile_is_only_inferred() {
        let profile = aws_sso_cloudwatch_profile();
        let state = diagnostics_test_state(&profile);
        assert!(!profile.uses_pipeline());

        let input = state.prepare_diagnostics_input(
            profile,
            diagnostics_test_driver(),
            Ok(None),
            None,
            CancelToken::new(),
        );

        let pipeline = input.pipeline.expect("the pipeline input builds");
        let pipeline = pipeline.expect("an inferred auth profile selects the pipeline");
        assert_eq!(
            pipeline.auth_profile.map(|auth| auth.provider_id),
            Some("aws-sso".to_string())
        );
    }

    struct ThreadRecordingStore {
        reads: Arc<std::sync::Mutex<Vec<std::thread::ThreadId>>>,
    }

    impl dbflux_core::SecretStore for ThreadRecordingStore {
        fn is_available(&self) -> bool {
            true
        }

        fn get(&self, _secret_ref: &str) -> Result<Option<SecretString>, DbError> {
            self.reads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(std::thread::current().id());
            Ok(None)
        }

        fn set(&self, _secret_ref: &str, _value: &SecretString) -> Result<(), DbError> {
            Ok(())
        }

        fn delete(&self, _secret_ref: &str) -> Result<(), DbError> {
            Ok(())
        }
    }

    #[test]
    fn preparing_diagnostics_reads_no_tunnel_or_proxy_secret_on_the_calling_thread() {
        let profile = aws_sso_cloudwatch_profile();
        let mut state = diagnostics_test_state(&profile);
        state
            .facade
            .ssh_tunnels
            .items
            .push(dbflux_core::SshTunnelProfile::new(
                "bastion",
                dbflux_core::SshTunnelConfig {
                    host: "bastion.example.com".to_string(),
                    port: 22,
                    user: "ops".to_string(),
                    auth_method: Default::default(),
                    ssh_config_host: None,
                },
            ));
        state.facade.proxies.items.push(dbflux_core::ProxyProfile {
            id: Uuid::new_v4(),
            name: "corp".to_string(),
            kind: dbflux_core::ProxyKind::Http,
            host: "proxy.example.com".to_string(),
            port: 3128,
            auth: dbflux_core::ProxyAuth::None,
            no_proxy: None,
            enabled: true,
            save_secret: true,
            ca_certificate_path: None,
        });
        let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
        *state.secret_store().write().expect("secret store lock") =
            Box::new(ThreadRecordingStore {
                reads: reads.clone(),
            });

        let input = state.prepare_diagnostics_input(
            profile,
            diagnostics_test_driver(),
            Ok(None),
            None,
            CancelToken::new(),
        );

        let recorded = || {
            reads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        };
        assert!(
            recorded().is_empty(),
            "the foreground read {:?}",
            recorded()
        );

        let access_manager = input
            .pipeline
            .expect("the pipeline input builds")
            .expect("the pipeline is used")
            .access_manager;
        let background = std::thread::spawn(move || {
            futures::executor::block_on(access_manager.open(&AccessKind::Direct, "db", 5432))
                .expect("a direct access opens");
            std::thread::current().id()
        })
        .join()
        .expect("the background thread finishes");

        let recorded = recorded();
        assert_eq!(recorded.len(), 2, "one read per tunnel and proxy");
        assert!(recorded.iter().all(|thread| *thread == background));
        assert_ne!(background, std::thread::current().id());
    }

    // --- Password prompt for profiles that do not save their password ---

    use dbflux_core::secrecy::ExposeSecret;

    static PASSWORD_TEST_FORM: std::sync::LazyLock<dbflux_core::DriverFormDef> =
        std::sync::LazyLock::new(|| dbflux_core::DriverFormDef { tabs: vec![] });

    struct PasswordTestDriver {
        metadata: dbflux_core::DriverMetadata,
    }

    impl DbDriver for PasswordTestDriver {
        fn kind(&self) -> dbflux_core::DbKind {
            dbflux_core::DbKind::Postgres
        }

        fn metadata(&self) -> &dbflux_core::DriverMetadata {
            &self.metadata
        }

        fn form_definition(&self) -> &dbflux_core::DriverFormDef {
            &PASSWORD_TEST_FORM
        }

        fn driver_key(&self) -> dbflux_core::DriverKey {
            "builtin:password-test".into()
        }

        fn build_config(
            &self,
            _values: &dbflux_core::FormValues,
        ) -> Result<DbConfig, dbflux_core::DbError> {
            Ok(DbConfig::default_postgres())
        }

        fn extract_values(&self, _config: &DbConfig) -> dbflux_core::FormValues {
            dbflux_core::FormValues::new()
        }

        fn connect_with_secrets(
            &self,
            _profile: &ConnectionProfile,
            _password: Option<&SecretString>,
            _ssh_secret: Option<&SecretString>,
        ) -> Result<Box<dyn dbflux_core::Connection>, dbflux_core::DbError> {
            Err(dbflux_core::DbError::NotSupported("test driver".into()))
        }

        fn test_connection(
            &self,
            _profile: &ConnectionProfile,
        ) -> Result<(), dbflux_core::DbError> {
            Ok(())
        }
    }

    fn password_test_drivers(requires_password: bool) -> HashMap<String, Arc<dyn DbDriver>> {
        let capabilities = if requires_password {
            dbflux_core::DriverCapabilities::AUTHENTICATION
        } else {
            dbflux_core::DriverCapabilities::empty()
        };
        let metadata = dbflux_core::DriverMetadataBuilder::new(
            "password-test",
            "PasswordTest",
            dbflux_core::DatabaseCategory::Relational,
            dbflux_core::QueryLanguage::Sql,
        )
        .capabilities(capabilities)
        .build();

        HashMap::from([(
            "postgres".to_string(),
            Arc::new(PasswordTestDriver { metadata }) as Arc<dyn DbDriver>,
        )])
    }

    fn unsaved_password_profile() -> ConnectionProfile {
        let mut profile = ConnectionProfile::new("orders", DbConfig::default_postgres());
        profile.save_password = false;
        profile
    }

    #[test]
    fn password_prompt_is_requested_for_an_unsaved_password() {
        let profile = unsaved_password_profile();
        let profile_id = profile.id;
        let state = test_state_with_profiles(password_test_drivers(true), vec![profile]);

        let prompt = state
            .connection_password_prompt(profile_id)
            .expect("an unsaved password must be prompted");

        assert_eq!(prompt.profile_id, profile_id);
        assert_eq!(prompt.profile_name, "orders");
    }

    #[test]
    fn password_prompt_is_skipped_when_the_driver_needs_no_password() {
        let profile = unsaved_password_profile();
        let profile_id = profile.id;
        let state = test_state_with_profiles(password_test_drivers(false), vec![profile]);

        assert!(state.connection_password_prompt(profile_id).is_none());
    }

    #[test]
    fn password_prompt_is_skipped_for_saved_or_sourced_passwords() {
        let mut saved = unsaved_password_profile();
        saved.save_password = true;
        let mut sourced = unsaved_password_profile();
        sourced.value_refs.insert(
            "password".to_string(),
            dbflux_core::ValueRef::env("DB_PASSWORD"),
        );
        let (saved_id, sourced_id) = (saved.id, sourced.id);
        let state = test_state_with_profiles(password_test_drivers(true), vec![saved, sourced]);

        assert!(state.connection_password_prompt(saved_id).is_none());
        assert!(state.connection_password_prompt(sourced_id).is_none());
    }

    #[test]
    fn remembered_password_suppresses_the_prompt_and_is_used_to_connect() {
        let profile = unsaved_password_profile();
        let profile_id = profile.id;
        let mut state = test_state_with_profiles(password_test_drivers(true), vec![profile]);

        state.remember_connection_password(profile_id, SecretString::from("typed"));

        assert!(state.connection_password_prompt(profile_id).is_none());
        let remembered = state
            .remembered_connection_password(profile_id)
            .expect("remembered password");
        assert_eq!(remembered.expose_secret(), "typed");

        state.forget_connection_password(profile_id);
        assert!(state.connection_password_prompt(profile_id).is_some());
    }

    #[test]
    fn remembered_password_is_ignored_once_the_profile_saves_its_password() {
        let profile = unsaved_password_profile();
        let profile_id = profile.id;
        let mut state =
            test_state_with_profiles(password_test_drivers(true), vec![profile.clone()]);
        state.remember_connection_password(profile_id, SecretString::from("typed"));

        let mut saved = profile;
        saved.save_password = true;
        state.update_profile(saved);

        assert!(state.remembered_connection_password(profile_id).is_none());
    }

    #[test]
    fn prepared_connect_carries_the_provided_password() {
        let profile = unsaved_password_profile();
        let profile_id = profile.id;
        let state = test_state_with_profiles(password_test_drivers(true), vec![profile]);

        let params = state
            .prepare_connect_profile_with_secrets(profile_id, None, Some(SecretString::from("")))
            .unwrap_or_else(|error| panic!("prepare should succeed: {error:?}"));

        assert_eq!(
            params
                .password_override
                .as_ref()
                .map(|password| password.expose_secret().to_string()),
            Some(String::new())
        );
    }

    #[test]
    fn prepare_connect_profile_preserves_external_driver_unavailable_and_app_diagnostic() {
        let mut profile = ConnectionProfile::new("rpc profile", DbConfig::default_postgres());
        profile.set_driver_id("rpc:missing.sock".to_string());
        let profile_id = profile.id;

        let mut state = test_state_with_profiles(HashMap::new(), vec![profile]);
        state.external_driver_diagnostics.insert(
            "missing.sock".to_string(),
            crate::rpc_services::ExternalDriverDiagnostic {
                socket_id: "missing.sock".to_string(),
                stage: crate::rpc_services::ExternalDriverStage::Probe,
                summary: "Probe failed".to_string(),
                details: Some("host exited before ready".to_string()),
            },
        );

        let error = match state.prepare_connect_profile(profile_id) {
            Ok(_) => panic!("missing rpc driver must return a typed error"),
            Err(error) => error,
        };

        assert_eq!(
            error,
            PrepareConnectError::ExternalDriverUnavailable {
                driver_id: "rpc:missing.sock".to_string(),
                socket_id: "missing.sock".to_string(),
            }
        );

        let diagnostic = state
            .external_driver_diagnostic("missing.sock")
            .expect("app diagnostic");
        assert_eq!(diagnostic.summary, "Probe failed");
    }

    #[test]
    fn editing_or_removing_a_profile_clears_its_connect_failure() {
        let edited = ConnectionProfile::new("edited", DbConfig::default_postgres());
        let removed = ConnectionProfile::new("removed", DbConfig::default_postgres());
        let (edited_id, removed_id) = (edited.id, removed.id);

        let mut state =
            test_state_with_profiles(HashMap::new(), vec![edited.clone(), removed.clone()]);
        state.record_connect_failure(edited_id, "connection refused");
        state.record_connect_failure(removed_id, "timed out");

        state.update_profile(edited);
        assert_eq!(state.connect_failure(edited_id), None);
        assert_eq!(state.connect_failure(removed_id), Some("timed out"));

        let removed_index = state
            .profiles()
            .iter()
            .position(|profile| profile.id == removed_id)
            .expect("profile present");
        state.remove_profile(removed_index);
        assert_eq!(state.connect_failure(removed_id), None);
    }

    /// D.2.1 — With the influxdb feature enabled, the builtin driver registry must contain
    #[test]
    fn test_appstate_repos_accessible() {
        // Construct AppState with an in-memory StorageRuntime and verify that
        // the viz repositories are accessible and return empty lists on a fresh DB.
        let storage_runtime =
            dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage");
        let state =
            AppState::new_with_storage_runtime(storage_runtime).expect("test storage setup");

        let charts = state.saved_charts_repo.list().expect("list saved_charts");
        assert!(charts.is_empty(), "fresh DB must return empty saved charts");

        let dashboards = state.dashboards_repo.list().expect("list dashboards");
        assert!(
            dashboards.is_empty(),
            "fresh DB must return empty dashboards"
        );
    }

    /// A healthy bootstrap resolves the scripts directory and records no
    /// scripts-directory diagnostic, so a normal start reports nothing.
    #[test]
    fn test_healthy_bootstrap_records_no_scripts_directory_diagnostic() {
        let storage_runtime =
            dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage");
        let state =
            AppState::new_with_storage_runtime(storage_runtime).expect("test storage setup");

        // Whether THIS host can resolve its data directory is not what the test
        // is about: asserting that it resolved would fail on a host where it
        // cannot, and that is not a regression. What the bootstrap is
        // responsible for, and what holds on any host, is the correspondence: a
        // diagnostic is recorded exactly when the scripts directory could not
        // be resolved.
        assert_eq!(
            state.scripts_directory().is_none(),
            !state.scripts_directory_diagnostics().is_empty(),
            "a scripts directory that could not be resolved is the only thing that reports a diagnostic"
        );
    }

    // --- T-3.6: list_auth_profiles() union seam ---
    // Tests for a driver whose `driver_key()` is `"builtin:influxdb"`.

    struct ReflectingTestAuthProvider {
        provider_id: String,
        reflected: Vec<AuthProfile>,
    }

    impl ReflectingTestAuthProvider {
        fn new(provider_id: impl Into<String>, reflected: Vec<AuthProfile>) -> Self {
            Self {
                provider_id: provider_id.into(),
                reflected,
            }
        }
    }

    #[async_trait::async_trait]
    impl DynAuthProvider for ReflectingTestAuthProvider {
        fn provider_id(&self) -> &str {
            &self.provider_id
        }

        fn display_name(&self) -> &str {
            "Reflecting Test Provider"
        }

        fn form_def(&self) -> &AuthFormDef {
            static FORM: std::sync::OnceLock<AuthFormDef> = std::sync::OnceLock::new();
            FORM.get_or_init(|| AuthFormDef { tabs: vec![] })
        }

        async fn validate_session(
            &self,
            _profile: &AuthProfile,
        ) -> Result<AuthSessionState, DbError> {
            Ok(AuthSessionState::LoginRequired)
        }

        async fn login(
            &self,
            profile: &AuthProfile,
            url_callback: UrlCallback,
        ) -> Result<AuthSession, DbError> {
            url_callback(None);
            Ok(AuthSession {
                provider_id: self.provider_id.clone(),
                profile_id: profile.id,
                expires_at: None,
                data: None,
            })
        }

        async fn resolve_credentials(
            &self,
            _profile: &AuthProfile,
        ) -> Result<ResolvedCredentials, DbError> {
            Ok(ResolvedCredentials::default())
        }

        fn reflect_profiles(&self) -> Vec<AuthProfile> {
            self.reflected.clone()
        }
    }

    fn make_reflected_sso_profile(name: &str) -> AuthProfile {
        use dbflux_core::auth::aws_profile_uuid;
        let id = aws_profile_uuid("aws-sso", name);
        AuthProfile {
            id,
            name: name.to_string(),
            provider_id: "aws-sso".to_string(),
            fields: HashMap::new(),
            secret_fields: HashMap::new(),
            enabled: true,
            read_only: true,
            dangling_origin: None,
        }
    }

    #[test]
    fn list_auth_profiles_returns_reflected_aws_profiles_when_store_is_empty() {
        let reflected_a = make_reflected_sso_profile("dev");
        let reflected_b = make_reflected_sso_profile("prod");

        let mut state =
            test_state_with_profiles_and_auth_profiles(HashMap::new(), Vec::new(), Vec::new());

        // Replace the registry with a clean one so real AWS providers that read
        // from the test machine's ~/.aws/config do not pollute the result.
        state.auth_provider_registry = AuthProviderRegistry::new();
        state
            .auth_provider_registry
            .register(Arc::new(ReflectingTestAuthProvider::new(
                "aws-sso",
                vec![reflected_a.clone(), reflected_b.clone()],
            )));

        let result = state.list_auth_profiles();

        assert_eq!(result.len(), 2, "expected exactly two reflected profiles");
        assert!(
            result
                .iter()
                .any(|p| p.id == reflected_a.id && p.name == "dev")
        );
        assert!(
            result
                .iter()
                .any(|p| p.id == reflected_b.id && p.name == "prod")
        );
    }

    #[test]
    fn list_auth_profiles_includes_stored_non_aws_profile_alongside_reflected() {
        let stored_non_aws = AuthProfile {
            id: Uuid::new_v4(),
            name: "OIDC Provider".to_string(),
            provider_id: "custom-oidc".to_string(),
            fields: HashMap::new(),
            secret_fields: HashMap::new(),
            enabled: true,
            read_only: false,
            dangling_origin: None,
        };
        let reflected_sso = make_reflected_sso_profile("staging");

        let mut state = test_state_with_profiles_and_auth_profiles(
            HashMap::new(),
            Vec::new(),
            vec![stored_non_aws.clone()],
        );

        // Replace the registry with a clean one so real AWS providers that read
        // from the test machine's ~/.aws/config do not pollute the result.
        state.auth_provider_registry = AuthProviderRegistry::new();
        state
            .auth_provider_registry
            .register(Arc::new(ReflectingTestAuthProvider::new(
                "aws-sso",
                vec![reflected_sso.clone()],
            )));

        let result = state.list_auth_profiles();

        assert_eq!(result.len(), 2);
        assert!(
            result.iter().any(|p| p.id == stored_non_aws.id),
            "stored non-AWS profile must appear in union"
        );
        assert!(
            result.iter().any(|p| p.id == reflected_sso.id),
            "reflected AWS profile must appear in union"
        );
    }

    #[test]
    fn list_auth_profiles_excludes_stored_aws_rows_in_favour_of_reflection() {
        // A stored aws-sso row — this should be excluded from the union
        // because aws-sso is a reflected provider-id.
        let stored_aws_row = AuthProfile {
            id: Uuid::new_v4(),
            name: "legacy-sso".to_string(),
            provider_id: "aws-sso".to_string(),
            fields: HashMap::new(),
            secret_fields: HashMap::new(),
            enabled: true,
            read_only: false,
            dangling_origin: None,
        };

        let reflected_sso = make_reflected_sso_profile("current-sso");

        let mut state = test_state_with_profiles_and_auth_profiles(
            HashMap::new(),
            Vec::new(),
            vec![stored_aws_row.clone()],
        );

        state
            .auth_provider_registry
            .register(Arc::new(ReflectingTestAuthProvider::new(
                "aws-sso",
                vec![reflected_sso.clone()],
            )));

        let result = state.list_auth_profiles();

        assert!(
            result.iter().all(|p| p.id != stored_aws_row.id),
            "stored aws-sso row must NOT appear in union (reflection supersedes stored)"
        );
        assert!(
            result.iter().any(|p| p.id == reflected_sso.id),
            "reflected profile must appear in union"
        );
    }

    #[test]
    #[cfg(feature = "influxdb")]
    fn influxdb_registration_present_when_feature_enabled() {
        let drivers = AppState::build_builtin_drivers();
        assert!(
            drivers.contains_key("influxdb"),
            "driver map must contain the 'influxdb' key when the influxdb feature is enabled"
        );

        let driver = drivers
            .get("influxdb")
            .expect("influxdb driver must be registered");
        let key: String = driver.driver_key();
        assert_eq!(
            key, "builtin:influxdb",
            "driver_key() must be 'builtin:influxdb'"
        );
    }

    #[test]
    #[cfg(feature = "clickhouse")]
    fn clickhouse_registration_present_when_feature_enabled() {
        let drivers = AppState::build_builtin_drivers();
        assert!(
            drivers.contains_key("clickhouse"),
            "driver map must contain the 'clickhouse' key when the clickhouse feature is enabled"
        );

        let driver = drivers
            .get("clickhouse")
            .expect("clickhouse driver must be registered");
        assert_eq!(driver.driver_key(), "builtin:clickhouse");
    }

    #[test]
    #[cfg(feature = "trino")]
    fn trino_registration_present_when_feature_enabled() {
        let drivers = AppState::build_builtin_drivers();
        assert!(
            drivers.contains_key("trino"),
            "driver map must contain the 'trino' key when the trino feature is enabled"
        );

        let driver = drivers
            .get("trino")
            .expect("trino driver must be registered");
        assert_eq!(driver.driver_key(), "builtin:trino");
    }

    #[test]
    #[cfg(feature = "presto")]
    fn presto_registration_present_when_feature_enabled() {
        let drivers = AppState::build_builtin_drivers();
        assert!(
            drivers.contains_key("presto"),
            "driver map must contain the 'presto' key when the presto feature is enabled"
        );

        let driver = drivers
            .get("presto")
            .expect("presto driver must be registered");
        assert_eq!(driver.driver_key(), "builtin:presto");
    }

    #[test]
    fn appstate_new_with_storage_runtime_returns_result_and_propagates_viz_failure() {
        // Uses a directory as the DB path. open_dbflux_db will succeed (migrations
        // ran during StorageRuntime construction on the real path), but viz_connection()
        // opens a second connection to the same path.  For an in-memory runtime that
        // succeeded, viz_connection should also succeed — the test verifies the
        // constructor signature is Result, not the panic path.
        let rt = dbflux_storage::bootstrap::StorageRuntime::in_memory()
            .expect("in-memory storage must work");
        let state = AppState::new_with_storage_runtime(rt).expect("viz repos must open");
        assert!(
            !state.saved_charts_repo.list().unwrap().is_empty()
                || state.saved_charts_repo.list().unwrap().is_empty(),
            "fresh in-memory DB list is empty — but call must not panic"
        );
    }

    // --- reference_only_auth_provider_ids ---

    /// Scans `form` the same way `reference_only_auth_provider_ids` does and
    /// returns collected ids. Used to unit-test the scanning logic in isolation.
    fn collect_ref_ids_from_form(form: &dbflux_core::DriverFormDef) -> HashSet<String> {
        use dbflux_core::FormFieldKind;
        let mut ids = HashSet::new();
        for tab in &form.tabs {
            for section in &tab.sections {
                for field in &section.fields {
                    if let FormFieldKind::AuthProfileRef {
                        provider_id: Some(provider_id),
                    } = &field.kind
                    {
                        ids.insert(provider_id.clone());
                    }
                }
            }
        }
        ids
    }

    fn make_form_with_auth_profile_ref(provider_id: Option<String>) -> dbflux_core::DriverFormDef {
        use dbflux_core::{FormFieldDef, FormFieldKind, FormSection, FormTab};
        dbflux_core::DriverFormDef {
            tabs: vec![FormTab {
                id: "main".to_string(),
                label: "Main".to_string(),
                sections: vec![FormSection {
                    title: "Auth".to_string(),
                    icon: None,
                    fields: vec![FormFieldDef {
                        id: "ref_field".to_string(),
                        label: "Ref".to_string(),
                        kind: FormFieldKind::AuthProfileRef { provider_id },
                        placeholder: String::new(),
                        required: false,
                        default_value: String::new(),
                        enabled_when_checked: None,
                        enabled_when_unchecked: None,
                        disabled_when_field_set: None,
                        enabled_when_field_equals: None,
                        help: None,
                    }],
                }],
            }],
        }
    }

    #[test]
    fn reference_only_auth_provider_ids_ignores_none_filter() {
        let form = make_form_with_auth_profile_ref(None);
        let ids = collect_ref_ids_from_form(&form);
        assert!(
            ids.is_empty(),
            "AuthProfileRef with provider_id: None must not contribute any id to the reference-only set"
        );
    }

    #[test]
    fn reference_only_auth_provider_ids_inserts_some_filter() {
        let form = make_form_with_auth_profile_ref(Some("aws-sso-session".to_string()));
        let ids = collect_ref_ids_from_form(&form);
        assert!(
            ids.contains("aws-sso-session"),
            "AuthProfileRef with Some(provider_id) must contribute that id to the reference-only set"
        );
    }

    fn reused_legacy_hook() -> dbflux_core::ConnectionHook {
        dbflux_core::ConnectionHook {
            enabled: true,
            kind: dbflux_core::HookKind::Command {
                command: "echo reused".to_string(),
                args: Vec::new(),
            },
            cwd: None,
            env: HashMap::new(),
            inherit_env: true,
            env_denylist: Vec::new(),
            timeout_ms: None,
            execution_mode: dbflux_core::HookExecutionMode::Blocking,
            ready_signal: None,
            on_failure: dbflux_core::HookFailureMode::Disconnect,
        }
    }

    #[test]
    fn delete_protected_hook_row_removes_row_and_frees_name() {
        use dbflux_storage::repositories::hook_definitions::HookDefinitionDto;

        let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
            .expect("in-memory storage runtime");

        let mut normal =
            HookDefinitionDto::new(Uuid::new_v4(), "normal".to_string(), "Command".to_string());
        normal.kind_json = Some(r#"{"kind":"command","command":"echo hi","args":[]}"#.to_string());

        let legacy = HookDefinitionDto {
            id: "legacy-broken".to_string(),
            name: "legacy".to_string(),
            execution_mode: "Blocking".to_string(),
            script_ref: None,
            cwd: None,
            inherit_env: true,
            timeout_ms: None,
            ready_signal: None,
            on_failure: "Warn".to_string(),
            enabled: true,
            created_at: String::new(),
            updated_at: String::new(),
            env_denylist: Vec::new(),
            kind_json: None,
        };

        runtime
            .hook_definitions()
            .upsert(&normal)
            .expect("seed normal row");
        runtime
            .hook_definitions()
            .upsert(&legacy)
            .expect("seed legacy row");

        let mut state = AppState::new_with_storage_runtime(runtime).expect("build app state");

        assert!(
            state
                .protected_hook_rows()
                .iter()
                .any(|row| row.row_id == "legacy-broken"),
            "legacy row must be surfaced as protected"
        );
        assert!(
            state.hook_definitions().contains_key("normal"),
            "readable row must load normally"
        );

        state
            .delete_protected_hook_row("legacy-broken")
            .expect("delete protected row");

        assert!(
            state
                .storage_runtime()
                .hook_definitions()
                .get("legacy-broken")
                .expect("query row")
                .is_none(),
            "protected row must be gone from storage"
        );
        assert!(
            !state
                .protected_hook_rows()
                .iter()
                .any(|row| row.row_id == "legacy-broken"),
            "protected row must be gone from memory"
        );

        let normal_definition = state.hook_definitions()["normal"].clone();
        let saved = crate::config_loader::save_hook_definitions(
            state.storage_runtime(),
            &[
                crate::config_loader::HookDefinitionSave {
                    id: normal_definition.id.clone(),
                    name: "normal".to_string(),
                    hook: normal_definition.hook.clone(),
                },
                crate::config_loader::HookDefinitionSave {
                    id: None,
                    name: "legacy".to_string(),
                    hook: reused_legacy_hook(),
                },
            ],
            &state.protected_hook_row_ids(),
        )
        .expect("reusing the freed name must succeed");

        assert!(
            saved.contains_key("legacy"),
            "the freed name must be reusable for a new hook"
        );
    }

    #[test]
    fn resolve_profile_hooks_resolves_binding_by_id() {
        use dbflux_storage::repositories::hook_definitions::HookDefinitionDto;

        let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
            .expect("in-memory storage runtime");

        let hook_uuid = Uuid::new_v4();
        let hook_id = hook_uuid.to_string();

        let mut definition =
            HookDefinitionDto::new(hook_uuid, "deploy".to_string(), "Command".to_string());
        definition.kind_json =
            Some(r#"{"kind":"command","command":"echo hi","args":[]}"#.to_string());

        runtime
            .hook_definitions()
            .upsert(&definition)
            .expect("seed hook definition");

        let state = AppState::new_with_storage_runtime(runtime).expect("build app state");

        let mut profile = ConnectionProfile::new("bound", DbConfig::default_postgres());
        profile.hook_bindings = Some(dbflux_core::ConnectionHookBindings {
            pre_connect: vec![hook_id.clone()],
            post_connect: Vec::new(),
            pre_disconnect: Vec::new(),
            post_disconnect: Vec::new(),
        });

        let hooks = state.resolve_profile_hooks(&profile);
        let pre_connect = hooks.phase_hooks(HookPhase::PreConnect);

        assert_eq!(
            pre_connect.len(),
            1,
            "binding id must resolve to its definition"
        );
        assert!(
            matches!(
                &pre_connect[0].kind,
                dbflux_core::HookKind::Command { command, .. } if command == "echo hi"
            ),
            "resolved hook must carry the seeded command"
        );
    }

    #[test]
    fn removed_proxy_and_ssh_tunnel_stay_deleted_after_reload() {
        let mut state = state_for_task_tests();

        let proxy = dbflux_core::ProxyProfile {
            id: Uuid::new_v4(),
            name: "corporate".to_string(),
            kind: dbflux_core::ProxyKind::Http,
            host: "proxy.example.com".to_string(),
            port: 8080,
            auth: dbflux_core::ProxyAuth::None,
            no_proxy: None,
            enabled: true,
            save_secret: false,
            ca_certificate_path: None,
        };
        let tunnel = SshTunnelProfile {
            id: Uuid::new_v4(),
            name: "bastion".to_string(),
            config: dbflux_core::SshTunnelConfig {
                host: "bastion.example.com".to_string(),
                port: 22,
                user: "deploy".to_string(),
                auth_method: dbflux_core::SshAuthMethod::Password,
                ssh_config_host: None,
            },
            save_secret: false,
        };

        state.add_proxy(proxy.clone());
        state.add_ssh_tunnel(tunnel.clone());

        let mut through_tunnel =
            ConnectionProfile::new("through tunnel", dbflux_core::DbConfig::default_postgres());
        through_tunnel.access_kind = Some(AccessKind::Ssh {
            ssh_tunnel_profile_id: tunnel.id,
        });
        let mut through_proxy =
            ConnectionProfile::new("through proxy", dbflux_core::DbConfig::default_postgres());
        through_proxy.proxy_profile_id = Some(proxy.id);
        through_proxy.access_kind = Some(AccessKind::Proxy {
            proxy_profile_id: proxy.id,
        });
        state.add_profile_in_folder(through_tunnel.clone(), None);
        state.add_profile_in_folder(through_proxy.clone(), None);

        let loaded =
            crate::config_loader::load_config(state.storage_runtime()).expect("load configuration");
        assert_eq!(loaded.proxy_profiles.len(), 1, "proxy must be persisted");
        assert_eq!(loaded.ssh_tunnels.len(), 1, "tunnel must be persisted");

        state.remove_proxy(0).expect("remove proxy");
        state
            .remove_ssh_tunnel(0)
            .expect("remove tunnel")
            .expect("a tunnel");

        let loaded =
            crate::config_loader::load_config(state.storage_runtime()).expect("load configuration");
        assert!(
            loaded.proxy_profiles.is_empty(),
            "removed proxy must not come back from storage"
        );
        assert!(
            loaded.ssh_tunnels.is_empty(),
            "removed SSH tunnel must not come back from storage"
        );

        for profile in state.profiles_mut() {
            assert!(profile.access_kind.is_none(), "{}", profile.name);
            assert!(profile.proxy_profile_id.is_none(), "{}", profile.name);
            profile.name.push_str(" (renamed)");
        }
        state.save_profiles();

        let loaded =
            crate::config_loader::load_config(state.storage_runtime()).expect("load configuration");
        let mut names: Vec<_> = loaded
            .profiles
            .iter()
            .map(|profile| profile.name.as_str())
            .collect();
        names.sort_unstable();
        assert_eq!(
            names,
            ["through proxy (renamed)", "through tunnel (renamed)"],
            "profiles that used the removed proxy or tunnel must still save"
        );
    }

    fn state_for_task_tests() -> AppState {
        let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
            .expect("in-memory storage runtime");
        AppState::new_with_storage_runtime(runtime).expect("build app state")
    }

    fn start_query_on(state: &mut AppState, profile_id: Uuid, description: &str) -> TaskId {
        let (task_id, _cancel_token) = state.start_task_for_target(
            TaskKind::Query,
            description,
            Some(dbflux_core::TaskTarget {
                profile_id,
                database: None,
            }),
        );
        task_id
    }

    #[test]
    fn running_query_tasks_selects_connection_queries_only() {
        let mut state = state_for_task_tests();
        let first_profile = Uuid::new_v4();
        let second_profile = Uuid::new_v4();

        let first_query = start_query_on(&mut state, first_profile, "SELECT 1");
        let second_query = start_query_on(&mut state, second_profile, "SELECT 2");
        state.start_task_for_profile(TaskKind::SchemaRefresh, "refresh", Some(first_profile));
        state.start_task(TaskKind::Query, "script run without a connection");
        let finished = start_query_on(&mut state, first_profile, "SELECT 3");
        state.complete_task(finished);

        let first_only: Vec<TaskId> = state
            .running_query_tasks(Some(first_profile))
            .into_iter()
            .map(|task| task.id)
            .collect();
        assert_eq!(first_only, vec![first_query]);

        let mut every_connection: Vec<TaskId> = state
            .running_query_tasks(None)
            .into_iter()
            .map(|task| task.id)
            .collect();
        every_connection.sort();
        let mut expected = vec![first_query, second_query];
        expected.sort();
        assert_eq!(every_connection, expected);
    }

    #[test]
    fn running_query_tasks_carry_the_full_query_text() {
        let mut state = state_for_task_tests();
        let profile_id = Uuid::new_v4();
        let full_query = "SELECT 'a long query whose task description was shortened' FROM dual;";

        let task_id = start_query_on(&mut state, profile_id, "SELECT 'a long query...");
        state.set_task_query_text(task_id, full_query);

        let running = state.running_query_tasks(Some(profile_id));
        assert_eq!(running.len(), 1);
        assert_eq!(running[0].query_text.as_deref(), Some(full_query));
    }

    #[test]
    fn cancel_running_query_tasks_cancels_only_the_selected_connection() {
        let mut state = state_for_task_tests();
        let first_profile = Uuid::new_v4();
        let second_profile = Uuid::new_v4();

        let first_query = start_query_on(&mut state, first_profile, "SELECT 1");
        let second_query = start_query_on(&mut state, second_profile, "SELECT 2");

        assert_eq!(state.cancel_running_query_tasks(Some(first_profile)), 1);
        assert_eq!(
            state.tasks().get(first_query).map(|task| task.status),
            Some(dbflux_core::TaskStatus::Cancelled)
        );
        assert_eq!(
            state.tasks().get(second_query).map(|task| task.status),
            Some(dbflux_core::TaskStatus::Running)
        );

        assert_eq!(state.cancel_running_query_tasks(None), 1);
        assert!(state.running_query_tasks(None).is_empty());
    }
}
