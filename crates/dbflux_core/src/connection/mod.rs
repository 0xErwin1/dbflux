pub(crate) mod carried_files;
pub(crate) mod context;
pub mod daemon_egress;
pub(crate) mod dashboard_import;
pub(crate) mod dashboard_source;
pub(crate) mod diagnostics;
pub(crate) mod dump_analysis;
pub(crate) mod environment;
pub(crate) mod hook;
pub(crate) mod instance_catalog;
pub(crate) mod item_manager;
pub mod manager;
mod off_runtime_drop;
pub use off_runtime_drop::OffRuntimeDrop;
pub(crate) mod metric_catalog;

pub use metric_catalog::{
    DimensionFilter, MetricCatalog, MetricCatalogPage, MetricDescriptor, MetricNamespace,
};
mod generated_password;
pub(crate) mod profile;
pub use generated_password::{ConnectionOrigin, ConnectionRuntime, GeneratedPassword};
pub mod profile_manager;
pub(crate) mod proxy;
pub mod proxy_manager;
pub(crate) mod root_section;
pub(crate) mod secret_store;
pub mod ssh_tunnel_manager;
pub(crate) mod transport;
pub(crate) mod tree;
pub mod tree_manager;
pub(crate) mod uri;

use crate::DbError;

#[derive(Debug, Clone)]
pub struct TreeLoadResult {
    pub tree: ConnectionTree,
    pub recovered_from_error: bool,
}

/// Backend for persisting a connection tree.
pub trait TreeStore {
    /// Loads the connection tree from the store.
    fn load(&self) -> Result<TreeLoadResult, DbError>;
    /// Saves the connection tree to the store.
    fn save(&self, tree: &ConnectionTree) -> Result<(), DbError>;
}

pub use context::{ExecutionContext, ExecutionSourceContext, MetricQuerySeries};
pub use daemon_egress::DaemonEgressMode;
pub use diagnostics::{
    CheckOutcome, CheckResult, CheckSummary, DiagnosticGroup, DiagnosticProbe, DiagnosticReport,
    DiagnosticStep, DiagnosticVerdict, EnglishReportText, OutcomeCounts, PrivilegeObservation,
    ReportLabel, ReportText, SuggestedFix, TlsObservation, redact_text,
};
pub use environment::{
    EnvironmentAudit, EnvironmentCatalog, EnvironmentDecision, EnvironmentDefinition,
    EnvironmentRef, EnvironmentRefusal, EnvironmentRule, EnvironmentTaggedSink, EnvironmentTone,
    decide_environment_rule,
};
pub use hook::{
    ConnectionHook, ConnectionHookBindings, ConnectionHooks, DetachedProcessHandle,
    DetachedProcessReceiver, DetachedProcessSender, HookContext, HookExecution, HookExecutionMode,
    HookExecutor, HookFailureMode, HookKind, HookPhase, HookPhaseOutcome, HookResult, HookRunner,
    LuaCapabilities, OutputEvent, OutputReceiver, OutputSender, OutputStreamKind,
    ProcessContainment, ProcessExecutionError, ProcessExecutor, ScriptLanguage, ScriptSource,
    detached_process_channel, execute_streaming_process, output_channel,
};
pub use instance_catalog::{
    DefaultDashboardPanel, DefaultInstanceDashboard, InspectorRowAction, InstanceCatalog,
    InstanceInspectorDef, InstanceMetricDef, InstanceMetricId, InstanceMetricUnit,
};
pub use item_manager::{AuthProfileManager, Identifiable, ItemManager};
pub use manager::{
    ApplyFetchOutcome, CacheEntry, CacheKey, ConnectProfileParams, ConnectProfileResult,
    ConnectedProfile, ConnectionManager, ConnectionResolutionError, DatabaseConnection,
    DatabaseRefreshGuard, DefaultMutationPolicyResolver, FencedTableDetailsParams,
    FetchCollectionChildrenParams, FetchCollectionChildrenResult, FetchDatabaseListParams,
    FetchDatabaseSchemaParams, FetchDatabaseSchemaResult, FetchExplicitDatabaseSchemaParams,
    FetchSchemaColumnsParams, FetchSchemaColumnsResult, FetchSchemaForeignKeysParams,
    FetchSchemaForeignKeysResult, FetchSchemaIndexesParams, FetchSchemaIndexesResult,
    FetchSchemaRoutinesParams, FetchSchemaRoutinesResult, FetchSchemaTypesParams,
    FetchSchemaTypesResult, FetchTableDetailsParams, FetchTableDetailsResult, FetchedDatabaseList,
    FetchedExplicitDatabaseSchema, FetchedTableDetails, GuardedDatabaseConnectionInstall,
    GuardedInstalledDatabaseConnection, HookExecutionContext, InstallDatabaseConnectionOutcome,
    MutationPolicy, OwnedCacheEntry, PrepareConnectError, ProfilePolicyResolver, ReadOnlyReason,
    RedisKeyCache, RedisKeyCacheEntry, RefreshViewsParams, RefreshedViews, ResolvedProxy,
    SchemaCacheKey, StaleFetchReason, StaleInstallReason, SwitchDatabaseParams,
    SwitchDatabaseResult, SwitchRegionParams, SwitchRegionResult, TableDetailsPrepareError,
    WritePrivilege, compose_mutation_policy,
};
#[allow(deprecated)]
pub use profile::{
    ConnectionEnvironment, ConnectionMcpGovernance, ConnectionMcpPolicyBinding, ConnectionProfile,
    DbConfig, DbKind, InfluxVersion, NavigatorView, SshAuthMethod, SshTunnelConfig,
    SshTunnelProfile, SslInfo, SslMode, TestConnectionResult, ssl_mode_from_id,
    ssl_mode_id_is_cert_active, ssl_mode_id_requires_root_cert,
    ssl_mode_id_verifies_server_identity, ssl_mode_requires_root_cert,
};
pub use profile_manager::ProfileManager;
pub use proxy::{ProxyAuth, ProxyKind, ProxyProfile, host_matches_no_proxy};
pub use proxy_manager::ProxyManager;
pub use ssh_tunnel_manager::SshTunnelManager;
pub use transport::{
    EgressFailure, EgressMode, EgressPlan, EgressTransport, ProvidedStream, StreamDialer,
    TransportKind, TransportRoute, own_listening_tcp_sockets,
};
pub use tree::{ConnectionTree, ConnectionTreeNode, ConnectionTreeNodeKind};
pub use tree_manager::{ConnectionTreeManager, TreeSnapshotSink};
pub use uri::{decode_uri_component, split_uri_host_port, uri_host};
