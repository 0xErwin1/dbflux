pub mod artifacts;
pub mod bootstrap;
pub mod change_tracking;
pub mod error;
pub(crate) mod migrations;
pub mod paths;
pub mod pending_executions;
pub mod repositories;
pub mod service_configs;
pub(crate) mod sqlite;
pub mod sqlite_tree_store;
pub mod sync_gate;
pub mod sync_state;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use artifacts::ArtifactStore;
pub use bootstrap::{SharedRepositories, StorageRuntime};
pub use change_tracking::{
    BuiltInPrefix, ChangeTracking, DeleteMark, Digest, EnabledCollection, KindChoice,
    KindDirections, PendingChange, PreferenceRecord, PreferencesState, Record, RecordContent,
    RecordState, RemoteBatch, RemoteOp, SavedQueryContent, SecretMove, SentChange, SentCommit,
    Snapshot, SshTunnelAuth, SshTunnelContent, SyncCollection, TrackedItem,
};
pub use repositories::app_meta::AppMetaRepository;
pub use repositories::audit::{
    AppendAuditEvent, AppendAuditEventExtended, AuditAggregateParams, AuditEventDto,
    AuditGroupColumn, AuditQueryFilter, AuditRepository, ChainedAuditEventDto,
};
pub use repositories::audit_chain::{
    ChainBreak, ChainBreakKind, ChainHead, ChainVerification, ChainVerifyError, GENESIS_HASH,
};
pub use repositories::qry_saved_document_queries::{
    DOCUMENT_QUERY_FORMAT_VERSION, DocumentQueryRepo, DocumentQueryScope, SavedDocumentQuery,
    SavedDocumentQuerySummary,
};
pub use repositories::qry_saved_queries::{SavedQueryRepo, SavedQuerySummary};
pub use repositories::sch_schema_snapshots::{SchemaSnapshotRepo, SchemaSnapshotSummary};
pub use repositories::snp_snippets::{SnippetDraft, SnippetError, SnippetRecord, SnippetRepo};
pub use repositories::state::{
    query_history::QueryHistoryRepository, recent_items::RecentItemsRepository,
    saved_queries::SavedQueriesRepository, sessions::SessionRepository,
    ui_state::UiStateRepository,
};
pub use repositories::{
    auth_profiles::AuthProfileRepository, connection_profiles::ConnectionProfileRepository,
    driver_settings::DriverSettingsRepository, hook_definitions::HookDefinitionRepository,
    proxy_profiles::ProxyProfileRepository, services::ServiceRepository,
    settings::SettingsRepository, ssh_tunnel_profiles::SshTunnelProfileRepository,
};
pub use service_configs::{load_service_configs, try_load_service_configs};
pub use sync_gate::{GateReason, GateState, SyncGate};
pub use sync_state::{SyncLock, SyncState};
