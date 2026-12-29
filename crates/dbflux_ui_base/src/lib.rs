//! dbflux_ui_base — app-state-aware UI base layer.
//!
//! This crate holds types that require both `dbflux_app` domain knowledge and
//! GPUI integration, sitting between the pure `dbflux_components` layer and the
//! full `dbflux_ui` crate.

#![recursion_limit = "1024"]

pub mod access_writer;
pub mod app_state_entity;
pub mod async_ext;
pub mod auth_profile_writes;
pub mod child_environment;
pub mod connection_context;
pub mod dashboard_manager;
pub mod driver_settings_writer;
pub mod environment_gate;
pub mod file_dialog;
pub mod hook_phase_runner;
pub mod interface_size;
#[cfg(any(test, feature = "test-support"))]
pub mod keyboard_coverage;
pub mod keymap;
pub mod machine_approvals;
pub mod machine_text;
pub mod modals;
pub mod notifications;
pub mod object_tree;
pub mod open_external;
#[cfg(feature = "mcp")]
pub mod pending_approvals;
pub mod platform;
pub mod profile_writes;
pub mod saved_chart_manager;
pub mod saved_document_queries;
pub mod saved_document_query_manager;
pub mod saved_items;
pub mod saved_queries;
pub mod saved_query_manager;
pub mod schema_snapshot_manager;
pub mod settings_writer;
pub mod snippet_manager;
pub mod snippets;
pub mod sql_preview_modal;
pub mod sso_wizard;
pub mod sync;
pub mod toast;
pub mod tree_writer;
pub mod ui_automation;
pub mod updates;
pub mod user_error;
pub mod window_state;
pub mod write_turn;

mod style_guardrails;

#[cfg(feature = "mcp")]
pub use app_state_entity::McpRuntimeEventRaised;
pub use app_state_entity::{
    AppStateChanged, AppStateEntity, AppStateGlobal, AuthProfileCreated, MachineProfilesChanged,
    MachineSignInRequested, OpenAuditRequested, OpenDiagnosticsRequested, SaveTargetOutcome,
    SaveTargetProvider, SaveTargetRequest, UserErrorReported, drain_hook_load_diagnostics,
};
pub use async_ext::AsyncUpdateResultExt;
pub use dashboard_manager::{
    Dashboard, DashboardManager, DashboardPanel, DashboardPanelDraft, DashboardPanelKind,
    DraftGridLayout,
};
pub use keymap::{default_keymap, effective_keymap, key_chord_from_gpui};
pub use object_tree::{
    IMPLICIT_DATABASE_LABEL, NodeContent, ObjectTreeCoordinator, ObjectTreeEvent,
    ObjectTreeInstallKey, ObjectTreeKey, ObjectTreeNode, ObjectTreeOutcome, ObjectTreeRejection,
    ObjectTreeRequestKey, ObjectTreeRequestStatus, ObjectTreeSnapshot, database_display_label,
    project_object_tree, project_profile_tree,
};
pub use saved_chart_manager::SavedChartManager;
pub use saved_document_queries::SavedDocumentQueriesWarmed;
pub use saved_document_query_manager::SavedDocumentQueryManager;
pub use saved_items::SavedItemsReloaded;
pub use saved_query_manager::{ConnectionTableProbe, SavedQueryManager, TableProbe};
pub use schema_snapshot_manager::{CaptureOutcome, SchemaSnapshotManager};
pub use snippet_manager::SnippetManager;
pub use user_error::{ErrorKind, UserFacingError, report_error, report_error_async};
