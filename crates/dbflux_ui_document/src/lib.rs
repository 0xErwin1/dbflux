//! Document subsystem — tabs, panes, and all document types for DBFlux.
#![allow(unused_imports)]

mod add_member_modal;
mod audit;
pub mod buckets_table;
pub mod chart;
pub mod chart_document;
mod chrome;
mod code;
pub(crate) mod completion_support;
mod console;
mod console_document;
pub mod dashboard;
mod data_document;
mod data_grid_panel;
mod data_view;
pub mod data_view_trait;
pub mod dedup;
pub mod delimited;
pub(crate) mod document_builder;
pub mod dump_analysis;
pub mod parquet;
pub mod query_builder;
mod query_plan;
pub mod schema_diff;
pub mod spreadsheet;
mod style_guardrails;
mod syntax_runs;

#[cfg(feature = "mcp")]
mod governance;

pub mod export_wizard;
mod file_edit_lifecycle;
pub mod file_format;
mod file_save;
pub mod file_source;
mod handle;
pub mod history_panel;
pub mod import_wizard;
pub mod instance_inspector;
mod key_value;
#[cfg(test)]
mod keyboard_coverage;
#[cfg(test)]
mod keyboard_test_support;
mod labels;
pub mod migrate_wizard;
mod new_key_modal;
pub mod object_browser;
pub mod object_editor;
pub mod object_text;
pub mod pane;
mod progress_forwarding;
pub mod refresh;
mod result_view;
mod result_warnings;
pub mod schema_viz;
pub mod secret_document;
pub mod secret_store;
pub(crate) mod snippet_picker;
pub mod tab_bar;
pub mod tab_manager;
mod task_runner;
mod types;

pub use instance_inspector::InspectorPanel;

/// The title and the explanation the dangerous-statement dialog shows for a
/// kind of statement, for a dialog that asks about one outside an editor.
pub fn dangerous_query_dialog_text(kind: dbflux_core::DangerousQueryKind) -> (String, String) {
    (
        labels::dangerous_query_title(kind),
        labels::dangerous_query_body(kind),
    )
}

pub use audit::AuditDocument;
pub use buckets_table::BucketsTableDocument;
pub use chart_document::ChartDocument;
pub use code::CodeDocument;
pub use console_document::ConsoleDocument;
pub use dashboard::{DashboardDocument, DashboardPanelSlot, PanelGridPos};
pub use data_document::DataDocument;
pub use data_grid_panel::{DataGridEvent, DataGridPanel, DataSource, ReferencedRowTarget};
pub use data_view::{DataViewConfig, DataViewMode};
pub use data_view_trait::DataView;
pub use document_builder::inspector_min_width;
pub use dump_analysis::DumpAnalysisDocument;
pub use secret_document::SecretDocument;
pub use secret_store::{SecretOpenRequest, SecretStoreDocument};

#[cfg(feature = "mcp")]
pub use governance::McpApprovalsView;

pub use dedup::{DocumentKey, FileDocumentKey};
pub use delimited::DelimitedDocument;
pub use handle::DocumentEvent;
pub use key_value::KeyValueDocument;
pub use object_browser::ObjectBrowserDocument;
pub use object_editor::ObjectEditorDocument;
pub use pane::{
    BoxedDocEventCallback, CodeSessionTabSnapshot, DocumentSidePanel, ObjectEditorRequest,
    ObjectSavedCallback, PaneHandle, StatusSegment,
};
pub use parquet::ParquetDocument;
pub use result_view::ResultViewMode;
pub use schema_viz::{SchemaVizDocument, SchemaVizMode};
pub use spreadsheet::SpreadsheetDocument;
pub use tab_bar::{TabBar, TabBarEvent};
pub use tab_manager::{Tab, TabManager, TabManagerEvent};
pub use task_runner::{DocumentTaskRunner, MutationCancelHandle};
pub use types::{
    DataSourceKind, DocumentIcon, DocumentId, DocumentKind, DocumentMetaSnapshot, DocumentState,
};
