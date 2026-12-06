use crate::data_grid_panel::ReferencedRowTarget;
use dbflux_components::SqlPreviewContext;

/// Events that a document can emit.
#[derive(Clone, Debug)]
pub enum DocumentEvent {
    /// Title, state, etc. changed.
    MetaChanged,
    ExecutionStarted,
    ExecutionFinished,
    /// A save attempt finished.
    ///
    /// `succeeded: false` covers a dismissed Save As picker, a failed write,
    /// and a write that landed while the user kept typing — in every case the
    /// document still has pending changes. `true` means the buffer is clean
    /// against what was written. Saving is asynchronous, so the workspace uses
    /// this to give the keyboard back when the close it was waiting on did not
    /// happen.
    SaveFinished {
        succeeded: bool,
    },
    /// A mutation the document ran finished, and whether its edits landed.
    ///
    /// `landed: false` covers a failed run, a cancelled run, and a statement the
    /// database matched no rows for. `landed: true` is what a close waiting on the
    /// run turns into [`DocumentEvent::RequestClose`]; there is no other consumer
    /// yet, so a document that reports this and nothing else has closed nothing.
    MutationFinished {
        landed: bool,
    },
    /// The document wants to close itself.
    ///
    /// Emitted for work the unsaved-changes dialog asked for that actually
    /// landed (a save a code document wrote, or the staged edits a grid
    /// applied), which lets a tab close after its asynchronous write instead of
    /// over it. A read-only document also emits it when the user declines to
    /// open what the tab was created for, such as a Parquet object that would
    /// need a full download.
    RequestClose,
    /// The document area was clicked and wants focus.
    RequestFocus,
    /// Request to show SQL preview modal (from DataGridPanel).
    RequestSqlPreview {
        context: Box<SqlPreviewContext>,
        generation_type: dbflux_components::SqlGenerationType,
    },
    /// Request to mount content into the workspace-level inspector rail.
    OpenInspector {
        title: gpui::SharedString,
        content: gpui::AnyView,
        /// The content draws its own title bar; the rail must not add one.
        content_has_header: bool,
    },
    /// Request to hide the workspace inspector rail without losing the
    /// document's cached inspector state (e.g. when switching away from a
    /// tab whose inspector should reappear on return).
    CloseInspector,
    /// User requested "Chart this query" from a data document's context menu.
    ChartThisQuery {
        query: String,
        connection_id: Option<uuid::Uuid>,
    },
    /// The chart document's active data source was replaced via `set_data_source`.
    ///
    /// Subscribers (e.g. the tab bar title chip) use this to refresh the
    /// displayed title without polling on every render.
    DataSourceChanged,
    /// Dashboard document requests the workspace to open the "Add Panel" picker.
    RequestAddPanel {
        dashboard_id: uuid::Uuid,
    },
    /// Read-only dashboard requests the workspace to save a copy as a new
    /// editable dashboard for the same profile, then open it.
    RequestSaveAsEditable {
        source_title: String,
        profile_id: uuid::Uuid,
    },
    /// The audit viewer asked to open the MCP approvals view for an agent
    /// call that a policy parked for approval.
    RequestOpenApprovals,
    /// The query builder's "Open in Editor" was pressed.
    ///
    /// Carries the target connection profile and the fully materialized SQL
    /// (parameter literals inlined, no placeholders).
    OpenEditorWithContent {
        profile_id: uuid::Uuid,
        sql: String,
    },
    /// Open the row a foreign-key value points at (see
    /// [`ReferencedRowTarget`]).
    OpenReferencedRow {
        target: ReferencedRowTarget,
    },
    /// Statements the document ran may have created, altered or dropped
    /// tables. The workspace reloads that connection's schema so the sidebar
    /// and the command palette list what is there now.
    SchemaChanged {
        profile_id: uuid::Uuid,
        database: Option<String>,
    },
}
