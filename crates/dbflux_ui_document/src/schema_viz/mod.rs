pub mod inspector;
pub mod palette;
pub mod pane;
mod routing;

use gpui::prelude::*;
use gpui::*;

use dbflux_core::observability::actions as audit_actions;
use dbflux_core::observability::{EventOutcome, EventSeverity};
use dbflux_core::{CancelToken, TableInfo, TaskTarget};
use dbflux_schema_viz::{
    graph::SchemaGraph,
    layout::{LayoutFormat, LayoutResult},
};
use std::sync::Arc;
use uuid::Uuid;

use crate::handle::DocumentEvent;
use crate::types::{DocumentId, DocumentState};
use dbflux_app::keymap::ContextId;
#[cfg(test)]
use dbflux_components::diagram::GRID_LATTICE;
use dbflux_components::modals::{ModalMutationConfirmHard, MutationConfirmOutcome};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::toast::{PendingToast, flush_pending_toast};

mod canvas;
mod commands;
mod context_menu;
mod edges;
mod edit;
mod export;
mod find;
mod loading;
mod nodes;
mod relations;
mod status;
mod toolbar;
mod view;

use self::context_menu::SchemaVizContextMenuState;
#[cfg(test)]
use self::context_menu::{SchemaVizMenuAction, ViewToggles};
#[cfg(test)]
use self::nodes::{TYPE_NAME_CHARS, row_anchor_y, truncate_type_name};
use self::relations::{FetchedSchemaBulk, LoadedSchemaData};
#[cfg(test)]
use self::relations::{LoadedRelation, MetadataSource, SchemaBulk};
use self::toolbar::toggle_group;
#[cfg(test)]
use dbflux_components::diagram::{
    fit_diagram, pixel_aligned_pan as pixel_aligned_diagram_pan, snap_to_lattice,
};

// Node layout constants are imported from dbflux_schema_viz::layout so that
// render_node, render_edges_overlay, and the layout engine always agree on anchor
// positions without duplicating magic numbers.

/// Display mode for the schema diagram.
#[derive(Clone)]
pub enum SchemaVizMode {
    /// Focused view: one table + immediate FK neighbors.
    Focused {
        table: String,
        schema: Option<String>,
    },
    /// Global view: all tables in the schema (Phase 2, not yet implemented).
    Global,
}

/// The open diagrams by document id, so an entry point can reach the one a
/// tab already shows. Entries are weak; a closed diagram leaves no entry
/// behind after the next registration.
#[derive(Default)]
struct SchemaVizRegistry(std::collections::HashMap<DocumentId, WeakEntity<SchemaVizDocument>>);

impl Global for SchemaVizRegistry {}

/// The width the workspace rail needs for `content` when it is the schema
/// designer's inspector (artboard 03: 460 px); `None` for any other content.
pub fn inspector_min_width(content: &AnyView) -> Option<Pixels> {
    edit::inspector_min_width(content)
}

/// The diagram document behind tab `id`, while it is open.
pub fn schema_viz_document(id: DocumentId, cx: &App) -> Option<Entity<SchemaVizDocument>> {
    cx.try_global::<SchemaVizRegistry>()?.0.get(&id)?.upgrade()
}

/// Loading status for the schema diagram.
#[derive(Clone, PartialEq)]
pub enum LoadStatus {
    Loading,
    Ready,
    Error(String),
    NotSupported,
}

pub struct SchemaVizDocument {
    id: DocumentId,
    pub profile_id: Uuid,
    pub database: Option<String>,
    pub mode: SchemaVizMode,
    pub tables: Vec<TableInfo>,
    pub graph: Option<SchemaGraph>,
    pub layout: Option<LayoutResult>,
    pub load_status: LoadStatus,
    pub scroll_offset: Point<Pixels>,
    pub zoom: f32,
    pub focus_handle: FocusHandle,
    _subscriptions: Vec<Subscription>,
    // A live document retains AppStateEntity. The completion's weak App handle
    // cannot expire independently of a live document during normal operation.
    app_state: Entity<AppStateEntity>,
    // Pan state
    is_panning: bool,
    pan_start: Point<Pixels>,
    pan_offset: Point<Pixels>,
    // Node interaction
    selected_node: Option<petgraph::graph::NodeIndex>,
    /// Fit the diagram into the viewport once it has been measured: set when
    /// a schema loads without a focal table and when the layout changes.
    pending_fit: bool,
    // Drag state for node repositioning
    dragging_node: Option<petgraph::graph::NodeIndex>,
    drag_offset: Point<Pixels>,
    node_position_overrides: std::collections::HashMap<petgraph::graph::NodeIndex, Point<f32>>,
    // Layout
    pub layout_format: LayoutFormat,
    pub show_types: bool,
    pub show_indexes: bool,
    pub table_cap_warning: bool,
    #[cfg(feature = "telemetry")]
    usage_ticket: Option<dbflux_core::observability::usage::UsageTicket>,
    // Cancellation
    cancel_token: Option<Arc<CancelToken>>,
    // Pending toast notification (set from sync context, flushed in render)
    pending_toast: Option<PendingToast>,
    // Toolbar dropdowns
    layout_menu_open: bool,
    export_menu_open: bool,
    // Context menu (using app's standard component pattern)
    context_menu: Option<SchemaVizContextMenuState>,
    // When true, focus_handle.focus(window, cx) is called at the start of the next render
    pending_focus_restore: bool,
    // Last mouse position for keyboard-opened menus (window-absolute)
    last_mouse_position: Point<Pixels>,
    // Absolute position of the document panel's top-left corner in window
    // coordinates. Updated each frame via a canvas element. Used to convert
    // event.position (window-absolute) to panel-local coordinates for context
    // menu placement. Same pattern as DataGridPanel and AuditDocument.
    panel_origin: Point<Pixels>,
    // Absolute bounds of the graph viewport in window coordinates. Mouse and
    // scroll event positions are window-absolute, while pan/zoom math is
    // viewport-local.
    viewport_origin: Point<Pixels>,
    viewport_size: Size<Pixels>,
    // Schema inspector content reused across opens.
    schema_inspector_content: Option<Entity<inspector::SchemaInspector>>,
    // Title of the schema inspector this tab has mounted in the workspace
    // rail. `None` once the user dismisses the rail, so activation does not
    // bring back a rail they closed.
    schema_inspector_title: Option<SharedString>,
    _schema_inspector_subscription: Option<Subscription>,
    // Edit mode of the diagram: the designer session and what it draws.
    edit: edit::EditState,
    // The Find table picker, while it is open.
    table_picker: Option<find::OpenTablePicker>,
    // Review and Apply of the pending changes.
    review: edit::ReviewState,
    confirm_modal: Entity<dbflux_components::modals::ModalMutationConfirmHard>,
}

impl SchemaVizDocument {
    /// Returns the table name if in focused mode.
    pub fn table_name(&self) -> Option<&str> {
        match &self.mode {
            SchemaVizMode::Focused { table, .. } => Some(table.as_str()),
            SchemaVizMode::Global => None,
        }
    }

    /// Tab title: the focal table in focused mode, the connection and, when
    /// it is not the connection's own name, the database, then "schema".
    pub(crate) fn title(&self, cx: &App) -> String {
        let connection = self
            .app_state
            .read(cx)
            .connections()
            .get(&self.profile_id)
            .map(|connected| connected.profile.name.clone());
        Self::tab_title(
            self.table_name(),
            connection.as_deref(),
            self.database.as_deref(),
        )
    }

    /// "orders · shop · schema": the focal table, the connection, the
    /// database when it adds something, then "schema". Two diagrams of the
    /// same connection stay apart by their database.
    pub(crate) fn tab_title(
        table: Option<&str>,
        connection: Option<&str>,
        database: Option<&str>,
    ) -> String {
        let mut parts: Vec<&str> = Vec::new();
        for part in [table, connection, database].into_iter().flatten() {
            if !parts.iter().any(|seen| seen.eq_ignore_ascii_case(part)) {
                parts.push(part);
            }
        }
        let name = if parts.is_empty() {
            dbflux_i18n::t!("document.schema_viz.view.title_default_database")
        } else {
            parts.join(" \u{b7} ")
        };

        dbflux_i18n::t!("document.schema_viz.view.title", name = name)
    }

    /// The database a diagram is opened for. An empty name means the same as
    /// none, so the document normalizes it once: the connection it resolves,
    /// the task target and the metadata calls the loader makes must agree on
    /// which database this diagram belongs to.
    fn normalized_database(database: Option<String>) -> Option<String> {
        database.filter(|database| !database.is_empty())
    }

    /// Creates a new SchemaVizDocument and starts async loading.
    /// NOTE: This must be called from within a `cx.new(|cx| ...)` closure
    /// where `cx` is `Context<Self>`. The caller is responsible for wrapping
    /// this with `cx.new(|cx| SchemaVizDocument::new(..., cx))`.
    pub fn new(
        profile_id: Uuid,
        database: Option<String>,
        mode: SchemaVizMode,
        app_state: Entity<AppStateEntity>,
        #[cfg(feature = "telemetry")] usage_ticket: Option<
            dbflux_core::observability::usage::UsageTicket,
        >,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let focus_handle = cx.focus_handle();
        let id = DocumentId::new();
        let database = Self::normalized_database(database);

        // Get the correct per-database connection using TaskTarget.
        // This is critical for ConnectionPerDatabase drivers (e.g., PostgreSQL) where
        // multiple databases exist on the same host and the primary connection may be
        // on a different database than the one the user selected.
        let task_target = TaskTarget {
            profile_id,
            database: database.clone(),
        };
        let connection = app_state
            .read(cx)
            .facade
            .connections
            .connection_for_task_target(&task_target);

        let confirm_modal = cx.new(|cx| ModalMutationConfirmHard::new(window, cx));
        let confirm_subscription = cx.subscribe(
            &confirm_modal,
            |this, _modal, outcome: &MutationConfirmOutcome, cx| {
                this.on_review_confirm_outcome(outcome.clone(), cx);
            },
        );

        let mut doc = Self {
            id,
            profile_id,
            database: database.clone(),
            mode: mode.clone(),
            tables: Vec::new(),
            graph: None,
            layout: None,
            load_status: LoadStatus::Loading,
            scroll_offset: Point::default(),
            zoom: 1.0,
            focus_handle,
            _subscriptions: Vec::new(),
            app_state: app_state.clone(),
            is_panning: false,
            pan_start: Point::default(),
            pan_offset: Point::default(),
            selected_node: None,
            pending_fit: false,
            dragging_node: None,
            drag_offset: Point::default(),
            node_position_overrides: std::collections::HashMap::new(),
            layout_format: LayoutFormat::LeftRight,
            show_types: true,
            show_indexes: false,
            table_cap_warning: false,
            #[cfg(feature = "telemetry")]
            usage_ticket,
            cancel_token: None,
            pending_toast: None,
            layout_menu_open: false,
            export_menu_open: false,
            context_menu: None,
            pending_focus_restore: false,
            last_mouse_position: Point::default(),
            panel_origin: Point::default(),
            viewport_origin: Point::default(),
            viewport_size: Size::default(),
            schema_inspector_content: None,
            schema_inspector_title: None,
            _schema_inspector_subscription: None,
            edit: edit::EditState::default(),
            table_picker: None,
            review: edit::ReviewState::default(),
            confirm_modal,
        };
        doc._subscriptions.push(confirm_subscription);

        let this = cx.entity().downgrade();
        let registry = cx.default_global::<SchemaVizRegistry>();
        registry
            .0
            .retain(|_, document| document.upgrade().is_some());
        registry.0.insert(id, this);

        // Spawn async loading task with the correct per-database connection
        doc.spawn_loading(profile_id, database, mode, connection, cx);

        doc
    }

    /// Cancels any in-progress schema loading.
    pub fn cancel_loading(&mut self, cx: &App) {
        if let Some(ref cancel_token) = self.cancel_token {
            cancel_token.cancel();
        }

        let mode_str = match &self.mode {
            SchemaVizMode::Focused { .. } => "focused",
            SchemaVizMode::Global => "global",
        };
        let tables_loaded = self.tables.len();
        // Estimate total tables based on current state
        let tables_total = if self.load_status == LoadStatus::Ready {
            tables_loaded
        } else {
            0
        };

        let details = serde_json::json!({
            "mode": mode_str,
            "database": self.database,
            "tables_loaded": tables_loaded,
            "tables_total": tables_total,
        });
        self.emit_audit_event(
            EventSeverity::Warn,
            EventOutcome::Cancelled,
            audit_actions::SCHEMA_VIZ_CANCEL,
            "Schema diagram loading cancelled",
            details,
            cx,
        );
    }

    pub fn id(&self) -> DocumentId {
        self.id
    }

    pub fn state(&self) -> DocumentState {
        match &self.load_status {
            LoadStatus::Loading => DocumentState::Loading,
            LoadStatus::Ready => DocumentState::Clean,
            LoadStatus::Error(_) => DocumentState::Error,
            LoadStatus::NotSupported => DocumentState::Error,
        }
    }

    pub fn focus(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.focus_handle.focus(window, cx);
    }

    pub fn active_context(&self) -> ContextId {
        if self.context_menu.is_some() {
            ContextId::ContextMenu
        } else if self.table_picker.is_some() {
            // The picker's search field takes the typed letters, so the
            // diagram's single-key commands stay out of the way.
            ContextId::TextInput
        } else if let Some(context) = self.inspector_context() {
            context
        } else {
            ContextId::SchemaViz
        }
    }

    // ── Rendering helpers ──────────────────────────────────────────────────────
}

/// Kept in a separate file to avoid rustc stack overflow during compilation of
/// this large module (see crates/dbflux_ui/src/ui/document/schema_viz/tests.rs).
#[cfg(test)]
mod tests;

#[cfg(test)]
mod rail_tests;

#[cfg(test)]
mod keymap_tests;

#[cfg(test)]
mod accessibility_tests;

impl EventEmitter<DocumentEvent> for SchemaVizDocument {}

impl Render for SchemaVizDocument {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        flush_pending_toast(self.pending_toast.take(), window, cx);

        // Restore focus after context menu closes (the overlay dismiss callback
        // runs in App context without Window, so it sets pending_focus_restore
        // and we restore focus here where Window is available).
        if self.pending_focus_restore && self.context_menu.is_none() {
            self.pending_focus_restore = false;
            self.focus_handle.focus(window, cx);
        }

        match &self.load_status {
            LoadStatus::Loading => self.render_loading(cx).into_any_element(),
            LoadStatus::Error(msg) => self.render_error(msg).into_any_element(),
            LoadStatus::NotSupported => self.render_not_supported().into_any_element(),
            LoadStatus::Ready => self.render_diagram(window, cx).into_any_element(),
        }
    }
}
