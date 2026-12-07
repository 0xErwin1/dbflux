//! Edit mode of the schema diagram.
//!
//! Entering Edit loads the full details of every table on the canvas, builds a
//! [`SchemaDesigner`] from them and, from then on, draws the designer's desired
//! tables: the diagram stays the one canvas, and pending changes show as
//! markers on its nodes, columns and edges. Every change goes through
//! [`DesignOperation`]s; nothing here compares schemas.
//!
//! What the connection allows is decided by capability data (the connection's
//! mutation policy, its category and its code generator's capabilities), never
//! by a driver id.

mod bar;
mod foreign_key;
mod inspector;
mod review;
mod summary;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod chrome_tests;

#[cfg(test)]
mod focus_tests;

use std::sync::Arc;

use gpui::*;
use petgraph::graph::NodeIndex;

use dbflux_app::keymap::Command;
use dbflux_core::{
    CodeGenCapabilities, Connection, DatabaseCategory, MutationPolicy, SchemaEditUnavailable,
    TableInfo, TableRef, TaskTarget, schema_edit_access,
};
use dbflux_schema_viz::designer::{DesignError, DesignOperation, NewColumn, SchemaDesigner};
use dbflux_schema_viz::graph::SchemaGraph;
use dbflux_ui_base::toast::PendingToast;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};

pub(super) use self::inspector::min_width as inspector_min_width;
use self::inspector::{CellField, EditInspector};
use crate::handle::DocumentEvent;
use crate::schema_viz::inspector::SchemaInspectorEvent;

use super::relations::normalize_table_identity;
use super::{SchemaVizDocument, SchemaVizMode};
use dbflux_components::diagram::{content_bounds, snap_to_lattice};

pub(super) use self::bar::{
    MODE_EDIT_ID, REVIEW_ID, leading_marker, marker_chip, marker_color, marker_label, marker_wash,
};
pub(super) use self::foreign_key::{ColumnRef, FkInteraction, FkRowRole, FkVerdict};
pub(super) use self::review::ReviewState;
pub(super) use self::summary::{EdgeMark, EditSummary};

const NEW_TABLE_NAME: &str = "new_table";
const NEW_COLUMN_NAME: &str = "new_column";
/// A new column needs a type before the inspector can change it; `text` is the
/// one type name every relational engine the designer targets accepts.
const NEW_COLUMN_TYPE: &str = "text";
/// Gap between the content and a table the designer places next to it.
const NEW_TABLE_GAP: f32 = 60.0;

/// Why the diagram cannot be edited, from what the connection reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EditUnavailable {
    ConnectionMissing,
    ReadOnly,
    NotRelational,
    NoDdl,
    /// A diagram of one table and its neighbors. A schema has one designer
    /// and one changeset, in the diagram of the whole database, so a focused
    /// diagram refuses Edit and points there.
    FocusedDiagram,
}

impl From<SchemaEditUnavailable> for EditUnavailable {
    fn from(reason: SchemaEditUnavailable) -> Self {
        match reason {
            SchemaEditUnavailable::ReadOnly => Self::ReadOnly,
            SchemaEditUnavailable::NotRelational => Self::NotRelational,
            SchemaEditUnavailable::NoDdl => Self::NoDdl,
        }
    }
}

impl EditUnavailable {
    pub(super) fn reason(self) -> String {
        match self {
            Self::ConnectionMissing => {
                dbflux_i18n::t!("document.schema_viz.error.connection_unavailable")
            }
            Self::ReadOnly => dbflux_i18n::t!("document.schema_viz.edit.unavailable.read_only"),
            Self::NotRelational => {
                dbflux_i18n::t!("document.schema_viz.edit.unavailable.not_relational")
            }
            Self::NoDdl => dbflux_i18n::t!("document.schema_viz.edit.unavailable.no_ddl"),
            Self::FocusedDiagram => {
                dbflux_i18n::t!("document.schema_viz.edit.unavailable.focused")
            }
        }
    }

    /// A missing connection is a transient state, not a property of the
    /// connection worth a banner.
    pub(super) fn shows_notice(self) -> bool {
        self != Self::ConnectionMissing
    }
}

/// What an editable connection can generate, for gating the edit actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct EditCaps {
    code_gen: CodeGenCapabilities,
    /// The connection plans table alterations itself
    /// (`Connection::table_alter_planner`), so it rebuilds a table for
    /// changes its per-statement generator cannot express.
    table_alter_planner: bool,
}

impl EditCaps {
    pub(super) fn can_create_table(self) -> bool {
        self.code_gen.contains(CodeGenCapabilities::CREATE_TABLE)
    }

    pub(super) fn can_add_column_to_existing(self) -> bool {
        self.code_gen.contains(CodeGenCapabilities::ADD_COLUMN)
    }

    pub(super) fn can_add_foreign_key_to_existing(self) -> bool {
        self.code_gen.contains(CodeGenCapabilities::ADD_FOREIGN_KEY)
    }
}

/// Decides whether a connection can be edited, from capability data alone.
pub(super) fn evaluate_edit_access(
    policy: MutationPolicy,
    category: DatabaseCategory,
    code_gen: CodeGenCapabilities,
    table_alter_planner: bool,
) -> Result<EditCaps, EditUnavailable> {
    schema_edit_access(policy, category, code_gen)?;
    Ok(EditCaps {
        code_gen,
        table_alter_planner,
    })
}

#[derive(Default)]
pub(super) struct EditState {
    /// The Edit side of the View / Edit switch is on.
    pub(super) editing: bool,
    /// The details of the canvas tables are being loaded.
    pub(super) loading: bool,
    pub(super) generation: u64,
    /// Built once the details arrive and kept across View / Edit switches, so
    /// switching back to View never loses a pending change.
    pub(super) designer: Option<SchemaDesigner>,
    pub(super) summary: EditSummary,
    pub(super) confirm_discard: bool,
    pub(super) fk: Option<FkInteraction>,
    pub(super) inspector: inspector::InspectorState,
    /// The diagram is being read again after an apply; when it arrives the
    /// designer is rebuilt from fresh details.
    pub(super) reload_pending: bool,
    /// Where the tables and the camera were when the diagram was read again
    /// after an apply, so the reload puts every table back where it was.
    saved_layout: Option<SavedLayout>,
    #[cfg(test)]
    pub(super) caps_override: Option<CodeGenCapabilities>,
    /// The opening of the diagram in Edit mode asked by an entry point that is
    /// still waiting for the diagram to load.
    pub(super) entry: Option<EditEntry>,
    #[cfg(test)]
    pub(super) planner_override: Option<bool>,
}

/// The layout the user arranged: each table's origin, by identity (the
/// graph is rebuilt on a reload and its node indexes do not survive), and the
/// camera.
struct SavedLayout {
    positions: Vec<(TableRef, Point<f32>)>,
    zoom: f32,
    pan: Point<Pixels>,
}

/// A request to open the diagram in Edit mode, with the table to select.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EditEntry {
    table: Option<TableRef>,
    started: bool,
}

impl SchemaVizDocument {
    /// Whether the diagram is in Edit mode, ready to take changes.
    pub fn editing(&self) -> bool {
        self.is_editing()
    }

    /// The selected table, when the canvas has one.
    pub fn selected_table(&self) -> Option<TableRef> {
        self.selected_table_ref()
    }

    /// Whether `table` is, or once loaded can be, on this diagram's canvas.
    pub fn can_show_table(&self, table: &TableRef) -> bool {
        match &self.graph {
            Some(_) => self.entry_node(table).is_some(),
            None => {
                self.load_status == super::LoadStatus::Loading
                    && matches!(self.mode, SchemaVizMode::Global)
            }
        }
    }

    /// Switches the diagram to Edit mode and, when `table` is given, selects
    /// it with its inspector open. A diagram that is still loading does it as
    /// soon as it is ready; one already editing keeps its pending changes.
    pub fn open_in_edit(&mut self, table: Option<TableRef>, cx: &mut Context<Self>) {
        self.edit.entry = Some(EditEntry {
            table,
            started: false,
        });
        if self.load_status == super::LoadStatus::Ready {
            self.advance_edit_entry(cx);
        }
    }

    /// The node an entry point names: the exact table, else the one table of
    /// that name when the schema qualifier is spelled differently.
    pub(in crate::schema_viz) fn entry_node(&self, table: &TableRef) -> Option<NodeIndex> {
        if let Some(node) = self.node_for_table(table) {
            return Some(node);
        }
        let graph = self.graph.as_ref()?;
        let mut named = graph.nodes().filter(|(_, node)| node.id.name == table.name);
        let (index, _) = named.next()?;
        named.next().is_none().then_some(index)
    }

    pub(super) fn advance_edit_entry(&mut self, cx: &mut Context<Self>) {
        if self.is_editing() {
            if let Some(entry) = self.edit.entry.take() {
                self.select_entry_table(entry.table, cx);
            }
            return;
        }
        let Some(entry) = self.edit.entry.as_mut() else {
            return;
        };
        if entry.started {
            return;
        }
        entry.started = true;
        self.set_edit_mode(true, cx);
        if !self.edit.editing {
            self.edit.entry = None;
        }
    }

    fn select_entry_table(&mut self, table: Option<TableRef>, cx: &mut Context<Self>) {
        let Some(node) = table.and_then(|table| self.entry_node(&table)) else {
            return;
        };
        let Some(actual) = self.node_table_ref(node) else {
            return;
        };
        self.refresh_edit_view(Some(&actual), cx);
        if let Some(selected) = self.selected_node {
            self.center_on_node(selected);
            self.open_edit_inspector(selected, cx);
        }
        cx.notify();
    }

    /// What this diagram's connection allows, or why it cannot be edited.
    pub(super) fn edit_access(&self, cx: &App) -> Result<EditCaps, EditUnavailable> {
        if matches!(self.mode, SchemaVizMode::Focused { .. }) {
            return Err(EditUnavailable::FocusedDiagram);
        }
        let state = self.app_state.read(cx);
        let connection = self
            .edit_connection(cx)
            .ok_or(EditUnavailable::ConnectionMissing)?;
        let policy = state
            .connections()
            .get(&self.profile_id)
            .map(|connected| connected.mutation_policy)
            .ok_or(EditUnavailable::ConnectionMissing)?;

        #[cfg(test)]
        let code_gen = self
            .edit
            .caps_override
            .unwrap_or_else(|| connection.code_gen_capabilities());
        #[cfg(not(test))]
        let code_gen = connection.code_gen_capabilities();

        let table_alter_planner = connection.table_alter_planner().is_some();
        #[cfg(test)]
        let table_alter_planner = self.edit.planner_override.unwrap_or(table_alter_planner);

        evaluate_edit_access(
            policy,
            connection.metadata().category,
            code_gen,
            table_alter_planner,
        )
    }

    fn edit_connection(&self, cx: &App) -> Option<Arc<dyn Connection>> {
        let target = TaskTarget {
            profile_id: self.profile_id,
            database: self.database.clone(),
        };
        self.app_state
            .read(cx)
            .facade
            .connections
            .connection_for_task_target(&target)
    }

    /// The database the table details are read from, resolved the way the
    /// diagram's own load resolves it.
    fn detail_database(&self) -> Option<String> {
        self.database
            .clone()
            .filter(|database| !database.is_empty())
            .or_else(|| match &self.mode {
                SchemaVizMode::Focused { schema, .. } => {
                    schema.clone().filter(|schema| !schema.is_empty())
                }
                SchemaVizMode::Global => None,
            })
    }

    /// Edit is on and the designer is ready to take operations.
    pub(super) fn is_editing(&self) -> bool {
        self.edit.editing && self.edit.designer.is_some()
    }

    pub(super) fn set_edit_mode(&mut self, editing: bool, cx: &mut Context<Self>) {
        if editing == self.edit.editing {
            return;
        }
        if !editing {
            self.edit.editing = false;
            self.edit.loading = false;
            self.edit.generation += 1;
            self.edit.confirm_discard = false;
            self.edit.fk = None;
            self.close_review_for_view(cx);
            self.reset_inspector();
            self.remount_inspector(cx);
            self.close_orphaned_inspector(cx);
            cx.notify();
            return;
        }

        if let Err(unavailable) = self.edit_access(cx) {
            self.toast(unavailable.reason(), true, cx);
            return;
        }
        self.edit.editing = true;
        if self.edit.designer.is_none() {
            self.start_detail_load(cx);
        } else {
            self.remount_inspector(cx);
        }
        cx.notify();
    }

    fn toast(&mut self, message: String, is_error: bool, cx: &mut Context<Self>) {
        self.pending_toast = Some(PendingToast { message, is_error });
        cx.notify();
    }

    pub(super) fn start_detail_load(&mut self, cx: &mut Context<Self>) {
        let (Some(connection), Some(database)) = (self.edit_connection(cx), self.detail_database())
        else {
            self.fail_detail_load(
                dbflux_i18n::t!("document.schema_viz.error.connection_unavailable"),
                cx,
            );
            return;
        };

        let wanted = self.canvas_tables();
        self.edit.loading = true;
        self.edit.generation += 1;
        let generation = self.edit.generation;

        let task = cx.background_executor().spawn(async move {
            wanted
                .iter()
                .map(|(schema, name)| {
                    connection
                        .table_details(&database, schema.as_deref(), name)
                        .map(|details| normalize_table_identity(details, schema.as_deref()))
                        .map_err(|error| format!("{name}: {error}"))
                })
                .collect::<Result<Vec<TableInfo>, String>>()
        });

        cx.spawn(async move |entity, cx| {
            let result = task.await;
            cx.update(|cx| {
                let Some(entity) = entity.upgrade() else {
                    return;
                };
                entity.update(cx, |document, cx| {
                    document.finish_detail_load(generation, result, cx);
                });
            });
        })
        .detach();
        cx.notify();
    }

    /// The tables on the canvas, by schema and name, in canvas order.
    fn canvas_tables(&self) -> Vec<(Option<String>, String)> {
        let Some(graph) = &self.graph else {
            return Vec::new();
        };
        graph
            .nodes()
            .map(|(_, node)| (node.id.schema.clone(), node.id.name.clone()))
            .collect()
    }

    pub(super) fn finish_detail_load(
        &mut self,
        generation: u64,
        result: Result<Vec<TableInfo>, String>,
        cx: &mut Context<Self>,
    ) {
        if generation != self.edit.generation {
            return;
        }
        self.edit.loading = false;

        let designer = result
            .and_then(|tables| SchemaDesigner::new(tables).map_err(|error| error.to_string()));
        match designer {
            Ok(designer) => {
                self.edit.designer = Some(designer);
                self.refresh_edit_view(None, cx);
                self.remount_inspector(cx);
                self.advance_edit_entry(cx);
                cx.notify();
            }
            Err(message) => self.fail_detail_load(message, cx),
        }
    }

    /// The diagram was read again after an apply: the designer is rebuilt
    /// from fresh details of the tables it shows.
    pub(super) fn rebuild_designer_after_reload(&mut self, cx: &mut Context<Self>) {
        if std::mem::take(&mut self.edit.reload_pending) {
            self.restore_saved_layout();
            self.start_detail_load(cx);
            return;
        }
        self.advance_edit_entry(cx);
    }

    /// The re-read of the diagram failed; the load's own error is what the
    /// user sees, so Edit simply ends.
    pub(super) fn abandon_designer_reload(&mut self) {
        self.edit.entry = None;
        self.edit.saved_layout = None;
        if std::mem::take(&mut self.edit.reload_pending) {
            self.edit.editing = false;
            self.edit.loading = false;
        }
    }

    fn fail_detail_load(&mut self, message: String, cx: &mut Context<Self>) {
        self.edit.entry = None;
        self.edit.editing = false;
        self.edit.loading = false;
        report_error(
            UserFacingError::new(
                ErrorKind::Driver,
                dbflux_i18n::t!(
                    "document.schema_viz.edit.toast.details_failed",
                    error = message
                ),
            ),
            cx,
        );
        cx.notify();
    }

    pub(super) fn node_table_ref(&self, node: NodeIndex) -> Option<TableRef> {
        let weight = self.graph.as_ref()?.node_weight(node)?;
        Some(TableRef {
            schema: weight.id.schema.clone(),
            name: weight.id.name.clone(),
        })
    }

    /// A designer refusal as the user reads it: the schema is named only when
    /// the diagram shows more than one, as the canvas does.
    pub(super) fn design_error_text(&self, error: DesignError) -> String {
        if self.shows_schema_prefix() {
            error.to_string()
        } else {
            error.without_schema().to_string()
        }
    }

    /// A reason or a note as the diagram words it: the schema of the tables it
    /// names is left out when the diagram shows one schema only, as it does
    /// for the tables themselves.
    pub(super) fn diagram_text(&self, text: &str) -> String {
        if self.shows_schema_prefix() {
            return text.to_owned();
        }
        let Some(graph) = &self.graph else {
            return text.to_owned();
        };
        let mut shown = text.to_owned();
        let mut seen: Vec<&str> = Vec::new();
        for (_, node) in graph.nodes() {
            if let Some(schema) = node.id.schema.as_deref()
                && !seen.contains(&schema)
            {
                seen.push(schema);
                shown = review::text::without_schema_prefix(&shown, schema);
            }
        }
        shown
    }

    fn node_for_table(&self, table: &TableRef) -> Option<NodeIndex> {
        self.graph
            .as_ref()?
            .nodes()
            .find(|(_, node)| node.id.schema == table.schema && node.id.name == table.name)
            .map(|(index, _)| index)
    }

    fn selected_table_ref(&self) -> Option<TableRef> {
        self.node_table_ref(self.selected_node?)
    }

    /// Rebuilds the drawn graph from the designer's tables. Tables the user
    /// already sees keep their place; a table the designer added is placed
    /// beside the content, so nothing overlaps.
    pub(super) fn refresh_edit_view(&mut self, select: Option<&TableRef>, cx: &mut Context<Self>) {
        let Some(designer) = &self.edit.designer else {
            return;
        };

        let previous = self.table_origins();
        let previous_count = previous.len();

        let tables = summary::display_tables(designer);
        let graph = SchemaGraph::build(&tables);
        let new_summary = EditSummary::compute(
            designer,
            crate::schema_viz::nodes::graph_spans_schemas(&graph),
        );
        let node_count = graph.node_count();

        // The new graph numbers its nodes again (a dropped table shifts the
        // rest), so what was arranged by hand is carried over by table.
        let by_table: std::collections::HashMap<(Option<String>, String), NodeIndex> = graph
            .nodes()
            .map(|(index, node)| ((node.id.schema.clone(), node.id.name.clone()), index))
            .collect();
        self.node_position_overrides.clear();
        for (table, origin) in previous {
            if let Some(index) = by_table.get(&(table.schema, table.name)) {
                self.node_position_overrides.insert(*index, origin);
            }
        }

        self.edit.summary = new_summary;
        self.graph = Some(graph);
        self.recompute_layout();
        self.place_new_nodes();

        self.selected_node = match select {
            Some(table) => self.node_for_table(table),
            None => self
                .selected_node
                .filter(|selected| selected.index() < node_count),
        };
        if previous_count == 0 {
            self.pending_fit = true;
        }
        if self.selected_node.is_none() || !self.inspector_target_is_selected() {
            self.reset_inspector();
        }
        self.close_orphaned_inspector(cx);
        self.invalidate_review(cx);
    }

    /// Where every table is drawn now: its origin by identity, hand-placed or
    /// laid out.
    fn table_origins(&self) -> Vec<(TableRef, Point<f32>)> {
        let (Some(graph), Some(layout)) = (&self.graph, &self.layout) else {
            return Vec::new();
        };
        graph
            .nodes()
            .filter_map(|(index, node)| {
                let origin = self
                    .node_position_overrides
                    .get(&index)
                    .copied()
                    .or_else(|| layout.nodes.get(&index).map(|n| Point::new(n.x, n.y)))?;
                Some((
                    TableRef {
                        schema: node.id.schema.clone(),
                        name: node.id.name.clone(),
                    },
                    origin,
                ))
            })
            .collect()
    }

    /// Notes where the tables and the camera are, before the diagram is read
    /// again.
    pub(super) fn save_layout_for_reload(&mut self) {
        self.edit.saved_layout = Some(SavedLayout {
            positions: self.table_origins(),
            zoom: self.zoom,
            pan: self.pan_offset,
        });
    }

    /// Puts the tables of a diagram read again back where the user had them;
    /// only the tables that were not there before (the layout's own place for
    /// them is not theirs) are placed beside the content.
    fn restore_saved_layout(&mut self) {
        let Some(saved) = self.edit.saved_layout.take() else {
            return;
        };
        let Some(graph) = &self.graph else {
            return;
        };
        self.node_position_overrides.clear();
        for (index, node) in graph.nodes() {
            let origin = saved
                .positions
                .iter()
                .find(|(table, _)| table.schema == node.id.schema && table.name == node.id.name)
                .map(|(_, origin)| *origin);
            if let Some(origin) = origin {
                self.node_position_overrides.insert(index, origin);
            }
        }
        self.zoom = saved.zoom;
        self.pan_offset = saved.pan;
        self.pending_fit = false;
        self.place_new_nodes();
    }

    /// Puts every table that has no place of its own (not hand-placed and not
    /// from before a reload: one the designer added) to the right of
    /// everything already drawn.
    fn place_new_nodes(&mut self) {
        let (Some(graph), Some(layout)) = (&self.graph, &self.layout) else {
            return;
        };
        let rect = |index: NodeIndex, origin: Point<f32>| {
            layout
                .nodes
                .get(&index)
                .map(|node| (origin.x, origin.y, node.width, node.height))
        };

        let mut occupied: Vec<(f32, f32, f32, f32)> = Vec::new();
        let mut added: Vec<NodeIndex> = Vec::new();
        for (index, _) in graph.nodes() {
            match self.node_position_overrides.get(&index).copied() {
                Some(origin) => {
                    if let Some(rect) = rect(index, origin) {
                        occupied.push(rect);
                    }
                }
                None => added.push(index),
            }
        }

        let mut placements = Vec::new();
        for index in added {
            let (left, top) = match content_bounds(occupied.iter().copied()) {
                Some((_, min_y, max_x, _)) => (max_x + NEW_TABLE_GAP, min_y),
                None => (0.0, 0.0),
            };
            let origin = Point::new(snap_to_lattice(left), snap_to_lattice(top));
            if let Some(rect) = rect(index, origin) {
                occupied.push(rect);
            }
            placements.push((index, origin));
        }
        for (index, origin) in placements {
            self.node_position_overrides.insert(index, origin);
        }
    }

    fn designer_apply(
        &mut self,
        operation: DesignOperation,
        select: Option<TableRef>,
        cx: &mut Context<Self>,
    ) -> bool {
        if self.review.is_applying() {
            return false;
        }
        let Some(designer) = self.edit.designer.as_mut() else {
            return false;
        };
        if let Err(error) = designer.apply(operation) {
            let message = self.design_error_text(error);
            self.toast(message, true, cx);
            return false;
        }
        self.refresh_edit_view(select.as_ref(), cx);
        if let Some(selected) = self.selected_node {
            self.center_on_node(selected);
            self.follow_selection_in_inspector(selected, cx);
        }
        cx.notify();
        true
    }

    pub(super) fn add_table_gate(
        &self,
        caps: Result<EditCaps, EditUnavailable>,
    ) -> Result<(), String> {
        let caps = caps.map_err(EditUnavailable::reason)?;
        if caps.can_create_table() {
            Ok(())
        } else {
            Err(dbflux_i18n::t!(
                "document.schema_viz.edit.unavailable.create_table"
            ))
        }
    }

    /// Whether the selected table can take a new column right now, which is
    /// when its canvas node offers the Add column row.
    pub(super) fn add_column_row_available(&self, cx: &App) -> bool {
        !self.review.is_applying() && self.add_column_gate(self.edit_access(cx)).is_ok()
    }

    pub(super) fn add_column_gate(
        &self,
        caps: Result<EditCaps, EditUnavailable>,
    ) -> Result<(), String> {
        let caps = caps.map_err(EditUnavailable::reason)?;
        let table = self
            .selected_table_ref()
            .ok_or_else(|| dbflux_i18n::t!("document.schema_viz.edit.unavailable.select_table"))?;
        if self.is_new_table(&table) || caps.can_add_column_to_existing() {
            Ok(())
        } else {
            Err(dbflux_i18n::t!(
                "document.schema_viz.edit.unavailable.columns_existing"
            ))
        }
    }

    fn is_new_table(&self, table: &TableRef) -> bool {
        self.edit
            .designer
            .as_ref()
            .is_some_and(|designer| designer.is_new_table(table))
    }

    pub(super) fn add_table(&mut self, cx: &mut Context<Self>) {
        if let Err(reason) = self.add_table_gate(self.edit_access(cx)) {
            self.toast(reason, true, cx);
            return;
        }
        let Some(designer) = &self.edit.designer else {
            return;
        };

        let schema = self
            .selected_table_ref()
            .and_then(|table| table.schema)
            .or_else(|| {
                self.graph
                    .as_ref()
                    .and_then(|graph| graph.nodes().next())
                    .and_then(|(_, node)| node.id.schema.clone())
            })
            .or_else(|| match &self.mode {
                SchemaVizMode::Focused { schema, .. } => schema.clone(),
                SchemaVizMode::Global => None,
            });
        let existing: Vec<String> = designer
            .desired_tables()
            .iter()
            .filter(|table| table.schema == schema)
            .map(|table| table.name.clone())
            .collect();
        let name = unique_name(NEW_TABLE_NAME, &existing);
        let table = TableRef {
            schema: schema.clone(),
            name: name.clone(),
        };

        if self.designer_apply(DesignOperation::AddTable { schema, name }, Some(table), cx) {
            self.begin_table_name_edit(cx);
        }
    }

    pub(super) fn add_column(&mut self, cx: &mut Context<Self>) {
        if let Err(reason) = self.add_column_gate(self.edit_access(cx)) {
            self.toast(reason, true, cx);
            return;
        }
        let (Some(table), Some(designer)) = (self.selected_table_ref(), &self.edit.designer) else {
            return;
        };

        let existing: Vec<String> = designer
            .desired_tables()
            .iter()
            .find(|candidate| candidate.schema == table.schema && candidate.name == table.name)
            .and_then(|candidate| candidate.columns.as_ref())
            .map(|columns| columns.iter().map(|column| column.name.clone()).collect())
            .unwrap_or_default();
        let column = NewColumn {
            name: unique_name(NEW_COLUMN_NAME, &existing),
            type_name: NEW_COLUMN_TYPE.to_string(),
            nullable: true,
            default_value: None,
        };

        let name = column.name.clone();
        let added = self.designer_apply(
            DesignOperation::AddColumn {
                table: table.clone(),
                column,
            },
            Some(table),
            cx,
        );
        if added {
            self.focus_new_column(&name, cx);
        }
    }

    /// A column just added gets its name edited in the inspector, then its
    /// type, so it never sits there as a `new_column` of type `text` nobody
    /// asked for.
    fn focus_new_column(&mut self, name: &str, cx: &mut Context<Self>) {
        let Some(node) = self.selected_node else {
            return;
        };
        self.open_schema_inspector(node, cx);
        self.begin_cell_edit(name, CellField::Name, cx);
        self.edit.inspector.focused = true;
        self.edit.inspector.pending_focus = true;
    }

    /// A click on the canvas gives it the keyboard: the Review cursor and the
    /// inspector stop claiming it, so the canvas commands (`f`, `n`, `a`)
    /// work on what was just clicked. Only a click on a different table
    /// resets the inspector, so this cannot rely on that.
    pub(super) fn take_keyboard_for_canvas(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.review.focused = false;
        self.edit.inspector.focused = false;
        self.edit.inspector.pending_focus = false;
        // A click on the canvas dismisses the Find popover, which has no
        // backdrop of its own.
        self.table_picker = None;
        self.focus_handle.focus(window, cx);
    }

    /// Forgets the cursor and every open edit of the inspector.
    fn reset_inspector(&mut self) {
        let inspector = &mut self.edit.inspector;
        inspector.focused = false;
        inspector.table = None;
        inspector.row = 0;
        inspector.cell = 0;
        inspector.editing = None;
        inspector.confirm_drop = None;
        inspector.refusal = None;
        inspector.chooser = None;
        inspector.form = None;
        inspector.text_serial += 1;
    }

    /// Closes the rail when the inspector in it has nothing to show: no table
    /// is selected any more, or in Edit the designer no longer holds the
    /// selected table (undone, dropped, discarded or replaced by a reload).
    pub(super) fn close_orphaned_inspector(&mut self, cx: &mut Context<Self>) {
        if self.schema_inspector_title.is_none() {
            return;
        }
        let selected_exists = self.selected_node.is_some_and(|node| {
            self.graph
                .as_ref()
                .is_some_and(|graph| graph.node_weight(node).is_some())
        });
        let orphaned = !selected_exists || (self.is_editing() && self.inspector_model().is_none());
        if orphaned {
            self.reset_inspector();
            self.mark_inspector_closed();
            cx.emit(DocumentEvent::CloseInspector);
        }
    }

    /// Mounts the inspector that matches the mode (the editing one while the
    /// designer is ready) when the rail is open.
    fn remount_inspector(&mut self, cx: &mut Context<Self>) {
        if self.schema_inspector_title.is_none() {
            return;
        }
        if let Some(node) = self.selected_node {
            self.open_schema_inspector(node, cx);
        }
    }

    /// Mounts the editing inspector on `node`, resetting the cursor when it is
    /// another table than before.
    pub(super) fn open_edit_inspector(&mut self, node: NodeIndex, cx: &mut Context<Self>) {
        let Some(table) = self.node_table_ref(node) else {
            return;
        };
        if self.edit.inspector.table.as_ref() != Some(&table) {
            self.reset_inspector();
            self.edit.inspector.table = Some(table.clone());
        }

        let content = match self.edit.inspector.content.clone() {
            Some(content) => content,
            None => {
                let document = cx.entity().downgrade();
                let content = cx.new(|cx| EditInspector::new(document, cx));
                self.edit.inspector.subscription = Some(cx.subscribe(
                    &content,
                    |this, _, event: &SchemaInspectorEvent, cx| match event {
                        SchemaInspectorEvent::Close => {
                            this.mark_inspector_closed();
                            cx.emit(DocumentEvent::CloseInspector);
                        }
                    },
                ));
                self.edit.inspector.content = Some(content.clone());
                content
            }
        };

        let title = SharedString::from(match (&table.schema, self.shows_schema_prefix()) {
            (Some(schema), true) => format!("{schema}.{}", table.name),
            _ => table.name.clone(),
        });
        self.schema_inspector_title = Some(title.clone());
        cx.emit(DocumentEvent::OpenInspector {
            title,
            content: content.into(),
            content_has_header: true,
        });
    }

    pub(super) fn undo_edit(&mut self, cx: &mut Context<Self>) {
        let undone = self
            .edit
            .designer
            .as_mut()
            .is_some_and(SchemaDesigner::undo);
        if undone {
            // What the user had open was an edit of what was just undone.
            let inspector = &mut self.edit.inspector;
            inspector.editing = None;
            inspector.confirm_drop = None;
            inspector.refusal = None;
            inspector.chooser = None;
            inspector.form = None;
            inspector.text_serial += 1;
            let selected = self.selected_table_ref();
            self.refresh_edit_view(selected.as_ref(), cx);
            self.clamp_inspector_cursor();
            cx.notify();
        }
    }

    pub(super) fn request_discard(&mut self, cx: &mut Context<Self>) {
        if self.edit.summary.pending > 0 {
            self.edit.confirm_discard = true;
            cx.notify();
        }
    }

    pub(super) fn cancel_discard(&mut self, cx: &mut Context<Self>) {
        if self.edit.confirm_discard {
            self.edit.confirm_discard = false;
            cx.notify();
        }
    }

    pub(super) fn discard_changes(&mut self, cx: &mut Context<Self>) {
        self.edit.confirm_discard = false;
        self.edit.fk = None;
        if let Some(designer) = self.edit.designer.as_mut() {
            designer.discard();
        }
        self.reset_inspector();
        let selected = self.selected_table_ref();
        self.refresh_edit_view(selected.as_ref(), cx);
        cx.notify();
    }

    /// The commands of Edit mode, ahead of the diagram's own. Returns `None`
    /// when the command is not an edit command and nothing edit-related is
    /// waiting on it.
    pub(super) fn dispatch_edit_command(
        &mut self,
        command: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<bool> {
        self.sync_inspector_target(cx);
        if self.edit.fk.is_some() {
            return self.dispatch_foreign_key_command(command, cx);
        }

        if let Some(handled) = self.dispatch_review_command(command, window, cx) {
            return Some(handled);
        }

        if let Some(handled) = self.dispatch_inspector_command(command, window, cx) {
            return Some(handled);
        }

        if self.edit.confirm_discard {
            match command {
                Command::Execute => {
                    self.discard_changes(cx);
                    return Some(true);
                }
                Command::Cancel => {
                    self.cancel_discard(cx);
                    return Some(true);
                }
                _ => {}
            }
        }

        match command {
            Command::Execute if self.is_editing() && self.selected_node.is_some() => {
                self.focus_inspector(cx);
                Some(true)
            }
            Command::SchemaAddConstraint if self.is_editing() => {
                self.focus_inspector(cx);
                self.open_chooser(cx);
                Some(true)
            }
            Command::SchemaToggleEdit => {
                let next = !self.edit.editing;
                self.set_edit_mode(next, cx);
                Some(true)
            }
            Command::SchemaAddTable
            | Command::SchemaAddColumn
            | Command::SchemaForeignKey
            | Command::SchemaDiscardChanges
            | Command::Undo => {
                if self.is_editing() {
                    match command {
                        Command::SchemaAddTable => self.add_table(cx),
                        Command::SchemaAddColumn => self.add_column(cx),
                        Command::SchemaForeignKey => self.begin_fk_pick(cx),
                        Command::SchemaDiscardChanges => self.request_discard(cx),
                        _ => self.undo_edit(cx),
                    }
                }
                Some(true)
            }
            _ => None,
        }
    }
}

/// `base`, or `base_2`, `base_3`, … when the name is taken (case-insensitive).
pub(super) fn unique_name(base: &str, existing: &[String]) -> String {
    let taken = |candidate: &str| {
        existing
            .iter()
            .any(|name| name.eq_ignore_ascii_case(candidate))
    };
    if !taken(base) {
        return base.to_string();
    }
    (2..)
        .map(|suffix| format!("{base}_{suffix}"))
        .find(|candidate| !taken(candidate))
        .unwrap_or_else(|| base.to_string())
}

#[cfg(test)]
mod entry_tests {
    use dbflux_core::{CodeGenCapabilities, MutationPolicy, TableRef};
    use gpui::TestAppContext;

    use super::tests::{FULL, customers, harness, orders};
    use crate::schema_viz::LoadStatus;

    fn table_ref(name: &str) -> TableRef {
        TableRef {
            schema: None,
            name: name.to_owned(),
        }
    }

    #[gpui::test]
    fn the_entry_opens_edit_with_the_table_selected_and_its_inspector_open(
        cx: &mut TestAppContext,
    ) {
        let mut harness = harness(
            cx,
            MutationPolicy::Allowed,
            FULL,
            vec![customers(), orders()],
        );

        harness.with(|document, _, cx| document.open_in_edit(Some(table_ref("orders")), cx));
        harness.window.run_until_parked();

        assert!(harness.read(|document| document.editing()));
        assert_eq!(
            harness.read(|document| document.selected_table()),
            Some(table_ref("orders"))
        );
        assert_eq!(
            harness.read(|document| document.schema_inspector_title.clone()),
            Some("orders".into()),
            "the inspector of the table is open"
        );
        assert_eq!(harness.pending(), 0, "entering stages nothing");
    }

    #[gpui::test]
    fn the_schema_entry_opens_edit_without_selecting_a_table(cx: &mut TestAppContext) {
        let mut harness = harness(
            cx,
            MutationPolicy::Allowed,
            FULL,
            vec![customers(), orders()],
        );

        harness.with(|document, _, cx| document.open_in_edit(None, cx));
        harness.window.run_until_parked();

        assert!(harness.read(|document| document.editing()));
        assert_eq!(harness.read(|document| document.selected_table()), None);
    }

    #[gpui::test]
    fn a_diagram_still_loading_enters_edit_once_it_is_ready(cx: &mut TestAppContext) {
        let mut harness = harness(
            cx,
            MutationPolicy::Allowed,
            FULL,
            vec![customers(), orders()],
        );

        harness.with(|document, _, cx| {
            document.load_status = LoadStatus::Loading;
            document.open_in_edit(Some(table_ref("customers")), cx);
        });
        harness.window.run_until_parked();
        assert!(!harness.read(|document| document.editing()));
        assert!(harness.read(|document| document.edit.entry.is_some()));

        harness.with(|document, _, cx| {
            document.load_status = LoadStatus::Ready;
            document.rebuild_designer_after_reload(cx);
        });
        harness.window.run_until_parked();

        assert!(harness.read(|document| document.editing()));
        assert_eq!(
            harness.read(|document| document.selected_table()),
            Some(table_ref("customers"))
        );
        assert!(harness.read(|document| document.edit.entry.is_none()));
    }

    #[gpui::test]
    fn an_edit_session_keeps_its_changes_when_another_table_is_requested(cx: &mut TestAppContext) {
        let mut harness = harness(
            cx,
            MutationPolicy::Allowed,
            FULL,
            vec![customers(), orders()],
        );
        harness.enter_edit();
        harness.with(|document, _, cx| document.add_table(cx));
        assert_eq!(harness.pending(), 1);

        harness.with(|document, _, cx| document.open_in_edit(Some(table_ref("customers")), cx));
        harness.window.run_until_parked();

        assert_eq!(harness.pending(), 1, "the staged table survives");
        assert_eq!(
            harness.read(|document| document.selected_table()),
            Some(table_ref("customers"))
        );
    }

    #[gpui::test]
    fn the_entry_is_refused_like_the_edit_switch_with_its_reason(cx: &mut TestAppContext) {
        let mut read_only = harness(
            cx,
            MutationPolicy::ReadOnly,
            FULL,
            vec![customers(), orders()],
        );
        read_only.with(|document, _, cx| document.open_in_edit(Some(table_ref("orders")), cx));
        read_only.window.run_until_parked();
        assert!(!read_only.read(|document| document.editing()));
        assert!(read_only.read(|document| document.edit.entry.is_none()));
    }

    #[gpui::test]
    fn the_entry_is_refused_without_ddl(cx: &mut TestAppContext) {
        let mut harness = harness(
            cx,
            MutationPolicy::Allowed,
            CodeGenCapabilities::empty(),
            vec![orders()],
        );
        harness.with(|document, _, cx| document.open_in_edit(Some(table_ref("orders")), cx));
        harness.window.run_until_parked();
        assert!(!harness.read(|document| document.editing()));
        assert!(harness.read(|document| document.edit.entry.is_none()));
    }

    #[gpui::test]
    fn a_table_spelled_with_another_schema_is_found_by_its_unique_name(cx: &mut TestAppContext) {
        let mut harness = harness(
            cx,
            MutationPolicy::Allowed,
            FULL,
            vec![customers(), orders()],
        );
        let qualified = TableRef {
            schema: Some("public".to_owned()),
            name: "orders".to_owned(),
        };

        assert!(harness.read(|document| document.can_show_table(&qualified)));
        assert!(!harness.read(|document| document.can_show_table(&table_ref("payments"))));

        harness.with(|document, _, cx| document.open_in_edit(Some(qualified), cx));
        harness.window.run_until_parked();
        assert_eq!(
            harness.read(|document| document.selected_table()),
            Some(table_ref("orders"))
        );
    }
}
