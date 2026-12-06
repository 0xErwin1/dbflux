use gpui::prelude::*;
use gpui::*;

use dbflux_core::observability::actions as audit_actions;
use dbflux_core::observability::{EventOutcome, EventSeverity};
use dbflux_schema_viz::layout::{LayoutFormat, NODE_HEADER_PX};
use petgraph::graph::NodeIndex;

use super::{SchemaVizDocument, SchemaVizMode};
use dbflux_components::diagram::{
    self, OPEN_FIT_MAX_ZOOM, fit_diagram, pixel_aligned_pan as pixel_aligned_diagram_pan,
};
use dbflux_diagram::{Direction, NodeBounds, next_in_direction, spatial_order};

/// The zoom of [`fit_diagram`] with the content centered in the viewport on
/// both axes: a diagram smaller than the view sits in the middle instead of
/// being pinned to the top-left corner.
pub(super) fn centered_fit(
    bounds: (f32, f32, f32, f32),
    viewport: Size<Pixels>,
    max_zoom: f32,
) -> Option<(f32, Point<Pixels>)> {
    let (zoom, _) = fit_diagram(bounds, viewport, max_zoom)?;
    let (min_x, min_y, max_x, max_y) = bounds;
    let viewport_width: f32 = viewport.width.into();
    let viewport_height: f32 = viewport.height.into();
    let pan = Point::new(
        px((viewport_width - (max_x - min_x) * zoom) / 2.0 - min_x * zoom),
        px((viewport_height - (max_y - min_y) * zoom) / 2.0 - min_y * zoom),
    );
    Some((zoom, pan))
}

impl SchemaVizDocument {
    /// Fit the whole diagram into the viewport: pick the zoom that makes every
    /// node visible with a margin around it, never above `max_zoom`.
    pub(super) fn fit_to_view(&mut self, max_zoom: f32) {
        let (Some(graph), Some(layout)) = (&self.graph, &self.layout) else {
            return;
        };

        let rects = graph.nodes().filter_map(|(idx, _)| {
            let node_layout = layout.nodes.get(&idx)?;
            let (x, y) = self
                .node_position_overrides
                .get(&idx)
                .map_or((node_layout.x, node_layout.y), |pos| (pos.x, pos.y));
            Some((x, y, node_layout.width, node_layout.height))
        });

        let Some(bounds) = diagram::content_bounds(rects) else {
            return;
        };
        let Some((zoom, pan)) = centered_fit(bounds, self.viewport_size, max_zoom) else {
            return;
        };

        self.zoom = zoom;
        self.pan_offset = pan;
    }

    /// Runs the fit a load or layout change asked for, once the viewport has
    /// a size and the layout exists. Until then the request stays pending.
    pub(super) fn apply_pending_fit(&mut self, cx: &mut Context<Self>) {
        if !self.pending_fit || self.layout.is_none() {
            return;
        }

        let measured = self.viewport_size.width > px(0.0) && self.viewport_size.height > px(0.0);
        if !measured {
            return;
        }

        self.pending_fit = false;
        self.fit_to_view(OPEN_FIT_MAX_ZOOM);
        cx.notify();
    }

    /// The zoom readout's click: 100% zoom and the camera back at the origin.
    pub(super) fn reset_view(&mut self) {
        self.zoom = 1.0;
        self.pan_offset = Point::default();
    }

    /// The Arrange button: drops the tables moved by hand and lays them out
    /// again.
    pub(super) fn arrange(&mut self) {
        self.node_position_overrides.clear();
        self.recompute_layout();
    }

    pub(super) fn recompute_layout(&mut self) {
        let Some(ref graph) = self.graph else {
            return;
        };

        let focal = match &self.mode {
            SchemaVizMode::Focused { table, schema } => Some((table.as_str(), schema.as_deref())),
            SchemaVizMode::Global => {
                if self.layout_format == LayoutFormat::Snowflake {
                    graph
                        .most_connected_node()
                        .map(|(_, node)| (node.id.name.as_str(), node.id.schema.as_deref()))
                } else {
                    None
                }
            }
        };

        self.layout = Some(dbflux_schema_viz::layout::compute_layout(
            graph,
            self.layout_format,
            focal,
            self.show_types,
            self.show_indexes,
        ));
    }

    /// Updates the `show_types` toggle, recomputes layout, and notifies.
    pub fn set_show_types(&mut self, value: bool, cx: &mut Context<Self>) {
        self.show_types = value;
        self.recompute_layout();
        cx.notify();
    }

    /// Updates the `show_indexes` toggle, recomputes layout, and notifies.
    pub fn set_show_indexes(&mut self, value: bool, cx: &mut Context<Self>) {
        self.show_indexes = value;
        self.recompute_layout();
        cx.notify();
    }

    pub fn set_layout_format(&mut self, format: LayoutFormat, cx: &mut Context<Self>) {
        let old_format = self.layout_format;
        self.layout_format = format;
        if let Some(ref graph) = self.graph {
            let focal = match &self.mode {
                SchemaVizMode::Focused { table, schema } => {
                    Some((table.as_str(), schema.as_deref()))
                }
                SchemaVizMode::Global => {
                    if format == LayoutFormat::Snowflake {
                        // Auto-select the most-connected table as focal in global mode
                        graph
                            .most_connected_node()
                            .map(|(_, node)| (node.id.name.as_str(), node.id.schema.as_deref()))
                    } else {
                        None
                    }
                }
            };
            self.layout = Some(dbflux_schema_viz::layout::compute_layout(
                graph,
                format,
                focal,
                self.show_types,
                self.show_indexes,
            ));
            self.zoom = 1.0;
            self.pan_offset = Point::default();
            self.node_position_overrides.clear();
            self.pending_fit = true;
        }
        cx.notify();

        // Emit audit event after recomputation
        let mode_str = match &self.mode {
            SchemaVizMode::Focused { table, .. } => {
                let details = serde_json::json!({
                    "old_format": format!("{:?}", old_format),
                    "new_format": format!("{:?}", format),
                    "mode": "focused",
                    "table": table,
                });
                self.emit_audit_event(
                    EventSeverity::Info,
                    EventOutcome::Success,
                    audit_actions::SCHEMA_VIZ_LAYOUT_CHANGE,
                    "Changed schema diagram layout",
                    details,
                    cx,
                );
                return;
            }
            SchemaVizMode::Global => "global",
        };
        let details = serde_json::json!({
            "old_format": format!("{:?}", old_format),
            "new_format": format!("{:?}", format),
            "mode": mode_str,
        });
        self.emit_audit_event(
            EventSeverity::Info,
            EventOutcome::Success,
            audit_actions::SCHEMA_VIZ_LAYOUT_CHANGE,
            "Changed schema diagram layout",
            details,
            cx,
        );
    }

    /// Every node's rectangle as the layout placed it, for spatial navigation.
    pub(super) fn layout_bounds(&self) -> Vec<(NodeIndex, NodeBounds)> {
        let Some(layout) = &self.layout else {
            return Vec::new();
        };

        layout
            .nodes
            .iter()
            .map(|(&idx, node)| {
                (
                    idx,
                    NodeBounds {
                        x: node.x,
                        y: node.y,
                        width: node.width,
                        height: node.height,
                    },
                )
            })
            .collect()
    }

    /// Returns nodes sorted spatially: y first (top-to-bottom), then x (left-to-right).
    pub(super) fn spatial_sorted_nodes(&self) -> Vec<NodeIndex> {
        spatial_order(&self.layout_bounds())
    }

    /// Finds the next node in the given direction from the currently selected node.
    pub(super) fn find_next_node(&self, direction: Direction) -> Option<NodeIndex> {
        let current = self.selected_node?;
        next_in_direction(&self.layout_bounds(), current, direction)
    }

    /// A node's rectangle in graph space, `(x, y, width, height)`, where the
    /// user sees it: a table moved by hand keeps its own position.
    pub(super) fn node_rect(&self, node_idx: NodeIndex) -> Option<(f32, f32, f32, f32)> {
        let node = self.layout.as_ref()?.nodes.get(&node_idx)?;
        let (x, y) = self
            .node_position_overrides
            .get(&node_idx)
            .map_or((node.x, node.y), |position| (position.x, position.y));
        Some((x, y, node.width, node.height))
    }

    /// Centers the camera on the given node index, focusing on the table header.
    pub(super) fn center_on_node(&mut self, node_idx: NodeIndex) {
        let Some((x, y, width, _)) = self.node_rect(node_idx) else {
            return;
        };

        // Center horizontally on the node center, and vertically on the table
        // HEADER (top of the node), not the node center.
        self.pan_offset = diagram::center_on(
            x + width / 2.0,
            y + NODE_HEADER_PX / 2.0,
            self.viewport_size,
            self.zoom,
        );
    }

    pub(super) fn viewport_local_position(&self, window_position: Point<Pixels>) -> Point<Pixels> {
        diagram::viewport_local_position(window_position, self.viewport_origin)
    }

    /// A viewport-local position in graph space.
    pub(super) fn graph_point(&self, local: Point<Pixels>, window: &Window) -> (f32, f32) {
        let pan = self.diagram_pan(window);
        (
            f32::from(local.x - pan.x) / self.zoom,
            f32::from(local.y - pan.y) / self.zoom,
        )
    }

    pub(super) fn diagram_pan(&self, window: &Window) -> Point<Pixels> {
        pixel_aligned_diagram_pan(
            self.pan_offset,
            self.viewport_origin,
            self.zoom,
            window.scale_factor(),
        )
    }
}
