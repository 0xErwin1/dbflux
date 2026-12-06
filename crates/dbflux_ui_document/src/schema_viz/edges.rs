use gpui::*;

use dbflux_schema_viz::layout::LayoutResult;
use petgraph::graph::NodeIndex;
use std::collections::HashMap;

use super::edit::{EdgeMark, marker_chip, marker_color, marker_label};
use super::nodes::row_anchor_y;
use super::{SchemaVizDocument, routing};
use dbflux_components::diagram::{CanvasEdge, EdgeEnds, edge_overlay};
use dbflux_components::tokens::ChromeColors;
use dbflux_core::TableRef;
use dbflux_schema_viz::designer::PendingMarker;

impl SchemaVizDocument {
    /// Routes every foreign key and hands the routes to the shared edge overlay.
    ///
    /// Column-level anchor Y positions are computed using the same formula as
    /// `compute_node_height` so that edge endpoints always hit the correct row.
    pub(super) fn render_edges_overlay(
        &self,
        layout: &LayoutResult,
        theme: &gpui_component::theme::Theme,
    ) -> (Option<Div>, Vec<AnyElement>) {
        let edge_color = ChromeColors::tint(theme);
        let edge_color_rest = theme.input;

        let Some(graph) = self.graph.as_ref() else {
            return (None, Vec::new());
        };
        let mut chips: Vec<AnyElement> = Vec::new();

        let mut edges: Vec<CanvasEdge> = Vec::new();
        let mut lane_counts: HashMap<(NodeIndex, NodeIndex), usize> = HashMap::new();
        for edge_idx in graph.edge_indices() {
            if let Some(endpoints) = graph.edge_endpoints(edge_idx) {
                *lane_counts.entry(endpoints).or_default() += 1;
            }
        }
        let mut next_lane_rank: HashMap<(NodeIndex, NodeIndex), usize> = HashMap::new();

        // Node rectangles in world space, built once: the router needs them for the
        // edge's own ends and to keep its lanes clear of every other table.
        let mut bounds_by_node: HashMap<NodeIndex, routing::NodeBounds> = HashMap::new();
        for (idx, _) in graph.nodes() {
            let Some(node_layout) = layout.nodes.get(&idx) else {
                continue;
            };
            let (x, y) = self
                .node_position_overrides
                .get(&idx)
                .map_or((node_layout.x, node_layout.y), |pos| (pos.x, pos.y));
            bounds_by_node.insert(
                idx,
                routing::NodeBounds {
                    x,
                    y,
                    width: node_layout.width,
                    height: node_layout.height,
                },
            );
        }
        let obstacles: Vec<routing::NodeBounds> = bounds_by_node.values().copied().collect();

        for edge_idx in graph.edge_indices() {
            let (source, target) = match graph.edge_endpoints(edge_idx) {
                Some(endpoints) => endpoints,
                None => continue,
            };
            let endpoints = (source, target);
            let lane_rank = *next_lane_rank.entry(endpoints).or_default();
            *next_lane_rank.entry(endpoints).or_default() += 1;
            let lane_count = lane_counts.get(&endpoints).copied().unwrap_or(1);
            let edge_weight = match graph.edge_weight(edge_idx) {
                Some(w) => w,
                None => continue,
            };
            let from_node_weight = match graph.node_weight(source) {
                Some(n) => n,
                None => continue,
            };
            let to_node_weight = match graph.node_weight(target) {
                Some(n) => n,
                None => continue,
            };

            let (Some(&source_bounds), Some(&target_bounds)) =
                (bounds_by_node.get(&source), bounds_by_node.get(&target))
            else {
                continue;
            };

            let from_col_y =
                row_anchor_y(&from_node_weight.columns, edge_weight.from_columns.first());
            let to_col_y = row_anchor_y(&to_node_weight.columns, edge_weight.to_columns.first());

            let route = routing::route_foreign_key(
                source_bounds,
                target_bounds,
                from_col_y,
                to_col_y,
                lane_rank,
                lane_count,
                &obstacles,
            );

            // An edge that touches the selected table takes the tint.
            let highlighted = self
                .selected_node
                .is_some_and(|selected| selected == source || selected == target);

            let mark = if self.edit.designer.is_some() {
                self.edit.summary.edge_mark(
                    &TableRef {
                        schema: from_node_weight.id.schema.clone(),
                        name: from_node_weight.id.name.clone(),
                    },
                    &edge_weight.name,
                )
            } else {
                None
            };

            let color = match &mark {
                Some(EdgeMark::New) => marker_color(PendingMarker::New, theme),
                Some(EdgeMark::Dropped) => marker_color(PendingMarker::Dropped, theme),
                Some(EdgeMark::Changed { .. }) => marker_color(PendingMarker::Changed, theme),
                None if highlighted => edge_color,
                None => edge_color_rest,
            };

            if let Some(mark) = &mark {
                chips.push(edge_chip(
                    &route,
                    mark,
                    edge_weight.on_delete.as_deref(),
                    color,
                ));
            }

            edges.push(
                CanvasEdge::new(route, color)
                    .dashed(mark == Some(EdgeMark::Dropped))
                    .ends(EdgeEnds::Cardinality),
            );
        }

        if let Some(route) = self.fk_preview_route(&bounds_by_node) {
            edges.push(CanvasEdge::new(route, edge_color).dashed(true));
        }

        (edge_overlay(edges), chips)
    }
}

/// The label of a marked edge, at the middle of its route: the new action and,
/// for a changed key, the one it replaces.
fn edge_chip(
    route: &routing::OrthogonalRoute,
    mark: &EdgeMark,
    on_delete: Option<&str>,
    color: Hsla,
) -> AnyElement {
    let label = match mark {
        EdgeMark::New => marker_label(PendingMarker::New),
        EdgeMark::Dropped => marker_label(PendingMarker::Dropped),
        EdgeMark::Changed { was } => format!(
            "{} {}",
            on_delete.unwrap_or("NO ACTION"),
            dbflux_i18n::t!(
                "document.schema_viz.edit.marker.was",
                value = was.as_deref().unwrap_or("NO ACTION")
            )
        ),
    };

    let points = &route.points;
    let middle = points.len() / 2;
    let (x, y) = match (
        middle.checked_sub(1).and_then(|index| points.get(index)),
        points.get(middle),
    ) {
        (Some(before), Some(after)) => ((before.x + after.x) / 2.0, (before.y + after.y) / 2.0),
        _ => (0.0, 0.0),
    };

    div()
        .absolute()
        .left(px(x))
        .top(px(y))
        .child(marker_chip(label, color))
        .into_any_element()
}
