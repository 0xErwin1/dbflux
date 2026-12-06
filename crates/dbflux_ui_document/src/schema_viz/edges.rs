use gpui::*;

use dbflux_schema_viz::layout::LayoutResult;
use petgraph::graph::NodeIndex;
use std::collections::HashMap;

use super::nodes::row_anchor_y;
use super::{SchemaVizDocument, routing};
use dbflux_components::diagram::{CanvasEdge, EdgeEnds, edge_overlay};
use dbflux_components::tokens::ChromeColors;

impl SchemaVizDocument {
    /// Routes every foreign key and hands the routes to the shared edge overlay.
    ///
    /// Column-level anchor Y positions are computed using the same formula as
    /// `compute_node_height` so that edge endpoints always hit the correct row.
    pub(super) fn render_edges_overlay(
        &self,
        layout: &LayoutResult,
        theme: &gpui_component::theme::Theme,
    ) -> Option<Div> {
        let edge_color = ChromeColors::tint(theme);
        let edge_color_rest = theme.input;

        let graph = self.graph.as_ref()?;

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

            edges.push(
                CanvasEdge::new(
                    route,
                    if highlighted {
                        edge_color
                    } else {
                        edge_color_rest
                    },
                )
                .ends(EdgeEnds::Cardinality),
            );
        }

        edge_overlay(edges)
    }
}
