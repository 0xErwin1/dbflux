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
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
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

            if let Some(mark) = &mark
                && let Some(chip) = edge_chip(
                    &route,
                    mark,
                    edge_weight.on_delete.as_deref(),
                    color,
                    &obstacles,
                )
            {
                chips.push(chip);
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

const CHIP_CHAR_WIDTH: f32 = 6.5;
const CHIP_PADDING: f32 = 12.0;
const CHIP_HEIGHT: f32 = 14.0;
/// Space kept between a label and a table, and between a label and its edge
/// when it sits beside it.
const CHIP_CLEARANCE: f32 = 4.0;

fn segment_length(from: &routing::RoutePoint, to: &routing::RoutePoint) -> f32 {
    (from.x - to.x).abs() + (from.y - to.y).abs()
}

/// Where a label of `width` goes for the route `points`: its top-left corner,
/// or `None` when no spot clears every table. The label tries the middle of
/// each segment, longest first, then other spots along it, and for each spot
/// the two sides of the segment; the
/// edge's own colour still tells the user its state when the label is hidden.
pub(super) fn place_edge_label(
    points: &[routing::RoutePoint],
    width: f32,
    obstacles: &[routing::NodeBounds],
) -> Option<(f32, f32)> {
    let free = |left: f32, top: f32| {
        obstacles.iter().all(|table| {
            left + width + CHIP_CLEARANCE <= table.x
                || left >= table.x + table.width + CHIP_CLEARANCE
                || top + CHIP_HEIGHT + CHIP_CLEARANCE <= table.y
                || top >= table.y + table.height + CHIP_CLEARANCE
        })
    };

    let mut segments: Vec<(routing::RoutePoint, routing::RoutePoint)> = points
        .windows(2)
        .filter_map(|pair| match pair {
            [from, to] => Some((*from, *to)),
            _ => None,
        })
        .collect();
    segments.sort_by(|(first_from, first_to), (second_from, second_to)| {
        segment_length(second_from, second_to)
            .partial_cmp(&segment_length(first_from, first_to))
            .unwrap_or(std::cmp::Ordering::Equal)
    });

    for (from, to) in segments {
        let vertical = (from.x - to.x).abs() < f32::EPSILON;
        for fraction in [0.5, 0.25, 0.75, 0.1, 0.9] {
            let spot_x = from.x + (to.x - from.x) * fraction;
            let spot_y = from.y + (to.y - from.y) * fraction;
            let centred = (spot_x - width / 2.0, spot_y - CHIP_HEIGHT / 2.0);
            let sides = if vertical {
                [
                    (spot_x + CHIP_CLEARANCE, centred.1),
                    (spot_x - CHIP_CLEARANCE - width, centred.1),
                ]
            } else {
                [
                    (centred.0, spot_y - CHIP_CLEARANCE - CHIP_HEIGHT),
                    (centred.0, spot_y + CHIP_CLEARANCE),
                ]
            };
            for (left, top) in std::iter::once(centred).chain(sides) {
                if free(left, top) {
                    return Some((left, top));
                }
            }
        }
    }
    None
}

/// The label of a marked edge, beside the middle of its route: the new action
/// and, for a changed key, the one it replaces. It is left out when it would
/// cover a table.
fn edge_chip(
    route: &routing::OrthogonalRoute,
    mark: &EdgeMark,
    on_delete: Option<&str>,
    color: Hsla,
    obstacles: &[routing::NodeBounds],
) -> Option<AnyElement> {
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
    let width = label.chars().count() as f32 * CHIP_CHAR_WIDTH + CHIP_PADDING;
    let (left, top) = place_edge_label(&route.points, width, obstacles)?;

    Some(
        div()
            .absolute()
            .left(px(left))
            .top(px(top))
            .child(marker_chip(label, color))
            .into_any_element(),
    )
}
