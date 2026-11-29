//! Pure world-space geometry for diagram edges.
//!
//! Routes are axis-aligned polylines. A camera-free diagram is read by
//! following a line from a row of one node to the node it points at, so the router
//! keeps every edge inside the gutters between nodes instead of drawing a curve
//! across the canvas: it leaves the source sideways, travels in a vertical lane
//! placed in the gutter between the two columns, and enters the target sideways.
//! Edges that would have to cross a node (the target sits behind the source, or
//! both share a column) are routed around the outside of the pair.

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NodeBounds {
    pub x: f32,
    pub y: f32,
    pub width: f32,
    pub height: f32,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RoutePoint {
    pub x: f32,
    pub y: f32,
}

/// An axis-aligned polyline from the source anchor to the target anchor.
///
/// Consecutive points always share an x or a y, so the renderer can draw it with
/// straight segments and the UI can read the entry direction off the last one.
#[derive(Debug, Clone, PartialEq)]
pub struct OrthogonalRoute {
    pub points: Vec<RoutePoint>,
}

impl OrthogonalRoute {
    fn two_ended(points: Vec<RoutePoint>) -> Self {
        Self { points }
    }

    pub fn start(&self) -> RoutePoint {
        self.points
            .first()
            .copied()
            .unwrap_or(RoutePoint { x: 0.0, y: 0.0 })
    }

    pub fn end(&self) -> RoutePoint {
        self.points
            .last()
            .copied()
            .unwrap_or(RoutePoint { x: 0.0, y: 0.0 })
    }

    /// Unit direction of the final segment, which is what the arrowhead follows.
    pub fn end_direction(&self) -> (f32, f32) {
        let count = self.points.len();
        if count < 2 {
            return (0.0, 0.0);
        }
        let (Some(from), Some(to)) = (self.points.get(count - 2), self.points.get(count - 1))
        else {
            return (0.0, 0.0);
        };
        unit_between(*from, *to)
    }

    /// Unit direction the edge leaves the source with, used for the crow's foot.
    pub fn start_direction(&self) -> (f32, f32) {
        let (Some(from), Some(to)) = (self.points.first(), self.points.get(1)) else {
            return (0.0, 0.0);
        };
        unit_between(*from, *to)
    }
}

fn unit_between(from: RoutePoint, to: RoutePoint) -> (f32, f32) {
    let dx = to.x - from.x;
    let dy = to.y - from.y;
    let magnitude = (dx * dx + dy * dy).sqrt();
    if magnitude <= f32::EPSILON {
        return (0.0, 0.0);
    }
    (dx / magnitude, dy / magnitude)
}

/// Distance kept between a node edge and the first or last segment.
const EDGE_ANCHOR_GAP: f32 = 6.0;
/// Separation between two parallel edges joining the same pair of nodes.
const LANE_SPACING: f32 = 14.0;
/// How far a route that goes around a node pair stays outside the node border.
const CORRIDOR_CLEARANCE: f32 = 24.0;
/// Shortest first or last segment the lane leaves, so both keep a direction.
const MIN_END_LEG: f32 = 8.0;
/// Vertical split applied to a self reference whose ends land on the same row.
const SELF_ROW_SPLIT: f32 = 5.0;

impl NodeBounds {
    fn left(self) -> f32 {
        self.x
    }

    fn right(self) -> f32 {
        self.x + self.width
    }

    fn center_x(self) -> f32 {
        self.x + self.width / 2.0
    }
}

/// Computes the world-space polyline for one edge.
///
/// `source_row_y` and `target_row_y` are offsets inside each node, so the edge
/// leaves and enters at the row it is attached to.
pub fn route_edge(
    source: NodeBounds,
    target: NodeBounds,
    source_row_y: f32,
    target_row_y: f32,
    lane_rank: usize,
    lane_count: usize,
    obstacles: &[NodeBounds],
) -> OrthogonalRoute {
    let source_y = source.y + source_row_y;
    let target_y = target.y + target_row_y;
    let lane = Lane::new(lane_rank, lane_count);

    if source == target {
        return self_route(source, source_y, target_y, lane);
    }

    if source.right() <= target.left() {
        return between_columns_route(source, target, source_y, target_y, lane, true, obstacles);
    }
    if target.right() <= source.left() {
        return between_columns_route(source, target, source_y, target_y, lane, false, obstacles);
    }

    let use_left_side = source.center_x() <= target.center_x();
    exterior_route(source, target, source_y, target_y, lane, use_left_side)
}

/// One edge of a bundle of parallel edges between the same pair of nodes.
#[derive(Debug, Clone, Copy)]
struct Lane {
    rank: usize,
    count: usize,
}

impl Lane {
    fn new(rank: usize, count: usize) -> Self {
        let count = count.max(1);
        Self {
            rank: rank.min(count - 1),
            count,
        }
    }

    /// Signed offset of this edge, centred on zero so a single edge runs straight
    /// down the middle of its corridor.
    fn offset(self, spacing: f32) -> f32 {
        (self.rank as f32 - (self.count - 1) as f32 / 2.0) * spacing
    }

    /// How far outside the node border this edge runs when it goes around the
    /// outside of a pair: each rank takes its own step, and the first keeps the
    /// plain corridor clearance.
    fn clearance(self) -> f32 {
        CORRIDOR_CLEARANCE + self.rank as f32 * LANE_SPACING
    }

    /// The spacing that fits the whole bundle in `width`, never wider than the
    /// normal one, so a narrow corridor squeezes its lanes instead of stacking the
    /// outer ones on its edges.
    fn spacing_within(self, width: f32) -> f32 {
        if self.count < 2 {
            return LANE_SPACING;
        }
        LANE_SPACING.min(width.max(0.0) / (self.count - 1) as f32)
    }
}

/// Route between two nodes that face each other, running the vertical leg in the
/// gutter that separates their columns.
#[allow(clippy::too_many_arguments)]
fn between_columns_route(
    source: NodeBounds,
    target: NodeBounds,
    source_y: f32,
    target_y: f32,
    lane: Lane,
    target_is_right: bool,
    obstacles: &[NodeBounds],
) -> OrthogonalRoute {
    let (source_side, target_side, toward_target) = if target_is_right {
        (source.right(), target.left(), 1.0)
    } else {
        (source.left(), target.right(), -1.0)
    };
    let gutter = (target_side - source_side) * toward_target;
    if gutter <= 0.0 {
        return around_pair_route(
            source,
            target,
            source_y,
            target_y,
            lane,
            target_is_right,
            obstacles,
        );
    }

    // Nodes dragged close together can leave less room than the anchor gap. The
    // gap then shrinks to fit, so both anchors stay in the gutter instead of
    // landing inside the opposite node.
    let anchor_gap = EDGE_ANCHOR_GAP.min(gutter / 4.0);
    let exit_x = source_side + anchor_gap * toward_target;
    let entry_x = target_side - anchor_gap * toward_target;
    let corridor_low = exit_x.min(entry_x);
    let corridor_high = exit_x.max(entry_x);

    // The lane stays a short leg away from both anchors: a lane on an anchor
    // gives the first or last segment no length, and the arrowhead and crow's foot
    // take their direction from those segments.
    let midpoint = (exit_x + entry_x) / 2.0;
    let lane_x = if corridor_low < corridor_high {
        let end_leg = MIN_END_LEG.min((corridor_high - corridor_low) / 4.0);
        let lane_low = corridor_low + end_leg;
        let lane_high = corridor_high - end_leg;
        let spacing = lane.spacing_within(lane_high - lane_low);
        let preferred = (midpoint + lane.offset(spacing)).clamp(lane_low, lane_high);
        let search = LaneSearch {
            corridor_low: lane_low,
            corridor_high: lane_high,
            exit_x,
            entry_x,
            source_y,
            target_y,
            source,
            target,
        };
        // When the reserved end legs leave no clear lane, retry with end legs that
        // are only just positive before settling for a lane that crosses a node.
        let retry_leg = MIN_RETRY_END_LEG.min((corridor_high - corridor_low) / 4.0);
        let wide = LaneSearch {
            corridor_low: corridor_low + retry_leg,
            corridor_high: corridor_high - retry_leg,
            ..search
        };
        clear_lane(preferred, &search, obstacles)
            .or_else(|| clear_lane(preferred, &wide, obstacles))
            .unwrap_or_else(|| fallback_lane(preferred, &search, obstacles))
    } else {
        midpoint
    };

    OrthogonalRoute::two_ended(vec![
        RoutePoint {
            x: exit_x,
            y: source_y,
        },
        RoutePoint {
            x: lane_x,
            y: source_y,
        },
        RoutePoint {
            x: lane_x,
            y: target_y,
        },
        RoutePoint {
            x: entry_x,
            y: target_y,
        },
    ])
}

/// Everything the lane search needs to know about one edge.
#[derive(Debug, Clone, Copy)]
struct LaneSearch {
    corridor_low: f32,
    corridor_high: f32,
    exit_x: f32,
    entry_x: f32,
    source_y: f32,
    target_y: f32,
    source: NodeBounds,
    target: NodeBounds,
}

impl LaneSearch {
    /// Whether the vertical leg at `x` passes through a node other than the ends.
    fn vertical_blocked(&self, x: f32, obstacles: &[NodeBounds]) -> bool {
        let span_low = self.source_y.min(self.target_y);
        let span_high = self.source_y.max(self.target_y);
        self.others(obstacles).any(|node| {
            x > node.left()
                && x < node.right()
                && span_high > node.y
                && span_low < node.y + node.height
        })
    }

    /// Whether either horizontal leg of a route with its lane at `x` passes
    /// through a node other than the ends.
    fn horizontal_blocked(&self, x: f32, obstacles: &[NodeBounds]) -> bool {
        let legs = [
            (self.source_y, self.exit_x, x),
            (self.target_y, x, self.entry_x),
        ];
        self.others(obstacles).any(|node| {
            legs.iter().any(|&(y, from, to)| {
                y > node.y
                    && y < node.y + node.height
                    && from.max(to) > node.left()
                    && from.min(to) < node.right()
            })
        })
    }

    fn others<'a>(
        &'a self,
        obstacles: &'a [NodeBounds],
    ) -> impl Iterator<Item = &'a NodeBounds> + 'a {
        obstacles
            .iter()
            .filter(|node| **node != self.source && **node != self.target)
    }
}

/// Lane positions to try, nearest to the preferred one first.
///
/// The preferred lane is the middle of the corridor, which is where a layout keeps
/// its gaps, so the search only earns its keep when a dragged node or a radial
/// layout left something standing there. Candidates step outwards from the
/// preferred position, stay inside the corridor and end with its two edges.
fn lane_candidates(preferred: f32, search: &LaneSearch) -> Vec<f32> {
    let mut candidates = vec![preferred];
    let mut step = LANE_RETRY_STEP;
    while step <= search.corridor_high - search.corridor_low {
        for candidate in [preferred - step, preferred + step] {
            if candidate >= search.corridor_low && candidate <= search.corridor_high {
                candidates.push(candidate);
            }
        }
        step += LANE_RETRY_STEP;
    }
    candidates.extend([search.corridor_low, search.corridor_high]);
    candidates
}

/// The first lane position whose three segments all avoid other nodes.
fn clear_lane(preferred: f32, search: &LaneSearch, obstacles: &[NodeBounds]) -> Option<f32> {
    lane_candidates(preferred, search).into_iter().find(|&x| {
        !search.vertical_blocked(x, obstacles) && !search.horizontal_blocked(x, obstacles)
    })
}

/// The lane used when no position clears every segment: the first one whose
/// vertical leg is clear, or the preferred position, which is no worse than
/// before the search existed.
fn fallback_lane(preferred: f32, search: &LaneSearch, obstacles: &[NodeBounds]) -> f32 {
    lane_candidates(preferred, search)
        .into_iter()
        .find(|&x| !search.vertical_blocked(x, obstacles))
        .unwrap_or(preferred)
}

/// How far the lane search steps away from the preferred position.
const LANE_RETRY_STEP: f32 = 18.0;
/// End leg the lane search falls back to when the normal one leaves no clear lane.
const MIN_RETRY_END_LEG: f32 = 1.0;

/// Route between two nodes whose facing sides touch, so no lane fits between
/// them: leave the source on its far side, pass above both nodes and enter the
/// target on its far side.
///
/// The upper segment rises above any other node it would run through. When the
/// route still crosses a node after that (a node beside one of the vertical
/// legs), the route at the normal height is used.
fn around_pair_route(
    source: NodeBounds,
    target: NodeBounds,
    source_y: f32,
    target_y: f32,
    lane: Lane,
    target_is_right: bool,
    obstacles: &[NodeBounds],
) -> OrthogonalRoute {
    let clearance = lane.clearance();
    let (exit_x, source_outside_x, target_outside_x, entry_x) = if target_is_right {
        (
            source.left() - EDGE_ANCHOR_GAP,
            source.left() - clearance,
            target.right() + clearance,
            target.right() + EDGE_ANCHOR_GAP,
        )
    } else {
        (
            source.right() + EDGE_ANCHOR_GAP,
            source.right() + clearance,
            target.left() - clearance,
            target.left() - EDGE_ANCHOR_GAP,
        )
    };
    let route_at = |top: f32| {
        OrthogonalRoute::two_ended(vec![
            RoutePoint {
                x: exit_x,
                y: source_y,
            },
            RoutePoint {
                x: source_outside_x,
                y: source_y,
            },
            RoutePoint {
                x: source_outside_x,
                y: top,
            },
            RoutePoint {
                x: target_outside_x,
                y: top,
            },
            RoutePoint {
                x: target_outside_x,
                y: target_y,
            },
            RoutePoint {
                x: entry_x,
                y: target_y,
            },
        ])
    };

    let others: Vec<NodeBounds> = obstacles
        .iter()
        .copied()
        .filter(|node| *node != source && *node != target)
        .collect();
    let normal_top = source.y.min(target.y) - clearance;
    let mut top = normal_top;
    // Each raise lifts the segment above one more node and never lowers it, so
    // every node causes at most one raise.
    for _ in 0..=others.len() {
        let route = route_at(top);
        if !others.iter().any(|node| route_crosses_node(&route, *node)) {
            return route;
        }
        let upper = (
            RoutePoint {
                x: source_outside_x,
                y: top,
            },
            RoutePoint {
                x: target_outside_x,
                y: top,
            },
        );
        let Some(highest) = others
            .iter()
            .filter(|node| segment_crosses_node(upper.0, upper.1, **node))
            .map(|node| node.y)
            .reduce(f32::min)
        else {
            break;
        };
        top = highest - clearance;
    }

    route_at(normal_top)
}

/// Whether any segment of `route` passes through the inside of `node`.
fn route_crosses_node(route: &OrthogonalRoute, node: NodeBounds) -> bool {
    route.points.windows(2).any(|pair| match pair {
        [from, to] => segment_crosses_node(*from, *to, node),
        _ => false,
    })
}

/// Whether the axis-aligned segment from `from` to `to` passes through the
/// inside of `node`; running along its border does not count.
fn segment_crosses_node(from: RoutePoint, to: RoutePoint, node: NodeBounds) -> bool {
    from.x.max(to.x) > node.left()
        && from.x.min(to.x) < node.right()
        && from.y.max(to.y) > node.y
        && from.y.min(to.y) < node.y + node.height
}

/// Route between two nodes that overlap horizontally: leave and enter on the same
/// side, travelling around the outside of the pair.
fn exterior_route(
    source: NodeBounds,
    target: NodeBounds,
    source_y: f32,
    target_y: f32,
    lane: Lane,
    use_left_side: bool,
) -> OrthogonalRoute {
    let clearance = lane.clearance();
    let outside_x = if use_left_side {
        source.left().min(target.left()) - clearance
    } else {
        source.right().max(target.right()) + clearance
    };
    let (exit_x, entry_x) = if use_left_side {
        (
            source.left() - EDGE_ANCHOR_GAP,
            target.left() - EDGE_ANCHOR_GAP,
        )
    } else {
        (
            source.right() + EDGE_ANCHOR_GAP,
            target.right() + EDGE_ANCHOR_GAP,
        )
    };

    OrthogonalRoute::two_ended(vec![
        RoutePoint {
            x: exit_x,
            y: source_y,
        },
        RoutePoint {
            x: outside_x,
            y: source_y,
        },
        RoutePoint {
            x: outside_x,
            y: target_y,
        },
        RoutePoint {
            x: entry_x,
            y: target_y,
        },
    ])
}

/// Self reference: leave the left border, loop away from the node and come back
/// to the other row.
fn self_route(node: NodeBounds, source_y: f32, target_y: f32, lane: Lane) -> OrthogonalRoute {
    let split = if (source_y - target_y).abs() < f32::EPSILON {
        SELF_ROW_SPLIT
    } else {
        0.0
    };
    let anchor_x = node.left() - EDGE_ANCHOR_GAP;
    let outside_x = node.left() - lane.clearance();

    OrthogonalRoute::two_ended(vec![
        RoutePoint {
            x: anchor_x,
            y: source_y - split,
        },
        RoutePoint {
            x: outside_x,
            y: source_y - split,
        },
        RoutePoint {
            x: outside_x,
            y: target_y + split,
        },
        RoutePoint {
            x: anchor_x,
            y: target_y + split,
        },
    ])
}

#[cfg(test)]
mod tests;
