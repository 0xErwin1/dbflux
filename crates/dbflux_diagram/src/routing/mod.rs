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
        let retry_leg = MIN_RETRY_END_LEG.min((corridor_high - corridor_low) / 8.0);
        let wide = LaneSearch {
            corridor_low: corridor_low + retry_leg,
            corridor_high: corridor_high - retry_leg,
            ..search
        };
        bundle_lane(lane, spacing, midpoint, [&search, &wide], obstacles)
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

/// The lane of one edge, found by placing its bundle in rank order.
///
/// Each lower rank takes its lane first and no later rank may settle within half
/// a lane spacing of it. When that leaves no lane clear of every node, the edge
/// may sit as close as [`MIN_LANE_SEPARATION`] to another one before it is
/// drawn through a node, so two parallel edges never share a lane while another
/// one is free. Every edge of the bundle runs the same placement, so they agree
/// on it. `searches` holds the normal range first and the retry range second.
fn bundle_lane(
    lane: Lane,
    spacing: f32,
    midpoint: f32,
    searches: [&LaneSearch; 2],
    obstacles: &[NodeBounds],
) -> f32 {
    let [normal, retry] = searches;
    let separation = spacing / 2.0;
    let tight_separation = MIN_LANE_SEPARATION.min(separation);
    let mut taken: Vec<f32> = Vec::with_capacity(lane.rank + 1);
    for rank in 0..=lane.rank {
        let member = Lane {
            rank,
            count: lane.count,
        };
        let preferred =
            (midpoint + member.offset(spacing)).clamp(normal.corridor_low, normal.corridor_high);
        let apart = |gap: f32| {
            let taken = &taken;
            move |x: f32| taken.iter().all(|other| (x - other).abs() >= gap)
        };
        let is_free = apart(separation);
        let is_tightly_free = apart(tight_separation);
        let chosen = clear_lane(preferred, normal, obstacles, &is_free)
            .or_else(|| clear_lane(preferred, retry, obstacles, &is_free))
            .or_else(|| clear_lane(preferred, normal, obstacles, &is_tightly_free))
            .or_else(|| clear_lane(preferred, retry, obstacles, &is_tightly_free))
            .unwrap_or_else(|| {
                let gaps = gaps_between(&taken, normal);
                fallback_lane(preferred, normal, obstacles, &is_free, &gaps)
            });
        taken.push(chosen);
    }
    taken.last().copied().unwrap_or(midpoint)
}

/// Lane positions to try, nearest to the preferred one first.
///
/// The preferred lane is the middle of the corridor, which is where a layout keeps
/// its gaps, so the search only earns its keep when a dragged node or a radial
/// layout left something standing there. Candidates step outwards from the
/// preferred position and stay inside the corridor, then come its two edges and
/// the sides of every other node inside it, where a lane just clears that node.
fn lane_candidates(preferred: f32, search: &LaneSearch, obstacles: &[NodeBounds]) -> Vec<f32> {
    let in_range = |x: f32| x >= search.corridor_low && x <= search.corridor_high;
    let mut candidates = vec![preferred];
    let mut step = LANE_RETRY_STEP;
    while step <= search.corridor_high - search.corridor_low {
        for candidate in [preferred - step, preferred + step] {
            if in_range(candidate) {
                candidates.push(candidate);
            }
        }
        step += LANE_RETRY_STEP;
    }
    candidates.extend([search.corridor_low, search.corridor_high]);
    candidates.extend(
        search
            .others(obstacles)
            .flat_map(|node| [node.left(), node.right()])
            .filter(|&x| in_range(x)),
    );
    candidates
}

/// The first free lane position whose three segments all avoid other nodes.
fn clear_lane(
    preferred: f32,
    search: &LaneSearch,
    obstacles: &[NodeBounds],
    is_free: &dyn Fn(f32) -> bool,
) -> Option<f32> {
    lane_candidates(preferred, search, obstacles)
        .into_iter()
        .find(|&x| {
            is_free(x)
                && !search.vertical_blocked(x, obstacles)
                && !search.horizontal_blocked(x, obstacles)
        })
}

/// The lane used when no free position clears every segment: the first free
/// one whose vertical leg is clear, then the first free one at all, and only
/// when every position is taken the preferred one.
///
/// `gaps` are tried only when no usual candidate is free, so they never change a
/// lane the candidates already place; they only keep an edge off a taken lane
/// when the fixed candidates have run out.
fn fallback_lane(
    preferred: f32,
    search: &LaneSearch,
    obstacles: &[NodeBounds],
    is_free: &dyn Fn(f32) -> bool,
    gaps: &[f32],
) -> f32 {
    let first_free = |list: &[f32]| {
        list.iter()
            .copied()
            .find(|&x| is_free(x) && !search.vertical_blocked(x, obstacles))
            .or_else(|| list.iter().copied().find(|&x| is_free(x)))
    };
    first_free(&lane_candidates(preferred, search, obstacles))
        .or_else(|| first_free(gaps))
        .unwrap_or(preferred)
}

/// The middle of every gap between the lanes already taken and the edges of the
/// corridor, widest gap first.
fn gaps_between(taken: &[f32], search: &LaneSearch) -> Vec<f32> {
    let mut bounds: Vec<f32> = taken
        .iter()
        .copied()
        .filter(|&x| x > search.corridor_low && x < search.corridor_high)
        .collect();
    bounds.extend([search.corridor_low, search.corridor_high]);
    bounds.sort_by(f32::total_cmp);
    let mut gaps: Vec<(f32, f32)> = bounds
        .windows(2)
        .filter_map(|pair| match pair {
            [low, high] if high > low => Some((high - low, (low + high) / 2.0)),
            _ => None,
        })
        .collect();
    gaps.sort_by(|a, b| b.0.total_cmp(&a.0));
    gaps.into_iter().map(|(_, middle)| middle).collect()
}

/// How far the lane search steps away from the preferred position.
const LANE_RETRY_STEP: f32 = 18.0;
/// End leg the lane search falls back to when the normal one leaves no clear lane.
const MIN_RETRY_END_LEG: f32 = 0.25;
/// Closest two parallel lanes may run when the normal half-spacing leaves no
/// lane clear of every node.
const MIN_LANE_SEPARATION: f32 = 3.0;

/// Route between two nodes whose facing sides touch, so no lane fits between
/// them: leave the source on its far side, pass above both nodes and enter the
/// target on its far side.
///
/// A node in the way moves the part of the detour it blocks: the upper segment
/// rises above it, and a vertical leg moves outwards past it. A node on one of
/// the short end segments cannot be avoided this way; the route at the normal
/// height and width is used then.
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
    // The source leaves on the side away from the target, the target is entered
    // on the side away from the source.
    let source_outward = if target_is_right { -1.0 } else { 1.0 };
    let (source_side, target_side) = if target_is_right {
        (source.left(), target.right())
    } else {
        (source.right(), target.left())
    };
    let exit_x = source_side + EDGE_ANCHOR_GAP * source_outward;
    let entry_x = target_side - EDGE_ANCHOR_GAP * source_outward;
    let normal = Detour {
        source_x: source_side + clearance * source_outward,
        target_x: target_side - clearance * source_outward,
        top: source.y.min(target.y) - clearance,
    };
    let route_at = |detour: Detour| {
        OrthogonalRoute::two_ended(vec![
            RoutePoint {
                x: exit_x,
                y: source_y,
            },
            RoutePoint {
                x: detour.source_x,
                y: source_y,
            },
            RoutePoint {
                x: detour.source_x,
                y: detour.top,
            },
            RoutePoint {
                x: detour.target_x,
                y: detour.top,
            },
            RoutePoint {
                x: detour.target_x,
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
    let mut detour = normal;
    // Every move pushes one part of the detour past one node and never back, so
    // each node moves each of the three parts at most once.
    for _ in 0..=others.len() * 3 {
        let route = route_at(detour);
        let Some(blocking) = others
            .iter()
            .copied()
            .find(|node| route_crosses_node(&route, *node))
        else {
            return route;
        };
        let segment = |index: usize| match (route.points.get(index), route.points.get(index + 1)) {
            (Some(from), Some(to)) => segment_crosses_node(*from, *to, blocking),
            _ => false,
        };
        if segment(1) {
            let past = if target_is_right {
                blocking.left()
            } else {
                blocking.right()
            };
            detour.source_x = past + clearance * source_outward;
        } else if segment(2) {
            detour.top = blocking.y - clearance;
        } else if segment(3) {
            let past = if target_is_right {
                blocking.right()
            } else {
                blocking.left()
            };
            detour.target_x = past - clearance * source_outward;
        } else {
            break;
        }
    }

    route_at(normal)
}

/// Where the three moving parts of a detour around touching nodes run.
#[derive(Debug, Clone, Copy)]
struct Detour {
    source_x: f32,
    target_x: f32,
    top: f32,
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
