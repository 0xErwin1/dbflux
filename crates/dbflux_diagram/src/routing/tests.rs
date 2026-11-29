use super::*;

fn bounds(x: f32, y: f32, width: f32, height: f32) -> NodeBounds {
    NodeBounds {
        x,
        y,
        width,
        height,
    }
}

/// x of the vertical leg of a four-point route.
fn lane_x(route: &OrthogonalRoute) -> f32 {
    route.points.get(1).map(|point| point.x).unwrap_or_default()
}

/// Whether any segment of the route passes through the inside of `node`.
fn crosses(route: &OrthogonalRoute, node: NodeBounds) -> bool {
    route.points.windows(2).any(|pair| match pair {
        [from, to] => {
            let (low_x, high_x) = (from.x.min(to.x), from.x.max(to.x));
            let (low_y, high_y) = (from.y.min(to.y), from.y.max(to.y));
            high_x > node.x
                && low_x < node.x + node.width
                && high_y > node.y
                && low_y < node.y + node.height
        }
        _ => false,
    })
}

fn assert_ends_have_a_direction(route: &OrthogonalRoute, label: &str) {
    assert_ne!(
        route.start_direction(),
        (0.0, 0.0),
        "{label}: the first leg has no length, {route:?}"
    );
    assert_ne!(
        route.end_direction(),
        (0.0, 0.0),
        "{label}: the last leg has no length, {route:?}"
    );
}

#[test]
fn a_crowded_corridor_keeps_every_first_and_last_leg() {
    // A 50 px gutter holds five parallel edges. Spread at the normal spacing, the
    // outer lanes clamp onto the anchors and their end legs vanish.
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(150.0, 100.0, 100.0, 80.0);

    for (from, to, label) in [
        (source, target, "left to right"),
        (target, source, "right to left"),
    ] {
        let lanes: Vec<f32> = (0..5)
            .map(|rank| {
                let route = route_edge(from, to, 20.0, 60.0, rank, 5, &[]);
                assert_ends_have_a_direction(&route, &format!("{label}, rank {rank}"));
                lane_x(&route)
            })
            .collect();

        for pair in lanes.windows(2) {
            if let [first, second] = pair {
                assert!(
                    first < second,
                    "{label}: parallel edges need distinct, ordered lanes, got {lanes:?}"
                );
            }
        }
    }
}

#[test]
fn a_roomy_corridor_keeps_its_lane_spacing() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(300.0, 0.0, 100.0, 80.0);

    let lanes: Vec<f32> = (0..3)
        .map(|rank| lane_x(&route_edge(source, target, 20.0, 60.0, rank, 3, &[])))
        .collect();

    assert_eq!(lanes, vec![186.0, 200.0, 214.0]);
}

#[test]
fn a_narrow_gutter_keeps_both_anchors_between_the_nodes() {
    // Four pixels between the facing sides, with overlapping rows. The fixed anchor
    // gap put each anchor inside the opposite node and turned the last leg away
    // from the target.
    let left = bounds(0.0, 0.0, 100.0, 80.0);
    let right = bounds(104.0, 20.0, 100.0, 80.0);

    for (source, target, toward_target) in [(left, right, 1.0), (right, left, -1.0)] {
        let route = route_edge(source, target, 40.0, 40.0, 0, 1, &[]);

        for point in [route.start(), route.end()] {
            assert!(
                point.x > 100.0 && point.x < 104.0,
                "anchor {point:?} must sit in the gutter, {route:?}"
            );
        }
        assert_eq!(route.start_direction(), (toward_target, 0.0));
        assert_eq!(route.end_direction(), (toward_target, 0.0));
        assert!(!crosses(&route, source) && !crosses(&route, target));
    }
}

#[test]
fn touching_nodes_are_routed_around_the_pair() {
    // No gutter at all: the route leaves the source on its far side, goes around
    // both nodes and enters the target on its far side.
    let left = bounds(0.0, 0.0, 100.0, 80.0);
    let right = bounds(100.0, 20.0, 100.0, 80.0);

    for (source, target) in [(left, right), (right, left)] {
        for rank in 0..3 {
            let route = route_edge(source, target, 40.0, 40.0, rank, 3, &[]);

            assert!(
                !crosses(&route, source) && !crosses(&route, target),
                "rank {rank}: the route must stay outside both nodes, {route:?}"
            );
            assert_ends_have_a_direction(&route, &format!("rank {rank}"));
            let end = route.end();
            let (dx, _) = route.end_direction();
            let target_centre = target.x + target.width / 2.0;
            assert!(
                (target_centre - end.x) * dx > 0.0,
                "rank {rank}: the arrowhead must point into the target, {route:?}"
            );
        }
    }
}

#[test]
fn horizontal_legs_avoid_nodes_beside_the_lane() {
    // The middle lane (x=300) clears the vertical check, but the first leg runs
    // from x=106 through a node standing at x=140..200 on the source row.
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(500.0, 100.0, 100.0, 80.0);
    let blocker = bounds(140.0, 0.0, 60.0, 40.0);

    let route = route_edge(source, target, 20.0, 20.0, 0, 1, &[source, target, blocker]);

    assert!(
        !crosses(&route, blocker),
        "no leg may run through the node, {route:?}"
    );
    assert_ends_have_a_direction(&route, "review example");
    assert!(
        lane_x(&route) <= 140.0,
        "the lane must stop short of the node, {route:?}"
    );
}

#[test]
fn parallel_exterior_edges_get_distinct_lanes() {
    let source = bounds(0.0, 0.0, 120.0, 80.0);
    let target = bounds(20.0, 240.0, 120.0, 80.0);

    let lanes: Vec<f32> = (0..2)
        .map(|rank| lane_x(&route_edge(source, target, 20.0, 20.0, rank, 2, &[])))
        .collect();

    assert_ne!(lanes.first(), lanes.get(1), "lanes coincide: {lanes:?}");
}

#[test]
fn parallel_self_edges_get_distinct_lanes() {
    let node = bounds(0.0, 0.0, 120.0, 80.0);

    let lanes: Vec<f32> = (0..2)
        .map(|rank| lane_x(&route_edge(node, node, 20.0, 50.0, rank, 2, &[])))
        .collect();

    assert_ne!(lanes.first(), lanes.get(1), "lanes coincide: {lanes:?}");
}

#[test]
fn a_single_exterior_or_self_edge_keeps_its_clearance() {
    let source = bounds(0.0, 0.0, 120.0, 80.0);
    let target = bounds(20.0, 240.0, 120.0, 80.0);

    let exterior = route_edge(source, target, 20.0, 20.0, 0, 1, &[]);
    assert_eq!(lane_x(&exterior), -24.0);

    let own = route_edge(source, source, 20.0, 50.0, 0, 1, &[]);
    assert_eq!(lane_x(&own), -24.0);
}

#[test]
fn gutters_narrower_than_the_anchor_gap_keep_anchors_and_legs() {
    for gap in [0.001_f32, 0.5, 3.0, 12.0, 23.9] {
        let left = bounds(0.0, 0.0, 100.0, 80.0);
        let right = bounds(100.0 + gap, 20.0, 100.0, 80.0);
        for (source, target) in [(left, right), (right, left)] {
            let route = route_edge(source, target, 40.0, 40.0, 0, 1, &[]);
            assert_ends_have_a_direction(&route, &format!("gap {gap}"));
            assert!(
                !crosses(&route, source) && !crosses(&route, target),
                "gap {gap}: the route must stay outside both nodes, {route:?}"
            );
        }
    }
}

#[test]
fn three_parallel_self_edges_get_three_lanes() {
    let node = bounds(0.0, 0.0, 120.0, 80.0);

    let lanes: Vec<f32> = (0..3)
        .map(|rank| lane_x(&route_edge(node, node, 20.0, 50.0, rank, 3, &[])))
        .collect();

    assert_eq!(lanes, vec![-24.0, -38.0, -52.0]);
}

#[test]
fn a_detour_around_touching_nodes_rises_above_other_nodes() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(100.0, 20.0, 100.0, 80.0);
    let obstacle = bounds(40.0, -35.0, 120.0, 20.0);

    let route = route_edge(source, target, 40.0, 40.0, 0, 1, &[obstacle]);

    assert!(
        !crosses(&route, obstacle) && !crosses(&route, source) && !crosses(&route, target),
        "the detour must stay clear of every node, {route:?}"
    );
    assert_ends_have_a_direction(&route, "touching detour");
}

#[test]
fn a_detour_without_obstacles_keeps_its_height() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(100.0, 20.0, 100.0, 80.0);

    let route = route_edge(source, target, 40.0, 40.0, 0, 1, &[]);

    assert_eq!(route.points.get(2).map(|point| point.y), Some(-24.0));
}

#[test]
fn a_lane_search_retries_with_shorter_end_legs_before_crossing_a_node() {
    // With the normal 8 px end legs every lane falls inside the obstacle's width;
    // a lane just past the exit anchor clears it.
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(300.0, 100.0, 100.0, 80.0);
    let obstacle = bounds(112.0, 50.0, 176.0, 30.0);

    let route = route_edge(source, target, 20.0, 20.0, 0, 1, &[obstacle]);

    assert!(
        !crosses(&route, obstacle),
        "the route must clear the obstacle, {route:?}"
    );
    assert_ends_have_a_direction(&route, "shorter end legs");
}

#[test]
fn a_tight_corridor_retry_routes_at_the_first_clear_lane() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(300.0, 100.0, 100.0, 80.0);
    let obstacle = bounds(112.0, 50.0, 176.0, 30.0);

    for (from, to) in [(source, target), (target, source)] {
        let route = route_edge(from, to, 20.0, 20.0, 0, 1, &[obstacle]);
        assert_eq!(lane_x(&route), 110.0, "{route:?}");
    }
}

#[test]
fn a_touching_detour_rises_above_stacked_nodes_in_both_directions() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(100.0, 20.0, 100.0, 80.0);
    let obstacles = [
        bounds(40.0, -35.0, 120.0, 20.0),
        bounds(0.0, -75.0, 60.0, 20.0),
        bounds(150.0, -120.0, 40.0, 30.0),
    ];

    for (from, to) in [(source, target), (target, source)] {
        let route = route_edge(from, to, 40.0, 40.0, 0, 1, &obstacles);
        assert!(
            obstacles.iter().all(|node| !crosses(&route, *node)),
            "{route:?}"
        );
        assert_eq!(route.points.get(2).map(|point| point.y), Some(-144.0));
        assert_ends_have_a_direction(&route, "stacked detour");
    }
}

#[test]
fn a_touching_detour_for_a_higher_rank_clears_the_obstacle() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(100.0, 20.0, 100.0, 80.0);
    let obstacle = bounds(40.0, -70.0, 120.0, 20.0);

    let route = route_edge(source, target, 40.0, 40.0, 2, 3, &[obstacle]);

    assert!(!crosses(&route, obstacle), "{route:?}");
    assert_eq!(route.points.get(2).map(|point| point.y), Some(-122.0));
}

#[test]
fn parallel_edges_keep_distinct_lanes_when_an_obstacle_crowds_the_corridor() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(300.0, 100.0, 100.0, 80.0);

    for obstacle in [
        bounds(112.0, 50.0, 176.0, 30.0),
        bounds(120.0, 50.0, 160.0, 30.0),
    ] {
        let lanes: Vec<f32> = (0..3)
            .map(|rank| {
                lane_x(&route_edge(
                    source,
                    target,
                    20.0,
                    20.0,
                    rank,
                    3,
                    &[obstacle],
                ))
            })
            .collect();

        for (index, lane) in lanes.iter().enumerate() {
            for other in lanes.iter().skip(index + 1) {
                assert!(
                    (lane - other).abs() >= 1.0,
                    "obstacle {obstacle:?}: parallel edges share a lane, {lanes:?}"
                );
            }
        }
    }
}

#[test]
fn a_lane_search_reaches_a_lane_just_past_a_close_anchor() {
    // The only clear lanes sit within half a pixel of the exit anchor.
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(110.0, 200.0, 100.0, 80.0);
    let obstacle = bounds(103.0, 120.0, 200.0, 30.0);

    let route = route_edge(source, target, 40.0, 40.0, 0, 1, &[obstacle]);

    assert!(!crosses(&route, obstacle), "{route:?}");
    assert_ends_have_a_direction(&route, "close anchor");
}

#[test]
fn a_touching_detour_moves_its_legs_outwards_past_nodes_beside_them() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(100.0, 20.0, 100.0, 80.0);

    for obstacle in [
        bounds(-60.0, -10.0, 50.0, 30.0),
        bounds(-50.0, -40.0, 350.0, 30.0),
        bounds(210.0, -10.0, 50.0, 30.0),
    ] {
        for (from, to) in [(source, target), (target, source)] {
            let route = route_edge(from, to, 40.0, 40.0, 0, 1, &[obstacle]);
            assert!(
                !crosses(&route, obstacle) && !crosses(&route, from) && !crosses(&route, to),
                "obstacle {obstacle:?}: {route:?}"
            );
            assert_ends_have_a_direction(&route, "sideways detour");
        }
    }
}

#[test]
fn a_sideways_detour_clears_for_every_rank_in_both_directions() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(100.0, 20.0, 100.0, 80.0);

    for obstacle in [
        bounds(-60.0, -10.0, 50.0, 30.0),
        bounds(-50.0, -40.0, 350.0, 30.0),
        bounds(210.0, -10.0, 50.0, 30.0),
    ] {
        for rank in 0..3 {
            for (from, to) in [(source, target), (target, source)] {
                let route = route_edge(from, to, 40.0, 40.0, rank, 3, &[obstacle]);
                assert!(
                    !crosses(&route, obstacle) && !crosses(&route, from) && !crosses(&route, to),
                    "{obstacle:?} rank {rank}: {route:?}"
                );
            }
        }
    }
}

#[test]
fn crowded_corridor_lanes_stay_apart_in_both_directions() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(300.0, 100.0, 100.0, 80.0);

    for obstacle in [
        bounds(112.0, 50.0, 176.0, 30.0),
        bounds(120.0, 50.0, 160.0, 30.0),
    ] {
        for count in [3_usize, 5, 8] {
            for (from, to) in [(source, target), (target, source)] {
                let lanes: Vec<f32> = (0..count)
                    .map(|rank| lane_x(&route_edge(from, to, 20.0, 20.0, rank, count, &[obstacle])))
                    .collect();
                for (index, lane) in lanes.iter().enumerate() {
                    for other in lanes.iter().skip(index + 1) {
                        assert!((lane - other).abs() >= 3.0, "{obstacle:?}: {lanes:?}");
                    }
                }
            }
        }
    }
}

#[test]
fn a_fully_blocked_bundle_never_shares_a_lane() {
    // No lane clears every node, so each edge falls back; the fallback must still
    // keep the lanes apart.
    let source = bounds(0.0, 0.0, 100.0, 99.0);
    let target = bounds(329.0, 6.0, 100.0, 204.0);
    let obstacles = [
        bounds(97.0, -185.0, 37.0, 60.0),
        bounds(96.0, 50.0, 122.0, 111.0),
        bounds(171.0, 357.0, 91.0, 96.0),
        bounds(107.0, 95.0, 163.0, 44.0),
        bounds(197.0, 89.0, 80.0, 50.0),
    ];

    let lanes: Vec<f32> = (0..10)
        .map(|rank| {
            lane_x(&route_edge(
                source, target, 52.0, 108.0, rank, 10, &obstacles,
            ))
        })
        .collect();

    for (index, lane) in lanes.iter().enumerate() {
        for other in lanes.iter().skip(index + 1) {
            assert!((lane - other).abs() >= 1.0, "{lanes:?}");
        }
    }
}

#[test]
fn a_bundle_tightens_its_lanes_before_crossing_a_node() {
    // At half a spacing only one lane fits beside the narrow obstacle; at the
    // tight separation both edges clear every node.
    let source = bounds(0.0, 0.0, 101.0, 80.0);
    let target = bounds(300.0, 100.0, 100.0, 80.0);
    let obstacles = [
        bounds(107.0, 50.0, 8.0, 30.0),
        bounds(125.0, 50.0, 169.0, 30.0),
    ];

    let routes: Vec<OrthogonalRoute> = (0..2)
        .map(|rank| route_edge(source, target, 20.0, 20.0, rank, 2, &obstacles))
        .collect();

    for route in &routes {
        assert!(
            obstacles.iter().all(|node| !crosses(route, *node)),
            "{route:?}"
        );
    }
    let lanes: Vec<f32> = routes.iter().map(lane_x).collect();
    assert!((lanes[0] - lanes[1]).abs() >= 3.0, "{lanes:?}");
}

#[test]
fn a_crowded_bundle_tightens_before_drawing_through_a_node() {
    let source = bounds(0.0, 0.0, 130.4, 140.224);
    let target = bounds(271.558, -53.76, 153.35, 120.262);
    let blocking = bounds(121.568, -4.69, 108.555, 103.323);
    let obstacles = [
        bounds(265.19, 263.37, 43.5, 109.82),
        blocking,
        bounds(261.11, 231.72, 155.64, 116.98),
        bounds(258.36, -175.83, 165.27, 73.74),
    ];

    let routes: Vec<OrthogonalRoute> = (0..10)
        .map(|rank| route_edge(source, target, 115.446, 37.642, rank, 10, &obstacles))
        .collect();

    // At half a spacing, ranks 7 to 9 all ran through the obstacle. Tightening
    // clears all but the last one, whose only clear position falls between the
    // candidates the search tries.
    let crossing = routes
        .iter()
        .filter(|route| crosses(route, blocking))
        .count();
    assert!(crossing <= 1, "{routes:?}");
    let lanes: Vec<f32> = routes.iter().map(lane_x).collect();
    for (index, lane) in lanes.iter().enumerate() {
        for other in lanes.iter().skip(index + 1) {
            assert!((lane - other).abs() >= 1.0, "{lanes:?}");
        }
    }
}

#[test]
fn a_bundle_that_fits_at_half_spacing_keeps_its_normal_spacing() {
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(300.0, 100.0, 100.0, 80.0);
    let obstacles = [bounds(120.0, 200.0, 40.0, 40.0)];

    let lanes: Vec<f32> = (0..4)
        .map(|rank| lane_x(&route_edge(source, target, 20.0, 20.0, rank, 4, &obstacles)))
        .collect();

    for pair in lanes.windows(2) {
        if let [first, second] = pair {
            assert!(((second - first) - 14.0).abs() < 1e-3, "{lanes:?}");
        }
    }
}

#[test]
fn a_bundle_uses_a_free_gap_before_sharing_a_lane() {
    // Every stepped, edge and node-side candidate is taken by rank 4, but the gap
    // between the lanes at 118 and 126 is still free.
    let source = bounds(0.0, 0.0, 100.0, 80.0);
    let target = bounds(144.0, 100.0, 100.0, 80.0);
    let obstacles = [
        bounds(100.0, 30.0, 18.0, 20.0),
        bounds(118.0, 30.0, 8.0, 20.0),
        bounds(126.0, 30.0, 4.0, 20.0),
        bounds(130.0, 30.0, 14.0, 20.0),
    ];

    let lanes: Vec<f32> = (0..5)
        .map(|rank| lane_x(&route_edge(source, target, 20.0, 20.0, rank, 5, &obstacles)))
        .collect();

    assert_eq!(&lanes[..4], &[130.0, 118.0, 126.0, 114.0], "{lanes:?}");
    for (index, lane) in lanes.iter().enumerate() {
        for other in lanes.iter().skip(index + 1) {
            assert!((lane - other).abs() >= 2.0, "{lanes:?}");
        }
    }
}

#[test]
fn a_gap_never_replaces_a_free_candidate() {
    let source = bounds(0.0, 0.0, 123.52, 103.432);
    let target = bounds(190.8934, -17.759995, 130.696, 84.772);
    let obstacles = [
        source,
        target,
        bounds(137.99329, 23.231026, 5.46125, 113.7012),
        bounds(128.91519, -5.143635, 10.5254, 91.5532),
        bounds(197.22372, 118.64674, 4.3759, 101.7256),
        bounds(123.45435, 15.620964, 19.957901, 10.0564),
        bounds(184.57205, 54.26922, 6.2771, 142.6504),
    ];

    let lane = lane_x(&route_edge(
        source, target, 97.89944, 16.522366, 4, 5, &obstacles,
    ));

    assert!((lane - 140.8934).abs() < 1e-3, "{lane}");
}
