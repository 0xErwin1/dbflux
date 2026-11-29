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
