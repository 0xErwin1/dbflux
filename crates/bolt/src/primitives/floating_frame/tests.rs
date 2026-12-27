use gpui::{Bounds, point, px, size};

use super::{hairline, shadow_radius};
use crate::primitives::{ChamferCorners, chamfer_ring_points};
use crate::tokens::ChamferCut;

#[test]
fn the_shadow_corner_touches_the_cut_and_never_crosses_it() {
    for cut in [ChamferCut::OVERLAY, ChamferCut::CARD, ChamferCut::MODAL] {
        let cut = f32::from(cut);
        let radius = f32::from(shadow_radius(px(cut)));

        // The top-left arc is centred at (radius, radius) and the cut is the
        // line x + y = cut: the shape is where x + y is at least the cut.
        let nearest = (0..=90)
            .map(|degrees| (degrees as f32).to_radians())
            .map(|angle| 2.0 * radius - radius * (angle.cos() + angle.sin()))
            .fold(f32::INFINITY, f32::min);

        assert!(
            (nearest - cut).abs() < 0.01,
            "the arc comes within {nearest} of the corner, the cut is at {cut}"
        );
    }
}

#[test]
fn the_hairline_runs_along_both_cuts_inside_the_bounds() {
    let bounds = Bounds::new(point(px(0.0), px(0.0)), size(px(200.0), px(100.0)));
    let points: Vec<(f32, f32)> = chamfer_ring_points(
        bounds,
        ChamferCut::OVERLAY,
        ChamferCorners::default(),
        &hairline(gpui::white()),
    )
    .into_iter()
    .map(|corner| (f32::from(corner.x), f32::from(corner.y)))
    .collect();

    let diagonals = points
        .iter()
        .zip(points.iter().cycle().skip(1))
        .filter(|(from, to)| (from.0 - to.0).abs() > 1.0 && (from.1 - to.1).abs() > 1.0)
        .count();

    assert_eq!(diagonals, 2, "one side per cut in {points:?}");
    assert!(
        points
            .iter()
            .all(|(x, y)| (0.5..=199.5).contains(x) && (0.5..=99.5).contains(y)),
        "a 1 px stroke stays inside the panel: {points:?}"
    );
    assert!(!hairline(gpui::white()).focus_visible, "always drawn");
}
