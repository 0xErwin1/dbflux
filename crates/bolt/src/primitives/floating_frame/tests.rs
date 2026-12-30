use gpui::px;

use super::shadow_radius;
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
