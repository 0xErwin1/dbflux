use std::f32::consts::FRAC_1_SQRT_2;

use gpui::{Hsla, ParentElement, Pixels, Styled, px};

use super::{Chamfer, ChamferRing};
use crate::tokens::Borders;

#[cfg(test)]
mod tests;

/// Gives `panel` the frame of floating chrome (menus, dropdown lists,
/// popovers): the cut shape in `fill`, a hairline in `edge` along the full
/// outline, cuts included, and the large shadow.
///
/// Call it before adding the panel's content, which has to paint over the
/// shape. Do not add `.shadow_lg()` or `.border()` beside it: GPUI shadows
/// are rectangular, and one with square corners shows through the cuts.
pub fn floating_frame<E: Styled + ParentElement>(
    panel: E,
    cut: Pixels,
    fill: Hsla,
    edge: Hsla,
) -> E {
    let radius = shadow_radius(cut);

    panel
        .relative()
        .rounded_tl(radius)
        .rounded_br(radius)
        .shadow_lg()
        .child(Chamfer::new(cut).fill(fill).ring(hairline(edge)))
}

/// The corner radius whose arc touches the diagonal of a cut `cut` deep at its
/// middle and never crosses it, so a shadow rounded by it stays behind the
/// shape.
fn shadow_radius(cut: Pixels) -> Pixels {
    px(f32::from(cut) * (1.0 + FRAC_1_SQRT_2))
}

/// A 1 px stroke inside the bounds along the whole outline.
fn hairline(color: Hsla) -> ChamferRing {
    ChamferRing {
        color,
        thickness: Borders::THIN,
        offset: -Borders::THIN,
        focus_visible: false,
    }
}
