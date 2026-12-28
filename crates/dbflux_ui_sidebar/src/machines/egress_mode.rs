//! The mark of a relaxed machine wherever machines are listed (01, 13). A
//! strict one, the default, carries none.

use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::Icon;
use dbflux_components::tokens::{Spacing, TreeMetrics, ui};
use gpui::prelude::*;
use gpui::{App, SharedString, div};
use gpui_component::ActiveTheme;

use super::model::EgressKind;

/// The glyph and word of a relaxed machine in the warning tone, with a tooltip
/// saying what the mode means. `None` for a strict one.
pub(crate) fn egress_mode_mark(
    id: SharedString,
    kind: EgressKind,
    cx: &App,
) -> Option<impl IntoElement + use<>> {
    (kind == EgressKind::Relaxed).then(|| {
        let color = cx.theme().warning;
        let tooltip = SharedString::from(dbflux_i18n::t!("machines.egress.relaxed_tooltip"));

        div()
            .id(id)
            .flex()
            .flex_shrink_0()
            .items_center()
            .gap(Spacing::XS)
            .text_size(TreeMetrics::META_FONT)
            .text_color(color)
            .child(Icon::new(AppIcon::ShieldOff).size(ui(11.0)).color(color))
            .child(dbflux_i18n::t!("machines.egress.relaxed"))
            .tooltip(move |window, cx| {
                gpui_component::tooltip::Tooltip::new(tooltip.clone()).build(window, cx)
            })
    })
}
