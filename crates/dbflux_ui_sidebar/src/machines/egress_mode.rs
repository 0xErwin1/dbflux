//! How a machine's egress mode reads wherever a machine is listed (01, 13).

use dbflux_components::icons::AppIcon;
use dbflux_components::primitives::Icon;
use dbflux_components::tokens::{Spacing, TreeMetrics, ui};
use gpui::prelude::*;
use gpui::{App, SharedString, div};
use gpui_component::ActiveTheme;

use super::model::EgressKind;

impl EgressKind {
    fn icon(self) -> AppIcon {
        match self {
            Self::Strict => AppIcon::Shield,
            Self::Relaxed => AppIcon::ShieldOff,
        }
    }

    fn label_key(self) -> &'static str {
        match self {
            Self::Strict => "machines.egress.strict",
            Self::Relaxed => "machines.egress.relaxed",
        }
    }

    fn tooltip_key(self) -> &'static str {
        match self {
            Self::Strict => "machines.egress.strict_tooltip",
            Self::Relaxed => "machines.egress.relaxed_tooltip",
        }
    }
}

/// The glyph and word of a machine's mode, muted for strict and in the warning
/// tone for relaxed, with a tooltip saying what the mode means.
pub(crate) fn egress_mode_mark(
    id: SharedString,
    kind: EgressKind,
    cx: &App,
) -> impl IntoElement + use<> {
    let color = match kind {
        EgressKind::Strict => cx.theme().muted_foreground,
        EgressKind::Relaxed => cx.theme().warning,
    };
    let tooltip = SharedString::from(dbflux_i18n::t!(kind.tooltip_key()));

    div()
        .id(id)
        .flex()
        .flex_shrink_0()
        .items_center()
        .gap(Spacing::XS)
        .text_size(TreeMetrics::META_FONT)
        .text_color(color)
        .child(Icon::new(kind.icon()).size(ui(11.0)).color(color))
        .child(dbflux_i18n::t!(kind.label_key()))
        .tooltip(move |window, cx| {
            gpui_component::tooltip::Tooltip::new(tooltip.clone()).build(window, cx)
        })
}
