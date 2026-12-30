use gpui::prelude::*;
use gpui::{App, Window, div};
use gpui_component::ActiveTheme;

use crate::primitives::{Chamfer, ChamferFillKind, ChamferRing, Icon};
use crate::tokens::{ChamferCut, ChromeColors, Fields};

/// The 16 px chamfered box of a [`super::Checkbox`], on its own, and with
/// [`Self::radio`] the one of an [`super::OptionGroup`] option.
///
/// It only draws: no click handler, focus or accessibility node. Use it in a
/// row that is itself the control, and give that row the checkbox or radio
/// role and its toggled state.
#[derive(IntoElement)]
pub struct CheckIndicator {
    checked: bool,
    radio: bool,
    disabled: bool,
    focused: bool,
}

impl CheckIndicator {
    pub fn new(checked: bool) -> Self {
        Self {
            checked,
            radio: false,
            disabled: false,
            focused: false,
        }
    }

    /// The box of one option of a one-of-many choice: a dot marks the chosen
    /// one.
    pub fn radio(selected: bool) -> Self {
        Self {
            radio: true,
            ..Self::new(selected)
        }
    }

    /// Dims the box.
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }

    /// Draws the focus ring of the control that owns the box.
    pub(super) fn focused(mut self, focused: bool) -> Self {
        self.focused = focused;
        self
    }
}

impl RenderOnce for CheckIndicator {
    fn render(self, _window: &mut Window, cx: &mut App) -> impl IntoElement {
        let theme = cx.theme();
        let checked = self.checked;
        let opacity = if self.disabled {
            Fields::DISABLED_OPACITY
        } else {
            1.0
        };

        let box_shape = if checked {
            Chamfer::new(ChamferCut::KEYCAP).fill(theme.primary.opacity(opacity))
        } else {
            Chamfer::new(ChamferCut::KEYCAP)
                .ring(ChamferRing::outline(theme.input.opacity(opacity)))
        };

        let fill_kind = if checked {
            ChamferFillKind::Filled
        } else {
            ChamferFillKind::Surface
        };

        div()
            .debug_selector(|| "check-indicator".to_string())
            .relative()
            .flex()
            .flex_shrink_0()
            .items_center()
            .justify_center()
            .size(Fields::CHECKBOX_SIZE)
            .child(box_shape)
            .when(checked && self.radio, |this| {
                this.child(
                    div()
                        .size(Fields::RADIO_DOT)
                        .rounded_full()
                        .bg(theme.primary_foreground.opacity(opacity)),
                )
            })
            .when(checked && !self.radio, |this| {
                this.child(
                    Icon::new(gpui_component::IconName::Check)
                        .size(Fields::CHECK_MARK)
                        .color(theme.primary_foreground.opacity(opacity)),
                )
            })
            .when(self.focused, |this| {
                this.child(
                    Chamfer::new(ChamferCut::KEYCAP)
                        .ring(ChamferRing::focus_for(ChromeColors::tint(theme), fill_kind)),
                )
            })
    }
}
