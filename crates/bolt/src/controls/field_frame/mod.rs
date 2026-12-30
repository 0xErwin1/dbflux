//! `FieldFrame` — the field shape around frameless editable content.

use gpui::prelude::*;
use gpui::{
    AnyElement, App, Div, ElementId, FocusHandle, ParentElement, StyleRefinement, Styled, Window,
    div,
};
use gpui_component::ActiveTheme;

use super::input::{Notice, Ring, field_shape, frame_border, ring_of};
use crate::primitives::ChamferRing;
use crate::tokens::{Fields, Spacing};

/// The frame of a field whose content draws none of its own: a
/// `gpui_component` `Input`, `Textarea`, `Editor` or picker with
/// `appearance(false)`. It paints what a framed
/// [`Input`](super::Input) paints: the cut-6 ground fill, a 1 px line and,
/// while the content holds keyboard focus, the inset tint ring.
///
/// It is a relative `div`: chain layout and sizing on it and add content with
/// `.child()`, which sits above the frame. Do not set `.bg()` on it, and put
/// element ids and listeners on a container around it.
///
/// ```ignore
/// FieldFrame::area()
///     .focus_within(&state.read(cx).focus_handle(cx))
///     .h(px(320.0))
///     .child(Textarea::new(&state).appearance(false))
/// ```
#[derive(IntoElement)]
pub struct FieldFrame {
    base: Div,
    focus: Option<FocusHandle>,
    focused: bool,
    select: bool,
    hover_id: Option<ElementId>,
    error: bool,
    ringed_errors: bool,
    disabled: bool,
    children: Vec<AnyElement>,
}

impl FieldFrame {
    /// A frame with no layout of its own beyond being relative.
    pub fn new() -> Self {
        Self {
            base: div().relative(),
            focus: None,
            focused: false,
            select: false,
            hover_id: None,
            error: false,
            ringed_errors: false,
            disabled: false,
            children: Vec::new(),
        }
    }

    /// A single-line field row with the metrics of a framed
    /// [`Input`](super::Input), for a row that adds icons or keycaps.
    pub fn row() -> Self {
        Self::new()
            .flex()
            .items_center()
            .gap(Fields::GAP)
            .h(Fields::HEIGHT)
            .px(Fields::PADDING_X)
            .text_size(Fields::TEXT)
    }

    /// A multi-line area: a column the content fills. Its padding keeps
    /// content with a fill of its own, such as an editor's line numbers, off
    /// the line and the cut corners; a caller may widen it, not remove it.
    pub fn area() -> Self {
        Self::new().flex().flex_col().p(Spacing::XS)
    }

    /// Rings the frame while keyboard focus is on `focus` or inside it.
    pub fn focus_within(mut self, focus: &FocusHandle) -> Self {
        self.focus = Some(focus.clone());
        self
    }

    /// Rings the frame as focused, for a host that tracks focus itself.
    pub fn focused(mut self, focused: bool) -> Self {
        self.focused = focused;
        self
    }

    /// Fills the frame like a select field, for a date or select trigger.
    pub fn select(mut self) -> Self {
        self.select = true;
        self
    }

    /// Shows the hover fill of a select field, tracked under `id`.
    pub fn hoverable(mut self, id: impl Into<ElementId>) -> Self {
        self.hover_id = Some(id.into());
        self
    }

    /// Draws the line in the danger color.
    pub fn error(mut self, error: bool) -> Self {
        self.error = error;
        self
    }

    /// Draws an error as a ring along the whole outline, over the focus.
    pub fn ringed_errors(mut self) -> Self {
        self.ringed_errors = true;
        self
    }

    /// Fades the frame and drops the focus ring.
    pub fn disabled(mut self, disabled: bool) -> Self {
        self.disabled = disabled;
        self
    }
}

impl Default for FieldFrame {
    fn default() -> Self {
        Self::new()
    }
}

impl Styled for FieldFrame {
    fn style(&mut self) -> &mut StyleRefinement {
        self.base.style()
    }
}

impl ParentElement for FieldFrame {
    fn extend(&mut self, elements: impl IntoIterator<Item = AnyElement>) {
        self.children.extend(elements);
    }
}

impl RenderOnce for FieldFrame {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let focused = self.focused
            || self
                .focus
                .is_some_and(|focus| focus.contains_focused(window, cx));
        let tone = self.error.then_some(Notice::Danger);
        let ring = ring_of(focused, self.disabled, self.ringed_errors, tone);
        let theme = cx.theme();
        let fill = if self.select {
            theme.secondary
        } else {
            theme.background
        };

        let mut shape = field_shape(
            fill,
            frame_border(tone, cx),
            ring == Some(Ring::Focus),
            self.disabled,
            cx,
        );
        if ring == Some(Ring::Danger) {
            shape = shape.ring(ChamferRing::outline(theme.danger));
        }
        if let Some(id) = self.hover_id {
            shape = shape.fill_hover(theme.secondary_hover).interactive(id);
        }

        self.base.child(shape).children(self.children)
    }
}

#[cfg(test)]
mod tests;
