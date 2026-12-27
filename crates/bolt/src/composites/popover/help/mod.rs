//! The "?": a ghost icon button that opens a popover with a short text.

use gpui::prelude::*;
use gpui::{App, ElementId, Entity, SharedString, Window, canvas, div};

use super::{Popover, PopoverState, answer_escape};
use crate::controls::Button;
use crate::icon::IconSource;
use crate::primitives::Text;

/// Help on demand. Hover opens and closes it by itself; a click or Enter pins
/// it open, and the same, Escape or a click elsewhere closes it.
///
/// The host owns the state, made with [`PopoverState::help`], so that a screen
/// with a keyboard cursor of its own can pin it.
#[derive(IntoElement)]
pub struct Help {
    id: ElementId,
    state: Entity<PopoverState>,
    icon: IconSource,
    label: SharedString,
    text: SharedString,
    focused: bool,
}

impl Help {
    /// `label` names the button and the dialog for assistive technology.
    pub fn new(
        id: impl Into<ElementId>,
        state: Entity<PopoverState>,
        icon: impl Into<IconSource>,
        label: impl Into<SharedString>,
        text: impl Into<SharedString>,
    ) -> Self {
        Self {
            id: id.into(),
            state,
            icon: icon.into(),
            label: label.into(),
            text: text.into(),
            focused: false,
        }
    }

    /// Shows the focus ring for a caller that tracks keyboard focus itself.
    pub fn focused(mut self, focused: bool) -> Self {
        self.focused = focused;
        self
    }
}

impl RenderOnce for Help {
    fn render(self, window: &mut Window, cx: &mut App) -> impl IntoElement {
        let popover_id = SharedString::from(format!("{}-help", self.id));
        let hover_id = SharedString::from(format!("{}-hover", self.id));
        let state = self.state.clone();

        let focus = state.read(cx).initial_focus();
        let open = state.read(cx).is_open();

        let trigger = Button::new(self.id.clone(), "")
            .ghost()
            .inline()
            .icon(self.icon)
            .icon_only()
            .aria_label(self.label.clone())
            .focused(self.focused)
            .when_some(focus.as_ref(), Button::focus_handle)
            .on_click({
                let state = state.clone();
                move |_, window, cx| {
                    cx.stop_propagation();
                    state.update(cx, |state, cx| state.toggle_pinned(window, cx));
                }
            });

        // While open, Escape on the focused button closes the surface.
        let mut row = div()
            .id(SharedString::from(format!("{}-escape", self.id)))
            .flex()
            .flex_shrink_0();
        if open {
            row = answer_escape(row, state.downgrade(), cx);
            take_escape(
                SharedString::from(format!("{}-intercept", self.id)),
                &state,
                window,
                cx,
            );
        }

        row.child(
            div()
                .id(hover_id)
                .relative()
                .on_hover({
                    let state = state.clone();
                    move |over, window, cx| {
                        state.update(cx, |state, cx| state.hover_anchor(*over, window, cx));
                    }
                })
                .child(
                    canvas(
                        {
                            let state = state.clone();
                            move |bounds, _, cx| {
                                state.update(cx, |state, _| state.set_anchor(Some(bounds)));
                            }
                        },
                        |_, _, _, _| {},
                    )
                    .absolute()
                    .size_full(),
                )
                .child(trigger),
        )
        .child(
            Popover::new(popover_id, self.state)
                .outlined()
                .aria_label(self.label)
                .body(Text::body(self.text)),
        )
    }
}

/// Takes Escape for the open "?" wherever the focus is, before the key reaches
/// the bindings of whatever holds it: a "?" opened by hover holds no focus, and
/// its Escape is not the dialog's. The subscription lives while the "?" is drawn
/// open.
fn take_escape(id: SharedString, state: &Entity<PopoverState>, window: &mut Window, cx: &mut App) {
    let state = state.downgrade();

    window.use_keyed_state(id, cx, move |window, cx| {
        let window = window.window_handle();

        cx.intercept_keystrokes(move |event, current, cx| {
            let keystroke = &event.keystroke;
            if keystroke.key != "escape"
                || keystroke.modifiers.modified()
                || current.window_handle() != window
            {
                return;
            }

            if let Some(state) = state.upgrade()
                && state.read(cx).is_open()
            {
                state.update(cx, |state, cx| state.close(current, cx));
                cx.stop_propagation();
            }
        })
    });
}

#[cfg(test)]
mod tests;
