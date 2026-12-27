//! The "?": hover never moves the focus, a click or Enter pins it, the same,
//! Escape or a click elsewhere closes it, and it never toggles the row it sits
//! in.

use std::cell::Cell;
use std::rc::Rc;

use gpui::prelude::*;
use gpui::{
    Context, Entity, FocusHandle, IntoElement, Modifiers, Render, TestAppContext,
    VisualTestContext, Window, div, point, px,
};

use super::Help;
use crate::composites::popover::tests::{advance, click, install_test_theme, open as open_form};
use crate::composites::popover::{HOVER_DELAY, HOVER_GRACE, PopoverState};

struct Screen {
    help: Entity<PopoverState>,
    field: FocusHandle,
    toggles: Rc<Cell<usize>>,
}

impl Render for Screen {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .size_full()
            .flex()
            .flex_col()
            .child(
                div()
                    .id("field")
                    .track_focus(&self.field)
                    .w(px(100.0))
                    .h(px(20.0)),
            )
            .child(
                div()
                    .id("row")
                    .flex()
                    .w(px(200.0))
                    .on_click(cx.listener(|this, _, _, _| this.toggles.set(this.toggles.get() + 1)))
                    .child(Help::new(
                        "help",
                        self.help.clone(),
                        gpui_component::IconName::Info,
                        "Help: this row",
                        "One short sentence.",
                    )),
            )
    }
}

struct Rig {
    help: Entity<PopoverState>,
    field: FocusHandle,
    toggles: Rc<Cell<usize>>,
}

fn open(cx: &mut TestAppContext) -> (Rig, &mut VisualTestContext) {
    install_test_theme(cx);

    let (view, window) = cx.add_window_view(|_window, cx| Screen {
        help: cx.new(PopoverState::help),
        field: cx.focus_handle(),
        toggles: Rc::default(),
    });
    let rig = window.update(|window, cx| {
        let screen = view.read(cx);
        let rig = Rig {
            help: screen.help.clone(),
            field: screen.field.clone(),
            toggles: screen.toggles.clone(),
        };
        rig.field.focus(window, cx);
        rig
    });
    window.run_until_parked();

    (rig, window)
}

fn state(rig: &Rig, window: &mut VisualTestContext) -> (bool, bool) {
    window.update(|_, cx| {
        let help = rig.help.read(cx);
        (help.is_open(), help.is_pinned())
    })
}

fn field_focused(rig: &Rig, window: &mut VisualTestContext) -> bool {
    window.update(|window, _| rig.field.is_focused(window))
}

fn over_trigger(window: &mut VisualTestContext) -> gpui::Point<gpui::Pixels> {
    window
        .debug_bounds("help")
        .expect("the trigger is drawn")
        .center()
}

fn hover(window: &mut VisualTestContext) {
    let position = over_trigger(window);
    window.simulate_mouse_move(position, None, Modifiers::default());
    advance(window, HOVER_DELAY);
}

fn leave(window: &mut VisualTestContext) {
    window.simulate_mouse_move(point(px(700.0), px(500.0)), None, Modifiers::default());
    advance(window, HOVER_GRACE);
}

/// A keyboard activation is a key down and its key up.
fn press_enter(window: &mut VisualTestContext) {
    let keystroke = gpui::Keystroke::parse("enter").expect("keystroke");
    window.simulate_event(gpui::KeyDownEvent {
        keystroke: keystroke.clone(),
        is_held: false,
        prefer_character_input: false,
    });
    window.simulate_event(gpui::KeyUpEvent { keystroke });
    window.run_until_parked();
}

#[gpui::test]
fn hover_opens_and_closes_it_without_moving_the_focus(cx: &mut TestAppContext) {
    let (rig, window) = open(cx);

    hover(window);
    assert_eq!(state(&rig, window), (true, false), "open and not pinned");
    assert!(window.debug_bounds("help-help-body").is_some());
    assert!(field_focused(&rig, window), "the field keeps the keyboard");

    leave(window);
    assert_eq!(state(&rig, window), (false, false));
    assert!(field_focused(&rig, window));
}

#[gpui::test]
fn a_click_pins_it_and_a_second_click_closes_it(cx: &mut TestAppContext) {
    let (rig, window) = open(cx);

    hover(window);
    let position = over_trigger(window);
    click(window, position);
    assert_eq!(state(&rig, window), (true, true), "the click pinned it");

    leave(window);
    assert_eq!(state(&rig, window), (true, true), "pinned stays open");

    let position = over_trigger(window);
    click(window, position);
    assert_eq!(state(&rig, window), (false, false), "the same closes it");
    assert!(field_focused(&rig, window), "the focus is given back");

    advance(window, HOVER_DELAY * 2);
    assert_eq!(state(&rig, window), (false, false), "it does not reopen");
}

#[gpui::test]
fn escape_closes_a_pinned_one(cx: &mut TestAppContext) {
    let (rig, window) = open(cx);

    let position = over_trigger(window);
    click(window, position);
    assert_eq!(state(&rig, window), (true, true));

    window.simulate_keystrokes("escape");
    window.run_until_parked();

    assert_eq!(state(&rig, window), (false, false));
    assert!(field_focused(&rig, window));
}

#[gpui::test]
fn a_click_elsewhere_closes_a_pinned_one(cx: &mut TestAppContext) {
    let (rig, window) = open(cx);

    let position = over_trigger(window);
    click(window, position);
    click(window, point(px(700.0), px(500.0)));

    assert_eq!(state(&rig, window), (false, false));
}

#[gpui::test]
fn enter_pins_it_and_enter_closes_it(cx: &mut TestAppContext) {
    let (rig, window) = open(cx);

    window.update(|window, cx| window.focus_next(cx));
    window.run_until_parked();
    press_enter(window);
    assert_eq!(state(&rig, window), (true, true));

    press_enter(window);
    assert_eq!(state(&rig, window), (false, false));
}

#[gpui::test]
fn it_does_not_toggle_the_row_it_sits_in(cx: &mut TestAppContext) {
    let (rig, window) = open(cx);

    let position = over_trigger(window);
    click(window, position);
    let position = over_trigger(window);
    click(window, position);

    assert_eq!(rig.toggles.get(), 0);
}

#[gpui::test]
fn it_has_an_accessible_name(cx: &mut TestAppContext) {
    let (_rig, window) = open(cx);

    let capture = crate::accessibility::FrameCapture::observe(window);
    let frame = capture.frame(window);

    assert_eq!(
        crate::accessibility::accessible_name(&frame, "help").as_deref(),
        Some("Help: this row")
    );
}

/// The popovers that did not ask for it keep opening with the focus.
#[gpui::test]
fn a_popover_that_hovers_still_takes_the_focus(cx: &mut TestAppContext) {
    let (harness, window) = open_form(cx);

    window.update(|window, cx| harness.trigger.focus(window, cx));
    harness.state.update_in(window, |state, window, cx| {
        state.hover_anchor(true, window, cx)
    });
    advance(window, HOVER_DELAY);

    assert!(window.update(|window, _| harness.field.is_focused(window)));
}
