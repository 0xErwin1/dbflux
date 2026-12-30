use gpui::prelude::*;
use gpui::{
    Context, Entity, Focusable as _, Modifiers, TestAppContext, VisualTestContext, Window, div, px,
};
use gpui_component::input::{Input as GpuiInput, InputState};

use super::FieldFrame;
use crate::primitives::FOCUS_RING_SELECTOR;
use crate::tokens::{Borders, ChamferCut};

/// Two framed bare inputs, the second optionally holding a ringed error.
struct Frames {
    first: Entity<InputState>,
    second: Entity<InputState>,
    second_error: bool,
}

impl Render for Frames {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let framed = |name: &'static str, state: &Entity<InputState>, error: bool| {
            div()
                .debug_selector(move || format!("{name}-frame"))
                .w(px(300.0))
                .child(
                    FieldFrame::area()
                        .focus_within(&state.read(cx).focus_handle(cx))
                        .error(error)
                        .ringed_errors()
                        .child(
                            div()
                                .debug_selector(move || format!("{name}-content"))
                                .child(GpuiInput::new(state).appearance(false)),
                        ),
                )
        };

        div()
            .size_full()
            .flex()
            .flex_col()
            .child(framed("first", &self.first, false))
            .child(framed("second", &self.second, self.second_error))
    }
}

fn open(second_error: bool, cx: &mut TestAppContext) -> (Entity<Frames>, &mut VisualTestContext) {
    cx.update(gpui_component::init);
    cx.update(|cx| {
        crate::theme::install(
            crate::brand::Brand::neutral(),
            crate::palette::PaletteMode::Dark,
            crate::density::Density::Default,
            cx,
        );
    });

    let slot = std::rc::Rc::new(std::cell::RefCell::new(None));
    let (_, visual) = cx.add_window_view({
        let slot = slot.clone();
        move |window, cx| {
            let first = cx.new(|cx| InputState::new(window, cx));
            let second = cx.new(|cx| InputState::new(window, cx));
            let frames = cx.new(|_| Frames {
                first,
                second,
                second_error,
            });
            slot.replace(Some(frames.clone()));
            gpui_component::Root::new(frames, window, cx)
        }
    });
    visual.run_until_parked();

    let frames = slot.borrow().clone().expect("the frames are built");
    (frames, visual)
}

fn settle(visual: &mut VisualTestContext) {
    visual.update(|window, _| window.refresh());
    visual.run_until_parked();
}

fn click_first(visual: &mut VisualTestContext) {
    let first = visual
        .debug_bounds("first-content")
        .expect("the first field is laid out")
        .center();
    visual.simulate_click(first, Modifiers::default());
    settle(visual);
}

#[gpui::test]
fn a_frame_rings_after_tab_but_not_after_a_click(cx: &mut TestAppContext) {
    let (_frames, visual) = open(false, cx);

    click_first(visual);
    assert!(
        visual.debug_bounds(FOCUS_RING_SELECTOR).is_none(),
        "a clicked field shows no ring"
    );

    visual.simulate_keystrokes("tab");
    settle(visual);
    let ring = visual
        .debug_bounds(FOCUS_RING_SELECTOR)
        .expect("a field reached with Tab shows its ring");
    let second = visual
        .debug_bounds("second-frame")
        .expect("the second frame is laid out");
    assert!(second.contains(&ring.center()), "the focused frame rings");
}

#[gpui::test]
fn a_ringed_error_replaces_the_focus_ring(cx: &mut TestAppContext) {
    let (frames, visual) = open(true, cx);

    click_first(visual);
    visual.simulate_keystrokes("tab");
    settle(visual);

    let second_focused = visual.update(|window, cx| {
        let state = frames.read(cx).second.clone();
        state.read(cx).focus_handle(cx).is_focused(window)
    });
    assert!(second_focused, "Tab moves to the field with the error");
    assert!(
        visual.debug_bounds(FOCUS_RING_SELECTOR).is_none(),
        "the danger outline is drawn instead of the focus ring"
    );
}

#[gpui::test]
fn an_area_keeps_its_content_off_the_line_and_the_cuts(cx: &mut TestAppContext) {
    let (_frames, visual) = open(false, cx);
    let reach = ChamferCut::CONTROL + Borders::THIN;

    let frame = visual.debug_bounds("first-frame").expect("frame laid out");
    let content = visual
        .debug_bounds("first-content")
        .expect("content laid out");

    // The cut is the line where the distances to both sides add up to it.
    let top_left = content.origin - frame.origin;
    let bottom_right = frame.bottom_right() - content.bottom_right();
    assert!(top_left.x + top_left.y >= reach, "{top_left:?}");
    assert!(bottom_right.x + bottom_right.y >= reach, "{bottom_right:?}");
}
