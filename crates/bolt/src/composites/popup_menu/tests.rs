use gpui::prelude::*;
use gpui::{Context, Entity, Modifiers, MouseButton, TestAppContext, Window, div, px};
use gpui_component::input::Copy;

use super::install_popup_menu_look;
use crate::controls::{Input, InputState};
use crate::icon::IconSource;
use crate::tokens::MenuMetrics;

struct Field(Entity<InputState>);

impl Render for Field {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .size_full()
            .child(div().w(px(200.0)).child(Input::new(&self.0).id("field")))
    }
}

#[gpui::test]
fn the_context_menu_of_an_input_draws_the_menu_rows_and_runs_from_the_keyboard(
    cx: &mut TestAppContext,
) {
    cx.update(gpui_component::init);
    cx.update(|cx| {
        crate::theme::install(
            crate::brand::Brand::neutral(),
            crate::palette::PaletteMode::Dark,
            crate::density::Density::Default,
            cx,
        );
        install_popup_menu_look(
            |action| {
                action
                    .as_any()
                    .is::<Copy>()
                    .then_some(IconSource::Named(gpui_component::IconName::Copy))
            },
            cx,
        );
    });

    let slot = std::rc::Rc::new(std::cell::RefCell::new(None));
    let (_, window) = cx.add_window_view({
        let slot = slot.clone();
        move |window, cx| {
            let input = cx.new(|cx| InputState::new(window, cx).default_value("select 1"));
            slot.replace(Some(input.clone()));
            let field = cx.new(|_| Field(input));
            gpui_component::Root::new(field, window, cx)
        }
    });
    window.run_until_parked();
    let input = slot.borrow().clone().expect("the input is built");

    let field = window.debug_bounds("field").expect("field laid out");
    window.simulate_click(field.center(), Modifiers::default());
    window.simulate_mouse_down(field.center(), MouseButton::Right, Modifiers::default());
    window.simulate_mouse_up(field.center(), MouseButton::Right, Modifiers::default());
    window.run_until_parked();

    // Cut, Copy, Paste, a separator, Select All.
    let cut = window
        .debug_bounds("popup-menu-row-0")
        .expect("the first row is a menu row");
    let select_all = window
        .debug_bounds("popup-menu-row-4")
        .expect("the row after the separator is a menu row");
    assert!(
        window.debug_bounds("popup-menu-row-3").is_none(),
        "the separator is not a row"
    );
    assert_eq!(cut.size, select_all.size);
    assert_eq!(
        cut.size.width,
        MenuMetrics::SUBMENU_WIDTH - MenuMetrics::ROW_INSET * 2.0,
        "a row fills the frame"
    );

    // Up from no selection lands on the last row; typing then replaces the
    // selected text, which needs the focus back in the field.
    window.simulate_keystrokes("up enter");
    window.run_until_parked();
    assert!(window.debug_bounds("popup-menu-row-0").is_none());

    window.simulate_input("x");
    let value = window.update(|_, cx| input.read(cx).value());
    assert_eq!(value.as_ref(), "x");
}
