//! Clicking a table leaves the canvas commands working: the keyboard stays
//! with the diagram instead of an inspector the click opened.

use dbflux_core::MutationPolicy;
use gpui::{Modifiers, TestAppContext, point};

use super::tests::{FULL, customers, harness, orders};

#[gpui::test]
fn f_after_clicking_a_table_header_starts_a_foreign_key(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();
    // The keyboard was elsewhere (the sidebar, the rail) before the click.
    harness.window.update(|window, cx| window.blur(cx));
    harness.window.run_until_parked();

    let node = harness
        .window
        .debug_bounds("schema-node-1")
        .expect("the table is drawn");
    harness.window.simulate_click(
        point(
            node.left() + node.size.width / 4.0,
            node.top() + gpui::px(dbflux_schema_viz::layout::NODE_HEADER_PX / 2.0),
        ),
        Modifiers::none(),
    );
    harness.window.run_until_parked();
    assert_eq!(
        harness.read(|document| document.selected_table().map(|table| table.name)),
        Some("orders".to_owned()),
        "the click selects the table"
    );

    harness.window.simulate_keystrokes("f");
    harness.window.run_until_parked();

    assert!(
        harness.read(|document| document.edit.fk.is_some()),
        "f after a click on a node header starts a foreign key"
    );
}

#[gpui::test]
fn f_after_clicking_the_table_whose_inspector_has_the_keyboard_reaches_the_canvas(
    cx: &mut TestAppContext,
) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();
    harness.select(1);
    harness.with(|document, _, cx| document.focus_inspector(cx));
    harness.window.run_until_parked();

    let node = harness
        .window
        .debug_bounds("schema-node-1")
        .expect("the table is drawn");
    harness.window.simulate_click(
        point(
            node.left() + node.size.width / 4.0,
            node.top() + gpui::px(dbflux_schema_viz::layout::NODE_HEADER_PX / 2.0),
        ),
        Modifiers::none(),
    );
    harness.window.run_until_parked();

    assert_eq!(
        harness.read(|document| document.active_context()),
        dbflux_app::keymap::ContextId::SchemaViz,
        "a click on the canvas takes the keyboard back from the inspector"
    );
    harness.window.simulate_keystrokes("f");
    harness.window.run_until_parked();
    assert!(harness.read(|document| document.edit.fk.is_some()));
}
