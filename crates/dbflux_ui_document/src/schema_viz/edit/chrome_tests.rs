//! The diagram's tab title, the inspector's names and the Find table picker.

use dbflux_app::keymap::Command;
use dbflux_core::MutationPolicy;
use gpui::TestAppContext;

use super::tests::{FULL, customers, harness, orders};

#[gpui::test]
fn the_tab_title_names_the_connection(cx: &mut TestAppContext) {
    let harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );

    let title = harness.window.update(|_, cx| {
        let document = harness.document.read(cx);
        document.title(cx)
    });

    // The fixture's connection is named "fake" and the diagram is of "main".
    assert_eq!(title, "fake \u{b7} main \u{b7} schema");
}

fn in_schemas(
    mut tables: Vec<dbflux_core::TableInfo>,
    schemas: &[&str],
) -> Vec<dbflux_core::TableInfo> {
    for (table, schema) in tables.iter_mut().zip(schemas.iter().cycle()) {
        table.schema = Some((*schema).to_owned());
    }
    tables
}

#[gpui::test]
fn the_rail_title_drops_the_only_schema_and_keeps_it_across_schemas(cx: &mut TestAppContext) {
    let mut single = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        in_schemas(vec![customers(), orders()], &["main"]),
    );
    single.enter_edit();
    single.select(1);
    single.with(|document, _, cx| {
        document.open_schema_inspector(petgraph::graph::NodeIndex::new(1), cx)
    });
    assert_eq!(
        single.read(|document| document.schema_inspector_title.clone()),
        Some("orders".into()),
        "a diagram of one schema does not name it on every table"
    );
}

#[gpui::test]
fn the_rail_title_names_the_schema_when_the_diagram_has_several(cx: &mut TestAppContext) {
    let mut several = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        in_schemas(vec![customers(), orders()], &["main", "archive"]),
    );
    several.enter_edit();
    several.select(1);
    several.with(|document, _, cx| {
        document.open_schema_inspector(petgraph::graph::NodeIndex::new(1), cx)
    });
    assert_eq!(
        several.read(|document| document.schema_inspector_title.clone()),
        Some("archive.orders".into())
    );
}

#[gpui::test]
fn the_view_inspector_drops_the_only_schema_too(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        in_schemas(vec![customers(), orders()], &["main"]),
    );
    harness.with(|document, _, cx| {
        document.open_schema_inspector(petgraph::graph::NodeIndex::new(1), cx)
    });
    assert_eq!(
        harness.read(|document| document.schema_inspector_title.clone()),
        Some("orders".into())
    );
}

fn open_picker(
    harness: &mut super::tests::Harness<'_>,
) -> gpui::Entity<super::super::find::TablePicker> {
    harness.window.simulate_keystrokes("/");
    harness.window.run_until_parked();
    harness
        .read(|document| document.table_picker())
        .expect("/ opens the Find table picker")
}

fn type_in(
    harness: &mut super::tests::Harness<'_>,
    _picker: &gpui::Entity<super::super::find::TablePicker>,
    query: &str,
) {
    let keys: Vec<String> = query.chars().map(|letter| letter.to_string()).collect();
    harness.window.simulate_keystrokes(&keys.join(" "));
    harness.window.run_until_parked();
}

fn listed(
    harness: &mut super::tests::Harness<'_>,
    picker: &gpui::Entity<super::super::find::TablePicker>,
) -> Vec<String> {
    harness.window.update(|_, cx| picker.read(cx).listed())
}

#[gpui::test]
fn slash_opens_find_table_in_view_and_edit_and_lists_every_table(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    let picker = open_picker(&mut harness);
    assert_eq!(listed(&mut harness, &picker), ["customers", "orders"]);
    harness.window.simulate_keystrokes("escape");
    harness.window.run_until_parked();
    assert!(harness.read(|document| document.table_picker().is_none()));

    harness.enter_edit();
    let picker = open_picker(&mut harness);
    assert_eq!(listed(&mut harness, &picker).len(), 2, "also in Edit mode");
}

#[gpui::test]
fn the_find_table_picker_is_drawn_inside_the_window(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    let _picker = open_picker(&mut harness);

    let window_size = harness.window.update(|window, _| window.viewport_size());
    let backdrop = harness
        .window
        .debug_bounds("schema-find-popover")
        .expect("the picker is drawn");
    let search = harness
        .window
        .debug_bounds("schema-find-search")
        .expect("the search field is drawn");

    assert!(
        backdrop.top() >= gpui::px(0.0) && backdrop.bottom() <= window_size.height,
        "the picker overlay stays inside the window: {backdrop:?} in {window_size:?}"
    );
    assert!(
        search.bottom() <= window_size.height && search.top() >= gpui::px(0.0),
        "the search field is visible: {search:?} in {window_size:?}"
    );
}

#[gpui::test]
fn the_find_table_picker_is_a_compact_popover_at_the_top_left_of_the_canvas(
    cx: &mut TestAppContext,
) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    let _picker = open_picker(&mut harness);

    let popover = harness
        .window
        .debug_bounds("schema-find-popover")
        .expect("the picker is drawn");
    let canvas = harness
        .window
        .debug_bounds("schema-viz-viewport")
        .expect("the canvas is drawn");

    // 07 draws it ~245 px wide with its top-left corner just inside the canvas.
    assert!(
        popover.left() - canvas.left() <= dbflux_components::tokens::Spacing::XL
            && popover.top() - canvas.top() <= dbflux_components::tokens::Spacing::XL,
        "07: the popover sits at the top-left of the canvas: {popover:?} in {canvas:?}"
    );
    assert!(
        popover.size.width <= gpui::px(320.0),
        "07: a compact popover, not a dialog: {popover:?}"
    );
    assert!(
        canvas.contains(&popover.origin) && canvas.contains(&popover.bottom_right()),
        "and inside the canvas: {popover:?} in {canvas:?}"
    );
}

#[gpui::test]
fn typing_filters_and_enter_selects_and_centers_the_table(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.with(|document, _, _| document.zoom = 0.4);
    let picker = open_picker(&mut harness);

    type_in(&mut harness, &picker, "ord");
    assert_eq!(listed(&mut harness, &picker), ["orders"]);

    harness.window.simulate_keystrokes("enter");
    harness.window.run_until_parked();

    assert!(
        harness.read(|document| document.table_picker().is_none()),
        "the picker closes"
    );
    assert_eq!(
        harness.read(|document| document.selected_table().map(|table| table.name)),
        Some("orders".to_owned())
    );
    assert_eq!(
        harness.read(|document| document.zoom),
        1.0,
        "a diagram zoomed out to titles zooms to the table"
    );
    let centered = harness.read(|document| {
        let node = document.selected_node.expect("selected");
        let (x, y, width, _) = document.node_rect(node).expect("laid out");
        let zoom = document.zoom;
        let pan = document.pan_offset;
        let center_x = f32::from(pan.x) + (x + width / 2.0) * zoom;
        let header_y =
            f32::from(pan.y) + (y + dbflux_schema_viz::layout::NODE_HEADER_PX / 2.0) * zoom;
        (center_x, header_y)
    });
    let (width, height) = harness.read(|document| {
        (
            f32::from(document.viewport_size.width),
            f32::from(document.viewport_size.height),
        )
    });
    assert!(width > 0.0 && height > 0.0, "the viewport was measured");
    assert!(
        (centered.0 - width / 2.0).abs() < 1.0,
        "centered horizontally: {centered:?} in {width}x{height}"
    );
    assert!(
        (centered.1 - height / 2.0).abs() < 1.0,
        "centered on the header: {centered:?} in {width}x{height}"
    );
}

#[gpui::test]
fn find_table_in_edit_opens_the_inspector_of_the_found_table(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.enter_edit();
    harness.with(|document, _, _| document.mark_inspector_closed());
    assert_eq!(
        harness.read(|document| document.schema_inspector_title.clone()),
        None,
        "no inspector is open"
    );
    let picker = open_picker(&mut harness);
    type_in(&mut harness, &picker, "ord");
    harness.window.simulate_keystrokes("enter");
    harness.window.run_until_parked();

    assert_eq!(
        harness.read(|document| document.schema_inspector_title.clone()),
        Some("orders".into()),
        "the inspector of the found table is open"
    );
}

#[gpui::test]
fn find_table_in_view_leaves_a_closed_inspector_closed(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    let picker = open_picker(&mut harness);
    type_in(&mut harness, &picker, "ord");
    harness.window.simulate_keystrokes("enter");
    harness.window.run_until_parked();

    assert_eq!(
        harness.read(|document| document.schema_inspector_title.clone()),
        None,
        "the View inspector only follows the selection when it is open"
    );
    assert_eq!(
        harness.read(|document| document.selected_table().map(|table| table.name)),
        Some("orders".to_owned())
    );
}

#[gpui::test]
fn escape_closes_find_table_and_changes_nothing(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    harness.select(0);
    let picker = open_picker(&mut harness);
    type_in(&mut harness, &picker, "ord");

    harness.window.simulate_keystrokes("escape");
    harness.window.run_until_parked();

    assert!(harness.read(|document| document.table_picker().is_none()));
    assert_eq!(
        harness.read(|document| document.selected_table().map(|table| table.name)),
        Some("customers".to_owned()),
        "the selection is untouched"
    );
}

#[gpui::test]
fn find_table_has_no_effect_before_the_diagram_loaded(cx: &mut TestAppContext) {
    let mut harness = harness(cx, MutationPolicy::Allowed, FULL, vec![customers()]);
    harness.with(|document, _, _| document.load_status = crate::schema_viz::LoadStatus::Loading);

    let handled = harness.with(|document, window, cx| {
        document.dispatch_command(Command::SchemaFindTable, window, cx)
    });
    assert!(!handled);
    assert!(harness.read(|document| document.table_picker().is_none()));
}

#[gpui::test]
fn the_picker_rows_are_covered_by_the_keyboard(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SCHEMA_TABLE_FINDER;
    use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    open_picker(&mut harness);
    let capture = FrameCapture::observe(harness.window);
    let frame = capture.frame(harness.window);

    let menu: Vec<&str> =
        crate::schema_viz::context_menu::SchemaVizContextMenuState::build_main_actions(
            true,
            crate::schema_viz::context_menu::ViewToggles {
                show_types: true,
                show_indexes: false,
            },
        )
        .iter()
        .filter_map(|action| action.coverage_id())
        .collect();
    let checked = Coverage::new(SCHEMA_TABLE_FINDER)
        .with_surface(dbflux_ui_base::keyboard_coverage::MODAL_CHROME)
        .with_surface(crate::keyboard_coverage::SCHEMA_DESIGNER)
        .with_menu_entries(menu.iter().copied())
        .assert_covered(&frame);
    assert!(
        checked.iter().any(|id| id.starts_with("schema-find-row")),
        "{checked:?}"
    );
}

#[gpui::test]
fn the_arrows_move_the_highlight_and_enter_chooses_it(cx: &mut TestAppContext) {
    let mut harness = harness(
        cx,
        MutationPolicy::Allowed,
        FULL,
        vec![customers(), orders()],
    );
    let picker = open_picker(&mut harness);
    let highlighted = |harness: &mut super::tests::Harness<'_>| {
        harness.window.update(|_, cx| picker.read(cx).highlighted())
    };
    assert_eq!(highlighted(&mut harness).as_deref(), Some("customers"));

    harness.window.simulate_keystrokes("down");
    assert_eq!(highlighted(&mut harness).as_deref(), Some("orders"));
    harness.window.simulate_keystrokes("up");
    assert_eq!(highlighted(&mut harness).as_deref(), Some("customers"));

    harness.window.simulate_keystrokes("down enter");
    harness.window.run_until_parked();
    assert_eq!(
        harness.read(|document| document.selected_table().map(|table| table.name)),
        Some("orders".to_owned())
    );
}
