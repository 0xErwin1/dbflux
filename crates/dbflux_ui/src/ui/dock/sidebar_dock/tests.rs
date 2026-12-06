use super::SidebarDock;
use bolt::tokens::Motion;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_sidebar::Sidebar;
use gpui::{AppContext as _, Entity, Pixels, TestAppContext, VisualTestContext, px};
use std::time::Duration;

fn new_dock(cx: &mut TestAppContext) -> (Entity<SidebarDock>, &mut VisualTestContext) {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(dbflux_ui_base::keymap::init_keymap);

    let app_state: Entity<AppStateEntity> = cx.update(|cx| {
        cx.new(|_| {
            let runtime =
                dbflux_storage::bootstrap::StorageRuntime::in_memory().expect("in-memory storage");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });

    let holder: std::rc::Rc<std::cell::RefCell<Option<Entity<SidebarDock>>>> = Default::default();
    let dock_ref = holder.clone();
    let (_, window) = cx.add_window_view(|window, cx| {
        let sidebar = cx.new(|cx| Sidebar::new(app_state.clone(), window, cx));
        let dock = cx.new(|cx| SidebarDock::new(sidebar, cx));
        dock_ref.replace(Some(dock.clone()));
        gpui_component::Root::new(dock, window, cx)
    });
    let dock = holder.borrow().clone().expect("the dock was created");
    (dock, window)
}

fn rendered(window: &mut VisualTestContext, dock: &Entity<SidebarDock>) -> Pixels {
    window.update(|_, cx| {
        let now = cx.background_executor().now();
        dock.read(cx).rendered_width(now)
    })
}

fn open_width(window: &mut VisualTestContext, dock: &Entity<SidebarDock>) -> Pixels {
    window.update(|_, cx| dock.read(cx).width)
}

fn toggle(window: &mut VisualTestContext, dock: &Entity<SidebarDock>) {
    window.update(|_, cx| dock.update(cx, |dock, cx| dock.toggle(cx)));
}

fn advance(window: &mut VisualTestContext, duration: Duration) {
    window.update(|_, cx| cx.background_executor().advance_clock(duration));
}

#[gpui::test]
fn collapse_then_expand_mid_slide_continues_from_the_reached_width(cx: &mut TestAppContext) {
    let (dock, window) = new_dock(cx);
    let full = open_width(window, &dock);
    assert_eq!(rendered(window, &dock), full);

    toggle(window, &dock);
    advance(window, Motion::SLIDE / 4);
    let reached = rendered(window, &dock);
    assert!(
        reached > px(0.0) && reached < full,
        "mid-collapse width {reached:?} is between closed and open"
    );

    toggle(window, &dock);
    assert_eq!(rendered(window, &dock), reached, "no jump on reversal");

    advance(window, Motion::SLIDE);
    assert_eq!(rendered(window, &dock), full);
}

#[gpui::test]
fn the_dock_reaches_zero_after_a_collapse_and_full_width_after_an_expand(cx: &mut TestAppContext) {
    let (dock, window) = new_dock(cx);
    let full = open_width(window, &dock);

    toggle(window, &dock);
    advance(window, Motion::SLIDE);
    assert_eq!(rendered(window, &dock), px(0.0));

    toggle(window, &dock);
    advance(window, Motion::SLIDE);
    assert_eq!(rendered(window, &dock), full);
}

#[gpui::test]
fn dismissing_a_transient_reveal_mid_slide_reverses_from_the_reached_width(
    cx: &mut TestAppContext,
) {
    let (dock, window) = new_dock(cx);
    let full = open_width(window, &dock);

    toggle(window, &dock);
    advance(window, Motion::SLIDE);
    window.update(|_, cx| dock.update(cx, |dock, cx| dock.reveal_transiently(cx)));
    advance(window, Motion::SLIDE / 4);
    let reached = rendered(window, &dock);
    assert!(reached > px(0.0) && reached < full);

    window.update(|_, cx| dock.update(cx, |dock, cx| dock.dismiss_transient(cx)));
    assert_eq!(rendered(window, &dock), reached);
    advance(window, Motion::SLIDE);
    assert_eq!(rendered(window, &dock), px(0.0));
}

#[gpui::test]
fn reduced_motion_changes_the_width_at_once(cx: &mut TestAppContext) {
    cx.update(|cx| cx.set_reduce_motion(true));
    let (dock, window) = new_dock(cx);
    let full = open_width(window, &dock);

    toggle(window, &dock);
    assert_eq!(rendered(window, &dock), px(0.0));

    toggle(window, &dock);
    assert_eq!(rendered(window, &dock), full);
}

#[gpui::test]
fn turning_on_reduced_motion_mid_slide_settles_the_dock(cx: &mut TestAppContext) {
    let (dock, window) = new_dock(cx);

    toggle(window, &dock);
    advance(window, Motion::SLIDE / 4);
    assert!(
        rendered(window, &dock) > px(0.0),
        "the collapse is mid-flight"
    );

    window.update(|_, cx| cx.set_reduce_motion(true));
    window.run_until_parked();

    assert_eq!(
        rendered(window, &dock),
        px(0.0),
        "the dock settles where it was heading"
    );
}

#[gpui::test]
fn a_slide_never_changes_the_persisted_width(cx: &mut TestAppContext) {
    let (dock, window) = new_dock(cx);
    let full = open_width(window, &dock);

    toggle(window, &dock);
    advance(window, Motion::SLIDE / 3);
    window.update(|_, cx| {
        let dock = dock.read(cx);
        assert_eq!(dock.width, full);
        assert_eq!(dock.last_expanded_width, full);
        assert_eq!(dock.expanded_width(), full);
        assert_eq!(
            dock.current_width(),
            px(0.0),
            "the logical width is the target"
        );
    });

    toggle(window, &dock);
    advance(window, Motion::SLIDE);
    window.update(|_, cx| {
        let dock = dock.read(cx);
        assert_eq!(dock.width, full);
        assert_eq!(dock.last_expanded_width, full);
        assert_eq!(dock.current_width(), full);
    });
}
