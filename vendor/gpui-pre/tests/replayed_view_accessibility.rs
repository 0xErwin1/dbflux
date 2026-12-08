//! A cached view that replays its previous output keeps the accessibility nodes it recorded
//! when it last rendered. Run with
//! `cargo test --manifest-path vendor/gpui-pre/Cargo.toml --features test-support --test replayed_view_accessibility`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use accesskit::{Node, NodeId, Role};
use gpui::{
    AccessibilityFrame, AccessibleAction, AnyElement, AnyView, App, AppContext, Bounds, Context,
    DrawnFrame, Element, ElementId, Entity, FocusHandle, FrameObserver, GlobalElementId,
    InspectorElementId, InteractiveElement, IntoElement, LayoutId, ParentElement, Pixels, Render,
    StatefulInteractiveElement, StyleRefinement, Styled, TestAppContext, ViewDrawOutcome, Window,
    div, px,
};
use std::panic::Location;

#[derive(Default)]
struct Observed {
    values: Arc<AtomicUsize>,
    frame: Mutex<Option<Arc<AccessibilityFrame>>>,
    replayed: Mutex<Vec<&'static str>>,
}

impl FrameObserver for Observed {
    fn accessibility_frame(&self, frame: &Arc<AccessibilityFrame>) {
        *self.frame.lock().unwrap() = Some(frame.clone());
    }

    fn frame_drawn(&self, frame: &DrawnFrame<'_>) {
        *self.replayed.lock().unwrap() = frame
            .views()
            .iter()
            .filter(|view| view.outcome() == ViewDrawOutcome::Reused)
            .map(|view| view.type_name())
            .collect();
    }
}

impl Observed {
    fn tree(&self) -> Arc<AccessibilityFrame> {
        self.frame
            .lock()
            .unwrap()
            .clone()
            .expect("a frame was drawn")
    }

    fn replayed(&self, name: &str) -> bool {
        self.replayed
            .lock()
            .unwrap()
            .iter()
            .any(|type_name| type_name.ends_with(name))
    }

    fn node(&self, label: &str) -> Option<(NodeId, Node)> {
        self.tree()
            .tree()
            .nodes
            .iter()
            .find(|(_, node)| node.label() == Some(label))
            .map(|(id, node)| (*id, node.clone()))
    }

    fn parent_of(&self, child: NodeId) -> Option<NodeId> {
        self.tree()
            .tree()
            .nodes
            .iter()
            .find(|(_, node)| node.children().contains(&child))
            .map(|(id, _)| *id)
    }

    fn contains(&self, id: NodeId) -> bool {
        self.tree().tree().nodes.iter().any(|(node, _)| *node == id)
    }
}

struct Row {
    label: &'static str,
    values: Arc<AtomicUsize>,
}

impl Render for Row {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        let values = self.values.clone();
        div()
            .id("row")
            .role(Role::Button)
            .on_a11y_action(AccessibleAction::SetValue, move |_, _, _| {
                values.fetch_add(1, Ordering::SeqCst);
            })
            .aria_label(self.label)
            .on_click(|_, _, _| {})
            .child(self.label)
    }
}

struct Sibling;

impl Render for Sibling {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div().id("sibling").role(Role::Button).aria_label("Sibling")
    }
}

struct Host {
    row: Entity<Row>,
    sibling: Entity<Sibling>,
    show_row: bool,
}

fn cached() -> StyleRefinement {
    StyleRefinement::default().w(px(200.)).h(px(20.))
}

impl Render for Host {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .id("host")
            .role(Role::Group)
            .aria_label("Host")
            .when_row(
                self.show_row,
                AnyView::from(self.row.clone()).cached(cached()),
            )
            .child(AnyView::from(self.sibling.clone()).cached(cached()))
    }
}

trait WhenRow: ParentElement + Sized {
    fn when_row(self, show: bool, row: impl IntoElement) -> Self {
        if show { self.child(row) } else { self }
    }
}

impl<T: ParentElement> WhenRow for T {}

fn window(cx: &mut TestAppContext) -> (Entity<Host>, &mut gpui::VisualTestContext, Arc<Observed>) {
    let values = Arc::new(AtomicUsize::new(0));
    let (host, cx) = cx.add_window_view(|_, cx: &mut Context<Host>| Host {
        row: cx.new(|_| Row {
            label: "Row",
            values: values.clone(),
        }),
        sibling: cx.new(|_| Sibling),
        show_row: true,
    });
    let observed = Arc::new(Observed {
        values,
        ..Observed::default()
    });
    cx.update(|window: &mut Window, _: &mut App| {
        window.observe_frames(&observed);
        window.refresh();
    });
    cx.run_until_parked();
    (host, cx, observed)
}

fn replay_the_row(host: &Entity<Host>, cx: &mut gpui::VisualTestContext, observed: &Observed) {
    host.read_with(cx, |host, _| host.sibling.clone())
        .update(cx, |_, cx| cx.notify());
    cx.run_until_parked();
    assert!(
        observed.replayed("Row"),
        "the row view replayed from the view cache"
    );
}

#[gpui::test]
async fn a_replayed_view_keeps_its_node(cx: &mut TestAppContext) {
    let (host, cx, observed) = window(cx);
    let (row_id, row) = observed.node("Row").expect("the row has a node");
    let (host_id, _) = observed.node("Host").expect("the host has a node");
    assert_eq!(row.role(), Role::Button);
    assert!(row.supports_action(AccessibleAction::Click));
    assert_eq!(observed.parent_of(row_id), Some(host_id));

    replay_the_row(&host, cx, &observed);

    let (replayed_id, replayed) = observed
        .node("Row")
        .expect("the replayed row keeps its node");
    assert_eq!(replayed_id, row_id, "the node id is stable");
    assert_eq!(replayed.role(), Role::Button);
    assert!(replayed.supports_action(AccessibleAction::Click));
    assert_eq!(
        observed.parent_of(row_id),
        Some(host_id),
        "the parent link survives"
    );
    let (sibling_id, _) = observed.node("Sibling").expect("the sibling has a node");
    let host_children = observed
        .tree()
        .tree()
        .nodes
        .iter()
        .find(|(id, _)| *id == host_id)
        .map(|(_, node)| node.children().to_vec())
        .expect("the host node");
    assert_eq!(
        host_children,
        vec![row_id, sibling_id],
        "child order is kept"
    );
}

#[gpui::test]
async fn a_view_that_renders_again_reports_its_new_content(cx: &mut TestAppContext) {
    let (host, cx, observed) = window(cx);
    let (row_id, _) = observed.node("Row").expect("the row has a node");

    let row = host.read_with(cx, |host, _| host.row.clone());
    row.update(cx, |row, cx| {
        row.label = "Renamed";
        cx.notify();
    });
    cx.run_until_parked();

    assert!(!observed.replayed("Row"), "the notified row rendered");
    assert!(
        observed.node("Row").is_none(),
        "no node keeps the stale label"
    );
    let (renamed_id, renamed) = observed.node("Renamed").expect("the new label is reported");
    assert_eq!(renamed_id, row_id);
    assert!(renamed.supports_action(AccessibleAction::Click));
}

#[gpui::test]
async fn a_removed_view_leaves_no_node(cx: &mut TestAppContext) {
    let (host, cx, observed) = window(cx);
    let (row_id, _) = observed.node("Row").expect("the row has a node");

    host.update(cx, |host, cx| {
        host.show_row = false;
        cx.notify();
    });
    cx.run_until_parked();
    assert!(!observed.contains(row_id), "the removed row left the tree");

    replay_sibling_only(&host, cx);
    assert!(
        !observed.contains(row_id),
        "a later replay does not bring it back"
    );
    let (host_id, host_node) = observed.node("Host").expect("the host has a node");
    assert!(!host_node.children().contains(&row_id));
    let (sibling_id, _) = observed.node("Sibling").expect("the sibling has a node");
    assert_eq!(observed.parent_of(sibling_id), Some(host_id));
}

fn replay_sibling_only(host: &Entity<Host>, cx: &mut gpui::VisualTestContext) {
    host.read_with(cx, |host, _| host.sibling.clone())
        .update(cx, |_, cx| cx.notify());
    cx.run_until_parked();
}

#[gpui::test]
async fn a_replayed_view_keeps_its_action_listener(cx: &mut TestAppContext) {
    let (host, cx, observed) = window(cx);
    replay_the_row(&host, cx, &observed);
    replay_the_row(&host, cx, &observed);

    assert!(cx.update(|window, cx| window.set_observed_element_value("row", "x", cx)));
    assert_eq!(
        observed.values.load(Ordering::SeqCst),
        1,
        "the listener runs once, not once per replay"
    );
}

/// A cached row with a nested element and a second child after it.
struct NestedRow;

impl Render for NestedRow {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .id("row")
            .role(Role::Button)
            .aria_label("Row")
            .child(div().id("inner").role(Role::Button).aria_label("Inner"))
            .child(div().id("after").role(Role::Button).aria_label("After"))
    }
}

/// A cached row that holds a focus handle.
struct FocusRow {
    focus: FocusHandle,
}

impl Render for FocusRow {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .id("row")
            .role(Role::Button)
            .aria_label("Row")
            .track_focus(&self.focus)
    }
}

/// A cached view inside a cached view.
struct OuterRow {
    leaf: Entity<Leaf>,
}

impl Render for OuterRow {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div()
            .id("row")
            .role(Role::Button)
            .aria_label("Row")
            .child(AnyView::from(self.leaf.clone()).cached(cached()))
    }
}

struct Leaf;

impl Render for Leaf {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        div().id("leaf").role(Role::Button).aria_label("Leaf")
    }
}

/// Marks the first node its child builds as read-only, as `bolt`'s input wrapper does.
struct ReadOnlyWrap {
    child: AnyElement,
}

impl IntoElement for ReadOnlyWrap {
    type Element = Self;

    fn into_element(self) -> Self::Element {
        self
    }
}

impl Element for ReadOnlyWrap {
    type RequestLayoutState = ();
    type PrepaintState = ();

    fn id(&self) -> Option<ElementId> {
        None
    }

    fn source_location(&self) -> Option<&'static Location<'static>> {
        None
    }

    fn request_layout(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        window: &mut Window,
        cx: &mut App,
    ) -> (LayoutId, Self::RequestLayoutState) {
        (self.child.request_layout(window, cx), ())
    }

    fn prepaint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        _bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        window: &mut Window,
        cx: &mut App,
    ) {
        window.with_accessibility_read_only(|window| self.child.prepaint(window, cx));
    }

    fn paint(
        &mut self,
        _id: Option<&GlobalElementId>,
        _inspector_id: Option<&InspectorElementId>,
        _bounds: Bounds<Pixels>,
        _request_layout: &mut Self::RequestLayoutState,
        _prepaint: &mut Self::PrepaintState,
        window: &mut Window,
        cx: &mut App,
    ) {
        self.child.paint(window, cx);
    }
}

/// A host of one cached row of any kind followed by the cached sibling.
struct AnyHost {
    first: AnyView,
    sibling: Entity<Sibling>,
    read_only: bool,
    /// Wrap the row and the sibling together instead of the row alone.
    wrap_both: bool,
}

impl Render for AnyHost {
    fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
        let first = self.first.clone().cached(cached());
        let host = div().id("host").role(Role::Group).aria_label("Host");
        if self.wrap_both {
            return host.child(ReadOnlyWrap {
                child: div()
                    .child(first)
                    .child(AnyView::from(self.sibling.clone()).cached(cached()))
                    .into_any_element(),
            });
        }
        let host = if self.read_only {
            host.child(ReadOnlyWrap {
                child: first.into_any_element(),
            })
        } else {
            host.child(first)
        };
        host.child(AnyView::from(self.sibling.clone()).cached(cached()))
    }
}

fn any_window(
    cx: &mut TestAppContext,
    first: impl FnOnce(&mut Context<AnyHost>) -> AnyView,
    read_only: bool,
    wrap_both: bool,
    observe: bool,
) -> (Entity<AnyHost>, &mut gpui::VisualTestContext, Arc<Observed>) {
    let (host, cx) = cx.add_window_view(|_, cx: &mut Context<AnyHost>| AnyHost {
        first: first(cx),
        sibling: cx.new(|_| Sibling),
        read_only,
        wrap_both,
    });
    let observed = Arc::new(Observed::default());
    if observe {
        observe_frames(cx, &observed);
    }
    cx.run_until_parked();
    (host, cx, observed)
}

fn observe_frames(cx: &mut gpui::VisualTestContext, observed: &Arc<Observed>) {
    cx.update(|window: &mut Window, _: &mut App| {
        window.observe_frames(observed);
        window.refresh();
    });
    cx.run_until_parked();
}

fn notify_sibling(host: &Entity<AnyHost>, cx: &mut gpui::VisualTestContext) {
    host.read_with(cx, |host, _| host.sibling.clone())
        .update(cx, |_, cx| cx.notify());
    cx.run_until_parked();
}

fn children_of(observed: &Observed, id: NodeId) -> Vec<NodeId> {
    observed
        .tree()
        .tree()
        .nodes
        .iter()
        .find(|(node, _)| *node == id)
        .map(|(_, node)| node.children().to_vec())
        .expect("the node exists")
}

#[gpui::test]
async fn a_replayed_subtree_keeps_its_shape(cx: &mut TestAppContext) {
    let (host, cx, observed) =
        any_window(cx, |cx| cx.new(|_| NestedRow).into(), false, false, true);
    let (row_id, _) = observed.node("Row").expect("the row has a node");
    let (inner_id, _) = observed.node("Inner").expect("the inner node");
    let (after_id, _) = observed.node("After").expect("the after node");
    let (host_id, _) = observed.node("Host").expect("the host node");

    notify_sibling(&host, cx);
    assert!(observed.replayed("NestedRow"), "the row replayed");

    assert_eq!(observed.parent_of(inner_id), Some(row_id));
    assert_eq!(observed.parent_of(after_id), Some(row_id));
    assert_eq!(observed.parent_of(row_id), Some(host_id));
    assert_eq!(children_of(&observed, row_id), vec![inner_id, after_id]);
    let host_children = children_of(&observed, host_id);
    assert_eq!(host_children.first(), Some(&row_id));
    assert_eq!(
        host_children.len(),
        2,
        "the inner nodes do not leak to the host"
    );
}

#[gpui::test]
async fn a_replayed_view_keeps_the_focus(cx: &mut TestAppContext) {
    let (host, cx, observed) = any_window(
        cx,
        |cx| {
            cx.new(|cx| FocusRow {
                focus: cx.focus_handle(),
            })
            .into()
        },
        false,
        false,
        true,
    );
    let (row_id, _) = observed.node("Row").expect("the row has a node");
    let row = host.read_with(cx, |host, _| host.first.clone().downcast::<FocusRow>());
    let focus = row
        .expect("a focus row")
        .read_with(cx, |row, _| row.focus.clone());
    cx.update(|window, cx| focus.focus(window, cx));
    cx.run_until_parked();
    assert_eq!(observed.tree().tree().focus, row_id, "the row is focused");

    notify_sibling(&host, cx);
    assert!(observed.replayed("FocusRow"), "the row replayed");
    assert_eq!(
        observed.tree().tree().focus,
        row_id,
        "the focus stays on the replayed row"
    );
}

#[gpui::test]
async fn nested_cached_views_keep_their_links(cx: &mut TestAppContext) {
    let (host, cx, observed) = any_window(
        cx,
        |cx| {
            let leaf = cx.new(|_| Leaf);
            cx.new(|_| OuterRow { leaf }).into()
        },
        false,
        false,
        true,
    );
    let (row_id, _) = observed.node("Row").expect("the row has a node");
    let (leaf_id, _) = observed.node("Leaf").expect("the leaf has a node");
    let (host_id, _) = observed.node("Host").expect("the host node");

    notify_sibling(&host, cx);
    assert!(observed.replayed("OuterRow"), "the outer row replayed");

    let (replayed_row, _) = observed.node("Row").expect("the row keeps its node");
    let (replayed_leaf, _) = observed.node("Leaf").expect("the leaf keeps its node");
    assert_eq!((replayed_row, replayed_leaf), (row_id, leaf_id));
    assert_eq!(observed.parent_of(leaf_id), Some(row_id));
    assert_eq!(observed.parent_of(row_id), Some(host_id));
    assert_eq!(children_of(&observed, row_id), vec![leaf_id]);
}

#[gpui::test]
async fn accessibility_turned_on_late_reports_a_replayed_view(cx: &mut TestAppContext) {
    let (host, cx, observed) =
        any_window(cx, |cx| cx.new(|_| NestedRow).into(), false, false, false);
    notify_sibling(&host, cx);

    cx.update(|window: &mut Window, _: &mut App| window.observe_frames(&observed));
    notify_sibling(&host, cx);

    let (row_id, _) = observed.node("Row").expect("the row has a node");
    let (host_id, _) = observed.node("Host").expect("the host node");
    assert_eq!(observed.parent_of(row_id), Some(host_id));
    assert!(observed.node("Inner").is_some(), "the nested node is there");

    notify_sibling(&host, cx);
    assert!(observed.replayed("NestedRow"), "later frames replay it");
    assert!(observed.node("Inner").is_some());
}

#[gpui::test]
async fn a_replayed_view_does_not_leak_the_read_only_mark(cx: &mut TestAppContext) {
    let (host, cx, observed) = any_window(cx, |cx| cx.new(|_| NestedRow).into(), true, false, true);
    assert!(observed.node("Row").expect("row").1.is_read_only());
    assert!(!observed.node("Sibling").expect("sibling").1.is_read_only());

    notify_sibling(&host, cx);
    assert!(observed.replayed("NestedRow"), "the row replayed");

    assert!(
        observed.node("Row").expect("row").1.is_read_only(),
        "the replayed row stays read-only"
    );
    assert!(
        !observed.node("Sibling").expect("sibling").1.is_read_only(),
        "the replay consumed the mark, so the sibling is not read-only"
    );
}

#[gpui::test]
async fn a_replayed_view_follows_the_read_only_wrapper(cx: &mut TestAppContext) {
    let (host, cx, observed) = any_window(cx, |cx| cx.new(|_| NestedRow).into(), true, false, true);
    assert!(observed.node("Row").expect("row").1.is_read_only());

    host.update(cx, |host, cx| {
        host.read_only = false;
        cx.notify();
    });
    cx.run_until_parked();

    assert!(
        !observed.node("Row").expect("row").1.is_read_only(),
        "the row is no longer wrapped, so it is not read-only"
    );
    assert!(!observed.node("Sibling").expect("sibling").1.is_read_only());

    host.update(cx, |host, cx| {
        host.read_only = true;
        cx.notify();
    });
    cx.run_until_parked();
    assert!(observed.node("Row").expect("row").1.is_read_only());
}

#[gpui::test]
async fn a_replayed_view_consumes_the_pending_read_only_mark(cx: &mut TestAppContext) {
    let (host, cx, observed) = any_window(cx, |cx| cx.new(|_| NestedRow).into(), false, true, true);
    assert!(observed.node("Row").expect("row").1.is_read_only());
    assert!(!observed.node("Sibling").expect("sibling").1.is_read_only());

    notify_sibling(&host, cx);
    assert!(observed.replayed("NestedRow"), "the row replayed");
    assert!(observed.node("Row").expect("row").1.is_read_only());
    assert!(
        !observed.node("Sibling").expect("sibling").1.is_read_only(),
        "the mark went to the replayed row, as it would to a fresh one"
    );
}
