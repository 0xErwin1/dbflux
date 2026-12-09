//! S12 guards: a change to one row re-renders that row only (RED on a tree
//! that rebuilds every visible row), and every input of a row reaches it.

use std::sync::{Arc, Mutex};

use gpui::{DrawnFrame, Entity, FrameObserver, ViewDrawOutcome};

use crate::Sidebar;
use crate::table_loading::object_tree_adapter_tests::test_app_state;

const PROFILES: usize = 12;

/// Counts, per frame, the `SidebarTreeRow` views that called `render`.
#[derive(Default)]
struct RowRenders(Mutex<Vec<usize>>, Mutex<Option<gpui::AccessibilityFrame>>);

impl FrameObserver for RowRenders {
    fn accessibility_updated(&self, frame: &gpui::AccessibilityFrame) {
        *self
            .1
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(frame.clone());
    }

    fn frame_drawn(&self, frame: &DrawnFrame<'_>) {
        let rendered = frame
            .views()
            .iter()
            .filter(|view| view.type_name().ends_with("SidebarTreeRow"))
            .filter(|view| matches!(view.outcome(), ViewDrawOutcome::Rendered(_)))
            .count();
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(rendered);
    }
}

impl RowRenders {
    fn latest_frame(&self) -> gpui::AccessibilityFrame {
        self.1
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .expect("a frame was drawn")
    }

    fn last(&self) -> usize {
        *self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .last()
            .expect("a frame was drawn")
    }
}

fn sidebar_with_rows(
    cx: &mut gpui::TestAppContext,
) -> (
    Entity<Sidebar>,
    Vec<String>,
    &mut gpui::VisualTestContext,
    Arc<RowRenders>,
) {
    let state = test_app_state(cx);
    state.update(cx, |state, _| {
        for index in 0..PROFILES {
            let profile = dbflux_core::ConnectionProfile::new(
                format!("profile-{index:02}"),
                dbflux_core::DbConfig::default_postgres(),
            );
            state.connection_tree_mut().add_node(
                dbflux_core::ConnectionTreeNode::new_connection_ref(profile.id, None, index as i32),
            );
            state.profiles_mut().push(profile);
        }
    });

    let (sidebar, cx) = cx.add_window_view(|window, cx| Sidebar::new(state.clone(), window, cx));
    let observer = Arc::new(RowRenders::default());
    cx.update(|window, _| {
        window.observe_frames(&observer);
        window.refresh();
    });
    cx.run_until_parked();

    let ids = sidebar.read_with(cx, |sidebar, cx| {
        let tree = sidebar.tree_state.read(cx);
        (0..PROFILES)
            .filter_map(|ix| tree.entry(ix).map(|entry| entry.item().id.to_string()))
            .collect()
    });

    (sidebar, ids, cx, observer)
}

/// A hover on one row redraws that row alone; the other visible rows replay.
#[gpui::test]
async fn hovering_one_row_renders_only_that_row(cx: &mut gpui::TestAppContext) {
    let (sidebar, ids, cx, rows) = sidebar_with_rows(cx);

    sidebar.update(cx, |sidebar, cx| {
        sidebar.hovered_item_id = Some(ids[3].clone().into());
        cx.notify();
    });
    cx.run_until_parked();
    assert_eq!(rows.last(), 1, "only the newly hovered row renders");

    sidebar.update(cx, |sidebar, cx| {
        sidebar.hovered_item_id = Some(ids[5].clone().into());
        cx.notify();
    });
    cx.run_until_parked();
    assert_eq!(
        rows.last(),
        2,
        "the row that lost hover and the one that got it render"
    );
}

/// Moving the selection re-renders the row that lost it and the one that
/// gained it, and no other.
#[gpui::test]
async fn selecting_a_row_renders_only_the_two_rows_it_touches(cx: &mut gpui::TestAppContext) {
    let (sidebar, _ids, cx, rows) = sidebar_with_rows(cx);

    sidebar.update(cx, |sidebar, cx| {
        sidebar
            .tree_state
            .update(cx, |tree, cx| tree.set_selected_index(Some(2), cx));
    });
    cx.run_until_parked();
    assert_eq!(rows.last(), 1, "the newly selected row renders");

    sidebar.update(cx, |sidebar, cx| {
        sidebar
            .tree_state
            .update(cx, |tree, cx| tree.set_selected_index(Some(4), cx));
    });
    cx.run_until_parked();
    assert_eq!(rows.last(), 2, "the old and the new selection render");
}

/// S2 guard: the row's displayed state follows each of its inputs.
#[gpui::test]
async fn a_row_follows_selection_hover_and_multi_selection(cx: &mut gpui::TestAppContext) {
    let (sidebar, ids, cx, _rows) = sidebar_with_rows(cx);
    let row = |cx: &mut gpui::VisualTestContext| {
        sidebar.read_with(cx, |sidebar, _| {
            sidebar
                .tree_rows
                .borrow()
                .view(&ids[1])
                .cloned()
                .expect("row view")
        })
    };
    let selected =
        |cx: &mut gpui::VisualTestContext| row(cx).read_with(cx, |r, _| r.state.is_selected());

    assert!(!selected(cx));
    sidebar.update(cx, |sidebar, cx| {
        sidebar
            .tree_state
            .update(cx, |tree, cx| tree.set_selected_index(Some(1), cx));
    });
    cx.run_until_parked();
    assert!(selected(cx), "selection reaches the row");

    let fingerprint =
        |cx: &mut gpui::VisualTestContext| row(cx).read_with(cx, |r, _| r.fingerprint);
    let before = fingerprint(cx);

    sidebar.update(cx, |sidebar, cx| {
        sidebar.hovered_item_id = Some(ids[1].clone().into());
        cx.notify();
    });
    cx.run_until_parked();
    assert_ne!(fingerprint(cx), before, "hover reaches the row");

    let before = fingerprint(cx);
    sidebar.update(cx, |sidebar, cx| {
        sidebar.multi_selection.insert(ids[1].clone());
        cx.notify();
    });
    cx.run_until_parked();
    assert_ne!(fingerprint(cx), before, "multi-selection reaches the row");

    let before = fingerprint(cx);
    sidebar.update(cx, |sidebar, cx| {
        sidebar.pending_delete_item = Some(ids[1].clone());
        cx.notify();
    });
    cx.run_until_parked();
    assert_ne!(fingerprint(cx), before, "pending delete reaches the row");
}

/// S2 guard: connection status (connected, latency) and expansion reach the
/// profile row.
#[gpui::test]
async fn a_profile_row_follows_connection_status_and_expansion(cx: &mut gpui::TestAppContext) {
    let (sidebar, ids, cx, _rows) = sidebar_with_rows(cx);
    let fingerprint = |cx: &mut gpui::VisualTestContext| {
        sidebar.read_with(cx, |sidebar, cx| {
            sidebar
                .tree_rows
                .borrow()
                .view(&ids[0])
                .map(|row| row.read(cx).fingerprint)
                .expect("row view")
        })
    };
    let profile_id = sidebar.read_with(cx, |sidebar, cx| {
        let tree = sidebar.tree_state.read(cx);
        crate::parse_node_id(&ids[0])
            .and_then(|node| node.profile_id())
            .filter(|_| tree.entry(0).is_some())
            .expect("profile id")
    });

    let before = fingerprint(cx);
    sidebar.update(cx, |sidebar, cx| {
        sidebar
            .connection_latencies
            .insert(profile_id, Some(std::time::Duration::from_millis(12)));
        cx.notify();
    });
    cx.run_until_parked();
    assert_ne!(fingerprint(cx), before, "latency reaches the row");

    let before = fingerprint(cx);
    sidebar.update(cx, |sidebar, cx| {
        sidebar.tree_state.update(cx, |tree, cx| {
            tree.set_selected_index(Some(0), cx);
        });
        sidebar.expansion_overrides.insert(ids[0].clone(), true);
        cx.notify();
    });
    cx.run_until_parked();
    assert_ne!(
        fingerprint(cx),
        before,
        "selection of the profile reaches the row"
    );
}

/// Whether the frame's node for the row `id` is clickable by assistive tech.
fn row_is_clickable(frame: &gpui::AccessibilityFrame, id: &str) -> Option<bool> {
    let node_id = format!("row-{id}");
    frame
        .nodes()
        .find(|(_, node)| node.id() == node_id)
        .and_then(|(_, node)| frame.accessibility_node(node))
        .map(|node| node.supports_action(gpui::AccessibleAction::Click))
}

/// A row replayed from the view cache keeps its accessibility actions.
#[gpui::test]
async fn a_replayed_row_keeps_its_click_action(cx: &mut gpui::TestAppContext) {
    let (sidebar, ids, cx, rows) = sidebar_with_rows(cx);
    assert_eq!(row_is_clickable(&rows.latest_frame(), &ids[0]), Some(true));

    sidebar.update(cx, |sidebar, cx| {
        sidebar.hovered_item_id = Some(ids[3].clone().into());
        cx.notify();
    });
    cx.run_until_parked();
    assert_eq!(rows.last(), 1, "only row 3 rendered, so row 0 replayed");
    assert_eq!(
        row_is_clickable(&rows.latest_frame(), &ids[0]),
        Some(true),
        "row 0 replayed"
    );
}

/// A row keeps what it renders, not the subtree under it: the snapshot of a
/// folder carries the facts the row draws from, with `is_folder` explicit
/// because it is derived from the children the snapshot drops. That the
/// snapshot holds no descendants is the type's shape (`RowEntry` has no
/// children field, and the fingerprint destructures it exhaustively).
#[test]
fn a_row_snapshot_keeps_what_the_row_renders_without_the_descendants() {
    use crate::render_tree::RowEntry;
    use gpui_component::tree::{TreeEntry, TreeItem};

    let children = (0..200).map(|index| TreeItem::new(format!("child-{index}"), "Child"));
    let folder = TreeItem::new("folder", "Folder")
        .children(children)
        .expanded(true);

    let row = RowEntry::from_tree_entry(&TreeEntry::new(folder, 2));

    assert_eq!(row.id.as_ref(), "folder");
    assert_eq!(row.label.as_ref(), "Folder");
    assert_eq!(row.depth, 2);
    assert!(
        row.is_folder,
        "a folder stays a folder without its children"
    );
    assert!(row.is_expanded);
    assert!(!row.is_disabled);

    let leaf = RowEntry::from_tree_entry(&TreeEntry::new(TreeItem::new("leaf", "Leaf"), 0));
    assert!(!leaf.is_folder);
    assert!(!leaf.is_expanded);
}

fn custom_environment_id() -> uuid::Uuid {
    uuid::Uuid::from_u128(7)
}

/// Each profile maps to the definition of the environment it references: a
/// built-in one, a custom one, and none for a profile without an environment
/// or whose custom environment no longer exists.
#[gpui::test]
async fn a_profile_resolves_its_environment_through_the_catalog(cx: &mut gpui::TestAppContext) {
    use dbflux_core::{ConnectionEnvironment, EnvironmentRef, EnvironmentRule, EnvironmentTone};

    let state = test_app_state(cx);
    let (production, custom, plain, orphan) = state.update(cx, |state, _| {
        let make = |name: &str| {
            dbflux_core::ConnectionProfile::new(name, dbflux_core::DbConfig::default_postgres())
        };
        let mut production = make("prod");
        production.environment = Some(ConnectionEnvironment::Production);
        let mut custom = make("qa");
        custom.custom_environment_id = Some(custom_environment_id());
        let plain = make("plain");
        let mut orphan = make("orphan");
        orphan.custom_environment_id = Some(uuid::Uuid::from_u128(99));

        let ids = (production.id, custom.id, plain.id, orphan.id);
        state
            .profiles_mut()
            .extend([production, custom, plain, orphan]);

        let mut catalog = state.environment_catalog().clone();
        catalog.upsert_custom(
            custom_environment_id(),
            "qa-eu".into(),
            EnvironmentTone::Success,
            EnvironmentRule::None,
        );
        state.set_environment_catalog(catalog);
        ids
    });

    let resolved = state.read_with(cx, |state, _| crate::render::profile_environments(state));

    assert_eq!(
        resolved[&production].reference,
        EnvironmentRef::BuiltIn(ConnectionEnvironment::Production)
    );
    assert_eq!(resolved[&custom].name.as_deref(), Some("qa-eu"));
    assert_eq!(resolved[&custom].tone, EnvironmentTone::Success);
    assert!(!resolved.contains_key(&plain));
    assert!(!resolved.contains_key(&orphan));
}

/// The environment of a profile, and its tone, reach the profile's row, and
/// no other row.
#[gpui::test]
async fn the_environment_of_a_profile_reaches_its_row(cx: &mut gpui::TestAppContext) {
    use dbflux_core::{EnvironmentRule, EnvironmentTone};

    let (sidebar, ids, cx, _rows) = sidebar_with_rows(cx);
    let app_state = sidebar.read_with(cx, |sidebar, _| sidebar.app_state.clone());
    let fingerprint = |cx: &mut gpui::VisualTestContext, id: &String| {
        sidebar.read_with(cx, |sidebar, cx| {
            sidebar
                .tree_rows
                .borrow()
                .view(id)
                .map(|row| row.read(cx).fingerprint)
                .expect("row view")
        })
    };
    let set_tone = |cx: &mut gpui::VisualTestContext, tone: EnvironmentTone| {
        app_state.update(cx, |state, _| {
            state.profiles_mut()[2].custom_environment_id = Some(custom_environment_id());
            let mut catalog = state.environment_catalog().clone();
            catalog.upsert_custom(
                custom_environment_id(),
                "qa".into(),
                tone,
                EnvironmentRule::None,
            );
            state.set_environment_catalog(catalog);
        });
        sidebar.update(cx, |_, cx| cx.notify());
        cx.run_until_parked();
    };

    let (tagged_before, other_before) = (fingerprint(cx, &ids[2]), fingerprint(cx, &ids[3]));
    set_tone(cx, EnvironmentTone::Success);
    let tagged_success = fingerprint(cx, &ids[2]);
    assert_ne!(
        tagged_success, tagged_before,
        "gaining a tag reaches the row"
    );

    set_tone(cx, EnvironmentTone::Danger);
    assert_ne!(
        fingerprint(cx, &ids[2]),
        tagged_success,
        "a new tone reaches the row"
    );
    assert_eq!(
        fingerprint(cx, &ids[3]),
        other_before,
        "a profile without the environment is untouched"
    );
}
