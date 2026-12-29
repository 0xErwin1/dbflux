use crate::machines::RemoteEditing;
use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use dbflux_app::keymap::{Command, ContextId};
use dbflux_components::icons::AppIcon;
use dbflux_core::SchemaNodeId;
use dbflux_machine_link::{
    EnrollmentState, LinkState, MachineRecord, NewMachine, PinProblem, UnreachableReason,
};
use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture, KeyboardPath, SurfaceRegistry};
use gpui::{Entity, TestAppContext, VisualTestContext};

use crate::machines::model::{MachineAction, MachineRow};
use crate::machines::tree::{detail_row_id, machine_item_id};
use crate::machines::{MachinesPanel, MachinesPanelEvent};
use crate::table_loading::object_tree_adapter_tests::test_app_state;
use crate::{ContextMenuAction, Sidebar};

/// The tree rows and the controls of a machine's block, as the workspace
/// registers them for the sidebar.
const TREE_WITH_MACHINES: SurfaceRegistry = SurfaceRegistry {
    name: "connections tree with linked machines",
    contexts: &[ContextId::Sidebar],
    entries: &[
        // The header buttons are the workspace registry's own entries.
        ("sidebar-add", KeyboardPath::Command(Command::OpenItemMenu)),
        (
            "sidebar-link-machine",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "sidebar-filter",
            KeyboardPath::Command(Command::FocusSearch),
        ),
        ("row-*", KeyboardPath::Command(Command::SelectNext)),
        ("entries.*", KeyboardPath::Command(Command::SelectNext)),
        ("chevron-*", KeyboardPath::Command(Command::ExpandCollapse)),
        ("menu-btn-*", KeyboardPath::Command(Command::OpenItemMenu)),
        (
            "machine-enroll-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "machine-connect-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "machine-details-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "machine-check-again-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "machine-unlock-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "machine-unlink-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
    ],
};

fn record(id: &str, pinned: bool) -> MachineRecord {
    MachineRecord::restore(
        id.to_string(),
        NewMachine {
            display_name: format!("machine-{id}"),
            host: "203.0.113.42".to_string(),
            port: 22,
            user: "dbflux-operator".to_string(),
            identity_file: None,
            remote_socket_path: "/run/dbflux/operator.sock".to_string(),
        },
        pinned.then(|| "SHA256:q3n7Wc2vJm8pLxT4bR6sYd1kHf5aEgUoZ9rPiNv0XwQ".to_string()),
        if pinned {
            EnrollmentState::Pinned
        } else {
            EnrollmentState::Unenrolled
        },
    )
    .expect("a valid record")
}

fn rows() -> Vec<MachineRow> {
    vec![
        MachineRow::new(&record("m1", false), None),
        MachineRow::new(
            &record("m2", true),
            Some(LinkState::Connected {
                server_version: "1.0.0".to_string(),
                capabilities: Vec::new(),
                server_id: None,
                egress_mode: None,
            }),
        ),
        MachineRow::new(
            &record("m3", true),
            Some(LinkState::Unreachable {
                reason: UnreachableReason::Handshake("version mismatch".to_string()),
                attempt: 2,
                retry_in: Duration::from_secs(2),
            }),
        ),
        MachineRow::new(
            &record("m4", true),
            Some(LinkState::PinMismatch(PinProblem::HostKeyRejected)),
        ),
    ]
}

fn sidebar_with_machines(cx: &mut TestAppContext) -> (Entity<Sidebar>, &mut VisualTestContext) {
    let state = test_app_state(cx);
    state.update(cx, |state, _| {
        let profile = dbflux_core::ConnectionProfile::new(
            "shop-pg",
            dbflux_core::DbConfig::default_postgres(),
        );
        state
            .connection_tree_mut()
            .add_node(dbflux_core::ConnectionTreeNode::new_connection_ref(
                profile.id, None, 0,
            ));
        state.profiles_mut().push(profile);
    });
    cx.update(dbflux_ui_base::keymap::init_keymap);
    let (sidebar, window) =
        cx.add_window_view(|window, cx| Sidebar::new(state.clone(), window, cx));
    let panel = sidebar.read_with(window, |sidebar, _| sidebar.machines().clone());
    panel.update(window, |panel, cx| panel.set_rows_for_test(rows(), cx));
    window.run_until_parked();
    (sidebar, window)
}

fn item_ids(sidebar: &Entity<Sidebar>, window: &mut VisualTestContext) -> Vec<String> {
    sidebar.read_with(window, |sidebar, cx| {
        let tree = sidebar.tree_state.read(cx);
        (0..sidebar.visible_entry_count)
            .filter_map(|index| tree.entry(index).map(|entry| entry.item().id.to_string()))
            .collect()
    })
}

fn select(sidebar: &Entity<Sidebar>, window: &mut VisualTestContext, id: &str) {
    let id = id.to_string();
    sidebar.update(window, |sidebar, cx| {
        let index = sidebar.find_item_index(&id, cx).expect("the row exists");
        sidebar
            .tree_state
            .update(cx, |state, cx| state.set_selected_index(Some(index), cx));
    });
}

fn selected(sidebar: &Entity<Sidebar>, window: &mut VisualTestContext) -> Option<String> {
    sidebar.read_with(window, |sidebar, cx| {
        sidebar
            .tree_state
            .read(cx)
            .selected_entry()
            .map(|entry| entry.item().id.to_string())
    })
}

#[gpui::test]
fn machines_are_rows_of_the_tree_and_the_local_connections_sit_under_this_computer(
    cx: &mut TestAppContext,
) {
    let (sidebar, window) = sidebar_with_machines(cx);

    let ids = item_ids(&sidebar, window);

    assert_eq!(ids[0], SchemaNodeId::LocalGroup.to_string());
    assert!(
        ids[1].starts_with("P|"),
        "the local connection is the group's child: {ids:?}"
    );
    for machine in ["m1", "m2", "m3", "m4"] {
        assert!(
            ids.contains(&machine_item_id(machine)),
            "{machine} in {ids:?}"
        );
    }
    assert!(ids.contains(&detail_row_id("m1", 0)), "a block under m1");
    assert!(
        !ids.contains(&detail_row_id("m2", 0)),
        "none under a connected one"
    );
}

#[gpui::test]
fn j_and_k_walk_from_machine_to_machine_over_the_blocks(cx: &mut TestAppContext) {
    let (sidebar, window) = sidebar_with_machines(cx);
    select(&sidebar, window, &machine_item_id("m1"));

    sidebar.update(window, |sidebar, cx| sidebar.select_next(cx));
    assert_eq!(selected(&sidebar, window), Some(machine_item_id("m2")));

    sidebar.update(window, |sidebar, cx| sidebar.select_next(cx));
    assert_eq!(selected(&sidebar, window), Some(machine_item_id("m3")));

    sidebar.update(window, |sidebar, cx| sidebar.select_prev(cx));
    sidebar.update(window, |sidebar, cx| sidebar.select_prev(cx));
    assert_eq!(selected(&sidebar, window), Some(machine_item_id("m1")));
}

#[gpui::test]
fn a_machines_menu_offers_only_what_its_state_allows(cx: &mut TestAppContext) {
    let (sidebar, window) = sidebar_with_machines(cx);
    let actions = |sidebar: &Entity<Sidebar>, window: &mut VisualTestContext, machine: &str| {
        let id = machine_item_id(machine);
        sidebar.read_with(window, |sidebar, cx| {
            sidebar
                .machine_menu_items(&id, cx)
                .into_iter()
                .filter_map(|item| match item.action {
                    ContextMenuAction::Machine(action) => Some(action),
                    _ => None,
                })
                .collect::<Vec<_>>()
        })
    };

    assert_eq!(
        actions(&sidebar, window, "m1"),
        [MachineAction::Enroll, MachineAction::Unlink]
    );
    assert_eq!(
        actions(&sidebar, window, "m2"),
        [MachineAction::Disconnect, MachineAction::Unlink]
    );
    assert_eq!(
        actions(&sidebar, window, "m3"),
        [MachineAction::Connect, MachineAction::Unlink]
    );
    assert_eq!(
        actions(&sidebar, window, "m4"),
        [MachineAction::Details, MachineAction::Unlink]
    );
}

#[gpui::test]
fn the_m_key_opens_the_selected_machines_menu_in_the_trees_own_context_menu(
    cx: &mut TestAppContext,
) {
    let (sidebar, window) = sidebar_with_machines(cx);
    select(&sidebar, window, &machine_item_id("m1"));

    sidebar.update(window, |sidebar, cx| {
        sidebar.open_item_menu(gpui::point(gpui::px(10.0), gpui::px(10.0)), cx)
    });

    let open = sidebar.read_with(window, |sidebar, _| {
        sidebar
            .context_menu
            .as_ref()
            .map(|menu| (menu.item_id.clone(), menu.items.len()))
    });
    assert_eq!(open, Some((machine_item_id("m1"), 2)));
}

fn record_events(
    sidebar: &Entity<Sidebar>,
    window: &mut VisualTestContext,
) -> Rc<RefCell<Vec<MachinesPanelEvent>>> {
    let events: Rc<RefCell<Vec<MachinesPanelEvent>>> = Rc::default();
    let panel: Entity<MachinesPanel> =
        sidebar.read_with(window, |sidebar, _| sidebar.machines().clone());
    window.update(|_, cx| {
        let sink = events.clone();
        cx.subscribe(&panel, move |_, event: &MachinesPanelEvent, _| {
            sink.borrow_mut().push(event.clone());
        })
        .detach();
    });
    events
}

#[gpui::test]
fn enter_runs_the_action_the_machines_state_asks_for(cx: &mut TestAppContext) {
    let (sidebar, window) = sidebar_with_machines(cx);
    let events = record_events(&sidebar, window);

    select(&sidebar, window, &machine_item_id("m1"));
    sidebar.update(window, |sidebar, cx| sidebar.execute(cx));
    select(&sidebar, window, &machine_item_id("m4"));
    sidebar.update(window, |sidebar, cx| sidebar.execute(cx));

    assert_eq!(
        events.borrow().as_slice(),
        [
            MachinesPanelEvent::EnrollRequested {
                machine_id: "m1".to_string()
            },
            MachinesPanelEvent::DetailsRequested {
                machine_id: "m4".to_string()
            },
        ]
    );
}

#[gpui::test]
fn the_menu_entries_run_through_the_machines_model(cx: &mut TestAppContext) {
    let (sidebar, window) = sidebar_with_machines(cx);
    let events = record_events(&sidebar, window);

    sidebar.update(window, |sidebar, cx| {
        sidebar.run_machine_action("m3", MachineAction::Unlink, cx)
    });

    assert_eq!(
        events.borrow().as_slice(),
        [MachinesPanelEvent::UnlinkRequested {
            machine_id: "m3".to_string()
        }]
    );
}

#[gpui::test]
fn every_clickable_element_of_the_machine_rows_has_a_keyboard_path(cx: &mut TestAppContext) {
    let (sidebar, window) = sidebar_with_machines(cx);
    let capture = FrameCapture::observe(window);
    window.run_until_parked();

    let checked = Coverage::new(TREE_WITH_MACHINES).assert_covered(&capture.frame(window));

    let frame = capture.frame(window);
    for expected in [
        "sidebar-link-machine",
        "machine-enroll-m1",
        "machine-unlink-m1",
        "machine-unlink-m3",
        "machine-details-m4",
    ] {
        assert!(
            checked.iter().any(|id| id == expected),
            "{expected} in {checked:?}"
        );
        let drawn = frame
            .nodes()
            .filter(|(_, node)| node.id() == expected)
            .count();
        assert_eq!(drawn, 1, "{expected} is one element, not a copy per entry");
    }
    drop(sidebar);
}

#[test]
fn the_menu_wears_the_trash_for_unlink_and_the_plug_for_connecting_and_disconnecting() {
    let icon = |action| ContextMenuAction::Machine(action).icon();

    assert_eq!(icon(MachineAction::Unlink), Some(AppIcon::Trash2));
    assert_eq!(icon(MachineAction::Disconnect), Some(AppIcon::Plug));
    assert_eq!(icon(MachineAction::Connect), Some(AppIcon::Plug));
    assert_eq!(
        icon(MachineAction::Enroll),
        Some(AppIcon::FingerprintPattern)
    );
}

#[test]
fn the_local_group_and_the_machine_texts_exist_in_every_shipped_locale() {
    for key in ["machines.group.local", "machines.menu.unlink"] {
        for locale in ["en", "es", "ko", "zh_Hans"] {
            let text = dbflux_i18n::t!(key, locale = locale);
            assert!(!text.is_empty() && text != key, "{locale} lacks {key}");
        }
    }
}

#[gpui::test]
fn a_click_resolves_its_row_against_the_tree_that_is_installed(cx: &mut TestAppContext) {
    let (sidebar, window) = sidebar_with_machines(cx);
    let installed = item_ids(&sidebar, window);
    let installed_index = installed
        .iter()
        .position(|id| *id == machine_item_id("m4"))
        .expect("m4 is installed");
    let mut changed = rows();
    changed[1] = MachineRow::new(
        &record("m2", true),
        Some(LinkState::Unreachable {
            reason: UnreachableReason::Handshake("version mismatch".to_string()),
            attempt: 1,
            retry_in: Duration::from_secs(2),
        }),
    );

    // The panel changed, but the sidebar has not rebuilt its tree yet.
    let resolved = sidebar.update(window, |sidebar, cx| {
        sidebar
            .machines()
            .clone()
            .update(cx, |panel, cx| panel.set_rows_for_test(changed, cx));
        sidebar.find_item_index(&machine_item_id("m4"), cx)
    });

    assert_eq!(resolved, Some(installed_index));
}

fn remote_profile_actions(connected: bool, failed: bool) -> Vec<&'static str> {
    Sidebar::remote_profile_menu(connected, failed, false, RemoteEditing::None)
        .into_iter()
        .filter(|item| !item.is_separator)
        .map(|item| match item.action {
            ContextMenuAction::Connect => "connect",
            ContextMenuAction::Disconnect => "disconnect",
            ContextMenuAction::Refresh => "refresh",
            ContextMenuAction::DismissConnectError => "dismiss",
            _ => "other",
        })
        .collect()
}

#[test]
fn a_machines_profile_menu_offers_what_the_desktop_does_with_it_and_nothing_that_edits_it() {
    assert_eq!(remote_profile_actions(false, false), ["connect"]);
    assert_eq!(remote_profile_actions(false, true), ["connect", "dismiss"]);
    assert_eq!(
        remote_profile_actions(true, false),
        ["disconnect", "refresh"]
    );
    for connected in [false, true] {
        assert!(!remote_profile_actions(connected, true).contains(&"other"));
    }
}

#[test]
fn a_machine_that_administers_its_connections_adds_replace_and_remove_to_the_menu() {
    for connected in [false, true] {
        let items = Sidebar::remote_profile_menu(connected, false, true, RemoteEditing::None);
        let tail: Vec<(String, bool)> = items
            .iter()
            .filter(|item| !item.is_separator)
            .rev()
            .take(2)
            .map(|item| {
                (
                    item.label.to_string(),
                    matches!(item.action, ContextMenuAction::RemoveRemoteProfile),
                )
            })
            .collect();
        assert_eq!(
            tail,
            vec![
                (dbflux_i18n::t!("sidebar.menu.remove_remote_profile"), true),
                (dbflux_i18n::t!("sidebar.menu.replace_remote_secret"), false),
            ],
            "connected: {connected}"
        );
        let remove = items
            .iter()
            .find(|item| matches!(item.action, ContextMenuAction::RemoveRemoteProfile))
            .expect("remove is offered");
        assert!(remove.is_danger, "removing is drawn as a danger item");
    }
    for connected in [false, true] {
        assert!(
            !Sidebar::remote_profile_menu(connected, false, false, RemoteEditing::None)
                .iter()
                .any(|item| matches!(
                    item.action,
                    ContextMenuAction::RemoveRemoteProfile | ContextMenuAction::ReplaceRemoteSecret
                )),
            "a machine without the capability is not offered them"
        );
    }
}

fn profile_menu_actions(sidebar: &Entity<Sidebar>, window: &mut VisualTestContext) -> Vec<String> {
    sidebar.read_with(window, |sidebar, cx| {
        let profile_id = sidebar.app_state.read(cx).profiles()[0].id;
        let id = SchemaNodeId::Profile { profile_id }.to_string();
        sidebar
            .build_context_menu_items(dbflux_core::SchemaNodeKind::Profile, &id, cx)
            .into_iter()
            .filter(|item| !item.is_separator)
            .map(|item| item.label.to_string())
            .collect()
    })
}

#[gpui::test]
fn a_connection_can_be_copied_to_a_machine_only_when_one_is_linked(cx: &mut TestAppContext) {
    let (sidebar, window) = sidebar_with_machines(cx);
    let label = dbflux_i18n::t!("sidebar.menu.copy_to_machine");

    let with_machines = profile_menu_actions(&sidebar, window);
    assert!(with_machines.contains(&label), "{with_machines:?}");
    let export = with_machines
        .iter()
        .position(|entry| *entry == dbflux_i18n::t!("sidebar.menu.export_ellipsis"))
        .expect("export is offered");
    assert_eq!(with_machines[export + 1], label, "right after Export");

    sidebar.update(window, |sidebar, cx| {
        sidebar
            .machines()
            .clone()
            .update(cx, |panel, cx| panel.set_rows_for_test(Vec::new(), cx));
    });
    assert!(!profile_menu_actions(&sidebar, window).contains(&label));
}

#[gpui::test]
fn the_copy_entry_asks_the_workspace_to_open_the_dialog(cx: &mut TestAppContext) {
    let (sidebar, window) = sidebar_with_machines(cx);
    let events = Rc::new(RefCell::new(Vec::new()));
    let sink = events.clone();
    let _subscription = window.update(|_, cx| {
        cx.subscribe(&sidebar, move |_, event: &crate::SidebarEvent, _| {
            if let crate::SidebarEvent::RequestCopyToMachine { profile_id } = event {
                sink.borrow_mut().push(*profile_id);
            }
        })
    });
    let profile_id = sidebar.read_with(window, |sidebar, cx| {
        sidebar.app_state.read(cx).profiles()[0].id
    });
    let id = SchemaNodeId::Profile { profile_id }.to_string();

    sidebar.update(window, |sidebar, cx| {
        sidebar.run_menu_action(ContextMenuAction::CopyToMachine, id, cx);
    });

    assert_eq!(*events.borrow(), vec![profile_id]);
}
