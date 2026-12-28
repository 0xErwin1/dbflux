//! Keyboard coverage of the workspace shell: the activity rail, the title
//! bar, the status bar, the tab bar, the sidebar header, the empty state, the
//! tasks panel, the notifications popover, the toasts and the pane actions
//! menu (see `dbflux_ui_base::keyboard_coverage`).
//!
//! Reaching each part from the keyboard is proven by the tests beside it:
//! `pane_actions::tests::the_tasks_panel_keys_select_and_act_on_a_task`
//! (Ctrl+Shift+4, then the tasks keys), `notifications::tests::
//! the_popover_rows_are_driven_by_the_keyboard` (Ctrl+Shift+B),
//! `pane_actions::tests::m_in_the_editor_chrome_lists_the_toolbar_and_runs_the_chosen_entry`
//! (the pane actions menu) and the toast actions test in `pane_actions`
//! (Ctrl+Shift+Y).
//!
//! The reachability tests at the end prove, for the document tabs whose own
//! tests host them outside the workspace, that the workspace hands them the
//! keyboard (Ctrl+Shift+1 to the sidebar, then Ctrl+L into the document, or
//! the tab's own chord) and that their menu key opens their menu.

use crate::keymap::{Command, ContextId};
use crate::ui::views::workspace::Workspace;
use dbflux_core::TaskKind;
use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture, KeyboardPath, SurfaceRegistry};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use dbflux_ui_base::{AppStateChanged, AppStateEntity};
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;

const SHELL: SurfaceRegistry = SurfaceRegistry {
    name: "workspace shell (rail, title bar, status bar, tab bar, empty state)",
    contexts: &[ContextId::Global],
    entries: &[
        (
            "title-bar-drag-area*",
            KeyboardPath::MouseOnly("window chrome: drags the window"),
        ),
        (
            "title-bar-command-search",
            KeyboardPath::Command(Command::ToggleCommandPalette),
        ),
        (
            "notifications-bell",
            KeyboardPath::Command(Command::ToggleNotifications),
        ),
        (
            "rail-connections",
            KeyboardPath::Command(Command::ShowConnectionsView),
        ),
        (
            "rail-scripts",
            KeyboardPath::Command(Command::ShowScriptsView),
        ),
        (
            "rail-dashboards",
            KeyboardPath::Command(Command::ShowDashboardsView),
        ),
        (
            "rail-approvals",
            KeyboardPath::Command(Command::OpenMcpApprovals),
        ),
        (
            "rail-audit",
            KeyboardPath::Command(Command::OpenAuditViewer),
        ),
        (
            "rail-settings",
            KeyboardPath::Command(Command::OpenSettings),
        ),
        ("tasks-toggle", KeyboardPath::Command(Command::ToggleTasks)),
        ("tasks-failed", KeyboardPath::Command(Command::ToggleTasks)),
        (
            "tasks-cancelling",
            KeyboardPath::Command(Command::ToggleTasks),
        ),
        (
            "error-badge",
            KeyboardPath::Command(Command::OpenLastErrorInAudit),
        ),
        // Settings, then J and K to Sync.
        (
            "status-bar-sync",
            KeyboardPath::Command(Command::OpenSettings),
        ),
        (
            "status-bar-approvals",
            KeyboardPath::Command(Command::OpenMcpApprovals),
        ),
        ("new-tab-btn", KeyboardPath::Command(Command::NewQueryTab)),
        (
            "tab-close-*",
            KeyboardPath::Command(Command::CloseCurrentTab),
        ),
        ("tab-*", KeyboardPath::Command(Command::NextTab)),
        (
            "empty-start-new_query_tab",
            KeyboardPath::Command(Command::NewQueryTab),
        ),
        (
            "empty-start-toggle_command_palette",
            KeyboardPath::Command(Command::ToggleCommandPalette),
        ),
        (
            "empty-start-open_script_file",
            KeyboardPath::Command(Command::OpenScriptFile),
        ),
        (
            "empty-start-open_connection_manager",
            KeyboardPath::Command(Command::OpenConnectionManager),
        ),
        (
            "empty-recent-*",
            KeyboardPath::Command(Command::OpenScriptFile),
        ),
    ],
};

const SIDEBAR_HEADER: SurfaceRegistry = SurfaceRegistry {
    name: "sidebar header",
    contexts: &[ContextId::Sidebar],
    entries: &[
        (
            "sidebar-filter",
            KeyboardPath::Command(Command::FocusSearch),
        ),
        // The add menu offers new folders, connections and scripts; the item
        // menu (`m`) lists the same entries for the selected folder.
        ("sidebar-add", KeyboardPath::Command(Command::OpenItemMenu)),
        // Only the pointer reaches the add menu, and the item menu opens for
        // the selected row, so this button is itself a tab stop that Enter
        // and Space activate.
        ("sidebar-link-machine", KeyboardPath::TabStop),
    ],
};

/// The connections tree rows. Rows are walked with `j`/`k` and the arrows,
/// and the selected row takes the same actions as its controls.
const SIDEBAR_TREE: SurfaceRegistry = SurfaceRegistry {
    name: "sidebar connections tree",
    contexts: &[ContextId::Sidebar],
    entries: &[
        ("row-*", KeyboardPath::Command(Command::SelectNext)),
        // The row wrapper the tree widget makes clickable: a click selects the
        // entry and toggles a folder, which `j`/`k` and the expand command do.
        ("entries.*", KeyboardPath::Command(Command::SelectNext)),
        ("chevron-*", KeyboardPath::Command(Command::ExpandCollapse)),
        ("menu-btn-*", KeyboardPath::Command(Command::OpenItemMenu)),
        // The inline Retry of a failed profile: the item menu lists Retry.
        (
            "connect-error-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
    ],
};

/// The error block under a profile whose last connect failed. Its rows are
/// not selectable, so its buttons are reached from the profile row: the item
/// menu (`m`) lists Retry, Review host key, Edit and Dismiss error, and the audit viewer has
/// its own command.
const SIDEBAR_CONNECT_FAILURE: SurfaceRegistry = SurfaceRegistry {
    name: "sidebar connect failure block",
    contexts: &[ContextId::Sidebar],
    entries: &[
        (
            "connect-failure-retry-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "connect-failure-edit-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "connect-failure-dismiss-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "connect-failure-review-host-key-*",
            KeyboardPath::Command(Command::OpenItemMenu),
        ),
        (
            "connect-failure-audit-*",
            KeyboardPath::Command(Command::OpenAuditViewer),
        ),
    ],
};

/// The block under a linked machine's row in the connections tree. Its
/// buttons run the actions of the machine's item menu (`m`), which lists the
/// same entries for the selected row.
const SIDEBAR_MACHINES: SurfaceRegistry = SurfaceRegistry {
    name: "sidebar linked machine block",
    contexts: &[ContextId::Sidebar],
    entries: &[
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

const TASKS_PANEL: SurfaceRegistry = SurfaceRegistry {
    name: "tasks panel",
    contexts: &[ContextId::BackgroundTasks],
    entries: &[
        (
            "tasks-panel-header",
            KeyboardPath::Command(Command::TogglePanel),
        ),
        (
            "tasks-clear-finished",
            KeyboardPath::Command(Command::ClearFinishedTasks),
        ),
        ("task-row-*", KeyboardPath::Command(Command::ExpandCollapse)),
        (
            "cancel-task-button-*",
            KeyboardPath::Command(Command::CancelTask),
        ),
        (
            "dismiss-task-button-*",
            KeyboardPath::Command(Command::Delete),
        ),
    ],
};

const NOTIFICATIONS: SurfaceRegistry = SurfaceRegistry {
    name: "notifications popover",
    contexts: &[ContextId::Notifications],
    entries: &[
        (
            "notifications-close",
            KeyboardPath::Command(Command::ToggleNotifications),
        ),
        (
            "notifications-mark-all-read",
            KeyboardPath::Command(Command::MarkAllNotificationsRead),
        ),
        (
            "notifications-clear-read",
            KeyboardPath::Command(Command::ClearReadNotifications),
        ),
        (
            "notifications-filter-*",
            KeyboardPath::Command(Command::NextPanelTab),
        ),
        (
            "notification-install-*",
            KeyboardPath::Command(Command::InstallUpdate),
        ),
        (
            "notification-later-*",
            KeyboardPath::Command(Command::Delete),
        ),
        ("notification-*", KeyboardPath::Command(Command::Execute)),
    ],
};

const TOASTS: SurfaceRegistry = SurfaceRegistry {
    name: "toasts",
    contexts: &[ContextId::Global],
    entries: &[
        ("toast-action-*", KeyboardPath::Menu("toast-action-*")),
        ("toast-toggle-*", KeyboardPath::Menu("toast-details")),
        ("toast-close-*", KeyboardPath::Menu("toast-dismiss")),
    ],
};

/// The sidebar's inline confirmation of a driver-declared root section
/// action: Enter confirms and Escape cancels in the Modal key context.
const ROOT_SECTION_ACTION_CONFIRM: SurfaceRegistry = SurfaceRegistry {
    name: "root section action confirmation",
    contexts: &[ContextId::Modal],
    entries: &[
        (
            "root-section-action-confirm",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "root-section-action-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
    ],
};

/// The dialog a linked machine's confirmation is asked in: Enter runs the
/// request once the phrase matches, Escape declines.
const REMOTE_CONFIRMATION: SurfaceRegistry = SurfaceRegistry {
    name: "remote confirmation dialog",
    contexts: &[ContextId::ConfirmModal],
    entries: &[
        (
            "remote-confirm-run",
            KeyboardPath::Command(Command::Execute),
        ),
        (
            "remote-confirm-cancel",
            KeyboardPath::Command(Command::Cancel),
        ),
    ],
};

const PANE_ACTIONS_MENU: SurfaceRegistry = SurfaceRegistry {
    name: "pane actions menu",
    contexts: &[ContextId::ContextMenu],
    entries: &[("pane-action-*", KeyboardPath::Command(Command::MenuSelect))],
};

struct Harness<'a> {
    workspace: Entity<Workspace>,
    capture: Arc<FrameCapture>,
    window: &'a mut VisualTestContext,
}

fn open_workspace(cx: &mut TestAppContext) -> Harness<'_> {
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

    let holder: Rc<RefCell<Option<Entity<Workspace>>>> = Rc::default();
    let (_, window) = cx.add_window_view({
        let holder = holder.clone();
        move |window, cx| {
            let workspace = cx.new(|cx| Workspace::new(app_state, window, cx));
            holder.replace(Some(workspace.clone()));
            gpui_component::Root::new(workspace, window, cx)
        }
    });
    window.run_until_parked();
    window.update(|window, _| window.activate_window());

    let workspace = holder.borrow().clone().expect("workspace created");
    let capture = FrameCapture::observe(window);

    Harness {
        workspace,
        capture,
        window,
    }
}

impl Harness<'_> {
    fn keys(&mut self, keystrokes: &str) {
        for keystroke in keystrokes.split(' ') {
            self.window.simulate_keystrokes(keystroke);
            self.window.update(|window, _| window.refresh());
            self.window.run_until_parked();
        }
    }

    fn open_query_tab(&mut self) {
        let workspace = self.workspace.clone();
        self.window.update(|window, cx| {
            workspace.update(cx, |workspace, cx| workspace.new_query_tab(window, cx));
        });
        self.window.run_until_parked();
    }

    /// Starts a running, a finished and a failed task, and reports an error,
    /// which also shows its toast.
    fn start_tasks_and_report_an_error(&mut self) {
        let app_state = self
            .window
            .update(|_, cx| self.workspace.read(cx).app_state.clone());

        app_state.update(self.window, |state, cx| {
            let (_running, _token) = state.start_task(TaskKind::Query, "running query");
            let (export, _token) = state.start_task(TaskKind::Export, "export");
            state.complete_task_with_details(export, "wrote 10 rows\nwrote 20 rows");
            let (import, _token) = state.start_task(TaskKind::Import, "import");
            state.fail_task(import, "disk full");

            // A finished connect whose detached hook still runs lists the
            // hook with its own cancel control.
            let (connect, _token) = state.start_task(TaskKind::Connect, "connect");
            state.start_task_handle(
                dbflux_core::TaskRequest::new(
                    TaskKind::Hook {
                        phase: dbflux_core::HookPhase::PostConnect,
                    },
                    "detached hook",
                )
                .parent(connect),
            );
            state.complete_task(connect);
            cx.emit(AppStateChanged);
        });
        self.window.run_until_parked();

        self.window.update(|_, cx| {
            report_error(
                UserFacingError::new(ErrorKind::Storage, "Export failed"),
                cx,
            )
        });
        self.window.run_until_parked();
    }

    /// Adds a profile to the connections tree and records a failed connect
    /// for it, which shows the error block under its row.
    fn add_profile_with_connect_failure(&mut self) {
        let app_state = self
            .window
            .update(|_, cx| self.workspace.read(cx).app_state.clone());

        app_state.update(self.window, |state, cx| {
            let profile = dbflux_core::ConnectionProfile::new(
                "failing",
                dbflux_core::DbConfig::default_postgres(),
            );
            let profile_id = profile.id;
            state.profiles_mut().push(profile);
            state.connection_tree_mut().add_node(
                dbflux_core::ConnectionTreeNode::new_connection_ref(profile_id, None, 1000),
            );
            // A host-key refusal, so the block draws every one of its buttons.
            state.record_connect_failure(
                profile_id,
                dbflux_core::DbError::from(dbflux_ssh::SshHostKeyError::Unknown {
                    host: "bastion.example.test".to_string(),
                    port: 22,
                    presented: "SHA256:presented".to_string(),
                })
                .to_string(),
            );
            cx.emit(AppStateChanged);
        });
        self.window.update(|window, _| window.refresh());
        self.window.run_until_parked();
    }

    fn pane_actions_menu_entries(&mut self) -> Vec<String> {
        let workspace = self.workspace.clone();
        self.window.update(|_, cx| {
            workspace
                .read(cx)
                .pane_actions_menu
                .as_ref()
                .map(|menu| menu.entry_ids())
                .unwrap_or_default()
        })
    }

    fn assert_covered(&mut self, menu_entries: &[String]) {
        let frame = self.capture.frame(self.window);

        shell_coverage()
            .with_menu_entries(menu_entries.iter().cloned())
            .assert_covered(&frame);
    }
}

#[test]
fn every_palette_id_resolves_to_a_command() {
    let unmapped: Vec<&str> = Workspace::palette_commands_for_test()
        .into_iter()
        .map(|command| command.id)
        .filter(|id| Command::from_palette_id(id).is_none())
        .collect();

    assert!(unmapped.is_empty(), "unmapped palette ids: {unmapped:?}");
}

fn shell_coverage() -> Coverage {
    let palette = Workspace::palette_commands_for_test()
        .into_iter()
        .map(|command| {
            Command::from_palette_id(command.id)
                .unwrap_or_else(|| panic!("palette id {:?} has no Command", command.id))
        });

    Coverage::new(SHELL)
        .with_surface(SIDEBAR_HEADER)
        .with_surface(SIDEBAR_TREE)
        .with_surface(SIDEBAR_CONNECT_FAILURE)
        .with_surface(SIDEBAR_MACHINES)
        .with_surface(TASKS_PANEL)
        .with_surface(NOTIFICATIONS)
        .with_surface(TOASTS)
        .with_surface(PANE_ACTIONS_MENU)
        .delegate(
            "sql-doc-*",
            "the code editor chrome coverage in dbflux_ui_document",
        )
        .with_palette(palette)
}

#[gpui::test]
fn the_empty_workspace_shell_is_covered(cx: &mut TestAppContext) {
    let mut harness = open_workspace(cx);

    harness.assert_covered(&[]);
}

#[gpui::test]
fn the_root_section_action_confirmation_is_covered(cx: &mut TestAppContext) {
    let mut harness = open_workspace(cx);
    let sidebar = harness
        .window
        .update(|_, cx| harness.workspace.read(cx).sidebar.clone());

    let open_confirmation = |harness: &mut Harness<'_>| {
        harness.window.update(|_, cx| {
            sidebar.update(cx, |sidebar, cx| {
                sidebar.dispatch_root_section_action(
                    dbflux_ui_sidebar::RootSectionActionRequest {
                        profile_id: uuid::Uuid::new_v4(),
                        section_id: "buckets".to_string(),
                        section_presentation: None,
                        item_id: "old-bucket".to_string(),
                        item_label: "old-bucket".to_string(),
                        action: dbflux_core::RootSectionAction {
                            id: "delete_bucket".to_string(),
                            label: dbflux_core::LocalizedText::plain("Delete bucket"),
                            description: None,
                            classification: dbflux_core::ExecutionClassification::AdminDestructive,
                        },
                    },
                    cx,
                );
            });
        });
        harness.window.run_until_parked();
    };
    open_confirmation(&mut harness);
    harness.window.update(|window, _| window.refresh());
    harness.window.run_until_parked();

    let frame = harness.capture.frame(harness.window);
    let covered = shell_coverage()
        .with_surface(dbflux_ui_base::keyboard_coverage::MODAL_CHROME)
        .with_surface(ROOT_SECTION_ACTION_CONFIRM)
        .assert_covered(&frame);
    assert!(
        covered.iter().any(|id| id == "root-section-action-confirm"),
        "{covered:?}"
    );

    harness.keys("escape");
    assert!(
        !harness
            .window
            .update(|_, cx| sidebar.read(cx).has_delete_modal()),
        "Escape cancels the confirmation"
    );

    // The harness has no connection, so Enter confirms into the
    // no-connection refusal; what it proves is that Execute is routed.
    open_confirmation(&mut harness);
    assert!(
        harness
            .window
            .update(|_, cx| sidebar.read(cx).has_delete_modal())
    );
    harness.keys("enter");
    assert!(
        !harness
            .window
            .update(|_, cx| sidebar.read(cx).has_delete_modal()),
        "Enter confirms and closes the confirmation"
    );
}

#[gpui::test]
fn the_remote_confirmation_dialog_is_covered(cx: &mut TestAppContext) {
    let mut harness = open_workspace(cx);
    let modal = harness
        .window
        .update(|_, cx| harness.workspace.read(cx).remote_confirmation.clone());

    // The question comes from a queue of its own: the test scheduler does not
    // let another thread wake the workspace's listener, and what is under test
    // is the dialog the workspace draws for a question, not the wake-up.
    let confirmations = dbflux_app::machine_links::RemoteConfirmations::new();
    let mut questions = confirmations.take_questions().expect("the questions");
    let asking = std::thread::spawn({
        let confirmations = confirmations.clone();
        move || {
            use dbflux_driver_remote::ConfirmationPrompter as _;
            confirmations.confirm(dbflux_driver_remote::ConfirmationRequest {
                machine: "vps-agents".to_string(),
                profile_name: "shop-eu".to_string(),
                environment: Some(dbflux_core::ConnectionEnvironment::Production),
                operation: "DELETE FROM sessions".to_string(),
                phrase: "shop-eu".to_string(),
                reasons: vec!["environment_confirm_typed".to_string()],
                expires_in: std::time::Duration::from_secs(30),
            })
        }
    });
    let pending = {
        use futures::StreamExt as _;
        futures::executor::block_on(questions.next()).expect("a question")
    };
    harness.window.update(|window, cx| {
        modal.update(cx, |modal, cx| modal.ask(pending, window, cx));
    });
    harness.window.run_until_parked();
    assert!(
        harness.window.update(|_, cx| modal.read(cx).is_visible()),
        "the workspace shows the machine's question"
    );
    // Run anyway is enabled by the phrase, and a disabled button is not
    // something to click.
    harness.window.update(|window, cx| {
        modal.update(cx, |modal, cx| modal.type_for_test("shop-eu", window, cx));
    });
    harness.window.update(|window, _| window.refresh());
    harness.window.run_until_parked();

    let frame = harness.capture.frame(harness.window);
    let covered = shell_coverage()
        .with_surface(dbflux_ui_base::keyboard_coverage::MODAL_CHROME)
        .with_surface(REMOTE_CONFIRMATION)
        .assert_covered(&frame);
    assert!(
        covered.iter().any(|id| id == "remote-confirm-run"),
        "{covered:?}"
    );
    assert!(
        covered.iter().any(|id| id == "remote-confirm-cancel"),
        "{covered:?}"
    );

    harness.keys("escape");
    assert!(
        !harness.window.update(|_, cx| modal.read(cx).is_visible()),
        "Escape declines"
    );
    assert_eq!(asking.join().unwrap(), None);
}

#[gpui::test]
fn the_workspace_tells_the_operator_of_an_action_a_machine_did_not_audit(cx: &mut TestAppContext) {
    let harness = open_workspace(cx);
    let audit_notices = harness.window.update(|_, cx| {
        harness
            .workspace
            .read(cx)
            .app_state
            .read(cx)
            .remote_audit_notices()
            .clone()
    });

    assert!(
        audit_notices.take().is_none(),
        "the workspace already shows the notices a machine sends"
    );
}

#[gpui::test]
fn the_tab_bar_is_covered(cx: &mut TestAppContext) {
    let mut harness = open_workspace(cx);
    harness.open_query_tab();
    harness.open_query_tab();

    harness.assert_covered(&[]);
}

#[gpui::test]
fn the_sidebar_connect_failure_block_is_covered(cx: &mut TestAppContext) {
    let mut harness = open_workspace(cx);
    harness.add_profile_with_connect_failure();

    let frame = harness.capture.frame(harness.window);
    let checked = shell_coverage().assert_covered(&frame);

    for button in ["review-host-key", "retry", "edit", "audit", "dismiss"] {
        let prefix = format!("connect-failure-{button}-");
        assert!(
            checked.iter().any(|id| id.starts_with(&prefix)),
            "the error block must draw its {button} button, checked: {checked:?}"
        );
    }
}

#[gpui::test]
fn the_tasks_panel_status_bar_and_toasts_are_covered(cx: &mut TestAppContext) {
    let mut harness = open_workspace(cx);
    harness.open_query_tab();
    harness.start_tasks_and_report_an_error();
    harness.keys("ctrl-shift-4 space");

    harness.keys("ctrl-shift-y");
    let toast_menu = harness.pane_actions_menu_entries();
    assert!(
        toast_menu.iter().any(|entry| entry == "toast-dismiss"),
        "{toast_menu:?}"
    );

    harness.assert_covered(&toast_menu);
}

#[gpui::test]
fn the_notifications_popover_is_covered(cx: &mut TestAppContext) {
    let mut harness = open_workspace(cx);
    harness.start_tasks_and_report_an_error();

    // The error's toast stays on screen under the popover.
    harness.keys("ctrl-shift-y");
    let toast_menu = harness.pane_actions_menu_entries();
    harness.keys("escape");

    harness.keys("ctrl-shift-b");

    let workspace = harness.workspace.clone();
    assert!(
        harness
            .window
            .update(|_, cx| workspace.read(cx).notifications.is_open())
    );

    harness.assert_covered(&toast_menu);
}

/// Opens the pane `build` makes as the active tab, then moves the keyboard
/// from the sidebar into it with Ctrl+L, as a user would.
fn open_tab_and_enter_it(
    harness: &mut Harness<'_>,
    build: impl FnOnce(
        Entity<AppStateEntity>,
        &mut gpui::Window,
        &mut gpui::App,
    ) -> dbflux_ui_document::pane::PaneHandle,
) {
    let workspace = harness.workspace.clone();
    harness.window.update(|window, cx| {
        let app_state = workspace.read(cx).app_state.clone();
        let pane = build(app_state, window, cx);
        workspace.update(cx, |workspace, cx| {
            workspace.tab_manager.update(cx, |manager, cx| {
                manager.open(crate::ui::document::Tab::Pane(Box::new(pane)), cx)
            });
        });
    });
    harness.window.run_until_parked();

    harness.keys("ctrl-shift-1 ctrl-l");
    let target = harness
        .window
        .update(|_, cx| harness.workspace.read(cx).focus_target);
    assert_eq!(
        target,
        crate::keymap::FocusTarget::Document,
        "Ctrl+L moves from the sidebar into the document"
    );
}

impl Harness<'_> {
    fn active_context(&mut self) -> ContextId {
        let workspace = self.workspace.clone();
        self.window
            .update(|_, cx| workspace.update(cx, |workspace, cx| workspace.active_context(cx)))
    }
}

#[gpui::test]
fn ctrl_shift_a_opens_the_audit_viewer_and_ctrl_e_its_export_menu(cx: &mut TestAppContext) {
    let mut harness = open_workspace(cx);

    harness.keys("ctrl-shift-a");
    assert_eq!(harness.active_context(), ContextId::Audit);

    harness.keys("ctrl-e");
    assert_eq!(
        harness.active_context(),
        ContextId::ContextMenu,
        "Ctrl+E opens the export menu"
    );
}

#[gpui::test]
fn the_keyboard_reaches_a_dashboard_and_m_lists_its_actions(cx: &mut TestAppContext) {
    use dbflux_components::common::time_range::view::TimeRangePanel;
    use dbflux_components::saved_chart::SavedChartRefreshPolicy;
    use dbflux_ui_document::DashboardDocument;

    let mut harness = open_workspace(cx);
    open_tab_and_enter_it(&mut harness, |app_state, window, cx| {
        let time_range = cx.new(|cx| TimeRangePanel::new("24h", Some(3), window, cx));
        let dashboard = cx.new(|cx| {
            DashboardDocument::new(
                uuid::Uuid::nil(),
                "Dashboard".to_string(),
                Vec::new(),
                time_range,
                None,
                SavedChartRefreshPolicy::Off,
                false,
                app_state,
                cx,
            )
        });
        DashboardDocument::into_pane(dashboard, cx)
    });
    assert_eq!(harness.active_context(), ContextId::Dashboard);

    harness.keys("m");
    let entries = harness.pane_actions_menu_entries();
    assert!(
        entries.iter().any(|entry| entry == "dashboard-refresh"),
        "{entries:?}"
    );
}

#[gpui::test]
fn the_keyboard_reaches_the_bucket_list_and_m_lists_its_actions(cx: &mut TestAppContext) {
    use dbflux_ui_document::BucketsTableDocument;

    let mut harness = open_workspace(cx);
    open_tab_and_enter_it(&mut harness, |app_state, window, cx| {
        let buckets =
            cx.new(|cx| BucketsTableDocument::new(uuid::Uuid::new_v4(), app_state, window, cx));
        BucketsTableDocument::into_pane(buckets, cx)
    });

    harness.keys("m");
    let entries = harness.pane_actions_menu_entries();
    assert!(
        entries.iter().any(|entry| entry == "buckets-new"),
        "{entries:?}"
    );
}

#[gpui::test]
fn the_keyboard_reaches_the_object_browser_and_m_lists_its_actions(cx: &mut TestAppContext) {
    use dbflux_ui_document::ObjectBrowserDocument;

    let mut harness = open_workspace(cx);
    open_tab_and_enter_it(&mut harness, |app_state, window, cx| {
        let browser = cx.new(|cx| {
            ObjectBrowserDocument::new(
                uuid::Uuid::new_v4(),
                "my-bucket".to_string(),
                app_state,
                window,
                cx,
            )
        });
        ObjectBrowserDocument::into_pane(browser, cx)
    });

    harness.keys("m");
    let entries = harness.pane_actions_menu_entries();
    assert!(
        entries.iter().any(|entry| entry == "object-browser-upload"),
        "{entries:?}"
    );
}

#[gpui::test]
fn the_keyboard_reaches_the_key_value_browser_and_o_opens_new_key(cx: &mut TestAppContext) {
    use dbflux_ui_document::KeyValueDocument;

    let mut harness = open_workspace(cx);
    open_tab_and_enter_it(&mut harness, |app_state, window, cx| {
        let document = cx.new(|cx| {
            KeyValueDocument::new(uuid::Uuid::nil(), "0".to_string(), app_state, window, cx)
        });
        KeyValueDocument::into_pane(document, cx)
    });
    assert_eq!(harness.active_context(), ContextId::Results);

    harness.keys("o");
    assert_eq!(
        harness.active_context(),
        ContextId::FormNavigation,
        "O opens the New key dialog"
    );
}

#[gpui::test]
fn the_keyboard_reaches_a_schema_diff_and_m_lists_its_actions(cx: &mut TestAppContext) {
    use dbflux_core::{ConnectionProfile, DbConfig};
    use dbflux_ui_document::schema_diff::SchemaDiffDocument;

    let mut harness = open_workspace(cx);
    open_tab_and_enter_it(&mut harness, |app_state, window, cx| {
        let profile = ConnectionProfile::new("test", DbConfig::default_sqlite());
        let profile_id = profile.id;
        app_state.update(cx, |state, _| state.add_profile_in_folder(profile, None));

        let diff = cx.new(|cx| {
            SchemaDiffDocument::new(profile_id, Some("db".into()), app_state, window, cx)
        });
        SchemaDiffDocument::into_pane(diff, cx)
    });

    harness.keys("m");
    let entries = harness.pane_actions_menu_entries();
    assert!(
        entries.iter().any(|entry| entry == "schema-diff-compute"),
        "{entries:?}"
    );
}

#[gpui::test]
fn the_sync_item_of_the_status_bar_is_covered(cx: &mut TestAppContext) {
    use crate::ui::views::status_bar::tests::sync_item::NoKeyring;
    use dbflux_app::sync::worker::{Status, SyncEvent, SyncState};

    cx.executor().allow_parking();
    let harness = open_workspace(cx);
    let workspace = harness.workspace.clone();
    harness.window.update(|window, cx| {
        let app_state = workspace.read(cx).app_state.clone();
        let sync = dbflux_ui_base::sync::test_support::install(
            &app_state,
            std::sync::Arc::new(NoKeyring),
            cx,
        );
        let offline = SyncState {
            status: Status::Offline,
            ..SyncState::default()
        };
        sync.update(cx, |sync, cx| sync.tell(SyncEvent::State(offline), cx));
        window.refresh();
    });
    harness.window.run_until_parked();

    let frame = harness.capture.frame(harness.window);
    let covered = shell_coverage().assert_covered(&frame);
    assert!(
        covered.iter().any(|id| id == "status-bar-sync"),
        "{covered:?}"
    );
}
