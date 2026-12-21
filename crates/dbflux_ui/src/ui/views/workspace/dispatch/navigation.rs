use super::*;

impl Workspace {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn dispatch_navigation(
        &mut self,
        cmd: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<bool> {
        match cmd {
            Command::ToggleCommandPalette => {
                self.toggle_command_palette(window, cx);
                Some(true)
            }

            Command::ToggleTasks => {
                self.toggle_tasks_panel(cx);
                Some(true)
            }
            Command::ToggleSidebar => {
                self.toggle_sidebar(cx);
                Some(true)
            }
            Command::ToggleFullScreen => {
                window.toggle_fullscreen();
                Some(true)
            }
            Command::ToggleNotifications => {
                self.toggle_notifications(window, cx);
                Some(true)
            }
            Command::OpenToastActions => Some(self.open_toast_actions(window, cx)),
            Command::ShowConnectionsView => {
                self.show_sidebar_view(SidebarTab::Connections, cx);
                Some(true)
            }
            Command::ShowScriptsView => {
                self.show_sidebar_view(SidebarTab::Scripts, cx);
                Some(true)
            }
            Command::ShowDashboardsView => {
                self.show_sidebar_view(SidebarTab::Dashboards, cx);
                Some(true)
            }
            Command::FocusSidebar => {
                self.set_focus(FocusTarget::Sidebar, window, cx);
                Some(true)
            }
            Command::FocusEditor => {
                self.set_focus(FocusTarget::Document, window, cx);
                self.tab_manager.update(cx, |mgr, cx| {
                    // Documents that don't handle FocusEditor still get FocusUp.
                    if !mgr.dispatch_active(Command::FocusEditor, window, cx) {
                        mgr.dispatch_active(Command::FocusUp, window, cx);
                    }
                });
                Some(true)
            }
            Command::FocusResults => {
                self.set_focus(FocusTarget::Document, window, cx);
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::FocusDown, window, cx);
                });
                Some(true)
            }

            // A form a document shows over itself (the key-value New key and
            // Add member dialogs) takes Tab for its own fields.
            Command::CycleFocusForward | Command::CycleFocusBackward
                if self.active_context(cx) == ContextId::FormNavigation
                    && self
                        .tab_manager
                        .update(cx, |mgr, cx| mgr.dispatch_active(cmd, window, cx)) =>
            {
                Some(true)
            }
            Command::CycleFocusForward => {
                let next = self.next_focus_target(cx);
                self.set_focus(next, window, cx);
                Some(true)
            }
            Command::CycleFocusBackward => {
                let prev = self.prev_focus_target(cx);
                self.set_focus(prev, window, cx);
                Some(true)
            }

            Command::SelectNext => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    if self.sidebar.read(cx).has_context_menu_open() {
                        self.sidebar
                            .update(cx, |s, cx| s.context_menu_select_next(cx));
                    } else {
                        self.sidebar.update(cx, |s, cx| s.select_next(cx));
                    }
                    true
                }
                FocusTarget::Document => {
                    self.tab_manager.update(cx, |mgr, cx| {
                        mgr.dispatch_active(Command::SelectNext, window, cx);
                    });
                    true
                }
                FocusTarget::BackgroundTasks => {
                    self.tasks_panel
                        .update(cx, |panel, cx| panel.select_next(cx));
                    true
                }
            }),

            Command::SelectPrev => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    if self.sidebar.read(cx).has_context_menu_open() {
                        self.sidebar
                            .update(cx, |s, cx| s.context_menu_select_prev(cx));
                    } else {
                        self.sidebar.update(cx, |s, cx| s.select_prev(cx));
                    }
                    true
                }
                FocusTarget::Document => {
                    self.tab_manager.update(cx, |mgr, cx| {
                        mgr.dispatch_active(Command::SelectPrev, window, cx);
                    });
                    true
                }
                FocusTarget::BackgroundTasks => {
                    self.tasks_panel
                        .update(cx, |panel, cx| panel.select_prev(cx));
                    true
                }
            }),

            Command::SelectFirst => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    if self.sidebar.read(cx).has_context_menu_open() {
                        self.sidebar
                            .update(cx, |s, cx| s.context_menu_select_first(cx));
                    } else {
                        self.sidebar.update(cx, |s, cx| s.select_first(cx));
                    }
                    true
                }
                FocusTarget::Document => {
                    self.tab_manager.update(cx, |mgr, cx| {
                        mgr.dispatch_active(Command::SelectFirst, window, cx);
                    });
                    true
                }
                FocusTarget::BackgroundTasks => {
                    self.tasks_panel
                        .update(cx, |panel, cx| panel.select_first(cx));
                    true
                }
            }),

            Command::SelectLast => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    if self.sidebar.read(cx).has_context_menu_open() {
                        self.sidebar
                            .update(cx, |s, cx| s.context_menu_select_last(cx));
                    } else {
                        self.sidebar.update(cx, |s, cx| s.select_last(cx));
                    }
                    true
                }
                FocusTarget::Document => {
                    self.tab_manager.update(cx, |mgr, cx| {
                        mgr.dispatch_active(Command::SelectLast, window, cx);
                    });
                    true
                }
                FocusTarget::BackgroundTasks => {
                    self.tasks_panel
                        .update(cx, |panel, cx| panel.select_last(cx));
                    true
                }
            }),

            Command::Execute => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    if self.sidebar.read(cx).has_context_menu_open() {
                        self.sidebar.update(cx, |s, cx| s.context_menu_execute(cx));
                    } else {
                        self.sidebar.update(cx, |s, cx| s.execute(cx));
                    }
                    true
                }
                FocusTarget::Document => {
                    self.tab_manager.update(cx, |mgr, cx| {
                        mgr.dispatch_active(Command::Execute, window, cx);
                    });
                    true
                }
                _ => false,
            }),

            Command::ExpandCollapse => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    self.sidebar.update(cx, |s, cx| s.expand_collapse(cx));
                    true
                }
                FocusTarget::Document => self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ExpandCollapse, window, cx)
                }),
                FocusTarget::BackgroundTasks => self
                    .tasks_panel
                    .update(cx, |panel, cx| panel.toggle_selected_output(cx)),
            }),

            Command::ColumnLeft => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    if self.sidebar.read(cx).has_context_menu_open() {
                        let went_back = self.sidebar.update(cx, |s, cx| s.context_menu_go_back(cx));
                        if !went_back {
                            self.sidebar.update(cx, |s, cx| s.close_context_menu(cx));
                        }
                    } else {
                        self.sidebar.update(cx, |s, cx| s.collapse(cx));
                    }
                    true
                }
                FocusTarget::Document => {
                    self.tab_manager.update(cx, |mgr, cx| {
                        mgr.dispatch_active(Command::ColumnLeft, window, cx);
                    });
                    true
                }
                _ => false,
            }),

            Command::ColumnRight => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    if self.sidebar.read(cx).has_context_menu_open() {
                        self.sidebar.update(cx, |s, cx| s.context_menu_execute(cx));
                    } else {
                        self.sidebar.update(cx, |s, cx| s.expand(cx));
                    }
                    true
                }
                FocusTarget::Document => {
                    self.tab_manager.update(cx, |mgr, cx| {
                        mgr.dispatch_active(Command::ColumnRight, window, cx);
                    });
                    true
                }
                _ => false,
            }),

            Command::TogglePanel => Some(match self.focus_target {
                FocusTarget::Document => {
                    self.tab_manager.update(cx, |mgr, cx| {
                        mgr.dispatch_active(Command::TogglePanel, window, cx);
                    });
                    true
                }
                FocusTarget::BackgroundTasks => {
                    self.toggle_tasks_panel(cx);
                    true
                }
                _ => false,
            }),

            Command::FocusToolbar => {
                // Route to active document
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::FocusToolbar, window, cx);
                });
                Some(true)
            }

            Command::ToggleFavorite => Some(false),

            // Directional focus navigation
            // Layout:  Sidebar | Document
            //                  | BackgroundTasks
            Command::FocusLeft => Some(self.handle_focus_left(window, cx)),

            Command::FocusRight => Some(self.handle_focus_right(window, cx)),

            Command::FocusDown => Some(self.handle_focus_down(window, cx)),

            Command::FocusUp => Some(self.handle_focus_up(window, cx)),

            Command::FocusBackgroundTasks => {
                self.set_focus(FocusTarget::BackgroundTasks, window, cx);
                Some(true)
            }

            Command::Rename => Some(if self.focus_target == FocusTarget::Sidebar {
                self.sidebar
                    .update(cx, |s, cx| s.start_rename_selected(window, cx));
                true
            } else if self.focus_target == FocusTarget::Document {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::Rename, window, cx);
                });
                true
            } else {
                false
            }),

            Command::Delete => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    self.sidebar
                        .update(cx, |s, cx| s.request_delete_selected(cx));
                    true
                }
                FocusTarget::Document => {
                    self.tab_manager.update(cx, |mgr, cx| {
                        mgr.dispatch_active(Command::Delete, window, cx);
                    });
                    true
                }
                FocusTarget::BackgroundTasks => self
                    .tasks_panel
                    .update(cx, |panel, cx| panel.dismiss_selected(cx)),
            }),

            Command::CancelTask => Some(
                self.focus_target == FocusTarget::BackgroundTasks
                    && self
                        .tasks_panel
                        .update(cx, |panel, cx| panel.cancel_selected(cx)),
            ),

            Command::ClearFinishedTasks => {
                self.tasks_panel
                    .update(cx, |panel, cx| panel.clear_finished(cx));
                Some(true)
            }

            Command::CreateFolder => {
                if self.focus_target == FocusTarget::Sidebar {
                    // Dashboards have no folders, so the key is left for another handler.
                    Some(self.sidebar.update(cx, |s, cx| match s.active_tab() {
                        dbflux_ui_sidebar::SidebarTab::Connections => {
                            s.create_root_folder(cx);
                            true
                        }
                        dbflux_ui_sidebar::SidebarTab::Scripts => {
                            s.create_script_folder(cx);
                            true
                        }
                        dbflux_ui_sidebar::SidebarTab::Dashboards => false,
                    }))
                } else {
                    Some(false)
                }
            }

            Command::SidebarNextTab => {
                if self.focus_target == FocusTarget::Sidebar {
                    self.sidebar.update(cx, |s, cx| s.cycle_tab(cx));
                    Some(true)
                } else {
                    Some(false)
                }
            }

            Command::SidebarPrevTab => {
                if self.focus_target == FocusTarget::Sidebar {
                    self.sidebar.update(cx, |s, cx| s.cycle_tab_back(cx));
                    Some(true)
                } else {
                    Some(false)
                }
            }

            Command::FocusSearch => Some(if self.focus_target == FocusTarget::Sidebar {
                self.sidebar.update(cx, |sidebar, cx| {
                    sidebar.focus_active_search(window, cx);
                });
                true
            } else if self.focus_target == FocusTarget::Document {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::FocusSearch, window, cx);
                });
                true
            } else {
                false
            }),

            Command::OpenItemMenu => {
                if self.focus_target == FocusTarget::Sidebar {
                    let position = self.sidebar.read(cx).selected_item_menu_position(cx);
                    self.sidebar
                        .update(cx, |s, cx| s.open_item_menu(position, cx));
                    Some(true)
                } else {
                    Some(false)
                }
            }

            Command::ExtendSelectNext => {
                if self.focus_target == FocusTarget::Sidebar {
                    self.sidebar.update(cx, |s, cx| s.extend_select_next(cx));
                    Some(true)
                } else {
                    Some(false)
                }
            }

            Command::ExtendSelectPrev => {
                if self.focus_target == FocusTarget::Sidebar {
                    self.sidebar.update(cx, |s, cx| s.extend_select_prev(cx));
                    Some(true)
                } else {
                    Some(false)
                }
            }

            Command::ToggleSelection => {
                if self.focus_target == FocusTarget::Sidebar {
                    self.sidebar
                        .update(cx, |s, cx| s.toggle_current_selection(cx));
                    Some(true)
                } else {
                    Some(false)
                }
            }

            Command::MoveSelectedUp => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    self.sidebar
                        .update(cx, |s, cx| s.move_selected_items(-1, cx));
                    true
                }
                FocusTarget::Document => self
                    .tab_manager
                    .update(cx, |mgr, cx| mgr.dispatch_active(cmd, window, cx)),
                FocusTarget::BackgroundTasks => false,
            }),

            Command::MoveSelectedDown => Some(match self.focus_target {
                FocusTarget::Sidebar => {
                    self.sidebar
                        .update(cx, |s, cx| s.move_selected_items(1, cx));
                    true
                }
                FocusTarget::Document => self
                    .tab_manager
                    .update(cx, |mgr, cx| mgr.dispatch_active(cmd, window, cx)),
                FocusTarget::BackgroundTasks => false,
            }),

            // Paging belongs to the focused document (a side panel it
            // draws, a builder rail); the other panes have no pages.
            Command::PageDown | Command::PageUp => Some(match self.focus_target {
                FocusTarget::Document => self
                    .tab_manager
                    .update(cx, |mgr, cx| mgr.dispatch_active(cmd, window, cx)),
                _ => false,
            }),

            _ => None,
        }
    }

    fn handle_focus_left(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        // Only try document dispatch in the context bar and in a side panel
        // the document owns (Ctrl+H goes back to the document); in the grid
        // FocusLeft would be swallowed by DataGridPanel column navigation.
        let active_ctx = self
            .tab_manager
            .read(cx)
            .active_tab()
            .map(|tab| tab.active_context(cx));
        if active_ctx.is_some_and(document_owns_focus_left)
            && self.tab_manager.update(cx, |mgr, cx| {
                mgr.dispatch_active(Command::FocusLeft, window, cx)
            })
        {
            return true;
        }

        // If a document is active (its context is visible), treat
        // focus_target as Document even if the internal field is stale —
        // this covers the case where the audit or results view received
        // keyboard focus before any mouse click updated focus_target.
        let effective_target = match active_ctx {
            Some(ctx)
                if ctx == ContextId::Audit
                    || ctx == ContextId::Results
                    || ctx == ContextId::Editor =>
            {
                FocusTarget::Document
            }
            _ => self.focus_target,
        };

        match effective_target {
            FocusTarget::Document | FocusTarget::BackgroundTasks => {
                self.set_focus(FocusTarget::Sidebar, window, cx);
                true
            }
            _ => false,
        }
    }

    fn handle_focus_right(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        // The context bar moves between its controls, and a result grid
        // moves into the side panel it has open (the value panel, row
        // inspector or query builder in the inspector rail).
        let active_ctx = self
            .tab_manager
            .read(cx)
            .active_tab()
            .map(|tab| tab.active_context(cx));
        if active_ctx.is_some_and(document_owns_focus_right)
            && self.tab_manager.update(cx, |mgr, cx| {
                mgr.dispatch_active(Command::FocusRight, window, cx)
            })
        {
            return true;
        }

        match self.focus_target {
            FocusTarget::Sidebar => {
                self.set_focus(FocusTarget::Document, window, cx);
                true
            }
            _ => false,
        }
    }

    fn handle_focus_down(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        // First try the active document (for internal editor->results navigation)
        if self.tab_manager.update(cx, |mgr, cx| {
            mgr.dispatch_active(Command::FocusDown, window, cx)
        }) {
            return true;
        }
        // Workspace-level: Document -> BackgroundTasks, only while the tasks
        // panel is expanded; collapsed, it renders nothing to move onto.
        let tasks_expanded = self.tasks_state.is_expanded();
        let next = match self.focus_target {
            FocusTarget::Document if tasks_expanded => FocusTarget::BackgroundTasks,
            FocusTarget::BackgroundTasks => FocusTarget::Document,
            _ => return false,
        };
        self.set_focus(next, window, cx);
        true
    }

    fn handle_focus_up(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        // First try the active document (for internal results->editor navigation)
        if self.tab_manager.update(cx, |mgr, cx| {
            mgr.dispatch_active(Command::FocusUp, window, cx)
        }) {
            return true;
        }
        // Workspace-level: BackgroundTasks -> Document, and Document ->
        // BackgroundTasks only while the tasks panel is expanded.
        let tasks_expanded = self.tasks_state.is_expanded();
        let prev = match self.focus_target {
            FocusTarget::BackgroundTasks => FocusTarget::Document,
            FocusTarget::Document if tasks_expanded => FocusTarget::BackgroundTasks,
            _ => return false,
        };
        self.set_focus(prev, window, cx);
        true
    }
}

/// Contexts in which Ctrl+H is the document's own: the context bar, and a side
/// panel the document owns (Ctrl+H goes back to the document).
fn document_owns_focus_left(context: ContextId) -> bool {
    matches!(
        context,
        ContextId::ContextBar
            | ContextId::Inspector
            | ContextId::QueryBuilder
            | ContextId::DocumentBuilder
            | ContextId::SchemaInspector
    )
}

/// Contexts in which Ctrl+L is the document's own: the context bar, a result
/// grid moving into its side panel, and the schema diagram moving into the
/// inspector of the selected table.
fn document_owns_focus_right(context: ContextId) -> bool {
    matches!(
        context,
        ContextId::ContextBar
            | ContextId::Results
            | ContextId::Inspector
            | ContextId::QueryBuilder
            | ContextId::DocumentBuilder
            | ContextId::SchemaViz
    )
}

#[cfg(test)]
mod schema_designer_focus_tests {
    use super::{document_owns_focus_left, document_owns_focus_right};
    use crate::keymap::ContextId;

    #[test]
    fn the_schema_diagram_and_its_inspector_own_the_horizontal_focus_keys() {
        assert!(document_owns_focus_right(ContextId::SchemaViz));
        assert!(document_owns_focus_left(ContextId::SchemaInspector));
    }

    #[test]
    fn the_schema_diagram_still_hands_ctrl_h_to_the_sidebar() {
        assert!(!document_owns_focus_left(ContextId::SchemaViz));
        assert!(!document_owns_focus_right(ContextId::SchemaInspector));
    }

    #[test]
    fn the_existing_document_contexts_keep_their_routing() {
        for context in [ContextId::ContextBar, ContextId::Inspector] {
            assert!(document_owns_focus_left(context));
            assert!(document_owns_focus_right(context));
        }
        assert!(document_owns_focus_right(ContextId::Results));
        assert!(!document_owns_focus_left(ContextId::Results));
    }
}

#[cfg(test)]
mod side_island_tests {
    // Explicit imports rather than a glob: combining one with `#[gpui::test]`
    // sends the macro expansion into unbounded recursion.
    use crate::keymap::{ContextId, FocusTarget};
    use crate::ui::document::{DataDocument, Tab};
    use crate::ui::views::workspace::Workspace;
    use dbflux_core::{ColumnKind, ColumnMeta, QueryResult, Value};
    use dbflux_ui_base::AppStateEntity;
    use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::Duration;

    fn open_workspace(cx: &mut TestAppContext) -> (Entity<Workspace>, &mut VisualTestContext) {
        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(dbflux_ui_base::keymap::init_keymap);

        let app_state: Entity<AppStateEntity> = cx.update(|cx| {
            cx.new(|_| {
                let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                    .expect("in-memory storage");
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
        let workspace = holder.borrow().clone().expect("workspace created");
        window.run_until_parked();

        (workspace, window)
    }

    fn keys(window: &mut VisualTestContext, keystrokes: &str) {
        for keystroke in keystrokes.split(' ') {
            window.simulate_keystrokes(keystroke);
            window.update(|window, _| window.refresh());
            window.run_until_parked();
        }
    }

    fn context(workspace: &Entity<Workspace>, window: &mut VisualTestContext) -> ContextId {
        window.update(|_, cx| workspace.update(cx, |workspace, cx| workspace.active_context(cx)))
    }

    /// In a result tab, Ctrl+L moves the keyboard from the grid into the
    /// value panel the workspace draws in its inspector rail, and Ctrl+H
    /// brings it back to the grid.
    #[gpui::test]
    fn ctrl_l_enters_the_inspector_rail_and_ctrl_h_returns(cx: &mut TestAppContext) {
        let (workspace, window) = open_workspace(cx);

        window.update(|window, cx| {
            window.activate_window();
            workspace.update(cx, |workspace, cx| {
                let app_state = workspace.app_state.clone();
                let result = QueryResult::table(
                    vec![ColumnMeta {
                        name: "name".to_string(),
                        type_name: "text".to_string(),
                        kind: ColumnKind::Text,
                        nullable: true,
                        is_primary_key: false,
                    }],
                    vec![vec![Value::Text("first".to_string())]],
                    None,
                    Duration::ZERO,
                );
                let document = cx.new(|cx| {
                    DataDocument::new_for_result(
                        Arc::new(result),
                        "SELECT name FROM users".to_string(),
                        "users".to_string(),
                        app_state,
                        window,
                        cx,
                    )
                });
                let pane = DataDocument::into_pane(document, cx);
                workspace.tab_manager.update(cx, |manager, cx| {
                    manager.open(Tab::Pane(Box::new(pane)), cx)
                });
                workspace.set_focus(FocusTarget::Document, window, cx);
            });
        });
        window.run_until_parked();

        keys(window, "j v");
        assert!(
            window.update(|_, cx| workspace.read(cx).workspace_inspector.read(cx).is_open()),
            "`v` opens the value panel in the rail"
        );
        assert_eq!(context(&workspace, window), ContextId::Results);

        keys(window, "ctrl-l");
        assert_eq!(
            context(&workspace, window),
            ContextId::Inspector,
            "Ctrl+L moves the keyboard into the rail"
        );

        keys(window, "ctrl-h");
        assert_eq!(
            context(&workspace, window),
            ContextId::Results,
            "Ctrl+H returns to the grid"
        );
        assert_eq!(
            window.update(|_, cx| workspace.read(cx).focus_target),
            FocusTarget::Document,
            "Ctrl+H from the rail stops at the grid, not the sidebar"
        );
    }

    /// The rail keys of a document's side rail (add, add group, paging)
    /// reach the active document instead of falling through every dispatch
    /// domain.
    #[gpui::test]
    fn rail_commands_reach_the_active_document(cx: &mut TestAppContext) {
        use crate::keymap::{Command, CommandDispatcher as _};

        let (workspace, window) = open_workspace(cx);

        window.update(|window, cx| {
            workspace.update(cx, |workspace, cx| {
                let app_state = workspace.app_state.clone();
                let result = QueryResult::table(
                    vec![ColumnMeta {
                        name: "name".to_string(),
                        type_name: "text".to_string(),
                        kind: ColumnKind::Text,
                        nullable: true,
                        is_primary_key: false,
                    }],
                    vec![vec![Value::Text("first".to_string())]],
                    None,
                    Duration::ZERO,
                );
                let document = cx.new(|cx| {
                    DataDocument::new_for_result(
                        Arc::new(result),
                        "SELECT name FROM users".to_string(),
                        "users".to_string(),
                        app_state,
                        window,
                        cx,
                    )
                });
                let pane = DataDocument::into_pane(document, cx);
                workspace.tab_manager.update(cx, |manager, cx| {
                    manager.open(Tab::Pane(Box::new(pane)), cx)
                });
                workspace.set_focus(FocusTarget::Document, window, cx);
            });
        });
        window.run_until_parked();

        for command in [
            Command::AddItem,
            Command::AddGroup,
            Command::PageDown,
            Command::PageUp,
            Command::MoveSelectedUp,
            Command::MoveSelectedDown,
        ] {
            window.update(|window, cx| {
                workspace.update(cx, |workspace, cx| workspace.dispatch(command, window, cx));
            });
        }
        assert_eq!(context(&workspace, window), ContextId::Results);
    }

    /// An Escape nothing consumes leaves the keyboard in the focused pane.
    /// Moving it to the workspace root would leave the pane's key handlers
    /// without focus until a click.
    #[gpui::test]
    fn unconsumed_escape_keeps_the_keyboard_in_the_document(cx: &mut TestAppContext) {
        let (workspace, window) = open_workspace(cx);

        window.update(|window, cx| {
            window.activate_window();
            workspace.update(cx, |workspace, cx| {
                let app_state = workspace.app_state.clone();
                let result = QueryResult::table(
                    vec![ColumnMeta {
                        name: "name".to_string(),
                        type_name: "text".to_string(),
                        kind: ColumnKind::Text,
                        nullable: true,
                        is_primary_key: false,
                    }],
                    vec![vec![Value::Text("first".to_string())]],
                    None,
                    Duration::ZERO,
                );
                let document = cx.new(|cx| {
                    DataDocument::new_for_result(
                        Arc::new(result),
                        "SELECT name FROM users".to_string(),
                        "users".to_string(),
                        app_state,
                        window,
                        cx,
                    )
                });
                let pane = DataDocument::into_pane(document, cx);
                workspace.tab_manager.update(cx, |manager, cx| {
                    manager.open(Tab::Pane(Box::new(pane)), cx)
                });
                workspace.set_focus(FocusTarget::Document, window, cx);
            });
        });
        window.run_until_parked();

        keys(window, "escape escape");
        assert_keyboard_in_document(&workspace, window);

        // The command palette and the workspace prompts park the keyboard on
        // the root while the document stays the focus target.
        window.update(|window, cx| {
            workspace.update(cx, |workspace, cx| workspace.focus_handle.focus(window, cx));
        });
        keys(window, "escape");
        assert_keyboard_in_document(&workspace, window);
    }

    fn assert_keyboard_in_document(workspace: &Entity<Workspace>, window: &mut VisualTestContext) {
        let (root_focused, focus_target) = window.update(|window, cx| {
            let workspace = workspace.read(cx);
            (
                workspace.focus_handle.is_focused(window),
                workspace.focus_target,
            )
        });
        assert_eq!(focus_target, FocusTarget::Document);
        assert!(
            !root_focused,
            "Esc must not park the keyboard on the workspace root"
        );
        assert!(
            window.update(|window, cx| window.focused(cx).is_some()),
            "Esc must leave an element with keyboard focus"
        );
    }

    /// Esc in the text view hands the keyboard to the table; a second Esc
    /// must not put it back in the text.
    #[gpui::test]
    fn second_escape_does_not_reenter_the_text_view(cx: &mut TestAppContext) {
        use crate::ui::document::delimited::DelimitedDocument;

        let (workspace, window) = open_workspace(cx);
        let directory = std::env::temp_dir().join(format!("dbflux-escape-{}", std::process::id()));
        std::fs::create_dir_all(&directory).expect("create temporary directory");
        let path = directory.join("cities.csv");
        std::fs::write(&path, "name,city\nAna,Lima\nBo,Quito\n").expect("write csv");

        window.update(|window, cx| {
            window.activate_window();
            workspace.update(cx, |workspace, cx| {
                let document = cx.new(|cx| DelimitedDocument::open_local(path.clone(), cx));
                let pane = DelimitedDocument::into_pane(document, cx);
                workspace.tab_manager.update(cx, |manager, cx| {
                    manager.open(Tab::Pane(Box::new(pane)), cx)
                });
                workspace.set_focus(FocusTarget::Document, window, cx);
            });
        });
        window.run_until_parked();

        keys(window, "t");
        assert_eq!(context(&workspace, window), ContextId::TextInput);
        keys(window, "escape");
        assert_ne!(
            context(&workspace, window),
            ContextId::TextInput,
            "the first Esc steps out of the text"
        );
        keys(window, "escape");
        assert_ne!(
            context(&workspace, window),
            ContextId::TextInput,
            "a second Esc must not re-enter the text"
        );

        std::fs::remove_dir_all(&directory).expect("remove temporary directory");
    }
}
