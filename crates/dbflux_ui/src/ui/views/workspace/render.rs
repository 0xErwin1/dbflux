use super::pane_actions::PaneActionsOwner;
use super::*;
use dbflux_components::composites::Island;
use dbflux_components::controls::Button;
use dbflux_components::modals::Modal;
use dbflux_components::modals::ModalVariant;
use dbflux_components::primitives::Text;
use dbflux_components::tokens::{
    ChromeColors, Feedback, IslandMetrics, MenuMetrics, ShellMetrics, TabMetrics,
};
use dbflux_ui_document::DocumentSidePanel;
use gpui::StyleRefinement;
use gpui_component::resizable::ResizablePanel;

/// Schedules `run` at the end of the current effect cycle instead of running
/// it inline (`Context::defer_in`). Commands that open native windows
/// (Settings, Connection Manager) must never be dispatched from inside
/// `Render::render`: opening a window while the workspace render pass is on
/// the stack nests a full window draw into it. The deferred callback runs at
/// most once; if the window closes before the cycle drains, the callback is
/// dropped rather than run.
fn defer_to_end_of_effect_cycle<T: 'static>(
    window: &Window,
    cx: &mut Context<T>,
    run: impl FnOnce(&mut T, &mut Window, &mut Context<T>) + 'static,
) {
    cx.defer_in(window, run);
}

/// Palette commands that open a separate native window. After these run, the
/// parent workspace must not steal focus back from the newly opened window;
/// the window activation inside the command owns the final focus.
fn palette_command_opens_native_window(command_id: &str) -> bool {
    matches!(command_id, "open_settings" | "open_connection_manager")
}

/// Palette commands that open a popover and move focus into it. Refocusing
/// the workspace afterwards would leave the popover open without the keys
/// that close it.
fn palette_command_focuses_a_popover(command_id: &str) -> bool {
    command_id == "toggle_notifications"
}

/// Palette commands that open a picker over the focused document and move
/// focus into its search input. The workspace still takes focus before the
/// command, leaving the closed palette's input, but must not take it again
/// afterwards: that refocus would pull the keys away from the picker.
fn palette_command_opens_a_picker(command_id: &str) -> bool {
    matches!(command_id, "insert_snippet" | "schema_find_table")
}

impl Workspace {
    /// Renders the active document from TabManager (v0.3).
    ///
    /// Routes through `TabManager::render_active` so that both `Legacy` and
    /// `Pane` tabs produce output. The old `active_document().map(render)` path
    /// returned `None` for `Pane` tabs, leaving `ChartDocument` with an empty
    /// canvas.
    fn render_active_document(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        self.tab_manager
            .update(cx, |mgr, cx| mgr.render_active(window, cx))
    }
}

/// The layout box of a cached overlay view: the whole parent, out of flow.
/// A cached view is laid out from this style instead of being measured from
/// its content.
fn overlay_cache_style() -> StyleRefinement {
    StyleRefinement::default().absolute().inset_0()
}

/// An overlay that draws nothing while closed: replayed from the view cache
/// until it opens. An open overlay is not cached, because its root is
/// `absolute().inset_0()`, and a cached view lays its root out as a layout
/// root, where those insets have no parent to stretch to and the overlay
/// shrinks to its content.
fn overlay_view<V: Render>(overlay: Entity<V>, open: bool) -> AnyElement {
    if open {
        overlay.into_any_element()
    } else {
        overlay.cached(overlay_cache_style()).into_any_element()
    }
}

/// A document's side panel as a full-height island after the document
/// island, `IslandMetrics::GAP` of desk on its left. A click inside makes the
/// document the focused area again, but leaves keyboard focus where the
/// panel put it (a search field, the panel itself).
/// Title, message, confirm label and variant of the sidebar's inline
/// confirmation: a declared root section action brings its own copy, every
/// other case is a delete or drop.
fn inline_confirm_copy(
    modal_state: &dbflux_ui_sidebar::DeleteModalState<'_>,
) -> (String, String, String, ModalVariant) {
    if let Some(action) = &modal_state.root_action {
        return (
            action.title.clone(),
            action.message.clone(),
            action.confirm_label.clone(),
            ModalVariant::Danger,
        );
    }

    let title = if modal_state.multi_count.is_some() {
        dbflux_i18n::t!("workspace.action.delete")
    } else if modal_state.is_ddl {
        dbflux_i18n::t!("workspace.action.drop")
    } else if modal_state.is_folder {
        dbflux_i18n::t!("workspace.action.delete_folder")
    } else {
        dbflux_i18n::t!("workspace.action.delete_connection")
    };

    let message = if let Some(count) = modal_state.multi_count {
        crate::ui::labels::workspace_delete_selected_message(count)
    } else if modal_state.is_ddl {
        crate::ui::labels::workspace_drop_object_message(
            modal_state.object_type,
            modal_state.item_name,
        )
    } else if modal_state.is_folder {
        crate::ui::labels::workspace_delete_folder_message(modal_state.item_name)
    } else {
        crate::ui::labels::workspace_delete_connection_message(modal_state.item_name)
    };

    if modal_state.is_ddl {
        (
            title,
            message,
            dbflux_i18n::t!("workspace.action.drop"),
            ModalVariant::Danger,
        )
    } else {
        (
            title,
            message,
            dbflux_i18n::t!("workspace.action.delete"),
            ModalVariant::Default,
        )
    }
}

fn document_side_island(
    panel: DocumentSidePanel,
    cx: &mut Context<Workspace>,
) -> impl IntoElement + use<> {
    let focus_document = |this: &mut Workspace, cx: &mut Context<Workspace>| {
        if this.focus_target != FocusTarget::Document {
            this.mark_focus_target(FocusTarget::Document, cx);
        }
    };

    div()
        .id(ElementId::Name(
            format!("document-side-panel-{}", panel.id).into(),
        ))
        .h_full()
        .w(panel.width + IslandMetrics::GAP)
        .pl(IslandMetrics::GAP)
        .flex_shrink_0()
        .flex()
        .on_mouse_down(
            MouseButton::Left,
            cx.listener(move |this, _, _, cx| focus_document(this, cx)),
        )
        .on_mouse_down(
            MouseButton::Right,
            cx.listener(move |this, _, _, cx| focus_document(this, cx)),
        )
        .child(Island::new().h_full().w(panel.width).child(panel.content))
}

impl Workspace {
    /// The expanded background tasks panel under the document area, with its
    /// own header. Collapsed, nothing is rendered there: the status bar's
    /// tasks chip is the only way back in.
    fn render_tasks_panel(&self, cx: &mut Context<Self>) -> ResizablePanel {
        // The panel's pane-actions menu opens over its top right corner.
        let tasks_menu = self
            .pane_actions_menu_is_for_tasks()
            .then(|| self.render_pane_actions_menu(cx))
            .flatten()
            .map(|menu| {
                deferred(
                    div()
                        .absolute()
                        .top(Spacing::SM)
                        .right(Spacing::SM)
                        .child(menu),
                )
                .with_priority(1)
            });

        resizable_panel()
            .size(ShellMetrics::TASKS_PANEL_HEIGHT)
            .size_range(px(80.0)..px(2000.0))
            .child(
                div()
                    .id("tasks-panel")
                    .debug_selector(|| "tasks-panel".to_string())
                    .relative()
                    .flex()
                    .flex_col()
                    .size_full()
                    .on_mouse_down(
                        MouseButton::Left,
                        cx.listener(|this, _, window, cx| {
                            if this.focus_target != FocusTarget::BackgroundTasks {
                                this.set_focus(FocusTarget::BackgroundTasks, window, cx);
                            }
                        }),
                    )
                    .child(self.tasks_panel.clone())
                    .children(tasks_menu),
            )
    }
}

impl Render for Workspace {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if let Some(command_id) = self.pending_command.take() {
            // `take` before scheduling keeps dispatch at most once across
            // re-renders; the deferred callback runs after the render pass
            // returns, or not at all if the window closes first.
            let refocus_parent = !palette_command_opens_native_window(command_id)
                && !palette_command_focuses_a_popover(command_id);
            let refocus_after = refocus_parent && !palette_command_opens_a_picker(command_id);
            defer_to_end_of_effect_cycle(window, cx, move |this, window, cx| {
                // Focus leaves the closed palette's input first, so a menu
                // the command opens returns focus to the workspace, not to
                // that input.
                if refocus_parent {
                    this.focus_handle.focus(window, cx);
                }
                this.handle_command(command_id, window, cx);
                if refocus_after {
                    this.focus_handle.focus(window, cx);
                }
            });
        }

        // Handle SQL generated from sidebar (e.g., SELECT * FROM table)
        if let Some(sql) = self.pending_sql.take() {
            self.new_query_tab_with_content(sql, window, cx);
        }

        if let Some(target) = self.pending_focus.take() {
            self.set_focus(target, window, cx);
        }

        // The sidebar's inline delete confirmation is drawn below, so its
        // request to take focus is applied here, in the render that shows it.
        let inline_delete_focus = self
            .sidebar
            .read(cx)
            .delete_modal_state()
            .is_some()
            .then(|| {
                self.sidebar.update(cx, |sidebar, cx| {
                    sidebar.apply_delete_modal_focus(window, cx);
                    sidebar.delete_modal_focus_handle().clone()
                })
            });

        if let Some(pending) = self.pending_open_script.take() {
            self.finalize_open_script(pending, window, cx);
        }

        if let Some(pending) = self.pending_open_routine.take() {
            self.finalize_open_routine(pending, window, cx);
        }

        // Drains `BucketsTableDocument::pending_open_bucket` (Enter-on-row)
        // via the generic `Tab::take_pending_open_bucket` optional helper —
        // the workspace never branches on document type, it just polls the
        // active tab for the intent and opens the object browser on `Some`.
        let pending_bucket_open = {
            let active_id = self.tab_manager.read(cx).active_id();
            active_id.and_then(|id| {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.document(id).and_then(|tab| {
                        tab.take_pending_open_bucket(cx)
                            .map(|bucket| (tab.connection_id(cx), bucket))
                    })
                })
            })
        };
        if let Some((Some(profile_id), bucket)) = pending_bucket_open {
            self.open_object_browser(profile_id, bucket, window, cx);
        }

        // Same generic drain for "open this text object in its own editor
        // tab", raised by the object browser's preview header and its row
        // context menu.
        let pending_object_editor_open = {
            let active_id = self.tab_manager.read(cx).active_id();
            active_id.and_then(|id| {
                self.tab_manager.update(cx, |mgr, cx| {
                    mgr.document(id).and_then(|tab| {
                        tab.take_pending_open_object_editor(cx)
                            .map(|request| (tab.connection_id(cx), request))
                    })
                })
            })
        };
        if let Some((Some(profile_id), request)) = pending_object_editor_open {
            self.open_object_editor(profile_id, request, window, cx);
        }

        if self.needs_focus_restore {
            self.needs_focus_restore = false;
            self.set_focus(self.focus_target, window, cx);
        }

        // Runs after the overlays' own focus restore, which may point at the
        // document that closed. A focus move made while the overlay was open
        // changed the target and wins.
        if self.focus_sidebar_after_overlays && self.overlay_context(cx).is_none() {
            self.focus_sidebar_after_overlays = false;
            if self.focus_target == FocusTarget::Sidebar {
                self.set_focus(FocusTarget::Sidebar, window, cx);
            }
        }

        // Open the login modal on behalf of a settings-window auth-profile login.
        if let Some((provider_name, profile_name, url)) = self.pending_login_modal_open.take() {
            self.login_modal.update(cx, |modal, cx| {
                modal.open_manual(provider_name, profile_name, url, window, cx);
            });
        }

        let sidebar_dock = self.sidebar_dock.clone();
        let status_bar = self.status_bar.clone();
        // Toasts stack at the top right of the document area, never over the
        // sidebar or the status bar. They are deferred so they still paint
        // above modals, below the open notifications popover, and hidden
        // while the shutdown overlay is up.
        let toast_layer = (!self.app_state.read(cx).shutdown_phase().is_active()).then(|| {
            deferred(self.toast_host.clone())
                .with_priority(super::notifications::TOAST_LAYER_PRIORITY)
        });
        let shutdown_active = self.app_state.read(cx).shutdown_phase().is_active();
        let command_palette = self.command_palette.clone();
        let command_palette_open = command_palette.read(cx).is_visible();
        let sql_preview_open = self.sql_preview_modal.read(cx).is_visible();
        let login_modal_open = self.login_modal.read(cx).is_visible();
        let login_modal = self.login_modal.clone();
        let sso_wizard = self.sso_wizard.clone();

        let has_tabs = !self.tab_manager.read(cx).is_empty();
        let active_doc_element = self.render_active_document(window, cx);
        let menu_owner = self.pane_actions_menu_owner();
        let pane_actions_menu = matches!(menu_owner, Some(PaneActionsOwner::Document(_)))
            .then(|| self.render_pane_actions_menu(cx))
            .flatten()
            .map(|menu| {
                deferred(
                    div()
                        .absolute()
                        .top(Spacing::SM)
                        .left(Spacing::SM)
                        .child(menu),
                )
                .with_priority(1)
            });
        let document_side_panels = self
            .tab_manager
            .update(cx, |mgr, cx| mgr.active_side_panels(window, cx));
        let inspector_open = self.workspace_inspector.read(cx).is_open();
        let inspector_resizing = self.workspace_inspector.read(cx).is_resizing();
        let inspector_entity = self.workspace_inspector.clone();

        let desk = ChromeColors::desk(cx.theme());
        let sidebar_open_fraction = self.sidebar_dock.read(cx).open_fraction(cx);
        let sidebar_context_menu = self.sidebar.read(cx).context_menu_state().cloned();
        let tab_context_menu = self.tab_bar.read(cx).context_menu_state().cloned();
        let child_picker_open = self.sidebar.read(cx).has_child_picker_open();

        let title_bar = self.render_title_bar(window, cx).into_any_element();
        let rail = self.render_rail(cx).into_any_element();
        let key_hints_overlay = self
            .key_hints_document_slot
            .clone()
            .cached(overlay_cache_style());
        let key_hints_bar = self.key_hints_bar_slot.clone();

        let document_area = if has_tabs {
            div()
                .id("document-content-row")
                .relative()
                .flex()
                .flex_row()
                .size_full()
                .overflow_hidden()
                .when_some(active_doc_element, |el, doc| {
                    el.child(
                        div()
                            .flex()
                            .flex_col()
                            .flex_1()
                            .min_h_0()
                            .overflow_hidden()
                            .child(doc),
                    )
                })
                .children(pane_actions_menu)
                .children(toast_layer)
                .into_any_element()
        } else {
            self.render_empty_workspace(cx)
                .children(toast_layer)
                .into_any_element()
        };

        // One resizable state per tasks-panel mode: the panel group keeps the
        // sizes it laid out, so reusing the documents-only state would reopen
        // the tasks panel without its default height.
        let tasks_expanded = self.tasks_state.is_expanded();
        let panels_id = if tasks_expanded {
            "main-panels-tasks-expanded"
        } else {
            "main-panels"
        };

        let document_panes = v_resizable(panels_id)
            .child(
                resizable_panel()
                    .size(px(500.0))
                    .size_range(px(200.0)..px(2000.0))
                    .child(
                        div()
                            .id("document-area")
                            .relative()
                            .flex()
                            .flex_col()
                            .size_full()
                            // Record that the document area owns the input
                            // without moving the keyboard: the click's own
                            // target already took it. `set_focus` here would
                            // steal it back from the field the click just
                            // focused — the query bar of a document collection
                            // on the first click after the sidebar held the
                            // keyboard — and leave the grid's single-key
                            // shortcuts claiming every typed letter (#1234).
                            .on_mouse_down(
                                MouseButton::Left,
                                cx.listener(|this, _, _, cx| {
                                    if this.focus_target != FocusTarget::Document {
                                        this.mark_focus_target(FocusTarget::Document, cx);
                                    }
                                }),
                            )
                            .on_mouse_down(
                                MouseButton::Right,
                                cx.listener(|this, _, _, cx| {
                                    if this.focus_target != FocusTarget::Document {
                                        this.mark_focus_target(FocusTarget::Document, cx);
                                    }
                                }),
                            )
                            .child(document_area)
                            .child(key_hints_overlay),
                    ),
            )
            .when(tasks_expanded, |panels| {
                panels.child(self.render_tasks_panel(cx))
            });

        // The document island: the tab row (only while a tab is open) over
        // the documents and, when expanded, the background tasks panel.
        let document_island = Island::new()
            .flex_1()
            .min_w_0()
            .h_full()
            .ml(IslandMetrics::GAP)
            .when(has_tabs, |island| island.child(self.tab_bar.clone()))
            .child(div().flex_1().min_h_0().child(document_panes));

        let toast_actions_menu = matches!(menu_owner, Some(PaneActionsOwner::Toast(_)))
            .then(|| self.render_pane_actions_menu(cx))
            .flatten();

        let focus_handle = self.focus_handle.clone();
        let root_key_context = self.root_key_context(cx);

        div()
            .id("workspace-root")
            .relative()
            .size_full()
            .bg(desk)
            .on_mouse_move(cx.listener(|this, event: &MouseMoveEvent, _, cx| {
                if this.sidebar_dock.read(cx).is_resizing() {
                    this.sidebar_dock.update(cx, |dock, cx| {
                        dock.handle_resize_move(event.position.x, cx);
                    });
                }
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|this, _, _, cx| {
                    if this.sidebar_dock.read(cx).is_resizing() {
                        this.sidebar_dock.update(cx, |dock, cx| {
                            dock.finish_resize(cx);
                        });
                    }
                }),
            )
            .track_focus(&focus_handle)
            .key_context(root_key_context)
            .on_action(
                cx.listener(|this, _: &keymap::ToggleCommandPalette, window, cx| {
                    this.toggle_command_palette(window, cx);
                }),
            )
            .on_action(cx.listener(|this, _: &keymap::NewQueryTab, window, cx| {
                this.new_query_tab(window, cx);
            }))
            .on_action(
                cx.listener(|this, _: &keymap::CloseCurrentTab, window, cx| {
                    this.close_active_tab(window, cx);
                }),
            )
            .on_action(cx.listener(|this, _: &keymap::NextTab, _window, cx| {
                this.tab_manager.update(cx, |mgr, cx| {
                    mgr.next_visual_tab(cx);
                });
            }))
            .on_action(cx.listener(|this, _: &keymap::PrevTab, _window, cx| {
                this.tab_manager.update(cx, |mgr, cx| {
                    mgr.prev_visual_tab(cx);
                });
            }))
            .on_action(cx.listener(|this, _: &keymap::SwitchToTab1, _window, cx| {
                this.tab_manager
                    .update(cx, |mgr, cx| mgr.switch_to_tab(1, cx));
            }))
            .on_action(cx.listener(|this, _: &keymap::SwitchToTab2, _window, cx| {
                this.tab_manager
                    .update(cx, |mgr, cx| mgr.switch_to_tab(2, cx));
            }))
            .on_action(cx.listener(|this, _: &keymap::SwitchToTab3, _window, cx| {
                this.tab_manager
                    .update(cx, |mgr, cx| mgr.switch_to_tab(3, cx));
            }))
            .on_action(cx.listener(|this, _: &keymap::SwitchToTab4, _window, cx| {
                this.tab_manager
                    .update(cx, |mgr, cx| mgr.switch_to_tab(4, cx));
            }))
            .on_action(cx.listener(|this, _: &keymap::SwitchToTab5, _window, cx| {
                this.tab_manager
                    .update(cx, |mgr, cx| mgr.switch_to_tab(5, cx));
            }))
            .on_action(cx.listener(|this, _: &keymap::SwitchToTab6, _window, cx| {
                this.tab_manager
                    .update(cx, |mgr, cx| mgr.switch_to_tab(6, cx));
            }))
            .on_action(cx.listener(|this, _: &keymap::SwitchToTab7, _window, cx| {
                this.tab_manager
                    .update(cx, |mgr, cx| mgr.switch_to_tab(7, cx));
            }))
            .on_action(cx.listener(|this, _: &keymap::SwitchToTab8, _window, cx| {
                this.tab_manager
                    .update(cx, |mgr, cx| mgr.switch_to_tab(8, cx));
            }))
            .on_action(cx.listener(|this, _: &keymap::SwitchToTab9, _window, cx| {
                this.tab_manager
                    .update(cx, |mgr, cx| mgr.switch_to_tab(9, cx));
            }))
            .on_action(cx.listener(|this, _: &keymap::FocusSidebar, window, cx| {
                this.set_focus(FocusTarget::Sidebar, window, cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::FocusEditor, window, cx| {
                this.dispatch(Command::FocusEditor, window, cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::FocusResults, window, cx| {
                this.set_focus(FocusTarget::Document, window, cx);
                this.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::FocusDown, window, cx);
                });
            }))
            .on_action(
                cx.listener(|this, _: &keymap::FocusBackgroundTasks, window, cx| {
                    this.set_focus(FocusTarget::BackgroundTasks, window, cx);
                }),
            )
            .on_action(
                cx.listener(|this, _: &keymap::CycleFocusForward, window, cx| {
                    let next = this.next_focus_target(cx);
                    this.set_focus(next, window, cx);
                }),
            )
            .on_action(
                cx.listener(|this, _: &keymap::CycleFocusBackward, window, cx| {
                    let prev = this.prev_focus_target(cx);
                    this.set_focus(prev, window, cx);
                }),
            )
            .on_action(cx.listener(|this, _: &keymap::FocusLeft, window, cx| {
                this.dispatch(Command::FocusLeft, window, cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::FocusRight, window, cx| {
                this.dispatch(Command::FocusRight, window, cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::FocusUp, window, cx| {
                this.dispatch(Command::FocusUp, window, cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::FocusDown, window, cx| {
                this.dispatch(Command::FocusDown, window, cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::RunQuery, window, cx| {
                this.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::RunQuery, window, cx);
                });
            }))
            .on_action(cx.listener(|this, _: &keymap::Cancel, window, cx| {
                if !this.dispatch(Command::Cancel, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::ExportResults, window, cx| {
                this.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ExportResults, window, cx);
                });
            }))
            .on_action(
                cx.listener(|this, _: &keymap::OpenConnectionManager, _window, cx| {
                    this.open_connection_manager(cx);
                }),
            )
            .on_action(cx.listener(|this, _: &keymap::Disconnect, window, cx| {
                this.disconnect_active(window, cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::RefreshSchema, window, cx| {
                this.refresh_schema(window, cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::ToggleEditor, window, cx| {
                this.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ToggleEditor, window, cx);
                });
            }))
            .on_action(cx.listener(|this, _: &keymap::ToggleResults, window, cx| {
                this.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::ToggleResults, window, cx);
                });
            }))
            .on_action(cx.listener(|this, _: &keymap::ToggleTasks, _window, cx| {
                this.toggle_tasks_panel(cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::ToggleSidebar, _window, cx| {
                this.toggle_sidebar(cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::OpenScriptFile, window, cx| {
                this.open_script_file(window, cx);
            }))
            .on_action(cx.listener(|this, _: &keymap::SaveFileAs, window, cx| {
                this.tab_manager.update(cx, |mgr, cx| {
                    mgr.dispatch_active(Command::SaveFileAs, window, cx);
                });
            }))
            // List navigation actions - propagate if not handled so editor can receive keys
            .on_action(cx.listener(|this, _: &keymap::SelectNext, window, cx| {
                if !this.dispatch(Command::SelectNext, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::SelectPrev, window, cx| {
                if !this.dispatch(Command::SelectPrev, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::SelectFirst, window, cx| {
                if !this.dispatch(Command::SelectFirst, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::SelectLast, window, cx| {
                if !this.dispatch(Command::SelectLast, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::Execute, window, cx| {
                if !this.dispatch(Command::Execute, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::ExpandCollapse, window, cx| {
                if !this.dispatch(Command::ExpandCollapse, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::ColumnLeft, window, cx| {
                if !this.dispatch(Command::ColumnLeft, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::ColumnRight, window, cx| {
                if !this.dispatch(Command::ColumnRight, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::FocusToolbar, window, cx| {
                if !this.dispatch(Command::FocusToolbar, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, _: &keymap::TogglePanel, window, cx| {
                if !this.dispatch(Command::TogglePanel, window, cx) {
                    cx.propagate();
                }
            }))
            .on_action(cx.listener(|this, action: &RunCommand, window, cx| {
                let Some(command) = run_command(action) else {
                    return;
                };

                if !this.dispatch(command, window, cx) {
                    cx.propagate();
                }
            }))
            .child(
                div()
                    .relative()
                    .flex()
                    .flex_col()
                    .size_full()
                    .child(title_bar)
                    .child(
                        div()
                            .id("workspace-body")
                            .flex()
                            .flex_row()
                            .flex_1()
                            .min_h_0()
                            .px(IslandMetrics::GAP)
                            .overflow_hidden()
                            .child(rail)
                            .child(
                                div()
                                    .id("sidebar-panel")
                                    .h_full()
                                    .ml(IslandMetrics::GAP * sidebar_open_fraction)
                                    .on_mouse_down(
                                        MouseButton::Left,
                                        cx.listener(|this, _, window, cx| {
                                            if !this.is_sidebar_collapsed(cx)
                                                && this.focus_target != FocusTarget::Sidebar
                                            {
                                                this.set_focus(FocusTarget::Sidebar, window, cx);
                                            }
                                        }),
                                    )
                                    // Not cached: a cached view that re-renders makes every
                                    // cached view below it render too, so cached tree rows
                                    // would all miss whenever one row notified (S12).
                                    .child(sidebar_dock),
                            )
                            .child(document_island)
                            .children(
                                document_side_panels
                                    .into_iter()
                                    .map(|panel| document_side_island(panel, cx)),
                            )
                            .when(inspector_open, |body| body.child(inspector_entity.clone())),
                    )
                    .child(status_bar)
                    .child(
                        div()
                            .absolute()
                            .left_0()
                            .right_0()
                            .bottom(ShellMetrics::STATUS_BAR_HEIGHT.to_pixels(window.rem_size()))
                            .child(key_hints_bar),
                    ),
            )
            .children(self.render_notifications_popover(window, cx))
            .child(overlay_view(command_palette, command_palette_open))
            .child(overlay_view(
                self.sql_preview_modal.clone(),
                sql_preview_open,
            ))
            .child(overlay_view(login_modal, login_modal_open))
            .child(sso_wizard.cached(StyleRefinement::default().size_full()))
            // S8 modals — rendered as full-screen overlays using the shared `Modal` chrome.
            .when(self.modal_delete_connection.read(cx).is_visible(), |root| {
                root.child(self.modal_delete_connection.clone())
            })
            .when(self.remote_confirmation.read(cx).is_visible(), |root| {
                root.child(self.remote_confirmation.clone())
            })
            .when(self.modal_unsaved_changes.read(cx).is_visible(), |root| {
                root.child(self.modal_unsaved_changes.clone())
            })
            .when(self.modal_drop_table.read(cx).is_visible(), |root| {
                root.child(self.modal_drop_table.clone())
            })
            .when(self.modal_tunnel_auth.read(cx).is_visible(), |root| {
                root.child(self.modal_tunnel_auth.clone())
            })
            .when(self.link_machine_dialog.read(cx).is_visible(), |root| {
                root.child(self.link_machine_dialog.clone())
            })
            .when(self.unlink_machine_dialog.read(cx).is_visible(), |root| {
                root.child(self.unlink_machine_dialog.clone())
            })
            .when(self.copy_machine_dialog.read(cx).is_visible(), |root| {
                root.child(self.copy_machine_dialog.clone())
            })
            .when(self.unlock_machine_dialog.read(cx).is_visible(), |root| {
                root.child(self.unlock_machine_dialog.clone())
            })
            .when(
                self.remove_remote_profile_dialog.read(cx).is_visible(),
                |root| root.child(self.remove_remote_profile_dialog.clone()),
            )
            .when(
                self.replace_remote_secret_dialog.read(cx).is_visible(),
                |root| root.child(self.replace_remote_secret_dialog.clone()),
            )
            .when(self.pin_problem_dialog.read(cx).is_visible(), |root| {
                root.child(self.pin_problem_dialog.clone())
            })
            .when(self.modal_import_dashboard.read(cx).is_visible(), |root| {
                root.child(self.modal_import_dashboard.clone())
            })
            .when(self.import_wizard.read(cx).is_visible(), |root| {
                root.child(self.import_wizard.clone())
            })
            .when(self.export_wizard.read(cx).is_visible(), |root| {
                root.child(self.export_wizard.clone())
            })
            .when(self.modal_create_dashboard.read(cx).is_visible(), |root| {
                root.child(self.modal_create_dashboard.clone())
            })
            .when(self.modal_rename_item.read(cx).is_visible(), |root| {
                root.child(self.modal_rename_item.clone())
            })
            .when(self.modal_delete_dashboard.read(cx).is_visible(), |root| {
                root.child(self.modal_delete_dashboard.clone())
            })
            .when(
                self.modal_delete_saved_chart.read(cx).is_visible(),
                |root| root.child(self.modal_delete_saved_chart.clone()),
            )
            .when(self.modal_add_panel.read(cx).is_visible(), |root| {
                root.child(self.modal_add_panel.clone())
            })
            .when(self.export_modal.read(cx).is_visible(), |root| {
                root.child(self.export_modal.clone())
            })
            .when(self.welcome_dialog.read(cx).is_visible(), |root| {
                root.child(self.welcome_dialog.clone())
            })
            .when(self.whats_new_dialog.read(cx).is_visible(), |root| {
                root.child(self.whats_new_dialog.clone())
            })
            // Last of the modals so a quit prompt sits above any dialog that
            // was already open.
            .when(self.modal_active_query.read(cx).is_visible(), |root| {
                root.child(self.modal_active_query.clone())
            })
            // Drag mask — rendered only while inspector grip is being dragged.
            // Sits above document/inspector content so cursor tracking works
            // anywhere on screen, but below toast host and shutdown overlay.
            .when(inspector_resizing, |root| {
                root.child(
                    div()
                        .id("workspace-inspector-drag-mask")
                        .absolute()
                        .inset_0()
                        .cursor_col_resize()
                        .on_mouse_move(cx.listener(move |this, event: &MouseMoveEvent, _, cx| {
                            this.workspace_inspector.update(cx, |insp, cx| {
                                insp.update_resize(event.position.x, cx);
                            });
                        }))
                        .on_mouse_up(
                            MouseButton::Left,
                            cx.listener(move |this, _, _, cx| {
                                this.workspace_inspector.update(cx, |insp, cx| {
                                    insp.finish_resize(cx);
                                });
                            }),
                        ),
                )
            })
            // Shutdown overlay (rendered above everything during shutdown)
            .child(overlay_view(self.shutdown_overlay.clone(), shutdown_active))
            .when(child_picker_open, |root| {
                let sidebar_entity = self.sidebar.clone();
                let focus_handle = self
                    .sidebar
                    .read(cx)
                    .child_picker_focus_handle()
                    .unwrap_or_else(|| self.focus_handle.clone());
                let content = self.sidebar.update(cx, |sidebar, cx| {
                    sidebar.render_child_picker_content(cx).into_any_element()
                });

                root.child(
                    Modal::new(dbflux_i18n::t!("workspace.event_streams"))
                        .id("event-stream-child-picker")
                        .focus_handle(&focus_handle)
                        .on_close(move |_window, cx| {
                            sidebar_entity.update(cx, |sidebar, cx| {
                                sidebar.close_child_picker(cx);
                            });
                        })
                        // The workspace answers the picker's Escape and Enter:
                        // Escape in the filter returns to the list first.
                        .defer_keys_to_owner()
                        .icon(AppIcon::ScrollText)
                        .width(px(1000.0))
                        .height(px(720.0))
                        .top_offset(px(60.0))
                        .block_scroll()
                        .child(content)
                        .into_any_element(),
                )
            })
            // Context menu rendered at workspace level for proper positioning
            .when_some(sidebar_context_menu, |this, menu| {
                use crate::ui::components::context_menu as ctx;
                use dbflux_components::composites::{
                    MenuTreeEvent, MenuTreeLayout, render_menu_tree,
                };
                use dbflux_ui_sidebar::ContextMenuItem;

                let sidebar_entity = self.sidebar.clone();

                // Overlay to dismiss on outside click
                let sidebar_dismiss = sidebar_entity.clone();
                let overlay = ctx::render_menu_overlay("context-menu-overlay", move |_, cx| {
                    sidebar_dismiss.update(cx, |s, cx| s.close_context_menu(cx));
                });

                // Every open level of the cascade is one sibling panel placed
                // by Bolt's flyout placement, so the horizontal flip, the
                // vertical clamp and the internal scroll all come from the
                // component rather than from this render.
                let nodes = ContextMenuItem::to_menu_nodes(&menu.items);
                let layout = MenuTreeLayout {
                    origin: menu.position,
                    width: MenuMetrics::SUBMENU_WIDTH,
                    viewport: window.bounds().size,
                    // The old flat menu drew a highlight with no focus ring;
                    // the ring is reserved for surfaces that know the keyboard
                    // opened the menu.
                    keyboard_focus: false,
                };

                this.child(overlay).child(
                    deferred(render_menu_tree(
                        "context-menu",
                        &nodes,
                        &menu.nav,
                        layout,
                        move |event, _window, cx| {
                            sidebar_entity.update(cx, |s, cx| match event {
                                MenuTreeEvent::Activated { path, .. } => {
                                    s.context_menu_activated(&path, cx);
                                }
                                MenuTreeEvent::Opened { level, index } => {
                                    s.context_menu_open_flyout(level, index, cx);
                                }
                                MenuTreeEvent::Hovered { level, index } => {
                                    s.context_menu_row_hovered(level, index, cx);
                                }
                            });
                        },
                        cx,
                    ))
                    .with_priority(1),
                )
            })
            // The toast menu opens where the toasts stack, under the title
            // bar at the right edge.
            .when_some(toast_actions_menu, |this, menu| {
                let top = ShellMetrics::TITLE_BAR_HEIGHT.to_pixels(window.rem_size())
                    + Feedback::TOAST_STACK_INSET;

                this.child(
                    deferred(
                        div()
                            .absolute()
                            .top(top)
                            .right(Feedback::TOAST_STACK_INSET)
                            .child(menu),
                    )
                    .with_priority(2),
                )
            })
            // A click outside the pane-actions menu closes it; the menu itself
            // is drawn over the pane that offered it.
            .when(self.has_pane_actions_menu(), |this| {
                use crate::ui::components::context_menu as ctx;

                let workspace = cx.entity();
                this.child(ctx::render_menu_overlay(
                    "pane-actions-menu-overlay",
                    move |_, cx| {
                        workspace.update(cx, |workspace, cx| workspace.close_pane_actions(cx));
                    },
                ))
            })
            // Tab context menu rendered at workspace level for proper positioning
            .when_some(tab_context_menu, |this, menu| {
                use crate::ui::components::context_menu as ctx;
                use crate::ui::document::tab_bar::TabBar;

                let tab_bar_entity = self.tab_bar.clone();

                let menu_x = menu.position_x;
                let menu_y = ShellMetrics::TITLE_BAR_HEIGHT + TabMetrics::DOCUMENT_BAR_HEIGHT;
                let items = TabBar::build_tab_menu_items();
                let selected = menu.selected_index;

                let tab_bar_dismiss = tab_bar_entity.clone();
                let overlay = ctx::render_menu_overlay("tab-context-menu-overlay", move |_, cx| {
                    tab_bar_dismiss.update(cx, |tb, cx| tb.close_context_menu(cx));
                });

                let tab_bar_click = tab_bar_entity.clone();
                let tab_bar_hover = tab_bar_entity.clone();

                this.child(overlay)
                    .child(div().absolute().top(menu_y).left(menu_x).child(
                        ctx::render_menu_container(
                            "tab-context-menu",
                            &items,
                            Some(selected),
                            move |idx, cx| {
                                tab_bar_click.update(cx, |tb, cx| {
                                    tb.context_menu_execute_at(idx, cx);
                                });
                            },
                            move |idx, cx| {
                                tab_bar_hover.update(cx, |tb, cx| {
                                    tb.context_menu_hover_at(idx, cx);
                                });
                            },
                            cx,
                        ),
                    ))
            })
            // Delete confirmation modal rendered at workspace level for proper centering
            .when_some(
                self.sidebar
                    .read(cx)
                    .delete_modal_state()
                    .zip(inline_delete_focus),
                |el, (modal_state, focus_handle)| {
                    // Capture sidebar clones for each callback before building the footer.
                    let sidebar_confirm = self.sidebar.clone();
                    let sidebar_cancel = self.sidebar.clone();
                    let sidebar_close = self.sidebar.clone();
                    let sidebar_enter = self.sidebar.clone();

                    let (title, message, confirm_label, variant) =
                        inline_confirm_copy(&modal_state);
                    let body = Text::body(message).into_any_element();

                    let footer = div()
                        .flex()
                        .gap(Spacing::SM)
                        .child(
                            Button::new(
                                if modal_state.root_action.is_some() {
                                    "root-section-action-cancel"
                                } else {
                                    "delete-cancel"
                                },
                                dbflux_i18n::t!("workspace.action.cancel"),
                            )
                            .on_click(move |_, _, cx| {
                                sidebar_cancel.update(cx, |this, cx| {
                                    this.cancel_modal_delete(cx);
                                });
                            }),
                        )
                        .child(
                            Button::new(
                                if modal_state.root_action.is_some() {
                                    "root-section-action-confirm"
                                } else {
                                    "delete-confirm"
                                },
                                confirm_label,
                            )
                            .when(variant == ModalVariant::Danger, |b| b.danger())
                            .on_click(move |_, _, cx| {
                                sidebar_confirm.update(cx, |this, cx| {
                                    this.confirm_modal_delete(cx);
                                });
                            }),
                        )
                        .into_any_element();

                    el.child(
                        Modal::new(title)
                            .body(body)
                            .footer(footer)
                            .icon(AppIcon::Delete)
                            .width(px(360.0))
                            .variant(variant)
                            .focus_handle(&focus_handle)
                            .on_close(move |_, cx| {
                                sidebar_close.update(cx, |this, cx| {
                                    this.cancel_modal_delete(cx);
                                });
                            })
                            .on_confirm(move |_, cx| {
                                sidebar_enter.update(cx, |this, cx| {
                                    this.confirm_modal_delete(cx);
                                });
                            }),
                    )
                },
            )
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::fs;
    use std::rc::Rc;

    use gpui::{Context, IntoElement, Render, TestAppContext, VisualTestContext, Window, div};

    use super::{
        defer_to_end_of_effect_cycle, palette_command_focuses_a_popover,
        palette_command_opens_a_picker, palette_command_opens_native_window,
    };

    #[test]
    fn workspace_render_draws_no_collapsed_tasks_bar() {
        let source = workspace_render_source();

        assert!(!source.contains("collapsible_bar("));
        assert!(!source.contains("panel-header-Background Tasks"));
        assert!(!source.contains("background_tasks_idle"));
        assert!(!source.contains("fn background_tasks_panel_header("));
        assert!(!source.contains("fn render_panel_header("));
        assert!(!source.contains("fn panel_header_title("));
    }

    #[test]
    fn workspace_render_drops_local_background_tasks_header_styling() {
        let source = workspace_render_source();

        assert!(!source.contains(".bg(theme.tab_bar)"));
        assert!(!source.contains(".hover(|s| s.bg(theme.secondary))"));
        assert!(!source.contains("theme.primary"));
    }

    #[test]
    fn tabbed_and_empty_workspace_paths_share_one_tasks_panel_only_while_expanded() {
        let source = workspace_render_source();

        assert_eq!(source.matches("self.render_tasks_panel(cx)").count(), 1);
        assert!(source.contains(".when(tasks_expanded, |panels| {"));
        assert!(source.contains("\"main-panels-tasks-expanded\""));
        assert!(source.contains("\"main-panels\""));
    }

    #[test]
    fn document_area_draws_no_focus_ring_of_its_own() {
        let source = workspace_render_source();
        let start = source
            .find(".id(\"document-area\")")
            .expect("workspace render must draw the document area");
        let area = &source[start..start + 1200];

        assert!(!area.contains("focus_ring"));
        assert!(!area.contains("ChamferRing"));
        assert!(!area.contains("border_color"));
    }

    #[test]
    fn native_window_palette_commands_skip_the_parent_refocus() {
        assert!(palette_command_opens_native_window("open_settings"));
        assert!(palette_command_opens_native_window(
            "open_connection_manager"
        ));
    }

    #[test]
    fn popover_palette_commands_skip_the_parent_refocus() {
        assert!(palette_command_focuses_a_popover("toggle_notifications"));
        assert!(!palette_command_focuses_a_popover("open_audit_viewer"));
    }

    #[test]
    fn picker_palette_commands_skip_the_refocus_after_the_command() {
        assert!(palette_command_opens_a_picker("insert_snippet"));
        assert!(!palette_command_opens_a_picker("format_query"));
        assert!(!palette_command_opens_a_picker("open_audit_viewer"));
    }

    #[test]
    fn in_window_palette_commands_keep_the_parent_refocus() {
        for command_id in [
            "new_query_tab",
            "open_audit_viewer",
            "open_login_modal",
            "focus_sidebar",
        ] {
            assert!(
                !palette_command_opens_native_window(command_id),
                "`{command_id}` runs inside the workspace window and must keep \
                 the parent refocus"
            );
        }
    }

    #[test]
    fn workspace_render_schedules_pending_palette_commands_outside_the_render_pass() {
        let source = workspace_render_source();

        let start = source
            .find("self.pending_command.take()")
            .expect("workspace render must consume pending_command");
        let branch_end = source[start..]
            .find("self.pending_sql.take()")
            .expect("workspace render should continue after pending_command");
        let branch = &source[start..start + branch_end];

        assert!(
            branch.contains("defer_to_end_of_effect_cycle("),
            "pending commands must be scheduled for the end of the effect \
             cycle, never dispatched while the render pass is on the stack"
        );
        assert!(
            !branch.contains("self.handle_command("),
            "workspace render must not dispatch commands inline"
        );
        assert!(
            branch.contains("palette_command_opens_native_window"),
            "native-window commands must not steal focus back from the newly \
             opened window"
        );
    }

    struct DeferredDispatchProbe {
        runs: Rc<Cell<usize>>,
    }

    impl Render for DeferredDispatchProbe {
        fn render(&mut self, _window: &mut Window, _cx: &mut Context<Self>) -> impl IntoElement {
            div()
        }
    }

    /// Exercises the production deferral helper: work scheduled through
    /// `defer_to_end_of_effect_cycle` must not run while the current effect
    /// cycle is on the stack, and must run exactly once when the cycle
    /// flushes. This is the scheduling behavior the palette-command fix
    /// relies on to keep `open_window` (which draws synchronously) out of
    /// the workspace render pass.
    #[gpui::test]
    fn deferred_palette_dispatch_runs_once_after_the_effect_cycle_flushes(cx: &mut TestAppContext) {
        let runs = Rc::new(Cell::new(0usize));
        let handle = cx.add_window(|_, _| DeferredDispatchProbe { runs: runs.clone() });
        let cx = &mut VisualTestContext::from_window(handle.into(), cx);

        handle
            .update(cx, |probe, window, cx| {
                defer_to_end_of_effect_cycle(
                    window,
                    cx,
                    |probe: &mut DeferredDispatchProbe, _, _| {
                        probe.runs.set(probe.runs.get() + 1);
                    },
                );
                assert_eq!(
                    probe.runs.get(),
                    0,
                    "deferred work must not run while the effect cycle is on the stack"
                );
            })
            .expect("probe window update");

        cx.run_until_parked();

        handle
            .update(cx, |probe, _window, _cx| {
                assert_eq!(
                    probe.runs.get(),
                    1,
                    "deferred work must run exactly once after flush"
                );
            })
            .expect("probe window update");

        cx.run_until_parked();

        handle
            .update(cx, |probe, _window, _cx| {
                assert_eq!(
                    probe.runs.get(),
                    1,
                    "a second flush must not re-run deferred work"
                );
            })
            .expect("probe window update");
    }

    /// Closing the parent window before the effect cycle drains drops the
    /// deferred callback instead of running it: the dispatch is at most
    /// once, not unconditionally exactly once.
    #[gpui::test]
    fn closing_the_window_before_the_deferred_dispatch_drains_drops_it(cx: &mut TestAppContext) {
        let runs = Rc::new(Cell::new(0usize));
        let handle = cx.add_window(|_, _| DeferredDispatchProbe { runs: runs.clone() });
        let cx = &mut VisualTestContext::from_window(handle.into(), cx);

        handle
            .update(cx, |_, window, cx| {
                defer_to_end_of_effect_cycle(
                    window,
                    cx,
                    |probe: &mut DeferredDispatchProbe, _, _| {
                        probe.runs.set(probe.runs.get() + 1);
                    },
                );
                window.remove_window();
            })
            .expect("probe window update");

        cx.run_until_parked();

        assert_eq!(
            runs.get(),
            0,
            "a deferred dispatch must be dropped when the window closes \
             before the effect cycle drains"
        );
    }

    fn workspace_render_source() -> String {
        let source = fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/ui/views/workspace/render.rs"
        ))
        .expect("render.rs should be readable for source-inspection tests");

        source
            .split("#[cfg(test)]")
            .next()
            .expect("render.rs should contain production code before tests")
            .to_string()
    }
}

#[cfg(test)]
mod inline_delete_keyboard_tests {
    // Explicit imports rather than the parent glob: combining `use super::*`
    // with `#[gpui::test]` sends the gpui_macros expansion into unbounded
    // recursion.
    use crate::ui::views::workspace::Workspace;
    use dbflux_core::SchemaNodeId;
    use dbflux_ui_base::AppStateEntity;
    use dbflux_ui_base::modals::test_host::{click_backdrop, has_focus};
    use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
    use std::cell::RefCell;
    use std::rc::Rc;
    use uuid::Uuid;

    struct Harness<'a> {
        workspace: Entity<Workspace>,
        app_state: Entity<AppStateEntity>,
        folder_id: Uuid,
        window: &'a mut VisualTestContext,
    }

    /// Asks to delete a connection folder from a focused workspace, which
    /// opens the sidebar's inline delete confirmation.
    fn open_confirmation(cx: &mut TestAppContext) -> Harness<'_> {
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
        let folder_id =
            cx.update(|cx| app_state.update(cx, |state, _| state.create_folder("Staging", None)));

        let holder: Rc<RefCell<Option<Entity<Workspace>>>> = Rc::default();
        let (_, window) = cx.add_window_view({
            let holder = holder.clone();
            let app_state = app_state.clone();
            move |window, cx| {
                let workspace = cx.new(|cx| Workspace::new(app_state, window, cx));
                holder.replace(Some(workspace.clone()));
                gpui_component::Root::new(workspace, window, cx)
            }
        });
        let workspace = holder.borrow().clone().expect("workspace created");

        window.update(|window, cx| {
            let (focus_handle, sidebar) = {
                let workspace = workspace.read(cx);
                (workspace.focus_handle.clone(), workspace.sidebar.clone())
            };
            focus_handle.focus(window, cx);

            let item_id = SchemaNodeId::ConnectionFolder { node_id: folder_id }.to_string();
            sidebar.update(cx, |sidebar, cx| {
                sidebar.show_delete_confirm_modal(&item_id, cx);
            });
        });
        window.run_until_parked();

        Harness {
            workspace,
            app_state,
            folder_id,
            window,
        }
    }

    impl Harness<'_> {
        fn is_open(&mut self) -> bool {
            let workspace = self.workspace.clone();
            self.window
                .update(|_, cx| workspace.read(cx).sidebar.read(cx).has_delete_modal())
        }

        fn folder_exists(&mut self) -> bool {
            let (app_state, folder_id) = (self.app_state.clone(), self.folder_id);
            self.window.update(|_, cx| {
                app_state
                    .read(cx)
                    .connection_tree()
                    .find_by_id(folder_id)
                    .is_some()
            })
        }

        fn workspace_has_focus(&mut self) -> bool {
            let handle = self
                .window
                .update(|_, cx| self.workspace.read(cx).focus_handle.clone());
            has_focus(self.window, &handle)
        }
    }

    #[gpui::test]
    fn enter_deletes_the_folder(cx: &mut TestAppContext) {
        let mut harness = open_confirmation(cx);
        assert!(harness.is_open());

        harness.window.simulate_keystrokes("enter");

        assert!(!harness.is_open());
        assert!(!harness.folder_exists());
    }

    #[gpui::test]
    fn escape_keeps_the_folder_and_gives_focus_back(cx: &mut TestAppContext) {
        let mut harness = open_confirmation(cx);

        harness.window.simulate_keystrokes("escape");

        assert!(!harness.is_open());
        assert!(harness.folder_exists());
        assert!(harness.workspace_has_focus());
    }

    impl Harness<'_> {
        /// Moves focus back to the workspace while the confirmation stays
        /// open, as when something else takes focus behind it.
        fn focus_workspace(&mut self) {
            let workspace = self.workspace.clone();
            self.window.update(|window, cx| {
                let handle = workspace.read(cx).focus_handle.clone();
                handle.focus(window, cx);
            });
            self.window.run_until_parked();
            assert!(self.is_open());
        }
    }

    #[gpui::test]
    fn enter_deletes_the_folder_when_focus_is_outside_the_confirmation(cx: &mut TestAppContext) {
        let mut harness = open_confirmation(cx);
        harness.focus_workspace();

        harness.window.simulate_keystrokes("enter");

        assert!(!harness.is_open());
        assert!(!harness.folder_exists());
    }

    #[gpui::test]
    fn escape_keeps_the_folder_when_focus_is_outside_the_confirmation(cx: &mut TestAppContext) {
        let mut harness = open_confirmation(cx);
        harness.focus_workspace();

        harness.window.simulate_keystrokes("escape");

        assert!(!harness.is_open());
        assert!(harness.folder_exists());
    }

    #[gpui::test]
    fn a_backdrop_click_keeps_the_folder(cx: &mut TestAppContext) {
        let mut harness = open_confirmation(cx);

        click_backdrop(harness.window);

        assert!(!harness.is_open());
        assert!(harness.folder_exists());
    }
}
