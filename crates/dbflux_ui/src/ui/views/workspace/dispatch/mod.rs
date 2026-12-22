use super::*;

mod audit;
mod charts_dashboards;
mod connections;
mod documents;
mod navigation;
mod preflight;
mod query;
mod scripts;
mod settings;
#[cfg(test)]
mod tests;

use preflight::sidebar_tree_command_is_blocked_by_search_focus;

impl CommandDispatcher for Workspace {
    fn dispatch(&mut self, cmd: Command, window: &mut Window, cx: &mut Context<Self>) -> bool {
        self.route_command(cmd, window, cx).unwrap_or_else(|| {
            log::warn!("Command::{cmd:?} is not handled by any dispatch domain; ignoring it");
            false
        })
    }
}

impl Workspace {
    /// The whole dispatch path: `Some(handled)` when a branch or a domain
    /// claims `cmd`, `None` when nothing routes it.
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    pub(super) fn route_command(
        &mut self,
        cmd: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<bool> {
        // Fallback for the active-query prompt when focus is not inside it,
        // like `route_confirm_modal_command` for the other confirmations; the
        // shell answers Escape and Enter itself while it has focus. Checked
        // first: it can open over another confirmation (quitting while one is
        // visible) and is drawn on top.
        if matches!(cmd, Command::Execute | Command::Cancel)
            && self.modal_active_query.read(cx).is_visible()
        {
            self.modal_active_query.update(cx, |modal, cx| match cmd {
                Command::Execute => modal.confirm(cx),
                _ => modal.keep_waiting(cx),
            });
            return Some(true);
        }

        // Quit is the application's own command: the workspace answers it no
        // matter which panel holds focus, asks about a running query first,
        // and leaves the shutdown itself to the shell, which owns it and
        // starts it on `QuitConfirmed`. While the prompt is already up that
        // prompt decides this quit, so a second request is ignored.
        if cmd == Command::Quit {
            if !self.modal_active_query.read(cx).is_visible() && self.request_quit(window, cx) {
                cx.emit(QuitConfirmed);
            }
            return Some(true);
        }

        // The open notifications popover owns the keyboard (its context has
        // no parent), so its commands never reach the panels behind it.
        if let Some(result) = self.dispatch_notifications(cmd, window, cx) {
            return Some(result);
        }

        // A visible workspace confirmation captures the keyboard
        // (ContextId::ConfirmModal resolves only Enter/Escape), so it is
        // resolved before every other dispatch domain, including the sidebar
        // guards below. Without this, Enter fell through to
        // `dispatch_connections` and connected the profile the user was about
        // to delete, and Escape cleared the sidebar's pending delete without
        // closing the overlay.
        if matches!(cmd, Command::Execute | Command::Cancel)
            && route_confirm_modal_command(
                cmd,
                &self.modal_delete_connection,
                &self.modal_unsaved_changes,
                &self.modal_delete_dashboard,
                &self.modal_delete_saved_chart,
                cx,
            )
        {
            return Some(true);
        }

        // The sidebar's inline delete confirmation, drawn by the workspace,
        // resolves the same way when focus is outside it.
        if matches!(cmd, Command::Execute | Command::Cancel)
            && self.sidebar.read(cx).delete_modal_state().is_some()
        {
            self.sidebar.update(cx, |sidebar, cx| match cmd {
                Command::Execute => sidebar.confirm_modal_delete(cx),
                _ => sidebar.cancel_modal_delete(cx),
            });
            return Some(true);
        }

        if self.sidebar.read(cx).has_child_picker_open() {
            match cmd {
                Command::SelectNext => {
                    self.sidebar.update(cx, |s, cx| s.picker_select_next(cx));
                    return Some(true);
                }
                Command::SelectPrev => {
                    self.sidebar.update(cx, |s, cx| s.picker_select_prev(cx));
                    return Some(true);
                }
                Command::SelectFirst => {
                    self.sidebar.update(cx, |s, cx| s.picker_select_first(cx));
                    return Some(true);
                }
                Command::SelectLast => {
                    self.sidebar.update(cx, |s, cx| s.picker_select_last(cx));
                    return Some(true);
                }
                Command::Execute => {
                    self.sidebar.update(cx, |s, cx| s.picker_execute(cx));
                    return Some(true);
                }
                Command::FocusSearch => {
                    self.sidebar
                        .update(cx, |s, cx| s.picker_focus_search(window, cx));
                    return Some(true);
                }
                Command::Cancel => {
                    if self.sidebar.read(cx).child_picker_filter_is_focused() {
                        // Pop focus back to the list so subsequent Cancel closes the modal.
                        self.sidebar
                            .update(cx, |s, cx| s.picker_focus_list(window, cx));
                    } else {
                        self.sidebar.update(cx, |s, cx| s.close_child_picker(cx));
                    }
                    return Some(true);
                }
                _ => return Some(false),
            }
        }

        if self.focus_target == FocusTarget::Sidebar
            && self.sidebar.read(cx).search_input_is_focused(window, cx)
        {
            if cmd == Command::Cancel {
                self.set_focus(FocusTarget::Sidebar, window, cx);
                return Some(true);
            }

            if sidebar_tree_command_is_blocked_by_search_focus(cmd) {
                return Some(false);
            }
        }

        // When context menu is open, only allow menu-related commands
        if self.focus_target == FocusTarget::Sidebar
            && self.sidebar.read(cx).has_context_menu_open()
        {
            match cmd {
                Command::SelectNext
                | Command::SelectPrev
                | Command::SelectFirst
                | Command::SelectLast
                | Command::Execute
                | Command::ColumnLeft
                | Command::ColumnRight
                | Command::Cancel
                | Command::NewQueryTab => {}
                _ => return Some(true),
            }
        }

        if cmd == Command::Cancel {
            return Some(self.handle_cancel(window, cx));
        }

        self.dispatch_to_domain(cmd, window, cx)
    }
}

impl Workspace {
    /// Hands `cmd` to the first dispatch domain that claims it. `None` means
    /// no domain routes the command.
    pub(super) fn dispatch_to_domain(
        &mut self,
        cmd: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<bool> {
        if let Some(result) = self.dispatch_connections(cmd, window, cx) {
            return Some(result);
        }
        if let Some(result) = self.dispatch_settings(cmd, window, cx) {
            return Some(result);
        }
        if let Some(result) = self.dispatch_audit(cmd, window, cx) {
            return Some(result);
        }
        if let Some(result) = self.dispatch_scripts(cmd, window, cx) {
            return Some(result);
        }
        if let Some(result) = self.dispatch_charts_dashboards(cmd, window, cx) {
            return Some(result);
        }
        if let Some(result) = self.dispatch_query(cmd, window, cx) {
            return Some(result);
        }
        if let Some(result) = self.dispatch_documents(cmd, window, cx) {
            return Some(result);
        }
        if let Some(result) = self.dispatch_navigation(cmd, window, cx) {
            return Some(result);
        }

        None
    }
}

impl Workspace {
    fn handle_cancel(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        if self.command_palette.read(cx).is_visible() {
            self.command_palette.update(cx, |p, cx| p.hide(cx));
            self.set_focus(self.focus_target, window, cx);
            return true;
        }

        // Cancel delete confirmation modal
        if self.sidebar.read(cx).has_delete_modal() {
            self.sidebar.update(cx, |s, cx| s.cancel_modal_delete(cx));
            return true;
        }

        // Cancel pending delete (keyboard x)
        if self.sidebar.read(cx).has_pending_delete() {
            self.sidebar.update(cx, |s, cx| s.cancel_pending_delete(cx));
            return true;
        }

        if self.sidebar.read(cx).has_context_menu_open() {
            self.sidebar.update(cx, |s, cx| s.close_context_menu(cx));
            return true;
        }

        // Clear multi-selection in sidebar
        if self.sidebar.read(cx).has_multi_selection() {
            self.sidebar.update(cx, |s, cx| s.clear_selection(cx));
            return true;
        }

        // Route Cancel to active document (handles modals, edit modes, etc.).
        if self.tab_manager.update(cx, |mgr, cx| {
            mgr.dispatch_active(Command::Cancel, window, cx)
        }) {
            return true;
        }

        // Workspace-level inspector close fallback.
        // Only fires after the document has declined Cancel.
        if self.workspace_inspector.read(cx).is_open() {
            self.workspace_inspector.update(cx, |insp, cx| {
                insp.close(cx);
            });
            return true;
        }

        // Nothing consumed Escape. Inside a document the keyboard returns to
        // the document when a text field holds it, or when it sits nowhere or
        // on the workspace root, which has none of the document's key
        // handlers. Otherwise it stays where the document left it: the
        // document's own `focus()` would re-enter a text view the first
        // Escape just stepped out of. Elsewhere the workspace root takes it,
        // as the sidebar's keys live there.
        if self.focus_target == FocusTarget::Document
            && self.tab_manager.read(cx).active_id().is_some()
        {
            let keyboard_needs_document = match window.focused(cx) {
                None => true,
                Some(focused) => focused == self.focus_handle,
            } || (self.overlay_context(cx).is_none()
                && self.active_context(cx) == ContextId::TextInput);
            if keyboard_needs_document {
                self.set_focus(FocusTarget::Document, window, cx);
            }
        } else {
            self.focus_handle.focus(window, cx);
        }
        true
    }
}

/// Routes `Command::Execute`/`Command::Cancel` to the visible workspace
/// confirmation modal, resolving and closing it through the same outcome
/// handler its buttons use. Returns `true` when a visible modal consumed
/// the command.
///
/// Only reached while focus is outside the modal: the modal shell answers
/// Enter and Escape itself while it has focus.
pub(crate) fn route_confirm_modal_command(
    cmd: Command,
    delete_connection: &Entity<crate::ui::overlays::modals::ModalDeleteConnection>,
    unsaved_changes: &Entity<crate::ui::overlays::modals::ModalUnsavedChanges>,
    delete_dashboard: &Entity<ModalDeleteConfirm>,
    delete_saved_chart: &Entity<ModalDeleteConfirm>,
    cx: &mut App,
) -> bool {
    if delete_connection.read(cx).is_visible() {
        delete_connection.update(cx, |modal, cx| match cmd {
            Command::Execute => modal.confirm(cx),
            _ => modal.cancel(cx),
        });
        return true;
    }

    if unsaved_changes.read(cx).is_visible() {
        unsaved_changes.update(cx, |modal, cx| match cmd {
            Command::Execute => modal.confirm(cx),
            _ => modal.cancel(cx),
        });
        return true;
    }

    if delete_dashboard.read(cx).is_visible() {
        delete_dashboard.update(cx, |modal, cx| match cmd {
            Command::Execute => modal.confirm(cx),
            _ => modal.cancel(cx),
        });
        return true;
    }

    if delete_saved_chart.read(cx).is_visible() {
        delete_saved_chart.update(cx, |modal, cx| match cmd {
            Command::Execute => modal.confirm(cx),
            _ => modal.cancel(cx),
        });
        return true;
    }

    false
}

#[cfg(test)]
mod confirm_modal_routing_tests {
    // No `use super::*` here: combining the parent glob with `#[gpui::test]`
    // sends the gpui_macros expansion into unbounded recursion (an empty test
    // body crashes rustc). Explicit imports sidestep it.
    use super::route_confirm_modal_command;
    use crate::keymap::Command;
    use crate::ui::overlays::modals::{
        CloseAction, DeleteConnectionOutcome, DeleteConnectionRequest, DirtySummaryEntry,
        ModalDeleteConnection, ModalUnsavedChanges, UnsavedChangesOutcome, UnsavedChangesRequest,
    };
    use dbflux_core::document_id::DocumentId;
    use dbflux_ui_base::modals::{
        DeleteConfirmOutcome, DeleteConfirmRequest, DeleteTarget, ModalDeleteConfirm,
    };
    use gpui::AppContext;
    use std::cell::RefCell;
    use std::rc::Rc;
    use uuid::Uuid;

    fn test_uuid() -> Uuid {
        Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap()
    }

    /// Regression: with the `confirm_modal` keymap layer resolving
    /// Enter/Escape while a workspace confirmation is visible, both chords
    /// must resolve and close the modal through its outcome handlers —
    /// Enter must not fall through to `dispatch_connections` (it connected
    /// the profile the user was deleting), and Escape must not leave the
    /// overlay open after clearing the sidebar's pending delete.
    #[gpui::test]
    fn delete_connection_modal_resolves_and_closes_on_execute_and_cancel(
        cx: &mut gpui::TestAppContext,
    ) {
        let outcomes: Rc<RefCell<Vec<DeleteConnectionOutcome>>> = Rc::new(RefCell::new(Vec::new()));
        let modal = cx.update(|cx| {
            let modal = cx.new(ModalDeleteConnection::new);
            let sink = outcomes.clone();
            cx.subscribe(&modal, move |_, event: &DeleteConnectionOutcome, _| {
                sink.borrow_mut().push(event.clone());
            })
            .detach();
            modal.update(cx, |modal, cx| {
                modal.open(
                    DeleteConnectionRequest {
                        connection_name: "prod".to_string(),
                        has_open_documents: false,
                    },
                    cx,
                );
            });
            modal
        });

        let handled = cx.update(|cx| {
            route_confirm_modal_command(
                Command::Execute,
                &modal,
                &cx.new(ModalUnsavedChanges::new),
                &cx.new(ModalDeleteConfirm::new),
                &cx.new(ModalDeleteConfirm::new),
                cx,
            )
        });
        assert!(handled);
        assert_eq!(
            outcomes.borrow().as_slice(),
            vec![DeleteConnectionOutcome::Confirmed]
        );
        let visible = cx.update(|cx| modal.read(cx).is_visible());
        assert!(!visible);

        // Reopen and cancel: the outcome must be Cancelled and the modal must
        // be gone, not merely cleared of its pending delete.
        cx.update(|cx| {
            modal.update(cx, |modal, cx| {
                modal.open(
                    DeleteConnectionRequest {
                        connection_name: "prod".to_string(),
                        has_open_documents: false,
                    },
                    cx,
                );
            });
        });
        let handled = cx.update(|cx| {
            route_confirm_modal_command(
                Command::Cancel,
                &modal,
                &cx.new(ModalUnsavedChanges::new),
                &cx.new(ModalDeleteConfirm::new),
                &cx.new(ModalDeleteConfirm::new),
                cx,
            )
        });
        assert!(handled);
        assert_eq!(
            outcomes.borrow().as_slice(),
            vec![
                DeleteConnectionOutcome::Confirmed,
                DeleteConnectionOutcome::Cancelled
            ]
        );
        let visible = cx.update(|cx| modal.read(cx).is_visible());
        assert!(!visible);
    }

    #[gpui::test]
    fn unsaved_changes_modal_saves_selected_on_execute(cx: &mut gpui::TestAppContext) {
        let entry_id = DocumentId::new();
        let outcomes: Rc<RefCell<Vec<UnsavedChangesOutcome>>> = Rc::new(RefCell::new(Vec::new()));
        let modal = cx.update(|cx| {
            let modal = cx.new(ModalUnsavedChanges::new);
            let sink = outcomes.clone();
            cx.subscribe(&modal, move |_, event: &UnsavedChangesOutcome, _| {
                sink.borrow_mut().push(event.clone());
            })
            .detach();
            modal.update(cx, |modal, cx| {
                modal.open(
                    UnsavedChangesRequest {
                        entries: vec![DirtySummaryEntry {
                            id: entry_id,
                            name: "query.sql".to_string(),
                            summary: "1 statement".to_string(),
                            action: CloseAction::Save,
                        }],
                    },
                    cx,
                );
            });
            modal
        });

        let handled = cx.update(|cx| {
            route_confirm_modal_command(
                Command::Execute,
                &cx.new(ModalDeleteConnection::new),
                &modal,
                &cx.new(ModalDeleteConfirm::new),
                &cx.new(ModalDeleteConfirm::new),
                cx,
            )
        });
        assert!(handled);
        let saved = match outcomes.borrow().first() {
            Some(UnsavedChangesOutcome::SaveSelected(ids)) => ids.clone(),
            other => panic!("Enter must emit SaveSelected with the checked entries, got {other:?}"),
        };
        assert_eq!(saved, vec![entry_id]);
        let visible = cx.update(|cx| modal.read(cx).is_visible());
        assert!(!visible);
    }

    #[gpui::test]
    fn dashboard_and_chart_delete_modals_resolve_on_execute_and_cancel(
        cx: &mut gpui::TestAppContext,
    ) {
        let dashboard_outcomes: Rc<RefCell<Vec<DeleteConfirmOutcome>>> =
            Rc::new(RefCell::new(Vec::new()));
        let chart_outcomes: Rc<RefCell<Vec<DeleteConfirmOutcome>>> =
            Rc::new(RefCell::new(Vec::new()));
        let (dashboard, chart) = cx.update(|cx| {
            let dashboard = cx.new(ModalDeleteConfirm::new);
            let chart = cx.new(ModalDeleteConfirm::new);
            let d_sink = dashboard_outcomes.clone();
            let c_sink = chart_outcomes.clone();
            cx.subscribe(&dashboard, move |_, event: &DeleteConfirmOutcome, _| {
                d_sink.borrow_mut().push(event.clone());
            })
            .detach();
            cx.subscribe(&chart, move |_, event: &DeleteConfirmOutcome, _| {
                c_sink.borrow_mut().push(event.clone());
            })
            .detach();
            dashboard.update(cx, |modal, cx| {
                modal.open(
                    DeleteConfirmRequest::Dashboard {
                        dashboard_id: test_uuid(),
                        dashboard_name: "Ops".to_string(),
                    },
                    cx,
                );
            });
            chart.update(cx, |modal, cx| {
                modal.open(
                    DeleteConfirmRequest::SavedChart {
                        chart_id: test_uuid(),
                        chart_name: "Latency".to_string(),
                        referencing_dashboards: Vec::new(),
                    },
                    cx,
                );
            });
            (dashboard, chart)
        });

        // The dashboard modal precedes the chart modal in precedence order:
        // Execute confirms the dashboard and leaves the chart untouched.
        let handled = cx.update(|cx| {
            route_confirm_modal_command(
                Command::Execute,
                &cx.new(ModalDeleteConnection::new),
                &cx.new(ModalUnsavedChanges::new),
                &dashboard,
                &chart,
                cx,
            )
        });
        assert!(handled);
        assert!(matches!(
            dashboard_outcomes.borrow().first(),
            Some(DeleteConfirmOutcome::Confirmed(DeleteTarget::Dashboard { dashboard_id }))
                if *dashboard_id == test_uuid()
        ));
        assert_eq!(chart_outcomes.borrow().len(), 0);
        let dashboard_visible = cx.update(|cx| dashboard.read(cx).is_visible());
        assert!(!dashboard_visible);
        let chart_visible = cx.update(|cx| chart.read(cx).is_visible());
        assert!(chart_visible);

        // Cancel now resolves the remaining chart modal.
        let handled = cx.update(|cx| {
            route_confirm_modal_command(
                Command::Cancel,
                &cx.new(ModalDeleteConnection::new),
                &cx.new(ModalUnsavedChanges::new),
                &dashboard,
                &chart,
                cx,
            )
        });
        assert!(handled);
        assert_eq!(
            chart_outcomes.borrow().as_slice(),
            vec![DeleteConfirmOutcome::Cancelled]
        );
        let chart_visible = cx.update(|cx| chart.read(cx).is_visible());
        assert!(!chart_visible);
    }

    #[gpui::test]
    fn routing_returns_false_when_no_confirmation_is_visible(cx: &mut gpui::TestAppContext) {
        let handled = cx.update(|cx| {
            route_confirm_modal_command(
                Command::Execute,
                &cx.new(ModalDeleteConnection::new),
                &cx.new(ModalUnsavedChanges::new),
                &cx.new(ModalDeleteConfirm::new),
                &cx.new(ModalDeleteConfirm::new),
                cx,
            )
        });
        assert!(!handled);
    }
}
