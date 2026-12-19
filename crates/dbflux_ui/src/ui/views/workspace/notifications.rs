//! The title-bar bell and the notifications center it opens
//! (IslNotifications, IslNotificationStates).
//!
//! The model lives in `dbflux_ui_base::notifications` on the app state; this
//! module feeds it the live sources (pending MCP approvals, the available
//! update, finished tasks) and turns its snapshot into the popover.

use std::cell::Cell;
use std::rc::Rc;

use super::*;
use dbflux_app::updates::{CheckedAgo, InstallSource};
use dbflux_components::composites::{
    BellUrgency, NotificationBell, NotificationFilterChip, NotificationGroupSection,
    NotificationIconTone, NotificationPopover, NotificationRow,
};
use dbflux_components::controls::Button;
use dbflux_components::primitives::BadgeTone;
use dbflux_components::tokens::{NotificationMetrics, ShellMetrics};
use dbflux_core::chrono::{DateTime, Utc};
use dbflux_ui_base::notifications::{
    ErrorNotification, LiveApproval, LiveUpdate, NotificationEntry, NotificationFilter,
    NotificationGroup, NotificationKey, NotificationSnapshot, NotificationSources,
    NotificationUrgency, TaskNotification,
};

/// Paint priority of the toast stack among the workspace's deferred layers.
pub(super) const TOAST_LAYER_PRIORITY: usize = 0;

/// Paint priority of the open notifications popover: above the toast stack,
/// so a toast in the top-right corner never covers the popover's header,
/// and above the deferred menus of documents (priority 1 and 2).
pub(super) const NOTIFICATIONS_LAYER_PRIORITY: usize = 3;

/// Open state of the notifications popover, owned by the workspace.
pub(super) struct NotificationsPopoverState {
    open: bool,
    filter: NotificationFilter,
    /// The row the keyboard points at. `None` until the keyboard moves,
    /// which points at the first row.
    selected: Option<NotificationKey>,
    /// Position of the selected row when it was chosen: the selection lands
    /// on the row now there once that notification leaves the list.
    selected_index: usize,
    focus_handle: FocusHandle,
    /// Window bounds of the bell, recorded while painting the title bar, so
    /// the popover lines up under it.
    anchor: Rc<Cell<Option<Bounds<Pixels>>>>,
}

impl NotificationsPopoverState {
    pub(super) fn new(cx: &mut App) -> Self {
        Self {
            open: false,
            filter: NotificationFilter::All,
            selected: None,
            selected_index: 0,
            focus_handle: cx.focus_handle(),
            anchor: Rc::default(),
        }
    }

    pub(super) fn is_open(&self) -> bool {
        self.open
    }

    /// Points the keyboard at the first row of a fresh list.
    fn reset_selection(&mut self) {
        self.selected = None;
        self.selected_index = 0;
    }
}

/// What an approval row shows about a pending MCP execution.
pub(super) struct PendingApproval {
    pub(super) id: String,
    pub(super) tool_id: String,
    pub(super) actor_id: String,
    pub(super) connection_id: String,
    pub(super) classification_label: String,
    classification_tone: BadgeTone,
    created_at_epoch_ms: i64,
}

/// "waiting 4 min", as the approvals document words it.
fn waiting_label(created_at_epoch_ms: i64, now_ms: i64) -> String {
    let minutes = (now_ms - created_at_epoch_ms).max(0) / 60_000;

    if minutes < 1 {
        dbflux_i18n::t!("document.governance.waiting.just_now")
    } else if minutes < 60 {
        dbflux_i18n::t!("document.governance.waiting.minutes", count = minutes)
    } else {
        dbflux_i18n::t!("document.governance.waiting.hours", count = minutes / 60)
    }
}

/// Bell badge for the model's urgency.
fn bell_urgency(urgency: NotificationUrgency) -> BellUrgency {
    match urgency {
        NotificationUrgency::None => BellUrgency::None,
        NotificationUrgency::Info => BellUrgency::Info,
        NotificationUrgency::Approval => BellUrgency::Approval,
        NotificationUrgency::Error => BellUrgency::Error,
    }
}

/// "12 min ago", in the wording of the update check's status line.
fn ago_label(at: DateTime<Utc>, now: DateTime<Utc>) -> String {
    match CheckedAgo::between(at, now) {
        CheckedAgo::JustNow => dbflux_i18n::t!("updates.ago.just_now"),
        CheckedAgo::Minutes(count) => dbflux_i18n::t!("updates.ago.minutes", count = count),
        CheckedAgo::Hours(count) => dbflux_i18n::t!("updates.ago.hours", count = count),
        CheckedAgo::Days(count) => dbflux_i18n::t!("updates.ago.days", count = count),
    }
}

fn first_line(text: &str) -> &str {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default()
}

fn filter_label(filter: NotificationFilter) -> String {
    match filter {
        NotificationFilter::All => dbflux_i18n::t!("notifications.filter.all"),
        NotificationFilter::Approvals => dbflux_i18n::t!("notifications.filter.approvals"),
        NotificationFilter::Errors => dbflux_i18n::t!("notifications.filter.errors"),
        NotificationFilter::Updates => dbflux_i18n::t!("notifications.filter.updates"),
    }
}

fn group_label(group: NotificationGroup) -> String {
    match group {
        NotificationGroup::NeedsYou => dbflux_i18n::t!("notifications.group.needs_you"),
        NotificationGroup::Updates => dbflux_i18n::t!("notifications.group.updates"),
        NotificationGroup::Earlier => dbflux_i18n::t!("notifications.group.earlier"),
    }
}

fn task_icon(kind: dbflux_core::TaskKind) -> AppIcon {
    match kind {
        dbflux_core::TaskKind::Migrate => AppIcon::ArrowUpDown,
        dbflux_core::TaskKind::Export => AppIcon::FileDown,
        dbflux_core::TaskKind::Import => AppIcon::Download,
        _ => AppIcon::ScrollText,
    }
}

fn row_id(key: &NotificationKey) -> ElementId {
    ElementId::Name(format!("notification-row-{}", key.slug()).into())
}

fn action_id(action: &str, key: &NotificationKey) -> ElementId {
    ElementId::Name(format!("notification-{action}-{}", key.slug()).into())
}

impl Workspace {
    /// Records finished tasks whenever the app state changes, and redraws
    /// the bell.
    pub(super) fn subscribe_notifications(
        app_state: &Entity<AppStateEntity>,
        cx: &mut Context<Self>,
    ) {
        cx.subscribe(app_state, |this, _, _: &AppStateChanged, cx| {
            this.record_finished_tasks(cx);
            cx.notify();
        })
        .detach();
    }

    fn record_finished_tasks(&mut self, cx: &mut Context<Self>) {
        let tasks = self.app_state.read(cx).tasks().recent_tasks(usize::MAX);

        self.app_state.update(cx, |state, _| {
            state
                .notifications
                .record_finished_tasks(&tasks, Utc::now());
        });
    }

    /// MCP executions waiting for a decision; empty without MCP support or
    /// when the governance service cannot list them.
    #[cfg(feature = "mcp")]
    pub(super) fn pending_approvals(&self, cx: &App) -> Vec<PendingApproval> {
        self.try_pending_approvals(cx).unwrap_or_else(|error| {
            log::debug!("Failed to list pending MCP approvals: {error}");
            Vec::new()
        })
    }

    /// MCP executions waiting for a decision, or why the queue could not be
    /// read, so a caller can tell a failed read from an empty queue.
    #[cfg(feature = "mcp")]
    pub(super) fn try_pending_approvals(&self, cx: &App) -> Result<Vec<PendingApproval>, String> {
        use crate::ui::document::McpApprovalsView;

        let state = self.app_state.read(cx);
        let pending = state
            .cached_mcp_pending_executions()
            .map_err(str::to_string)?;

        Ok(pending
            .iter()
            .map(|pending| PendingApproval {
                classification_label: McpApprovalsView::classification_display(
                    pending.classification,
                ),
                classification_tone: McpApprovalsView::classification_tone(pending.classification),
                id: pending.id.clone(),
                tool_id: pending.tool_id.clone(),
                actor_id: pending.actor_id.clone(),
                connection_id: pending.connection_id.clone(),
                created_at_epoch_ms: pending.created_at_epoch_ms,
            })
            .collect())
    }

    #[cfg(not(feature = "mcp"))]
    fn pending_approvals(&self, _cx: &App) -> Vec<PendingApproval> {
        Vec::new()
    }

    /// The profile name of an approval's connection, its raw id when no
    /// profile matches, or a dash when the request names no connection.
    pub(super) fn approval_connection_name(&self, connection_id: &str, cx: &App) -> String {
        if connection_id.is_empty() {
            return "\u{2014}".to_string();
        }

        self.app_state
            .read(cx)
            .profiles()
            .iter()
            .find(|profile| profile.id.to_string() == connection_id)
            .map(|profile| profile.name.clone())
            .unwrap_or_else(|| connection_id.to_string())
    }

    fn notification_sources(&self, cx: &App) -> NotificationSources {
        let local = self
            .pending_approvals(cx)
            .into_iter()
            .map(|pending| LiveApproval {
                created_at: DateTime::<Utc>::from_timestamp_millis(pending.created_at_epoch_ms)
                    .unwrap_or_else(Utc::now),
                id: pending.id,
                machine_id: None,
            });
        let state = self.app_state.read(cx);
        let remote = state
            .machine_approvals
            .approvals()
            .into_iter()
            .map(|approval| LiveApproval {
                created_at: DateTime::<Utc>::from_timestamp_millis(approval.created_at_epoch_ms)
                    .unwrap_or_else(Utc::now),
                id: approval.pending_id,
                machine_id: Some(approval.machine_id),
            });
        let approvals = local.chain(remote).collect();

        let update = state.visible_update().map(|update| LiveUpdate {
            label: update.label.clone(),
            checked_at: state.update_check().checked_at.unwrap_or_else(Utc::now),
        });

        NotificationSources { approvals, update }
    }

    fn notifications_snapshot(&self, cx: &App) -> NotificationSnapshot {
        let sources = self.notification_sources(cx);
        self.app_state.read(cx).notifications.snapshot(&sources)
    }

    /// The bell at the right end of the title bar, with the badge of the
    /// most urgent unread notification. It records its bounds for the
    /// popover.
    pub(super) fn render_notification_bell(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let snapshot = self.notifications_snapshot(cx);
        let workspace = cx.entity().clone();
        let anchor = self.notifications.anchor.clone();

        let bell = NotificationBell::new(
            "notifications-bell",
            dbflux_i18n::t!("notifications.title"),
            snapshot.unread_count(),
        )
        .urgency(bell_urgency(snapshot.urgency()))
        .open(self.notifications.open)
        .on_click(move |_, window, cx| {
            workspace.update(cx, |workspace, cx| {
                workspace.toggle_notifications(window, cx);
            });
        });

        div().relative().flex_shrink_0().child(bell).child(
            canvas(
                move |bounds, _, _| anchor.set(Some(bounds)),
                |_, _, _, _| {},
            )
            .absolute()
            .size_full(),
        )
    }

    pub(super) fn toggle_notifications(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.notifications.open {
            self.close_notifications(window, cx);
            return;
        }

        self.notifications.open = true;
        self.notifications.filter = NotificationFilter::All;
        self.notifications.reset_selection();
        self.notifications.focus_handle.focus(window, cx);
        cx.notify();
    }

    fn close_notifications(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.notifications.open {
            return;
        }

        self.notifications.open = false;
        self.set_focus(self.focus_target, window, cx);
        cx.notify();
    }

    fn mark_notification_read(&mut self, key: NotificationKey, cx: &mut Context<Self>) {
        self.app_state
            .update(cx, |state, _| state.notifications.mark_read(key));
        cx.notify();
    }

    /// Opens a row's target and marks it read: the approvals tab on that
    /// request, Audit filtered by the error, the release notes of the
    /// update, or the background tasks panel.
    fn open_notification(
        &mut self,
        key: NotificationKey,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        match &key {
            NotificationKey::Approval(id) => self.review_approval(id.clone(), window, cx),
            NotificationKey::MachineApproval {
                machine_id,
                pending_id,
            } => self.review_machine_approval(machine_id.clone(), pending_id.clone(), window, cx),
            NotificationKey::Error(correlation_id) => {
                self.view_error_in_audit(*correlation_id, window, cx)
            }
            NotificationKey::Update(_) => self.open_update_notes(window, cx),
            NotificationKey::Task(_) => {
                self.close_notifications(window, cx);
                self.set_focus(FocusTarget::BackgroundTasks, window, cx);
            }
        }

        self.mark_notification_read(key, cx);
    }

    pub(super) fn review_approval(
        &mut self,
        pending_id: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.close_notifications(window, cx);

        #[cfg(feature = "mcp")]
        {
            self.app_state.update(cx, |state, _| {
                state.pending_approval_focus = Some(pending_id);
            });
            self.open_mcp_approvals(window, cx);
        }

        #[cfg(not(feature = "mcp"))]
        {
            let _unused = pending_id;
        }
    }

    /// Opens the approvals tab on a call a linked machine holds.
    pub(super) fn review_machine_approval(
        &mut self,
        machine_id: String,
        pending_id: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.close_notifications(window, cx);

        #[cfg(feature = "mcp")]
        {
            self.app_state.update(cx, |state, _| {
                state.pending_machine_approval_focus = Some((machine_id, pending_id));
            });
            self.open_mcp_approvals(window, cx);
            // An open tab learns of the request from the app state's
            // notification.
            self.app_state.update(cx, |_, cx| cx.notify());
        }

        #[cfg(not(feature = "mcp"))]
        {
            let _unused = (machine_id, pending_id);
        }
    }

    /// The same path as the error toast's "View in Audit".
    fn view_error_in_audit(
        &mut self,
        correlation_id: uuid::Uuid,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.close_notifications(window, cx);
        self.app_state.update(cx, |state, cx| {
            state.request_open_audit(Some(correlation_id), cx);
        });
    }

    fn open_update_notes(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let notes_url = self
            .app_state
            .read(cx)
            .visible_update()
            .map(|update| update.notes_url.clone());

        self.close_notifications(window, cx);

        if let Some(url) = notes_url {
            cx.open_url(&url);
        }
    }

    fn install_update(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let download_url = self
            .app_state
            .read(cx)
            .visible_update()
            .map(|update| update.download_url.clone());

        self.close_notifications(window, cx);

        if let Some(url) = download_url {
            cx.open_url(&url);
        }
    }

    fn update_notification_later(&mut self, key: NotificationKey, cx: &mut Context<Self>) {
        self.app_state
            .update(cx, |state, _| state.notifications.dismiss(key));
        cx.notify();
    }

    fn mark_all_notifications_read(&mut self, cx: &mut Context<Self>) {
        let sources = self.notification_sources(cx);
        self.app_state
            .update(cx, |state, _| state.notifications.mark_all_read(&sources));
        cx.notify();
    }

    fn clear_read_notifications(&mut self, cx: &mut Context<Self>) {
        let sources = self.notification_sources(cx);
        self.app_state
            .update(cx, |state, _| state.notifications.clear_read(&sources));
        cx.notify();
    }

    /// Whether the row of `key` can be drawn: its approval is still pending,
    /// its error or task is still recorded, its update is still offered.
    fn notification_row_available(
        &self,
        key: &NotificationKey,
        pending_approval_ids: &[String],
        cx: &App,
    ) -> bool {
        let state = self.app_state.read(cx);

        match key {
            NotificationKey::Approval(id) => pending_approval_ids.contains(id),
            NotificationKey::MachineApproval {
                machine_id,
                pending_id,
            } => state
                .machine_approvals
                .find(machine_id, pending_id)
                .is_some(),
            NotificationKey::Error(correlation_id) => {
                state.notifications.error(*correlation_id).is_some()
            }
            NotificationKey::Update(_) => state.visible_update().is_some(),
            NotificationKey::Task(task_id) => state.notifications.task(*task_id).is_some(),
        }
    }

    /// The rows the popover lists under its filter, top to bottom.
    fn visible_notification_keys(&self, cx: &App) -> Vec<NotificationKey> {
        let snapshot = self.notifications_snapshot(cx);
        let filter = self.notifications.filter;
        let pending_approval_ids: Vec<String> = self
            .pending_approvals(cx)
            .into_iter()
            .map(|pending| pending.id)
            .collect();

        NotificationGroup::ALL
            .into_iter()
            .flat_map(|group| {
                snapshot
                    .filtered(filter)
                    .filter(|entry| entry.group == group)
                    .map(|entry| entry.key.clone())
                    .collect::<Vec<_>>()
            })
            .filter(|key| self.notification_row_available(key, &pending_approval_ids, cx))
            .collect()
    }

    /// The row the keyboard points at, or `None` when the list is empty.
    pub(super) fn selected_notification(&self, cx: &App) -> Option<NotificationKey> {
        let keys = self.visible_notification_keys(cx);
        let last = keys.len().checked_sub(1)?;

        let index = self
            .notifications
            .selected
            .as_ref()
            .and_then(|selected| keys.iter().position(|key| key == selected))
            .unwrap_or(self.notifications.selected_index.min(last));

        keys.into_iter().nth(index)
    }

    fn move_notification_selection(
        &mut self,
        target: impl FnOnce(usize, usize) -> usize,
        cx: &mut Context<Self>,
    ) {
        let keys = self.visible_notification_keys(cx);
        let Some(last) = keys.len().checked_sub(1) else {
            return;
        };

        let current = self
            .notifications
            .selected
            .as_ref()
            .and_then(|selected| keys.iter().position(|key| key == selected))
            .unwrap_or(self.notifications.selected_index.min(last));

        let index = target(current, last);
        self.notifications.selected_index = index;
        self.notifications.selected = keys.into_iter().nth(index);
        cx.notify();
    }

    /// Shows the next or previous filter chip's list, wrapping.
    #[expect(
        clippy::indexing_slicing,
        reason = "`NotificationFilter::ALL` is a four-element const array; \
                  `current` is an `iter().position()` hit in it or 0, and \
                  `next` is `(current + 1) % count` or \
                  `(current + count - 1) % count`, so `next` stays below \
                  `count = filters.len()`"
    )]
    fn step_notification_filter(&mut self, forward: bool, cx: &mut Context<Self>) {
        let filters = NotificationFilter::ALL;
        let current = filters
            .iter()
            .position(|filter| *filter == self.notifications.filter)
            .unwrap_or(0);
        let count = filters.len();
        let next = if forward {
            (current + 1) % count
        } else {
            (current + count - 1) % count
        };

        self.notifications.filter = filters[next];
        self.notifications.reset_selection();
        cx.notify();
    }

    /// Removes a notification, as "Later" does for the update: an error or a
    /// task leaves the list, an approval or the update is hidden for the
    /// session.
    fn dismiss_notification(&mut self, key: NotificationKey, cx: &mut Context<Self>) {
        self.app_state
            .update(cx, |state, _| state.notifications.dismiss(key));
        cx.notify();
    }

    /// Installs the update the popover lists, like its Install button; only
    /// builds installed from the direct download offer that button.
    fn install_listed_update(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        let is_direct =
            dbflux_app::updates::install_source::current_install_source() == InstallSource::Direct;
        let key = self
            .visible_notification_keys(cx)
            .into_iter()
            .find(|key| matches!(key, NotificationKey::Update(_)));

        let Some(key) = key.filter(|_| is_direct) else {
            return false;
        };

        self.install_update(window, cx);
        self.mark_notification_read(key, cx);
        true
    }

    /// Answers the commands of the notifications center: while the popover
    /// is open it owns the keyboard (`ContextId::Notifications`). Mark all
    /// read and Clear read also work with the popover closed. `None` leaves
    /// the command to the other dispatch domains.
    pub(super) fn dispatch_notifications(
        &mut self,
        command: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<bool> {
        match command {
            Command::MarkAllNotificationsRead => {
                self.mark_all_notifications_read(cx);
                return Some(true);
            }
            Command::ClearReadNotifications => {
                self.clear_read_notifications(cx);
                return Some(true);
            }
            Command::MarkNotificationRead | Command::InstallUpdate if !self.notifications.open => {
                return Some(false);
            }
            _ => {}
        }

        if !self.notifications.open {
            return None;
        }

        let handled = match command {
            Command::SelectNext => {
                self.move_notification_selection(|current, last| (current + 1).min(last), cx);
                true
            }
            Command::SelectPrev => {
                self.move_notification_selection(|current, _| current.saturating_sub(1), cx);
                true
            }
            Command::SelectFirst => {
                self.move_notification_selection(|_, _| 0, cx);
                true
            }
            Command::SelectLast => {
                self.move_notification_selection(|_, last| last, cx);
                true
            }
            Command::NextPanelTab => {
                self.step_notification_filter(true, cx);
                true
            }
            Command::PrevPanelTab => {
                self.step_notification_filter(false, cx);
                true
            }
            Command::Execute => match self.selected_notification(cx) {
                Some(key) => {
                    self.open_notification(key, window, cx);
                    true
                }
                None => false,
            },
            Command::Delete => match self.selected_notification(cx) {
                Some(key) => {
                    self.dismiss_notification(key, cx);
                    true
                }
                None => false,
            },
            Command::MarkNotificationRead => match self.selected_notification(cx) {
                Some(key) => {
                    self.mark_notification_read(key, cx);
                    true
                }
                None => false,
            },
            Command::InstallUpdate => self.install_listed_update(window, cx),
            Command::Cancel | Command::ToggleNotifications => {
                self.close_notifications(window, cx);
                true
            }
            _ => return None,
        };

        Some(handled)
    }

    /// The popover and the transparent layer behind it that closes it on a
    /// click outside, or `None` while it is closed. It floats over the
    /// islands, right-aligned with the bell, 2 px under the title bar.
    pub(super) fn render_notifications_popover(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        if !self.notifications.open {
            return None;
        }

        let viewport = window.viewport_size();
        let right = self
            .notifications
            .anchor
            .get()
            .map(|bounds| (viewport.width - bounds.right()).max(px(0.0)))
            .unwrap_or(ShellMetrics::TITLE_BAR_PADDING_X);
        let top = ShellMetrics::TITLE_BAR_HEIGHT.to_pixels(window.rem_size())
            + NotificationMetrics::POPOVER_GAP_TOP;
        let max_height = viewport.height * NotificationMetrics::POPOVER_MAX_HEIGHT_FRACTION;

        let popover = self.build_notifications_popover(cx).max_height(max_height);

        let backdrop = div()
            .id("notifications-backdrop")
            .absolute()
            .inset_0()
            .occlude()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, window, cx| this.close_notifications(window, cx)),
            )
            .on_mouse_down(
                MouseButton::Right,
                cx.listener(|this, _, window, cx| this.close_notifications(window, cx)),
            );

        let panel = div()
            .id("notifications-popover-anchor")
            .absolute()
            .top(top)
            .right(right)
            .track_focus(&self.notifications.focus_handle)
            .on_action(cx.listener(|this, action: &RunCommand, window, cx| {
                if run_command(action) == Some(Command::Cancel) {
                    this.close_notifications(window, cx);
                } else {
                    cx.propagate();
                }
            }))
            .on_key_down(cx.listener(|this, event: &KeyDownEvent, window, cx| {
                if event.keystroke.key == "escape" {
                    cx.stop_propagation();
                    this.close_notifications(window, cx);
                }
            }))
            .child(popover);

        Some(
            deferred(
                div()
                    .id("notifications-layer")
                    .absolute()
                    .inset_0()
                    .child(backdrop)
                    .child(panel),
            )
            .with_priority(NOTIFICATIONS_LAYER_PRIORITY)
            .into_any_element(),
        )
    }

    fn build_notifications_popover(&self, cx: &mut Context<Self>) -> NotificationPopover {
        let snapshot = self.notifications_snapshot(cx);
        let title = dbflux_i18n::t!("notifications.title");
        let close_label = dbflux_i18n::t!("notifications.close");

        let popover = NotificationPopover::new("notifications-popover", title).on_close(
            close_label,
            cx.listener(|this, _, window, cx| this.close_notifications(window, cx)),
        );

        if snapshot.is_empty() {
            return popover.empty(
                dbflux_i18n::t!("notifications.empty.title"),
                dbflux_i18n::t!("notifications.empty.message"),
            );
        }

        let unread = snapshot.unread_count();
        let has_read = snapshot.entries.iter().any(|entry| entry.read);
        let filter = self.notifications.filter;

        let mut popover = popover
            .unread_label(
                (unread > 0)
                    .then(|| dbflux_i18n::t!("notifications.unread", count = unread).into()),
            )
            .footer(
                dbflux_i18n::t!("notifications.footer.hint"),
                dbflux_i18n::t!("notifications.footer.clear_read"),
                has_read,
            )
            .on_clear_read(cx.listener(|this, _, _, cx| this.clear_read_notifications(cx)));

        if unread > 0 {
            popover = popover.mark_all_read(
                Button::new(
                    "notifications-mark-all-read",
                    dbflux_i18n::t!("notifications.mark_all_read"),
                )
                .icon(AppIcon::Check)
                .on_click(cx.listener(|this, _, _, cx| this.mark_all_notifications_read(cx))),
            );
        }

        for chip_filter in NotificationFilter::ALL {
            popover = popover.filter(
                NotificationFilterChip::new(
                    ElementId::Name(format!("notifications-filter-{}", chip_filter.slug()).into()),
                    filter_label(chip_filter),
                    snapshot.count(chip_filter),
                    chip_filter == filter,
                )
                .on_select(cx.listener(move |this, _, _, cx| {
                    this.notifications.filter = chip_filter;
                    this.notifications.reset_selection();
                    cx.notify();
                })),
            );
        }

        let visible: Vec<&NotificationEntry> = snapshot.filtered(filter).collect();
        let selected = self.selected_notification(cx);

        for group in NotificationGroup::ALL {
            let entries: Vec<&NotificationEntry> = visible
                .iter()
                .copied()
                .filter(|entry| entry.group == group)
                .collect();

            let count = (group != NotificationGroup::Earlier).then_some(entries.len());
            let mut section = NotificationGroupSection::new(group_label(group), count);

            for entry in entries {
                let is_selected = selected.as_ref() == Some(&entry.key);
                if let Some(row) = self.notification_row(entry, is_selected, cx) {
                    section = section.row(row);
                }
            }

            popover = popover.group(section);
        }

        popover
    }

    fn notification_row(
        &self,
        entry: &NotificationEntry,
        is_selected: bool,
        cx: &mut Context<Self>,
    ) -> Option<NotificationRow> {
        let now = Utc::now();
        let key = entry.key.clone();

        let row = match &entry.key {
            NotificationKey::Approval(id) => self.approval_row(id, &key, now, cx)?,
            NotificationKey::MachineApproval {
                machine_id,
                pending_id,
            } => self.machine_approval_row(machine_id, pending_id, &key, now, cx)?,
            NotificationKey::Error(correlation_id) => {
                let error = self
                    .app_state
                    .read(cx)
                    .notifications
                    .error(*correlation_id)?
                    .clone();
                Self::error_row(&error, &key, now, cx)
            }
            NotificationKey::Update(_) => self.update_row(&key, now, cx)?,
            NotificationKey::Task(task_id) => {
                let task = self
                    .app_state
                    .read(cx)
                    .notifications
                    .task(*task_id)?
                    .clone();
                Self::task_row(&task, &key, now)
            }
        };

        let open_key = key.clone();
        Some(
            row.unread(!entry.read)
                .selected(is_selected)
                .on_open(cx.listener(move |this, _, window, cx| {
                    this.open_notification(open_key.clone(), window, cx);
                })),
        )
    }

    fn approval_row(
        &self,
        pending_id: &str,
        key: &NotificationKey,
        now: DateTime<Utc>,
        cx: &mut Context<Self>,
    ) -> Option<NotificationRow> {
        let pending = self
            .pending_approvals(cx)
            .into_iter()
            .find(|pending| pending.id == pending_id)?;

        let connection = self.approval_connection_name(&pending.connection_id, cx);

        let waiting = waiting_label(pending.created_at_epoch_ms, now.timestamp_millis());

        let review_key = key.clone();
        Some(
            NotificationRow::new(
                row_id(key),
                AppIcon::Bot,
                NotificationIconTone::Accent,
                pending.tool_id.clone(),
            )
            .mono_title()
            .chip(pending.classification_label, pending.classification_tone)
            .meta(dbflux_i18n::t!(
                "notifications.approval.meta",
                connection = connection,
                client = pending.actor_id,
                waiting = waiting
            ))
            .action(
                Button::new(
                    action_id("review", key),
                    dbflux_i18n::t!("notifications.approval.review"),
                )
                .icon(AppIcon::ChevronRight)
                .on_click(cx.listener(move |this, _, window, cx| {
                    cx.stop_propagation();
                    this.open_notification(review_key.clone(), window, cx);
                })),
            ),
        )
    }

    /// A call a linked machine holds: the same row as a local approval, with
    /// the machine's name leading what it says about the call.
    fn machine_approval_row(
        &self,
        machine_id: &str,
        pending_id: &str,
        key: &NotificationKey,
        now: DateTime<Utc>,
        cx: &mut Context<Self>,
    ) -> Option<NotificationRow> {
        let approval = self
            .app_state
            .read(cx)
            .machine_approvals
            .find(machine_id, pending_id)?;
        #[cfg(feature = "mcp")]
        let (classification, tone) =
            crate::ui::document::McpApprovalsView::machine_classification_badge(
                &approval.classification,
            );
        #[cfg(not(feature = "mcp"))]
        let (classification, tone) = (approval.classification.clone(), BadgeTone::Neutral);
        let waiting = waiting_label(approval.created_at_epoch_ms, now.timestamp_millis());
        let mut meta = dbflux_i18n::t!(
            "notifications.approval.meta_machine",
            machine = approval.machine_name,
            connection = approval.connection,
            client = approval.actor_id,
            waiting = waiting
        );
        if approval.stale {
            meta = format!(
                "{meta} · {}",
                dbflux_i18n::t!("notifications.approval.stale")
            );
        }

        let review_key = key.clone();
        Some(
            NotificationRow::new(
                row_id(key),
                AppIcon::Bot,
                NotificationIconTone::Accent,
                approval.tool_id,
            )
            .mono_title()
            .chip(classification, tone)
            .meta(meta)
            .action(
                Button::new(
                    action_id("review", key),
                    dbflux_i18n::t!("notifications.approval.review"),
                )
                .icon(AppIcon::ChevronRight)
                .on_click(cx.listener(move |this, _, window, cx| {
                    cx.stop_propagation();
                    this.open_notification(review_key.clone(), window, cx);
                })),
            ),
        )
    }

    fn error_row(
        error: &ErrorNotification,
        key: &NotificationKey,
        now: DateTime<Utc>,
        cx: &mut Context<Self>,
    ) -> NotificationRow {
        let ago = ago_label(error.reported_at, now);
        let meta = match error.cause.as_deref().map(first_line) {
            Some(cause) if !cause.is_empty() => format!("{cause} \u{b7} {ago}"),
            _ => ago,
        };

        let audit_key = key.clone();
        NotificationRow::new(
            row_id(key),
            AppIcon::TriangleAlert,
            NotificationIconTone::Danger,
            error.summary.clone(),
        )
        .meta(meta)
        .meta_code(error.short_correlation_id())
        .action(
            Button::new(
                action_id("view-in-audit", key),
                dbflux_i18n::t!("errors.action.view_in_audit"),
            )
            .icon(AppIcon::FingerprintPattern)
            .on_click(cx.listener(move |this, _, window, cx| {
                cx.stop_propagation();
                this.open_notification(audit_key.clone(), window, cx);
            })),
        )
    }

    fn update_row(
        &self,
        key: &NotificationKey,
        now: DateTime<Utc>,
        cx: &mut Context<Self>,
    ) -> Option<NotificationRow> {
        let state = self.app_state.read(cx);
        let update = state.visible_update()?.clone();
        let checked_at = state.update_check().checked_at;

        let channel =
            dbflux_ui_base::updates::channel_label(dbflux_core::ReleaseChannel::current());
        let current = dbflux_ui_base::updates::running_version_label();
        let meta = match checked_at {
            Some(checked_at) => dbflux_i18n::t!(
                "notifications.update.meta",
                channel = channel,
                current = current,
                ago = ago_label(checked_at, now)
            ),
            None => dbflux_i18n::t!(
                "notifications.update.meta_unchecked",
                channel = channel,
                current = current
            ),
        };

        let is_direct =
            dbflux_app::updates::install_source::current_install_source() == InstallSource::Direct;

        let mut row = NotificationRow::new(
            row_id(key),
            AppIcon::Download,
            NotificationIconTone::Success,
            dbflux_i18n::t!("updates.toast.title", version = update.label),
        )
        .meta(meta);

        if is_direct {
            let install_key = key.clone();
            row = row.action(
                Button::new(
                    action_id("install", key),
                    dbflux_i18n::t!("notifications.update.install"),
                )
                .primary()
                .icon(AppIcon::Download)
                .on_click(cx.listener(move |this, _, window, cx| {
                    cx.stop_propagation();
                    this.install_update(window, cx);
                    this.mark_notification_read(install_key.clone(), cx);
                })),
            );
        }

        let notes_key = key.clone();
        let later_key = key.clone();
        Some(
            row.action(
                Button::new(
                    action_id("whats-new", key),
                    dbflux_i18n::t!("notifications.update.whats_new"),
                )
                .icon(AppIcon::History)
                .on_click(cx.listener(move |this, _, window, cx| {
                    cx.stop_propagation();
                    this.open_notification(notes_key.clone(), window, cx);
                })),
            )
            .action(
                Button::new(
                    action_id("later", key),
                    dbflux_i18n::t!("notifications.update.later"),
                )
                .on_click(cx.listener(move |this, _, _, cx| {
                    cx.stop_propagation();
                    this.update_notification_later(later_key.clone(), cx);
                })),
            ),
        )
    }

    fn task_row(
        task: &TaskNotification,
        key: &NotificationKey,
        now: DateTime<Utc>,
    ) -> NotificationRow {
        let ago = ago_label(task.finished_at, now);
        let meta = match task.details.as_deref().map(first_line) {
            Some(details) if !details.is_empty() => format!("{details} \u{b7} {ago}"),
            _ => ago,
        };

        NotificationRow::new(
            row_id(key),
            task_icon(task.kind),
            NotificationIconTone::Muted,
            dbflux_i18n::t!(
                "notifications.task.finished",
                task = first_line(&task.description)
            ),
        )
        .meta(meta)
    }
}

#[cfg(test)]
mod tests {
    // Explicit imports rather than the parent glob: combining `use super::*`
    // with `#[gpui::test]` sends the gpui_macros expansion into unbounded
    // recursion.
    use super::{bell_urgency, first_line};
    use crate::keymap::{Command, ContextId, FocusTarget};
    use crate::ui::document::DocumentIcon;
    use crate::ui::views::workspace::Workspace;
    use dbflux_components::composites::BellUrgency;
    use dbflux_ui_base::machine_approvals::MachineApproval;
    use dbflux_ui_base::notifications::{NotificationFilter, NotificationKey, NotificationUrgency};
    use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
    use dbflux_ui_base::{AppStateEntity, OpenAuditRequested};
    use dbflux_ui_sidebar::SidebarTab;
    use gpui::{
        AccessibilityFrame, AppContext as _, Bounds, Entity, FrameObserver, Pixels, TestAppContext,
        VisualTestContext,
    };
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::sync::{Arc, Mutex};

    /// Keeps the latest rendered accessibility frame of the window it observes.
    #[derive(Default)]
    struct FrameCapture(Mutex<Option<AccessibilityFrame>>);

    impl FrameObserver for FrameCapture {
        fn accessibility_updated(&self, frame: &AccessibilityFrame) {
            *self.0.lock().expect("frame capture lock") = Some(frame.clone());
        }
    }

    struct Harness<'a> {
        workspace: Entity<Workspace>,
        app_state: Entity<AppStateEntity>,
        frames: Arc<FrameCapture>,
        window: &'a mut VisualTestContext,
    }

    fn open_workspace(cx: &mut TestAppContext) -> Harness<'_> {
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

        let frames = Arc::new(FrameCapture::default());
        let holder: Rc<RefCell<Option<Entity<Workspace>>>> = Rc::default();
        let (_, window) = cx.add_window_view({
            let holder = holder.clone();
            let app_state = app_state.clone();
            let frames = frames.clone();
            move |window, cx| {
                window.observe_frames(&frames);
                let workspace = cx.new(|cx| Workspace::new(app_state, window, cx));
                holder.replace(Some(workspace.clone()));
                gpui_component::Root::new(workspace, window, cx)
            }
        });
        let workspace = holder.borrow().clone().expect("workspace created");
        window.run_until_parked();

        Harness {
            workspace,
            app_state,
            frames,
            window,
        }
    }

    impl Harness<'_> {
        fn is_open(&mut self) -> bool {
            let workspace = self.workspace.clone();
            self.window
                .update(|_, cx| workspace.read(cx).notifications.is_open())
        }

        /// Bounds of the element whose id is `id` in the last drawn frame.
        fn bounds_of(&mut self, id: &str) -> Option<Bounds<Pixels>> {
            self.window.update(|window, _| window.refresh());
            self.window.run_until_parked();

            #[expect(
                clippy::unwrap_in_result,
                reason = "test harness: retains the existing \
                          panic-on-poisoned-mutex policy for the frame-capture \
                          lock, and panics when no frame has been drawn yet \
                          instead of encoding that state in the `Option` return"
            )]
            let frame = self
                .frames
                .0
                .lock()
                .expect("frame capture lock")
                .clone()
                .expect("the window rendered a frame");

            frame
                .nodes()
                .find(|(_, node)| node.id() == id)
                .map(|(_, node)| node.bounds())
        }

        /// Draws a frame, which delivers the focus changes of the last
        /// key presses to the elements that listen for them.
        fn redraw(&mut self) {
            self.window.update(|window, _| window.refresh());
            self.window.run_until_parked();
        }

        fn is_rendered(&mut self, id: &str) -> bool {
            self.bounds_of(id).is_some()
        }

        fn click(&mut self, id: &str) {
            let bounds = self
                .bounds_of(id)
                .unwrap_or_else(|| panic!("{id} is not on screen"));
            self.window
                .simulate_click(bounds.center(), gpui::Modifiers::none());
            self.window.run_until_parked();
        }

        /// Reports an error through the user-facing error seam, which also
        /// pushes its toast into the top-right corner.
        fn report_error(&mut self, summary: &str) {
            let error = UserFacingError::new(ErrorKind::Storage, summary);
            self.window.update(|_, cx| report_error(error, cx));
            self.window.run_until_parked();
        }

        /// What the bell's badge counts.
        fn unread(&mut self) -> usize {
            let workspace = self.workspace.clone();
            self.window
                .update(|_, cx| workspace.read(cx).notifications_snapshot(cx).unread_count())
        }

        /// What a linked machine reports as pending, as the follower
        /// publishes it.
        fn publish_machine_approvals(&mut self, machine_id: &str, name: &str, ids: &[&str]) {
            let approvals: Vec<MachineApproval> = ids
                .iter()
                .enumerate()
                .map(|(index, id)| MachineApproval {
                    machine_id: machine_id.to_string(),
                    machine_name: name.to_string(),
                    pending_id: (*id).to_string(),
                    tool_id: "delete_records".to_string(),
                    actor_id: "claude".to_string(),
                    connection: "shop-eu".to_string(),
                    classification: "Destructive".to_string(),
                    created_at_epoch_ms: 1_700_000_000_000 + index as i64,
                    stale: false,
                })
                .collect();
            let (machine_id, name) = (machine_id.to_string(), name.to_string());
            self.app_state.update(self.window, |state, cx| {
                state.publish_machine_approvals(&machine_id, &name, false, approvals, cx)
            });
            self.window.run_until_parked();
        }

        fn urgency(&mut self) -> NotificationUrgency {
            let workspace = self.workspace.clone();
            self.window
                .update(|_, cx| workspace.read(cx).notifications_snapshot(cx).urgency())
        }
    }

    #[gpui::test]
    fn the_bell_opens_the_popover_and_escape_closes_it(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        assert!(!harness.is_open());

        harness.click("notifications-bell");
        assert!(harness.is_open());
        assert!(harness.is_rendered("notifications-popover"));
        assert!(harness.is_rendered("notifications-empty"));

        harness.window.simulate_keystrokes("escape");
        harness.window.run_until_parked();
        assert!(!harness.is_open());
        assert!(!harness.is_rendered("notifications-popover"));
    }

    #[gpui::test]
    fn a_click_outside_closes_the_popover(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        harness.click("notifications-bell");
        assert!(harness.is_open());

        harness.click("notifications-backdrop");
        assert!(!harness.is_open());
    }

    #[gpui::test]
    fn opening_the_popover_marks_nothing_read(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        harness.report_error("Export failed");
        assert_eq!(harness.urgency(), NotificationUrgency::Error);

        harness.click("notifications-bell");
        harness.click("notifications-close");

        assert!(!harness.is_open());
        assert_eq!(harness.urgency(), NotificationUrgency::Error);
    }

    #[test]
    fn the_popover_layer_paints_after_the_toast_layer() {
        const { assert!(super::NOTIFICATIONS_LAYER_PRIORITY > super::TOAST_LAYER_PRIORITY) };
    }

    #[gpui::test]
    fn the_popover_covers_a_toast_it_overlaps(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        harness.report_error("Export failed");

        harness.click("notifications-bell");

        let toast = harness
            .bounds_of("toast-host")
            .expect("the error toast stays on screen while the popover is open");
        let popover = harness
            .bounds_of("notifications-popover")
            .expect("the popover is open");
        let close = harness
            .bounds_of("notifications-close")
            .expect("the popover header has its close button");
        assert!(
            toast.intersects(&popover) && toast.contains(&close.center()),
            "the test needs the toast over the popover's close button: toast {toast:?}, close {close:?}"
        );

        // The topmost hitbox under the close button receives the click; it
        // only reaches the popover when the popover paints above the toast.
        harness.click("notifications-close");

        assert!(!harness.is_open());
        assert!(harness.is_rendered("toast-host"));
    }

    #[gpui::test]
    fn mark_all_read_quiets_the_bell(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        harness.report_error("Export failed");

        harness.click("notifications-bell");
        harness.click("notifications-mark-all-read");

        assert_eq!(harness.urgency(), NotificationUrgency::None);
        assert!(harness.is_open(), "marking read keeps the popover open");
    }

    #[gpui::test]
    fn view_in_audit_opens_the_audit_tab(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let error = UserFacingError::new(ErrorKind::Storage, "Export failed");
        let slug = format!("notification-view-in-audit-error-{}", error.correlation_id);
        harness.window.update(|_, cx| report_error(error, cx));
        harness.window.run_until_parked();

        harness.click("notifications-bell");
        harness.click(&slug);

        let workspace = harness.workspace.clone();
        let active_icon = harness.window.update(|_, cx| {
            workspace
                .read(cx)
                .tab_manager
                .read(cx)
                .active_tab()
                .map(|tab| tab.meta_snapshot(cx).icon)
        });
        assert_eq!(active_icon, Some(DocumentIcon::Audit));
        assert!(!harness.is_open());
        assert_eq!(harness.urgency(), NotificationUrgency::None);
    }

    /// The keys the default keymap gives `command` in the global layer, in
    /// GPUI keystroke syntax.
    fn global_keys(command: Command) -> String {
        let keymap = dbflux_ui_base::keymap::effective_keymap();
        let keys = keymap
            .keys_for_command(ContextId::Global, command)
            .unwrap_or_else(|| panic!("{command:?} has a default shortcut"));

        dbflux_ui_base::keymap::gpui_keystrokes(keys)
    }

    fn active_tab_icon(harness: &mut Harness<'_>) -> Option<DocumentIcon> {
        let workspace = harness.workspace.clone();
        harness.window.update(|_, cx| {
            workspace
                .read(cx)
                .tab_manager
                .read(cx)
                .active_tab()
                .map(|tab| tab.meta_snapshot(cx).icon)
        })
    }

    #[gpui::test]
    fn toggle_notifications_opens_and_closes_the_popover_from_the_keyboard(
        cx: &mut TestAppContext,
    ) {
        let mut harness = open_workspace(cx);
        let keys = global_keys(Command::ToggleNotifications);

        harness.window.simulate_keystrokes(&keys);
        harness.window.run_until_parked();
        assert!(harness.is_open());
        assert!(harness.is_rendered("notifications-popover"));

        harness.window.simulate_keystrokes(&keys);
        harness.window.run_until_parked();
        assert!(!harness.is_open());
    }

    /// Run from the command palette, the popover keeps the focus it takes,
    /// so Escape still closes it.
    #[gpui::test]
    fn toggle_notifications_from_the_palette_keeps_the_popover_focused(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let workspace = harness.workspace.clone();

        harness.window.update(|_, cx| {
            workspace.update(cx, |workspace, cx| {
                workspace.pending_command = Some("toggle_notifications");
                cx.notify();
            })
        });
        harness.redraw();
        assert!(harness.is_open());

        harness.window.simulate_keystrokes("escape");
        harness.window.run_until_parked();
        assert!(!harness.is_open());
    }

    impl Harness<'_> {
        fn keys(&mut self, keystrokes: &str) {
            for keystroke in keystrokes.split(' ') {
                self.window.simulate_keystrokes(keystroke);
                self.redraw();
            }
        }

        fn selected(&mut self) -> Option<NotificationKey> {
            let workspace = self.workspace.clone();
            self.window
                .update(|_, cx| workspace.read(cx).selected_notification(cx))
        }

        fn is_read(&mut self, key: &NotificationKey) -> bool {
            let app_state = self.app_state.clone();
            self.window
                .update(|_, cx| app_state.read(cx).notifications.is_read(key))
        }

        fn filter(&mut self) -> NotificationFilter {
            let workspace = self.workspace.clone();
            self.window
                .update(|_, cx| workspace.read(cx).notifications.filter)
        }

        fn report(&mut self, summary: &str) -> NotificationKey {
            let error = UserFacingError::new(ErrorKind::Storage, summary);
            let key = NotificationKey::Error(error.correlation_id);
            self.window.update(|_, cx| report_error(error, cx));
            self.window.run_until_parked();
            key
        }
    }

    /// The open popover owns the keyboard: J and K move over its rows, R
    /// marks one read, X dismisses it, Alt+L and Alt+H switch the filter,
    /// Shift+R marks everything read and Shift+X clears the read rows.
    #[gpui::test]
    fn the_popover_rows_are_driven_by_the_keyboard(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let older = harness.report("Export failed");
        let newer = harness.report("Connection lost");
        let third = harness.report("Import failed");

        harness.keys(&global_keys(Command::ToggleNotifications));
        assert!(harness.is_open());
        assert_eq!(harness.selected(), Some(third.clone()), "newest first");

        harness.keys("j");
        assert_eq!(harness.selected(), Some(newer.clone()));
        harness.keys("shift-g");
        assert_eq!(harness.selected(), Some(older.clone()));
        harness.keys("g");
        assert_eq!(harness.selected(), Some(third.clone()));

        harness.keys("r");
        assert!(harness.is_read(&third));
        assert!(!harness.is_read(&newer));

        harness.keys("x");
        assert_eq!(
            harness.selected(),
            Some(newer.clone()),
            "X removes the row and the selection stays in place"
        );

        harness.keys("alt-l");
        assert_eq!(harness.filter(), NotificationFilter::Approvals);
        assert_eq!(harness.selected(), None, "no approvals are listed");
        harness.keys("alt-h");
        assert_eq!(harness.filter(), NotificationFilter::All);

        harness.keys("shift-r");
        assert_eq!(harness.urgency(), NotificationUrgency::None);

        harness.keys("shift-x");
        assert_eq!(harness.selected(), None, "Shift+X clears the read rows");
        assert!(harness.is_open());

        harness.keys(&global_keys(Command::ToggleNotifications));
        assert!(!harness.is_open(), "the bell shortcut closes it again");
    }

    /// Enter opens the selected row's target: an error opens Audit.
    #[gpui::test]
    fn enter_opens_the_selected_error_in_audit(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        harness.report("Export failed");

        harness.keys(&global_keys(Command::ToggleNotifications));
        harness.keys("enter");

        assert!(!harness.is_open());
        assert_eq!(active_tab_icon(&mut harness), Some(DocumentIcon::Audit));
        assert_eq!(harness.urgency(), NotificationUrgency::None);
    }

    /// Keys the sidebar binds do not reach it while the popover is open.
    #[gpui::test]
    fn the_sidebar_keys_stay_out_of_the_open_popover(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let workspace = harness.workspace.clone();
        harness.window.update(|window, cx| {
            workspace.update(cx, |workspace, cx| {
                workspace.set_focus(FocusTarget::Sidebar, window, cx)
            })
        });
        harness.redraw();

        harness.keys(&global_keys(Command::ToggleNotifications));
        let context = harness
            .window
            .update(|_, cx| workspace.update(cx, |workspace, cx| workspace.active_context(cx)));
        assert_eq!(context, ContextId::Notifications);
    }

    fn toast_count(harness: &mut Harness<'_>) -> usize {
        harness.window.update(|_, cx| {
            cx.global::<dbflux_ui_base::toast::ToastGlobal>()
                .host
                .read(cx)
                .toast_count()
        })
    }

    /// The toast shortcut lists the newest toast's buttons in a menu, with
    /// focus left in a code editor: the menu keys drive it instead of
    /// typing, and View in Audit opens the audit viewer.
    #[gpui::test]
    fn the_toast_shortcut_runs_the_newest_toast_actions(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let workspace = harness.workspace.clone();
        harness.window.update(|window, cx| {
            window.activate_window();
            workspace.update(cx, |workspace, cx| workspace.new_query_tab(window, cx));
        });
        harness.redraw();
        harness.report_error("Export failed");

        harness.keys(&global_keys(Command::OpenToastActions));
        for id in [
            "pane-action-toast-action-copy-error",
            "pane-action-toast-action-view-in-audit",
            "pane-action-toast-details",
            "pane-action-toast-dismiss",
        ] {
            assert!(harness.is_rendered(id), "{id} is listed");
        }

        harness.keys("j enter");

        assert!(!harness.is_rendered("pane-actions-menu"));
        assert_eq!(active_tab_icon(&mut harness), Some(DocumentIcon::Audit));
    }

    /// Dismiss in the toast menu closes the toast, like its close button;
    /// with no toast on screen the shortcut opens nothing.
    #[gpui::test]
    fn the_toast_menu_dismisses_the_toast(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let keys = global_keys(Command::OpenToastActions);

        harness.keys(&keys);
        assert!(!harness.is_rendered("pane-actions-menu"));

        harness.report_error("Export failed");
        assert_eq!(toast_count(&mut harness), 1);

        harness.keys(&keys);
        harness.keys("j j j enter");

        assert_eq!(toast_count(&mut harness), 0);
    }

    #[gpui::test]
    fn open_last_error_in_audit_follows_the_most_recent_error(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let requested: Rc<RefCell<Vec<Option<uuid::Uuid>>>> = Rc::default();
        let app_state = harness.app_state.clone();

        harness.window.update(|_, cx| {
            let sink = requested.clone();
            cx.subscribe(&app_state, move |_, event: &OpenAuditRequested, _| {
                sink.borrow_mut().push(event.0);
            })
            .detach();
        });

        let first = UserFacingError::new(ErrorKind::Storage, "Export failed");
        let latest = UserFacingError::new(ErrorKind::Network, "Connection lost");
        let latest_id = latest.correlation_id;
        harness.window.update(|_, cx| {
            report_error(first, cx);
            report_error(latest, cx);
        });
        harness.window.run_until_parked();

        harness
            .window
            .simulate_keystrokes(&global_keys(Command::OpenLastErrorInAudit));
        harness.window.run_until_parked();

        assert_eq!(requested.borrow().as_slice(), &[Some(latest_id)]);
        assert_eq!(active_tab_icon(&mut harness), Some(DocumentIcon::Audit));
        assert_eq!(
            harness
                .window
                .update(|_, cx| app_state.read(cx).unread_error_count),
            0,
            "like the status bar's error badge, it clears the unread count"
        );
    }

    #[gpui::test]
    fn open_last_error_in_audit_without_errors_opens_the_audit_viewer(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);

        harness
            .window
            .simulate_keystrokes(&global_keys(Command::OpenLastErrorInAudit));
        harness.window.run_until_parked();

        assert_eq!(active_tab_icon(&mut harness), Some(DocumentIcon::Audit));
    }

    #[gpui::test]
    fn sidebar_view_commands_switch_the_sidebar_view(cx: &mut TestAppContext) {
        let harness = open_workspace(cx);
        let workspace = harness.workspace.clone();

        for (command, view) in [
            (Command::ShowScriptsView, SidebarTab::Scripts),
            (Command::ShowDashboardsView, SidebarTab::Dashboards),
            (Command::ShowConnectionsView, SidebarTab::Connections),
        ] {
            harness.window.simulate_keystrokes(&global_keys(command));
            harness.window.run_until_parked();

            let active = harness
                .window
                .update(|_, cx| workspace.read(cx).sidebar.read(cx).active_tab());
            assert_eq!(active, view, "{command:?} must show {view:?}");
        }
    }

    /// Typing in the sidebar search leaves letters to the field, and the
    /// global chords still run while it has focus.
    #[gpui::test]
    fn global_chords_run_while_the_sidebar_search_has_focus(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let workspace = harness.workspace.clone();

        // Focus events reach the search field only in the active window.
        harness.window.update(|window, cx| {
            window.activate_window();
            workspace.update(cx, |workspace, cx| {
                workspace.set_focus(FocusTarget::Sidebar, window, cx)
            })
        });
        harness.window.run_until_parked();

        harness.window.simulate_keystrokes("/");
        harness.redraw();

        let search_focused = |harness: &mut Harness<'_>| {
            let workspace = harness.workspace.clone();
            harness.window.update(|_, cx| {
                workspace
                    .read(cx)
                    .sidebar
                    .read(cx)
                    .search_input_has_focus_state()
            })
        };
        assert!(search_focused(&mut harness), "`/` focuses the search");

        harness.window.simulate_keystrokes("j k");
        harness.redraw();
        assert!(search_focused(&mut harness), "letters stay with the field");

        harness
            .window
            .simulate_keystrokes(&global_keys(Command::ToggleCommandPalette));
        harness.window.run_until_parked();

        let palette_visible = harness
            .window
            .update(|_, cx| workspace.read(cx).command_palette.read(cx).is_visible());
        assert!(
            palette_visible,
            "the palette chord runs from the search field"
        );
    }

    /// Escape in the sidebar search hands the keyboard back to the tree and
    /// keeps the typed filter.
    #[gpui::test]
    fn escape_in_the_sidebar_search_returns_focus_to_the_tree(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let workspace = harness.workspace.clone();

        harness.window.update(|window, cx| {
            window.activate_window();
            workspace.update(cx, |workspace, cx| {
                workspace.set_focus(FocusTarget::Sidebar, window, cx)
            })
        });
        harness.window.run_until_parked();

        harness.window.simulate_keystrokes("/");
        harness.redraw();
        harness.window.simulate_input("abc");
        harness.redraw();

        harness.window.simulate_keystrokes("escape");
        harness.redraw();

        let (search_focused, tree_focused, focus_target, query) =
            harness.window.update(|window, cx| {
                let workspace = workspace.read(cx);
                let sidebar = workspace.sidebar.read(cx);
                (
                    sidebar.search_input_is_focused(window, cx),
                    workspace.focus_handle.is_focused(window),
                    workspace.focus_target,
                    sidebar.active_search_query(cx),
                )
            });

        assert!(!search_focused, "Escape leaves the search field");
        assert!(tree_focused, "Escape returns the keyboard to the tree");
        assert_eq!(focus_target, FocusTarget::Sidebar);
        assert_eq!(query, "abc", "Escape keeps the typed filter");

        harness.window.simulate_keystrokes("/");
        harness.redraw();
        let search_focused = harness.window.update(|window, cx| {
            workspace
                .read(cx)
                .sidebar
                .read(cx)
                .search_input_is_focused(window, cx)
        });
        assert!(search_focused, "`/` returns to the search afterwards");
    }

    #[test]
    fn the_palette_lists_the_keyboard_shell_commands() {
        let ids: Vec<&str> = Workspace::palette_commands_for_test()
            .iter()
            .map(|command| command.id)
            .collect();

        for id in [
            "export_connections",
            "toggle_notifications",
            "open_last_error_in_audit",
            "show_connections_view",
            "show_scripts_view",
            "show_dashboards_view",
        ] {
            assert!(ids.contains(&id), "the palette must list {id}");
        }
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn the_popover_readers_follow_the_snapshot_until_it_is_refreshed(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let workspace = harness.workspace.clone();
        let app_state = harness.app_state.clone();

        let id = harness.window.update(|_, cx| {
            crate::ui::approvals_fixture::queue_from_another_process(&app_state, "update", cx)
        });
        let listed = |harness: &mut Harness<'_>| {
            let workspace = workspace.clone();
            harness.window.update(|_, cx| {
                workspace
                    .read(cx)
                    .try_pending_approvals(cx)
                    .map(|pending| pending.into_iter().map(|row| row.id).collect::<Vec<_>>())
            })
        };

        assert_eq!(listed(&mut harness), Ok(Vec::new()));

        harness.window.update(|_, cx| {
            app_state.update(cx, |state, _| state.refresh_pending_approvals_snapshot());
        });

        assert_eq!(listed(&mut harness), Ok(vec![id]));
    }

    /// A store that cannot be read reaches the popover reader as the same
    /// error the store returned, not as an empty queue.
    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn an_unreadable_store_reaches_the_popover_reader_as_an_error(cx: &mut TestAppContext) {
        let harness = open_workspace(cx);
        let workspace = harness.workspace.clone();
        let app_state = harness.app_state.clone();

        let (store_error, read) = harness.window.update(|_, cx| {
            dbflux_storage::test_support::execute_batch(
                app_state.read(cx).storage_runtime(),
                "DROP TABLE app_pending_executions",
            )
            .expect("drop the pending executions table");
            let store_error = app_state
                .read(cx)
                .list_mcp_pending_executions()
                .expect_err("the store cannot be read");
            app_state.update(cx, |state, _| state.refresh_pending_approvals_snapshot());

            (
                store_error,
                workspace
                    .read(cx)
                    .try_pending_approvals(cx)
                    .map(|pending| pending.len()),
            )
        });

        assert_eq!(read, Err(store_error));
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn review_opens_the_approvals_tab_on_that_request(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let app_state = harness.app_state.clone();

        let pending = harness.window.update(|_, cx| {
            app_state.update(cx, |state, _| {
                state
                    .request_mcp_execution(
                        "claude-desktop".to_string(),
                        String::new(),
                        "update_records".to_string(),
                        serde_json::from_value(serde_json::json!("write"))
                            .expect("write classification"),
                        serde_json::json!({ "table": "orders" }),
                    )
                    .expect("queue a pending execution")
            })
        });
        assert_eq!(harness.urgency(), NotificationUrgency::Approval);

        harness.click("notifications-bell");
        harness.click(&format!("notification-review-approval-{}", pending.id));

        let workspace = harness.workspace.clone();
        let (active_icon, request_left) = harness.window.update(|_, cx| {
            (
                workspace
                    .read(cx)
                    .tab_manager
                    .read(cx)
                    .active_tab()
                    .map(|tab| tab.meta_snapshot(cx).icon),
                app_state.read(cx).pending_approval_focus.clone(),
            )
        });
        assert_eq!(active_icon, Some(DocumentIcon::McpApprovals));
        assert_eq!(
            request_left, None,
            "the approvals document consumed the request to select it"
        );
        assert!(!harness.is_open());
        assert_eq!(harness.urgency(), NotificationUrgency::None);
    }

    #[gpui::test]
    fn an_available_update_lives_in_the_bell_not_the_status_bar(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let app_state = harness.app_state.clone();

        harness.window.update(|_, cx| {
            app_state.update(cx, |state, cx| {
                state.set_update_check(dbflux_app::updates::UpdateCheckState {
                    outcome: Some(dbflux_app::updates::UpdateCheckOutcome::Available(
                        dbflux_app::updates::AvailableUpdate {
                            label: "99.0.0".to_string(),
                            download_url: "https://example.com/download".to_string(),
                            notes_url: "https://example.com/notes".to_string(),
                        },
                    )),
                    checked_at: Some(dbflux_core::chrono::Utc::now()),
                    in_progress: false,
                });
                cx.emit(dbflux_ui_base::AppStateChanged);
            });
        });
        harness.window.run_until_parked();

        assert_eq!(harness.urgency(), NotificationUrgency::Info);
        assert!(harness.is_rendered("status-bar"));
        assert!(harness.is_rendered("notifications-badge"));
        assert!(!harness.is_rendered("status-bar-update-available"));

        harness.click("notifications-bell");
        assert!(harness.is_rendered("notification-row-update-99.0.0"));
        harness.click("notification-later-update-99.0.0");

        assert_eq!(harness.urgency(), NotificationUrgency::None);
        assert!(!harness.is_rendered("notifications-badge"));
    }

    #[test]
    fn bell_badge_follows_the_model_urgency() {
        assert_eq!(bell_urgency(NotificationUrgency::None), BellUrgency::None);
        assert_eq!(bell_urgency(NotificationUrgency::Info), BellUrgency::Info);
        assert_eq!(
            bell_urgency(NotificationUrgency::Approval),
            BellUrgency::Approval
        );
        assert_eq!(bell_urgency(NotificationUrgency::Error), BellUrgency::Error);
    }

    #[test]
    fn first_line_skips_blank_lines() {
        assert_eq!(first_line("\n  No space left  \nmore"), "No space left");
        assert_eq!(first_line(""), "");
    }

    #[test]
    fn notification_copy_resolves_in_every_locale() {
        for key in [
            "notifications.title",
            "notifications.unread",
            "notifications.mark_all_read",
            "notifications.close",
            "notifications.filter.all",
            "notifications.filter.approvals",
            "notifications.filter.errors",
            "notifications.filter.updates",
            "notifications.group.needs_you",
            "notifications.group.updates",
            "notifications.group.earlier",
            "notifications.footer.hint",
            "notifications.footer.clear_read",
            "notifications.empty.title",
            "notifications.empty.message",
            "notifications.approval.meta",
            "notifications.approval.meta_machine",
            "notifications.approval.stale",
            "notifications.approval.review",
            "notifications.update.meta",
            "notifications.update.meta_unchecked",
            "notifications.update.install",
            "notifications.update.whats_new",
            "notifications.update.later",
            "notifications.task.finished",
        ] {
            for locale in ["en", "es", "ko", "zh_Hans"] {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(!value.is_empty(), "{key} resolved empty for {locale}");
                assert_ne!(value, key, "{key} missing in {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "{key} missing in {locale}"
                );
            }
        }
    }

    #[gpui::test]
    fn the_bell_counts_the_calls_of_the_machines(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        assert_eq!(harness.unread(), 0);
        assert_eq!(harness.urgency(), NotificationUrgency::None);

        harness.publish_machine_approvals("m1", "vps-agents", &["a", "b"]);
        harness.publish_machine_approvals("m2", "staging", &["c"]);

        assert_eq!(harness.unread(), 3);
        assert_eq!(harness.urgency(), NotificationUrgency::Approval);

        harness.publish_machine_approvals("m1", "vps-agents", &["b"]);
        assert_eq!(harness.unread(), 2, "a decided call leaves the count");

        harness.publish_machine_approvals("m1", "vps-agents", &[]);
        harness.publish_machine_approvals("m2", "staging", &[]);
        assert_eq!(harness.unread(), 0);
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn the_bell_counts_local_and_machine_calls_together(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let app_state = harness.app_state.clone();

        harness.window.update(|_, cx| {
            app_state.update(cx, |state, _| {
                state
                    .request_mcp_execution(
                        "claude-desktop".to_string(),
                        String::new(),
                        "update_records".to_string(),
                        serde_json::from_value(serde_json::json!("write"))
                            .expect("write classification"),
                        serde_json::json!({ "table": "orders" }),
                    )
                    .expect("queue a pending execution")
            })
        });
        assert_eq!(harness.unread(), 1);

        harness.publish_machine_approvals("m1", "vps-agents", &["a", "b"]);

        assert_eq!(harness.unread(), 3);
    }

    #[gpui::test]
    fn the_popover_lists_a_machine_call_tagged_with_the_machine(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        harness.publish_machine_approvals("m1", "vps-agents", &["a"]);

        harness.click("notifications-bell");

        assert!(harness.is_rendered("notification-row-machine-approval-m1-a"));
        assert!(harness.is_rendered("notification-review-machine-approval-m1-a"));
        let key = NotificationKey::MachineApproval {
            machine_id: "m1".to_string(),
            pending_id: "a".to_string(),
        };
        let workspace = harness.workspace.clone();
        let tag = harness.window.update(|_, cx| {
            let approval = workspace
                .read(cx)
                .app_state
                .read(cx)
                .machine_approvals
                .find("m1", "a")
                .expect("published");
            (
                approval.machine_name,
                workspace.read(cx).visible_notification_keys(cx),
            )
        });
        assert_eq!(tag.0, "vps-agents");
        assert_eq!(tag.1, vec![key]);
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn review_of_a_machine_call_opens_the_approvals_tab_on_it(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        let app_state = harness.app_state.clone();
        harness.publish_machine_approvals("m1", "vps-agents", &["a"]);
        assert_eq!(harness.urgency(), NotificationUrgency::Approval);

        harness.click("notifications-bell");
        harness.click("notification-review-machine-approval-m1-a");

        let workspace = harness.workspace.clone();
        let (active_icon, request_left) = harness.window.update(|_, cx| {
            (
                workspace
                    .read(cx)
                    .tab_manager
                    .read(cx)
                    .active_tab()
                    .map(|tab| tab.meta_snapshot(cx).icon),
                app_state.read(cx).pending_machine_approval_focus.clone(),
            )
        });
        assert_eq!(active_icon, Some(DocumentIcon::McpApprovals));
        assert_eq!(
            request_left, None,
            "the approvals document took the request to select the call"
        );
        assert!(!harness.is_open());
        assert_eq!(harness.urgency(), NotificationUrgency::None);
        assert_eq!(harness.unread(), 0, "the clicked call is read");
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn the_badge_counts_unread_calls_so_opening_one_machine_call_leaves_the_others(
        cx: &mut TestAppContext,
    ) {
        let mut harness = open_workspace(cx);
        harness.publish_machine_approvals("m1", "vps-agents", &["a", "b"]);
        assert_eq!(harness.unread(), 2);

        harness.click("notifications-bell");
        harness.click("notification-review-machine-approval-m1-a");

        assert_eq!(
            harness.unread(),
            1,
            "like a local approval, an opened machine call is read while both still wait"
        );
        let workspace = harness.workspace.clone();
        let waiting = harness.window.update(|_, cx| {
            workspace
                .read(cx)
                .notifications_snapshot(cx)
                .count(NotificationFilter::Approvals)
        });
        assert_eq!(waiting, 2, "both calls are still listed as waiting");
    }

    #[gpui::test]
    fn keyboard_enter_reviews_a_machine_call(cx: &mut TestAppContext) {
        let mut harness = open_workspace(cx);
        harness.publish_machine_approvals("m1", "vps-agents", &["a"]);

        harness.click("notifications-bell");
        harness.keys("enter");

        assert!(!harness.is_open());
        assert_eq!(harness.unread(), 0);
    }
}
