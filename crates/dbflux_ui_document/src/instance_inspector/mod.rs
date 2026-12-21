//! `InspectorPanel` — a tabular live-view document that executes an
//! `InstanceInspectorQuery` against the connection and displays the result
//! as a data grid (e.g. process list, active sessions).
//!
//! Unlike `ChartDocument`, `InspectorPanel` issues queries with no time window.
//! The source context is always `ExecutionSourceContext::InstanceInspectorQuery`.

pub mod pane;

use super::DataGridPanel;
use super::data_grid_panel::DataGridEvent;
use super::handle::DocumentEvent;
use super::task_runner::DocumentTaskRunner;
use super::types::{DocumentId, DocumentState};
use crate::data_grid_panel::environment_write::{ApprovalPath, environment_allows_write};
use crate::refresh::MIN_REFRESH_FLOOR_SECS;
use dbflux_app::keymap::{Command, ContextId};
use dbflux_components::controls::Button;
use dbflux_components::icons::AppIcon;
use dbflux_components::modals::{Modal, ModalFocus};
use dbflux_components::primitives::{Icon, SurfaceRole, Text, overlay_bg, surface};
use dbflux_components::result_panel::{ResultPanel, ViewHandle};
use dbflux_components::tokens::{Radii, Spacing};
use dbflux_core::{
    ExecutionClassification, ExecutionContext, ExecutionSourceContext, LogErr, QueryRequest,
    QueryResult, RefreshPolicy, Value,
};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::AsyncUpdateResultExt;
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use gpui::prelude::*;
use gpui::{App, Context, Entity, EventEmitter, FocusHandle, Subscription, Task, Window};
use gpui_component::ActiveTheme;
use std::sync::Arc;
use uuid::Uuid;

/// A pending query result from the background task runner.
struct PendingResult {
    task_id: dbflux_core::TaskId,
    result: Result<QueryResult, dbflux_core::DbError>,
}

/// State held while the kill-confirmation modal is visible.
struct PendingKillConfirm {
    action_id: String,
    action_label: String,
    row_values: Vec<Value>,
}

/// Live tabular inspector panel tied to a specific instance-metric inspector.
///
/// Executes `InstanceInspectorQuery` against the profile's connection and renders
/// the result as a data grid. No time-window fields are used — inspectors always
/// reflect the live state of the database.
pub struct InspectorPanel {
    id: DocumentId,
    state: DocumentState,

    profile_id: Uuid,
    metric_id: String,

    result: Option<Arc<QueryResult>>,
    last_error: Option<String>,

    refresh_policy: RefreshPolicy,
    _timer: Option<Task<()>>,
    is_active_tab: bool,

    runner: DocumentTaskRunner,
    app_state: Entity<AppStateEntity>,
    pending_result: Option<PendingResult>,

    focus_handle: FocusHandle,

    /// `DataGridPanel` entity that owns the rendered result table.
    ///
    /// Instantiated lazily on the first render after a successful fetch, because
    /// `DataGridPanel::new_for_result` requires a `Window` reference (for its
    /// `InputState` fields) that is only available during `render()`.
    data_grid: Option<Entity<DataGridPanel>>,

    /// Buffered result waiting for the first render to create `data_grid`.
    ///
    /// Written by `apply_result` when no grid exists yet; consumed and cleared
    /// by `render()` which uses it to construct `DataGridPanel::new_for_result`.
    pending_grid_result: Option<Arc<QueryResult>>,

    /// Chrome-row host built lazily alongside `data_grid` on first render.
    pub(super) result_panel: Option<Entity<ResultPanel>>,

    /// Subscription kept alive while `data_grid` exists, routing
    /// `DataGridEvent::RowActionRequested` events to this panel.
    _data_grid_subscription: Option<Subscription>,

    /// State while the kill-confirmation modal is visible.
    pending_kill_confirm: Option<PendingKillConfirm>,

    /// Moves the keyboard into the kill confirmation and gives it back to
    /// the table when it closes.
    kill_confirm_focus: ModalFocus,

    /// Deferred first-fetch flag.
    ///
    /// Set on construction; drained on the first render pass after all parent
    /// subscriptions (e.g. the dashboard semaphore) have been installed. This
    /// guarantees the initial `ExecutionFinished` event is observed and the
    /// semaphore is correctly decremented.
    pending_initial_exec: bool,
}

impl EventEmitter<DocumentEvent> for InspectorPanel {}

impl InspectorPanel {
    pub fn new(
        profile_id: Uuid,
        metric_id: String,
        app_state: Entity<AppStateEntity>,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut runner = DocumentTaskRunner::new(app_state.clone());
        runner.set_profile_id(profile_id);

        Self {
            id: DocumentId::new(),
            state: DocumentState::Clean,
            profile_id,
            metric_id,
            result: None,
            last_error: None,
            refresh_policy: RefreshPolicy::Manual,
            _timer: None,
            is_active_tab: true,
            runner,
            app_state,
            pending_result: None,
            focus_handle: cx.focus_handle(),
            data_grid: None,
            pending_grid_result: None,
            result_panel: None,
            _data_grid_subscription: None,
            pending_kill_confirm: None,
            kill_confirm_focus: ModalFocus::new(cx),
            pending_initial_exec: false,
        }
    }

    /// Sets the deferred-initial-exec flag so the first `request_reexec` fires
    /// from `render()` after all parent subscriptions have been installed.
    pub fn defer_initial_exec(&mut self) {
        self.pending_initial_exec = true;
    }

    pub fn id(&self) -> DocumentId {
        self.id
    }

    pub fn title(&self) -> String {
        self.metric_id.clone()
    }

    pub fn state(&self) -> DocumentState {
        self.state
    }

    pub fn can_close(&self) -> bool {
        true
    }

    pub fn connection_id(&self) -> Option<Uuid> {
        Some(self.profile_id)
    }

    /// The table's key context once the result has arrived, so the table
    /// keys and its context menu (with the row actions) work in the panel.
    pub fn active_context(&self, cx: &App) -> ContextId {
        match &self.data_grid {
            Some(grid) => grid.read(cx).active_context(cx),
            None => ContextId::Global,
        }
    }

    pub fn change_summary(&self, _cx: &App) -> Option<String> {
        None
    }

    pub fn refresh_policy(&self) -> RefreshPolicy {
        self.refresh_policy
    }

    pub fn set_refresh_policy(&mut self, policy: RefreshPolicy, cx: &mut Context<Self>) {
        self.refresh_policy = policy;
        self.update_timer(cx);
    }

    pub fn set_active_tab(&mut self, active: bool) {
        self.is_active_tab = active;
    }

    #[cfg(test)]
    pub(crate) fn is_active_tab(&self) -> bool {
        self.is_active_tab
    }

    fn auto_refresh_tick_allowed(&self, cx: &App) -> bool {
        let settings = self.app_state.read(cx).general_settings();

        if settings.auto_refresh_pause_on_error && self.state == DocumentState::Error {
            return false;
        }

        !settings.auto_refresh_only_if_visible || self.is_active_tab
    }

    /// Moves the keyboard to the table, or to the panel while the result has
    /// not arrived.
    pub fn focus(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        match &self.data_grid {
            Some(grid) => grid.update(cx, |grid, cx| grid.focus_table(window, cx)),
            None => self.focus_handle.focus(window, cx),
        }
    }

    /// Runs a keymap command: Enter and Escape answer an open row-action
    /// confirmation, F5 fetches a fresh snapshot and every other command
    /// goes to the table, whose context menu lists the row actions (`m`).
    pub fn dispatch_command(
        &mut self,
        cmd: Command,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        if self.pending_kill_confirm.is_some() {
            match cmd {
                Command::Execute => self.confirm_kill_action(cx),
                Command::Cancel => self.cancel_kill_action(cx),
                _ => return false,
            }
            return true;
        }

        if cmd == Command::RefreshSchema {
            self.request_reexec(cx);
            return true;
        }

        match &self.data_grid {
            Some(grid) => grid.update(cx, |grid, cx| grid.dispatch_command(cmd, window, cx)),
            None => false,
        }
    }

    /// The panel's actions for the pane-actions menu: a fresh snapshot. The
    /// row actions are in the table's own context menu (`m`).
    pub(crate) fn pane_actions(&self) -> Vec<crate::pane::PaneAction> {
        vec![
            crate::pane::PaneAction::command(
                "inspector-refresh",
                dbflux_i18n::t!("document.chart.pane_actions.refresh"),
                Command::RefreshSchema,
                ContextId::Results,
            )
            .icon(AppIcon::RefreshCcw),
        ]
    }

    pub fn metric_id(&self) -> &str {
        &self.metric_id
    }

    /// Shows `result` as if a fetch had returned it; the table is built on
    /// the next render.
    #[cfg(test)]
    pub(crate) fn show_result_for_test(&mut self, result: QueryResult, cx: &mut Context<Self>) {
        let result = Arc::new(result);
        self.pending_grid_result = Some(result.clone());
        self.result = Some(result);
        cx.notify();
    }

    /// Returns `true` if the panel has received at least one successful result.
    #[cfg(test)]
    pub(crate) fn has_result(&self) -> bool {
        self.result.is_some()
    }

    /// Schedule a fresh inspector snapshot fetch.
    ///
    /// Builds an `InstanceInspectorQuery` execution context (no time window)
    /// and dispatches through the connection. The query text is empty — the
    /// driver dispatches based solely on the source context variant.
    pub fn request_reexec(&mut self, cx: &mut Context<Self>) {
        let profile_id = self.profile_id;

        let conn = {
            let state = self.app_state.read(cx);
            let Some(connected) = state.connections().get(&profile_id) else {
                self.last_error = Some(dbflux_i18n::t!(
                    "document.instance_inspector.connection_not_found"
                ));
                self.state = DocumentState::Error;
                cx.notify();
                return;
            };
            match connected.resolve_connection_for_execution(None) {
                Ok(c) => c,
                Err(e) => {
                    self.last_error = Some(dbflux_i18n::t!(
                        "document.instance_inspector.connection_error",
                        detail = format!("{e:?}")
                    ));
                    self.state = DocumentState::Error;
                    cx.notify();
                    return;
                }
            }
        };

        let request = build_inspector_request(&self.metric_id);
        let (task_id, cancel_token) = self.runner.start_primary_query(
            dbflux_i18n::t!(
                "document.instance_inspector.task_label",
                metric_id = self.metric_id
            ),
            conn.clone(),
            cx,
        );

        self.state = DocumentState::Loading;
        cx.notify();

        let conn_cleanup = conn.clone();
        let task = cx
            .background_executor()
            .spawn(async move { conn.execute(&request) });

        let app_state = self.app_state.clone();
        cx.spawn(async move |this, cx| {
            let result = task.await;

            cx.update(|cx| {
                if cancel_token.is_cancelled() {
                    // Read before settling: a refused cancel leaves the task
                    // running, and the statement was not stopped.
                    let cancel_accepted =
                        crate::task_runner::driver_accepted_cancel(&app_state, task_id, cx);
                    crate::task_runner::settle_task_after_cancel(&app_state, task_id, &result, cx);
                    if cancel_accepted && let Err(e) = conn_cleanup.cleanup_after_cancel() {
                        log::warn!("[inspector] cleanup after cancel failed: {}", e);
                    }
                    if let Some(entity) = this.upgrade() {
                        entity.update(cx, |panel, cx| panel.cancelled_run_stopped(task_id, cx));
                    }
                    return;
                }

                let Some(entity) = this.upgrade() else { return };
                entity.update(cx, |panel, cx| {
                    panel.pending_result = Some(PendingResult { task_id, result });
                    cx.notify();
                });
            });
        })
        .detach();
    }

    /// A cancelled run's driver call returned and its result was dropped.
    /// Leaves `Loading` unless a newer run took over: the grid still holds the
    /// last result (or the empty message), so `Clean` shows exactly what the
    /// panel has, where `Error` would pause auto-refresh for a stop the user
    /// asked for.
    fn cancelled_run_stopped(&mut self, task_id: dbflux_core::TaskId, cx: &mut Context<Self>) {
        self.runner.clear_primary(task_id);

        if self.state == DocumentState::Loading && !self.runner.has_primary_occupant() {
            self.state = DocumentState::Clean;
            cx.emit(DocumentEvent::ExecutionFinished);
            cx.notify();
        }
    }

    fn apply_result(&mut self, pending: PendingResult, cx: &mut Context<Self>) {
        self.runner.complete_primary(pending.task_id, cx);

        match pending.result {
            Ok(result) => {
                self.state = DocumentState::Clean;
                self.last_error = None;

                let arc = Arc::new(result);

                if let Some(grid) = &self.data_grid {
                    grid.update(cx, |g, cx| g.set_result((*arc).clone(), cx));
                } else {
                    self.pending_grid_result = Some(arc.clone());
                }

                self.result = Some(arc);
            }
            Err(err) => {
                self.state = DocumentState::Error;
                self.last_error = Some(err.to_string());
            }
        }

        cx.emit(DocumentEvent::ExecutionFinished);
        cx.notify();
    }

    fn update_timer(&mut self, cx: &mut Context<Self>) {
        self._timer = None;

        let duration = match self.refresh_policy {
            RefreshPolicy::Manual => return,
            RefreshPolicy::Interval { every_secs } => {
                let clamped = every_secs.max(MIN_REFRESH_FLOOR_SECS as u32);
                std::time::Duration::from_secs(clamped as u64)
            }
        };

        self._timer = Some(cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(duration).await;

                cx.update(|cx| {
                    let Some(entity) = this.upgrade() else {
                        return;
                    };
                    entity.update(cx, |panel, cx| {
                        if !panel
                            .app_state
                            .read(cx)
                            .connections()
                            .contains_key(&panel.profile_id)
                        {
                            return;
                        }
                        if !panel.auto_refresh_tick_allowed(cx) {
                            return;
                        }
                        panel.request_reexec(cx);
                    });
                });
            }
        }));
    }
}

impl InspectorPanel {
    /// Resolve the row-action provider from the current live connection and
    /// install it on `grid`. Called each time a grid is created or updated so
    /// the provider always reflects the active connection rather than a
    /// connection captured at an earlier point in time.
    fn refresh_row_action_provider(&self, grid: &Entity<DataGridPanel>, cx: &mut Context<Self>) {
        let profile_id = self.profile_id;
        let metric_id = self.metric_id.clone();

        // Snapshot the available actions using the current connection. We do not
        // capture the Arc itself — `row_actions` returns static metadata and
        // the snapshot is refreshed on every reconnect when this method is
        // called again. Fail-closed: no actions if the connection is gone.
        let actions: Vec<dbflux_core::InspectorRowAction> = self
            .app_state
            .read(cx)
            .connections()
            .get(&profile_id)
            .and_then(|c| c.resolve_connection_for_execution(None).ok())
            .and_then(|conn| conn.instance_catalog())
            .map(|cat| cat.row_actions(&metric_id))
            .unwrap_or_default();

        if !actions.is_empty() {
            grid.update(cx, |panel, _cx| {
                panel.set_row_action_provider(Arc::new(move |mid| {
                    if mid == metric_id {
                        actions.clone()
                    } else {
                        Vec::new()
                    }
                }));
            });
        }
    }

    /// What a row action counts as for the environment rule: `Destructive`
    /// when the driver marks it so, and also when the action is unknown, so a
    /// missing catalog never lowers the rule.
    fn row_action_classification(&self, action_id: &str, cx: &App) -> ExecutionClassification {
        let destructive = self
            .app_state
            .read(cx)
            .connections()
            .get(&self.profile_id)
            .and_then(|connected| connected.resolve_connection_for_execution(None).ok())
            .and_then(|connection| connection.instance_catalog())
            .and_then(|catalog| {
                catalog
                    .row_actions(&self.metric_id)
                    .into_iter()
                    .find(|action| action.id == action_id)
            })
            .is_none_or(|action| action.is_destructive);

        if destructive {
            ExecutionClassification::Destructive
        } else {
            ExecutionClassification::Write
        }
    }

    fn cancel_kill_action(&mut self, cx: &mut Context<Self>) {
        self.pending_kill_confirm = None;
        self.kill_confirm_focus.restore(cx);
        cx.notify();
    }

    fn confirm_kill_action(&mut self, cx: &mut Context<Self>) {
        let Some(confirm) = self.pending_kill_confirm.take() else {
            return;
        };
        self.kill_confirm_focus.restore(cx);

        let profile_id = self.profile_id;
        let metric_id = self.metric_id.clone();
        let action_id = confirm.action_id.clone();

        if !environment_allows_write(
            &self.app_state,
            profile_id,
            self.row_action_classification(&action_id, cx),
            &format!("{metric_id}:{action_id}"),
            ApprovalPath::Unavailable,
            cx,
        ) {
            cx.notify();
            return;
        }
        let row_values = confirm.row_values.clone();
        let action_label = confirm.action_label.clone();
        let audit_service = self.app_state.read(cx).audit_service().clone();
        let app_state = self.app_state.clone();

        cx.notify();

        cx.spawn(async move |this, cx| {
            // Resolve the connection at execution time (after the user confirms),
            // not at click time. This prevents a stale Arc from being used if the
            // profile disconnects and reconnects between click and confirm.
            let connection: Option<Arc<dyn dbflux_core::Connection>> = cx.update(|cx| {
                app_state
                    .read(cx)
                    .connections()
                    .get(&profile_id)
                    .and_then(|c| c.resolve_connection_for_execution(None).ok())
            });

            let Some(conn) = connection else {
                let uf = UserFacingError::new(
                    ErrorKind::Driver,
                    dbflux_i18n::t!("document.instance_inspector.action_unavailable"),
                );
                report_error_async(uf, cx);
                return;
            };

            let catalog = conn.instance_catalog();
            let result = match catalog {
                Some(cat) => {
                    cat.execute_row_action(&metric_id, &action_id, &row_values)
                        .await
                }
                None => Err(dbflux_core::DbError::NotSupported(
                    "driver does not support instance catalog".to_string(),
                )),
            };

            emit_kill_audit(
                &audit_service,
                &metric_id,
                &action_id,
                &action_label,
                profile_id,
                &result,
            );

            if let Err(ref e) = result {
                let uf = kill_error_to_user_facing(&action_id, &action_label, &metric_id, e);
                report_error_async(uf, cx);
            } else {
                cx.update(|cx| {
                    if let Some(entity) = this.upgrade() {
                        entity.update(cx, |panel, cx| panel.request_reexec(cx));
                    }
                });
            }
        })
        .detach();
    }

    fn render_kill_confirm_modal(&self, cx: &mut Context<Self>) -> impl IntoElement {
        use gpui::div;

        let action_label = self
            .pending_kill_confirm
            .as_ref()
            .map(|c| c.action_label.clone())
            .unwrap_or_else(|| dbflux_i18n::t!("document.instance_inspector.kill_default_label"));

        let title = format!("{}?", action_label);
        let description = dbflux_i18n::t!("document.instance_inspector.kill_confirm_body");

        let footer = div()
            .flex()
            .gap(Spacing::SM)
            .child(
                Button::new(
                    "kill-cancel-btn",
                    dbflux_i18n::t!("document.instance_inspector.cancel"),
                )
                .icon(AppIcon::X)
                .on_click(cx.listener(|this, _, _window, cx| {
                    this.cancel_kill_action(cx);
                })),
            )
            .child(
                Button::new(
                    "kill-confirm-btn",
                    dbflux_i18n::t!("document.instance_inspector.confirm"),
                )
                .danger()
                .icon(AppIcon::Delete)
                .on_click(cx.listener(|this, _, _window, cx| {
                    this.confirm_kill_action(cx);
                })),
            );

        // Enter confirms and Escape cancels, like the footer buttons.
        Modal::new(title)
            .id("kill-confirm-overlay")
            .danger()
            .icon(AppIcon::TriangleAlert)
            .width(gpui::px(400.0))
            .body(Text::body(description))
            .footer(footer)
            .focus_handle(self.kill_confirm_focus.handle())
            .on_close({
                let weak_self = cx.weak_entity();
                move |_window, cx| {
                    weak_self
                        .update(cx, |this, cx| this.cancel_kill_action(cx))
                        .log_err();
                }
            })
            .on_confirm({
                let weak_self = cx.weak_entity();
                move |_window, cx| {
                    weak_self
                        .update(cx, |this, cx| this.confirm_kill_action(cx))
                        .log_err();
                }
            })
    }
}

impl Render for InspectorPanel {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        use gpui::div;

        // Drain the finished result first so its ExecutionFinished event
        // decrements inflight before any new dispatch increments it.
        if let Some(pending) = self.pending_result.take() {
            self.apply_result(pending, cx);
        }

        if self.pending_initial_exec {
            self.pending_initial_exec = false;
            self.request_reexec(cx);
        }

        // Lazily construct the DataGridPanel + ResultPanel when the first
        // successful result arrives. Both require a Window reference (for
        // InputState / TimeRangePanel internals), so they cannot be created
        // outside render().
        if self.data_grid.is_none() && self.pending_grid_result.is_some() {
            #[expect(
                clippy::unwrap_used,
                reason = "take() returns Some because pending_grid_result.is_some() was checked two lines above"
            )]
            let result = self.pending_grid_result.take().unwrap();
            let profile_id = self.profile_id;
            let app_state = self.app_state.clone();
            let metric_id = self.metric_id.clone();

            let grid = cx.new(|cx| {
                DataGridPanel::new_for_result(
                    result,
                    metric_id.clone(),
                    Some(profile_id),
                    app_state,
                    window,
                    cx,
                )
            });

            // Resolve the row-action provider from the live connection. This
            // runs at render time (not capture time), so it reflects the
            // current connection rather than a stale Arc.
            self.refresh_row_action_provider(&grid, cx);

            let subscription = cx.subscribe(&grid, |this, _grid, event: &DataGridEvent, cx| {
                if let DataGridEvent::RowActionRequested {
                    action_id,
                    action_label,
                    row_values,
                    ..
                } = event
                {
                    this.pending_kill_confirm = Some(PendingKillConfirm {
                        action_id: action_id.clone(),
                        action_label: action_label.clone(),
                        row_values: row_values.clone(),
                    });
                    this.kill_confirm_focus.focus_on_next_render();
                    cx.notify();
                }
            });

            let view_handle = DataGridPanel::into_view_handle(grid.clone(), cx);
            let panel = cx.new(|cx| ResultPanel::new(view_handle, cx));

            self.data_grid = Some(grid);
            self.result_panel = Some(panel);
            self._data_grid_subscription = Some(subscription);
        }

        let focus_handle = self.focus_handle.clone();

        if let Some(result_panel) = self.result_panel.as_ref().cloned() {
            let has_kill_confirm = self.pending_kill_confirm.is_some();

            if has_kill_confirm {
                self.kill_confirm_focus.apply_pending(window, cx);
            }

            return div()
                .size_full()
                .relative()
                .track_focus(&focus_handle)
                .child(result_panel)
                .when(has_kill_confirm, |d| {
                    d.child(self.render_kill_confirm_modal(cx))
                })
                .into_any();
        }

        // No result yet — show a loading or error placeholder.
        let msg = if let Some(err) = &self.last_error {
            dbflux_i18n::t!("document.instance_inspector.error_prefix", error = err)
        } else if self.state == DocumentState::Loading {
            dbflux_i18n::t!("document.instance_inspector.loading")
        } else {
            dbflux_i18n::t!("document.instance_inspector.empty")
        };

        div()
            .size_full()
            .flex()
            .flex_col()
            .items_center()
            .justify_center()
            .text_sm()
            .track_focus(&focus_handle)
            .child(msg)
            .into_any()
    }
}

/// Build the `ExecutionSourceContext` for an instance inspector snapshot.
///
/// Always constructs `InstanceInspectorQuery` — no time-window fields are
/// present on this variant by design, ensuring callers cannot accidentally
/// inject time bounds.
pub(crate) fn build_inspector_context(metric_id: &str) -> ExecutionSourceContext {
    ExecutionSourceContext::InstanceInspectorQuery {
        metric_id: metric_id.to_string(),
    }
}

/// Build a `QueryRequest` that dispatches an `InstanceInspectorQuery`.
///
/// The `sql` field is empty — the driver routes exclusively on the execution
/// source context variant.
fn build_inspector_request(metric_id: &str) -> QueryRequest {
    QueryRequest {
        execution_context: Some(ExecutionContext {
            source: Some(build_inspector_context(metric_id)),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Converts a row-action failure to a `UserFacingError` suitable for display.
///
/// Constructs a `Driver`-kind error whose summary is the driver error message.
/// The `action_label` and `metric_id` are embedded in the cause so the user
/// knows which operation failed.
pub(crate) fn kill_error_to_user_facing(
    _action_id: &str,
    action_label: &str,
    metric_id: &str,
    err: &dbflux_core::DbError,
) -> UserFacingError {
    UserFacingError::new(ErrorKind::Driver, err.to_string()).with_cause(dbflux_i18n::t!(
        "document.instance_inspector.kill_failed_cause",
        action_label = action_label,
        metric_id = metric_id
    ))
}

fn emit_kill_audit(
    audit_service: &dbflux_audit::AuditService,
    metric_id: &str,
    action_id: &str,
    action_label: &str,
    profile_id: Uuid,
    result: &Result<(), dbflux_core::DbError>,
) {
    use dbflux_core::chrono::Utc;
    use dbflux_core::observability::{
        EventCategory, EventOutcome, EventRecord, EventSeverity, EventSink,
    };

    let (severity, outcome, action_key) = match result {
        Ok(()) => (
            EventSeverity::Info,
            EventOutcome::Success,
            "inspector_row_action",
        ),
        Err(_) => (
            EventSeverity::Error,
            EventOutcome::Failure,
            "inspector_row_action_failed",
        ),
    };

    let summary = match result {
        Ok(()) => format!(
            "Inspector row action '{}' ({}) executed on inspector '{}' (profile {})",
            action_label, action_id, metric_id, profile_id
        ),
        Err(e) => format!(
            "Inspector row action '{}' ({}) failed on '{}' (profile {}): {}",
            action_label, action_id, metric_id, profile_id, e
        ),
    };

    let event = EventRecord::new(
        Utc::now().timestamp_millis(),
        severity,
        EventCategory::Governance,
        outcome,
    )
    .with_action(action_key.to_string())
    .with_summary(summary)
    .with_actor_id("ui:user");

    if let Err(e) = audit_service.record(event) {
        log::warn!("[inspector kill] failed to record audit event: {}", e);
    }
}

#[cfg(test)]
mod keyboard_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{DbError, ExecutionSourceContext};
    use dbflux_ui_base::user_error::{ErrorKind, UserFacingError};

    /// REQ-DOC-3, REQ-UI-2: `build_inspector_context` must produce an
    /// `InstanceInspectorQuery` with exactly the given `metric_id` and no
    /// time-window fields.
    #[test]
    fn build_inspector_context_produces_instance_inspector_query() {
        let metric_id = "pg.activity".to_string();

        let ctx = super::build_inspector_context(&metric_id);

        match ctx {
            ExecutionSourceContext::InstanceInspectorQuery { metric_id: ref id } => {
                assert_eq!(
                    id, &metric_id,
                    "metric_id must round-trip through the context"
                );
            }
            other => panic!("expected InstanceInspectorQuery, got {:?}", other),
        }
    }

    /// REQ-DOC-3: The inspector context must NOT carry `start_ms` or `end_ms`
    /// fields. This test pins the structural invariant at the type level by
    /// attempting to destructure with those fields (which must not compile).
    #[test]
    fn inspector_query_context_has_no_time_window_fields() {
        let ctx = ExecutionSourceContext::InstanceInspectorQuery {
            metric_id: "pg.locks".to_string(),
        };

        let ExecutionSourceContext::InstanceInspectorQuery { metric_id } = ctx else {
            panic!("expected InstanceInspectorQuery");
        };

        assert_eq!(
            metric_id, "pg.locks",
            "metric_id must match the constructed value"
        );
    }

    /// BF9: a kill failure must be convertible to a `UserFacingError` of kind `Driver`
    /// carrying the driver error message as its `summary`.
    #[test]
    fn kill_error_produces_driver_kind_user_facing_error() {
        let err = DbError::QueryFailed(
            "permission denied for function pg_terminate_backend"
                .to_string()
                .into(),
        );
        let uf = kill_error_to_user_facing("kill", "Terminate connection", "pg.activity", &err);
        assert_eq!(uf.kind, ErrorKind::Driver);
        assert!(
            uf.summary.contains("permission denied"),
            "summary must carry the driver error text; got: {:?}",
            uf.summary
        );
    }

    /// BF9: the summary includes context (metric_id and action label) so the user
    /// knows which operation failed.
    #[test]
    fn kill_error_summary_includes_action_context() {
        let err = DbError::NotSupported("driver does not support instance catalog".to_string());
        let uf = kill_error_to_user_facing("kill", "Kill process", "mysql.processlist", &err);
        assert_eq!(uf.kind, ErrorKind::Driver);
        assert!(
            !uf.summary.is_empty(),
            "summary must not be empty even for NotSupported errors"
        );
    }

    /// M3: When both `pending_result` and `pending_initial_exec` are set in the
    /// same render frame, `ExecutionFinished` must fire exactly once (from the
    /// completed result) and `pending_initial_exec` must be cleared.
    ///
    /// The correct drain order is result-first so the old `ExecutionFinished`
    /// (decrement) happens before the new dispatch (increment). With no live
    /// connection, `request_reexec` transitions the panel to error state — that
    /// side-effect is acceptable for this ordering test.
    #[gpui::test]
    fn pending_result_drains_before_pending_initial_exec(cx: &mut gpui::TestAppContext) {
        use dbflux_core::{ColumnKind, ColumnMeta, QueryResult, QueryResultShape};
        use dbflux_storage::bootstrap::StorageRuntime;
        use std::{cell::Cell, rc::Rc, time::Duration};

        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(|cx| {
            let host = cx.new(|_cx| dbflux_ui_base::toast::ToastHost::new());
            cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
        });

        let app_state: Entity<AppStateEntity> = cx.update(|cx| {
            cx.new(|_| {
                let runtime = StorageRuntime::in_memory().expect("in-memory storage");
                AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
            })
        });

        let profile_id = uuid::Uuid::new_v4();
        let panel: Entity<super::InspectorPanel> = cx.update(|cx| {
            cx.new(|cx| {
                super::InspectorPanel::new(profile_id, "pg.activity".to_string(), app_state, cx)
            })
        });

        let synthetic_result = QueryResult {
            shape: QueryResultShape::Table,
            columns: vec![ColumnMeta {
                name: "pid".to_string(),
                type_name: "int4".to_string(),
                kind: ColumnKind::Integer,
                nullable: true,
                is_primary_key: false,
            }],
            rows: vec![vec![dbflux_core::Value::Int(1)]],
            affected_rows: None,
            execution_time: Duration::ZERO,
            text_body: None,
            raw_bytes: None,
            next_page_token: None,
            resolved_window: None,
            metadata_extra: None,
            additional_results: Vec::new(),
        };

        // Set both flags before render.
        cx.update(|cx| {
            panel.update(cx, |p, _cx| {
                p.pending_result = Some(super::PendingResult {
                    task_id: uuid::Uuid::nil(),
                    result: Ok(synthetic_result),
                });
                p.pending_initial_exec = true;
            });
        });

        // Count ExecutionFinished emissions via subscription.
        let finished_count = Rc::new(Cell::new(0u32));
        let count_ref = finished_count.clone();

        cx.update(|cx| {
            cx.subscribe(&panel, move |_panel, event: &super::DocumentEvent, _cx| {
                if matches!(event, super::DocumentEvent::ExecutionFinished) {
                    count_ref.set(count_ref.get() + 1);
                }
            })
            .detach();
        });

        // Render once inside a window — drains both flags.
        cx.add_window_view(|window, cx| {
            panel.update(cx, |p, cx| {
                p.render(window, cx);
            });
            gpui_component::Root::new(panel.clone(), window, cx)
        });

        // Exactly one ExecutionFinished from apply_result (the initial exec
        // dispatch does not emit one; it returns early because no connection exists).
        cx.update(|_| {});
        assert_eq!(
            finished_count.get(),
            1,
            "exactly one ExecutionFinished must be emitted when both flags are set in one render pass"
        );

        // pending_initial_exec must have been consumed.
        let still_pending = cx.update(|cx| panel.read(cx).pending_initial_exec);
        assert!(
            !still_pending,
            "pending_initial_exec must be cleared after render"
        );
    }

    fn panel_with_state(
        cx: &mut gpui::TestAppContext,
    ) -> (Entity<AppStateEntity>, Entity<super::InspectorPanel>) {
        use dbflux_storage::bootstrap::StorageRuntime;

        let app_state: Entity<AppStateEntity> = cx.update(|cx| {
            cx.new(|_| {
                let runtime = StorageRuntime::in_memory().expect("in-memory storage");
                AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
            })
        });
        let panel = cx.update(|cx| {
            cx.new(|cx| {
                super::InspectorPanel::new(
                    uuid::Uuid::new_v4(),
                    "pg.activity".to_string(),
                    app_state.clone(),
                    cx,
                )
            })
        });
        (app_state, panel)
    }

    #[gpui::test]
    fn a_cancelled_run_that_stopped_leaves_the_loading_state(cx: &mut gpui::TestAppContext) {
        let (_app_state, panel) = panel_with_state(cx);

        let state = cx.update(|cx| {
            panel.update(cx, |panel, cx| {
                let (task_id, _token) = panel.runner.start_primary_for_target(
                    dbflux_core::TaskKind::Query,
                    "inspector",
                    None,
                    cx,
                );
                panel.state = DocumentState::Loading;

                panel.cancelled_run_stopped(task_id, cx);
                panel.state
            })
        });

        assert_eq!(
            state,
            DocumentState::Clean,
            "the stop ends the loading state"
        );
    }

    #[gpui::test]
    fn a_cancelled_run_does_not_end_the_loading_of_a_newer_run(cx: &mut gpui::TestAppContext) {
        let (_app_state, panel) = panel_with_state(cx);

        let state = cx.update(|cx| {
            panel.update(cx, |panel, cx| {
                let (older, _token) = panel.runner.start_primary_for_target(
                    dbflux_core::TaskKind::Query,
                    "older",
                    None,
                    cx,
                );
                let (_newer, _token) = panel.runner.start_primary_for_target(
                    dbflux_core::TaskKind::Query,
                    "newer",
                    None,
                    cx,
                );
                panel.state = DocumentState::Loading;

                panel.cancelled_run_stopped(older, cx);
                panel.state
            })
        });

        assert_eq!(state, DocumentState::Loading, "the newer run still loads");
    }

    #[gpui::test]
    fn a_cancelled_run_does_not_end_the_loading_of_a_newer_cancelled_run(
        cx: &mut gpui::TestAppContext,
    ) {
        let (_app_state, panel) = panel_with_state(cx);

        let state = cx.update(|cx| {
            panel.update(cx, |panel, cx| {
                let (older, _token) = panel.runner.start_primary_for_target(
                    dbflux_core::TaskKind::Query,
                    "older",
                    None,
                    cx,
                );
                let (_newer, newer_token) = panel.runner.start_primary_for_target(
                    dbflux_core::TaskKind::Query,
                    "newer",
                    None,
                    cx,
                );
                // The user cancelled the newer run from the tasks panel; its
                // driver call is still in flight and it keeps the slot.
                newer_token.cancel();
                panel.state = DocumentState::Loading;

                panel.cancelled_run_stopped(older, cx);
                panel.state
            })
        });

        assert_eq!(
            state,
            DocumentState::Loading,
            "the newer run still owns the slot"
        );
    }

    /// BF4: after `apply_result` is called with a successful `QueryResult`,
    /// `has_result()` must return `true` and `pending_grid_result` must be
    /// populated (since no `data_grid` exists yet in a non-rendered panel).
    ///
    /// Uses `#[gpui::test]` because `apply_result` calls
    /// `runner.complete_primary` which requires a GPUI `App` context.
    #[gpui::test]
    fn apply_result_sets_result_and_pending_grid(cx: &mut gpui::TestAppContext) {
        use dbflux_core::{ColumnKind, ColumnMeta, QueryResult, QueryResultShape};
        use dbflux_storage::bootstrap::StorageRuntime;
        use std::time::Duration;

        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(|cx| {
            let host = cx.new(|_cx| dbflux_ui_base::toast::ToastHost::new());
            cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
        });

        let app_state: Entity<AppStateEntity> = cx.update(|cx| {
            cx.new(|_| {
                let runtime = StorageRuntime::in_memory().expect("in-memory storage");
                AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
            })
        });

        let profile_id = uuid::Uuid::new_v4();
        let panel: Entity<super::InspectorPanel> = cx.update(|cx| {
            cx.new(|cx| {
                super::InspectorPanel::new(profile_id, "pg.activity".to_string(), app_state, cx)
            })
        });

        let synthetic_result = QueryResult {
            shape: QueryResultShape::Table,
            columns: vec![ColumnMeta {
                name: "pid".to_string(),
                type_name: "int4".to_string(),
                kind: ColumnKind::Integer,
                nullable: true,
                is_primary_key: false,
            }],
            rows: vec![vec![dbflux_core::Value::Int(42)]],
            affected_rows: None,
            execution_time: Duration::ZERO,
            text_body: None,
            raw_bytes: None,
            next_page_token: None,
            resolved_window: None,
            metadata_extra: None,
            additional_results: Vec::new(),
        };

        cx.update(|cx| {
            panel.update(cx, |p, cx| {
                let task_id = uuid::Uuid::nil();
                p.apply_result(
                    super::PendingResult {
                        task_id,
                        result: Ok(synthetic_result),
                    },
                    cx,
                );
            });
        });

        cx.update(|cx| {
            let p = panel.read(cx);
            assert!(
                p.has_result(),
                "apply_result with Ok must set result to Some"
            );
            assert!(
                p.pending_grid_result.is_some(),
                "apply_result must populate pending_grid_result when data_grid is None"
            );
        });
    }

    #[gpui::test]
    fn an_inspector_read_a_machine_could_not_audit_reaches_its_grid_footer_not_a_toast(
        cx: &mut gpui::TestAppContext,
    ) {
        use dbflux_storage::bootstrap::StorageRuntime;

        let app_state = cx.update(|cx| {
            cx.new(|_| {
                let runtime = StorageRuntime::in_memory().expect("in-memory storage");
                AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
            })
        });
        let panel: Entity<super::InspectorPanel> = cx.update(|cx| {
            cx.new(|cx| {
                super::InspectorPanel::new(
                    uuid::Uuid::new_v4(),
                    "pg.activity".to_string(),
                    app_state,
                    cx,
                )
            })
        });
        let mut result = QueryResult::empty();
        result.set_audit_gap(Some(dbflux_core::AuditGap {
            machine: "vps-agents".to_string(),
            detail: "not written".to_string(),
        }));

        let ((), events) = dbflux_ui_base::user_error::capture::capture_user_error_events(|| {
            cx.update(|cx| {
                panel.update(cx, |panel, cx| {
                    panel.apply_result(
                        super::PendingResult {
                            task_id: uuid::Uuid::nil(),
                            result: Ok(result),
                        },
                        cx,
                    );
                });
            });
        });

        assert!(events.is_empty(), "the footer says it: {events:?}");
        cx.update(|cx| {
            let shown = panel
                .read(cx)
                .pending_grid_result
                .clone()
                .expect("the grid gets the result");
            assert_eq!(
                shown.audit_gap().map(|gap| gap.machine),
                Some("vps-agents".to_string())
            );
        });
    }

    #[gpui::test]
    fn inspector_auto_refresh_honors_visibility_and_pause_on_error(cx: &mut gpui::TestAppContext) {
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                let storage_runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                    .expect("isolated storage runtime");
                AppStateEntity::new_with_storage_runtime(storage_runtime)
                    .expect("test storage setup")
            })
        });
        let inspector = cx.update(|cx| {
            cx.new(|cx| {
                InspectorPanel::new(
                    Uuid::new_v4(),
                    "sessions".to_string(),
                    app_state.clone(),
                    cx,
                )
            })
        });
        let set_settings =
            |only_if_visible: bool, pause_on_error: bool, cx: &mut gpui::TestAppContext| {
                app_state.update(cx, |state, _| {
                    let mut settings = state.general_settings().clone();
                    settings.auto_refresh_only_if_visible = only_if_visible;
                    settings.auto_refresh_pause_on_error = pause_on_error;
                    state.update_general_settings(settings);
                });
            };
        let tick_allowed = |cx: &mut gpui::TestAppContext| {
            cx.update(|cx| inspector.read(cx).auto_refresh_tick_allowed(cx))
        };

        set_settings(true, true, cx);
        assert!(tick_allowed(cx));

        inspector.update(cx, |panel, _| panel.set_active_tab(false));
        assert!(!tick_allowed(cx));

        inspector.update(cx, |panel, _| {
            panel.set_active_tab(true);
            panel.state = DocumentState::Error;
        });
        assert!(!tick_allowed(cx));

        set_settings(false, false, cx);
        inspector.update(cx, |panel, _| panel.set_active_tab(false));
        assert!(tick_allowed(cx));
    }

    mod environment {
        use super::super::{InspectorPanel, PendingKillConfirm};
        use dbflux_core::{
            ConnectionEnvironment, ConnectionProfile, DbConfig, EnvironmentCatalog, EnvironmentRef,
            EnvironmentRule,
        };
        use dbflux_ui_base::AppStateEntity;
        use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
        use gpui::{AppContext as _, Entity, TestAppContext};

        /// Confirms a row action on a connection that has no instance
        /// catalog, so the action counts as destructive, and returns the last
        /// toast title.
        fn confirm_action(
            cx: &mut TestAppContext,
            rule: Option<EnvironmentRule>,
        ) -> Option<String> {
            cx.update(gpui_component::init);
            cx.update(dbflux_components::theme::init);
            cx.update(|cx| {
                let host = cx.new(|_| ToastHost::new());
                cx.set_global(ToastGlobal { host });
            });
            let mut profile = ConnectionProfile::new(
                "pg",
                DbConfig::SQLite {
                    path: std::path::PathBuf::from(":memory:"),
                    connection_id: None,
                },
            );
            profile.environment = Some(ConnectionEnvironment::Production);
            let profile_id = profile.id;
            let app_state: Entity<AppStateEntity> = cx.update(|cx| {
                cx.new(|_| {
                    let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                        .expect("in-memory storage");
                    AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
                })
            });
            cx.update(|cx| {
                app_state.update(cx, |app, _| {
                    let mut catalog = EnvironmentCatalog::default();
                    if let Some(rule) = rule {
                        catalog.set_rule(
                            EnvironmentRef::BuiltIn(ConnectionEnvironment::Production),
                            rule,
                        );
                    }
                    app.set_environment_catalog(catalog);
                    app.profiles_mut().push(profile);
                })
            });
            let panel = cx.update(|cx| {
                cx.new(|cx| {
                    InspectorPanel::new(profile_id, "pg.activity".to_string(), app_state, cx)
                })
            });
            cx.update(|cx| {
                panel.update(cx, |panel, cx| {
                    panel.pending_kill_confirm = Some(PendingKillConfirm {
                        action_id: "kill".to_string(),
                        action_label: "Terminate".to_string(),
                        row_values: Vec::new(),
                    });
                    panel.confirm_kill_action(cx);
                })
            });
            cx.update(|cx| cx.global::<ToastGlobal>().host.read(cx).last_toast_title())
        }

        fn refused() -> Option<String> {
            Some(dbflux_i18n::t!("environment_safety.not_run_title"))
        }

        #[gpui::test]
        fn a_destructive_block_refuses_an_inspector_row_action(cx: &mut TestAppContext) {
            assert_eq!(
                confirm_action(cx, Some(EnvironmentRule::BlockDestructive)),
                refused()
            );
        }

        #[gpui::test]
        fn a_warn_only_environment_warns_and_runs_an_inspector_row_action(cx: &mut TestAppContext) {
            let title = confirm_action(cx, Some(EnvironmentRule::WarnOnly));

            assert!(title.is_some());
            assert_ne!(title, refused());
        }

        #[gpui::test]
        fn an_environment_without_a_rule_leaves_an_inspector_row_action_as_it_was(
            cx: &mut TestAppContext,
        ) {
            assert_eq!(confirm_action(cx, None), None, "no rule, no message");
        }
    }
}
