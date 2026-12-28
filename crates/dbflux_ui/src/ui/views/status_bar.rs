use crate::app::{AppStateChanged, AppStateEntity};
use crate::ui::document::{TabManager, TabManagerEvent};
use crate::ui::icons::AppIcon;
use dbflux_components::composites::StatusChip;
use dbflux_components::primitives::{
    EnvTag, Icon, Status, StatusIndicator, Text, environment_tone_badge,
};
use dbflux_components::tokens::ShellMetrics;
use dbflux_core::{TaskKind, TaskManager, TaskSnapshot, TaskStatus};
use dbflux_ui_base::connection_context::{is_production, machine_segment, production_ring};
use dbflux_ui_base::sync::{self, StatusItem};
use dbflux_ui_document::StatusSegment;
use gpui::prelude::FluentBuilder;
use gpui::*;
use gpui_component::ActiveTheme;
use gpui_component::tooltip::Tooltip;
use std::time::Duration;

pub struct ToggleTasksPanel;

/// The status bar's approvals segment was clicked.
pub struct OpenApprovalsRequested;

/// The status bar's sync item was clicked.
pub struct OpenSyncRequested;

pub struct StatusBar {
    app_state: Entity<AppStateEntity>,
    tab_manager: Entity<TabManager>,
    /// 100 ms notify loop that keeps the elapsed time of running tasks live.
    _timer: Option<Task<()>>,
    /// Redraws the connection chip when the link of the machine the active
    /// connection runs on changes state.
    machine_watch: Option<(String, Task<()>)>,
}

impl EventEmitter<ToggleTasksPanel> for StatusBar {}
impl EventEmitter<OpenApprovalsRequested> for StatusBar {}
impl EventEmitter<OpenSyncRequested> for StatusBar {}

/// What the statement segment on the left of the status bar shows.
#[derive(Clone, Debug, PartialEq)]
enum StatementSummary {
    /// A task is running: its "target · kind elapsed", or its description and
    /// elapsed time when it has no target.
    Running(String),
    /// The last task finished: its outcome, description and duration.
    Finished { status: TaskStatus, text: String },
    /// Nothing has run yet.
    Ready,
}

/// Counts shown by the background tasks segment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct TaskCounts {
    running: usize,
    cancelling: usize,
    failed: usize,
}

impl StatusBar {
    pub fn new(
        app_state: Entity<AppStateEntity>,
        tab_manager: Entity<TabManager>,
        _window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        cx.subscribe(&app_state, |this, _, _: &AppStateChanged, cx| {
            this.sync_machine_watch(cx);
            cx.notify();
        })
        .detach();

        // The active tab's contributed status segments (DEC-23) can change on
        // activation or on document-internal updates; re-render generically
        // on any tab-manager event rather than tracking each document's
        // segment-affecting state individually.
        cx.subscribe(&tab_manager, |_this, _, _: &TabManagerEvent, cx| {
            cx.notify();
        })
        .detach();

        if let Some(sync) = sync::handle(cx) {
            cx.observe(&sync, |_, _, cx| cx.notify()).detach();
        }

        let timer = cx.spawn(async move |this, cx| {
            Self::timer_loop(this, cx).await;
        });

        let mut status_bar = Self {
            app_state,
            tab_manager,
            _timer: Some(timer),
            machine_watch: None,
        };
        status_bar.sync_machine_watch(cx);
        status_bar
    }

    /// Follows the link of the machine the active connection runs on, so a
    /// failing link is visible on the chip without any other event.
    fn sync_machine_watch(&mut self, cx: &mut Context<Self>) {
        let machine_id = self
            .app_state
            .read(cx)
            .active_connection()
            .and_then(|connection| connection.profile.runtime.origin.as_ref())
            .map(|origin| origin.machine_id.clone());

        if self.machine_watch.as_ref().map(|(id, _)| id) == machine_id.as_ref() {
            return;
        }
        self.machine_watch = None;

        let Some(machine_id) = machine_id else {
            return;
        };
        let Some(mut watch) = self.app_state.read(cx).watch_machine_health(&machine_id) else {
            return;
        };

        let task = cx.spawn(async move |this, cx| {
            while watch.changed().await {
                if this.update(cx, |_, cx| cx.notify()).is_err() {
                    return;
                }
            }
        });
        self.machine_watch = Some((machine_id, task));
    }

    async fn timer_loop(this: WeakEntity<Self>, cx: &mut AsyncApp) {
        loop {
            cx.background_executor()
                .timer(Duration::from_millis(100))
                .await;

            let should_notify = cx.update(|cx| {
                this.upgrade()
                    .map(|entity| {
                        entity
                            .read(cx)
                            .app_state
                            .read(cx)
                            .tasks()
                            .has_running_tasks()
                    })
                    .unwrap_or(false)
            });

            if should_notify {
                cx.update(|cx| {
                    if let Some(entity) = this.upgrade() {
                        entity.update(cx, |_, cx| cx.notify());
                    }
                });
            }
        }
    }

    fn format_elapsed(secs: f64) -> String {
        if secs < 1.0 {
            format!("{:.0} ms", secs * 1000.0)
        } else if secs < 60.0 {
            format!("{:.1} s", secs)
        } else {
            let mins = (secs / 60.0).floor() as u32;
            let remaining_secs = secs % 60.0;
            format!("{}m {:.0}s", mins, remaining_secs)
        }
    }

    fn single_line(text: &str) -> String {
        text.lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// "description · duration", the form of the statement segment.
    fn statement_text(task: &TaskSnapshot) -> String {
        format!(
            "{} \u{b7} {}",
            Self::single_line(&task.description),
            Self::format_elapsed(task.elapsed_secs)
        )
    }

    /// "target · kind 4.2 s" for a task with a target, otherwise
    /// "description · 4.2 s".
    fn running_text(task: &TaskSnapshot, profile_name: Option<&str>) -> String {
        match crate::ui::labels::task_headline(task, profile_name) {
            Some(headline) => format!(
                "{} \u{b7} {} {}",
                headline.target,
                Self::single_line(&headline.kind),
                Self::format_elapsed(task.elapsed_secs)
            ),
            None => Self::statement_text(task),
        }
    }

    /// The text of a finished task. A connect that succeeded reads
    /// "Connected to <profile> · 87 ms" instead of the "Connecting to" it ran
    /// under, when `profile_name` names its profile.
    fn finished_text(task: &TaskSnapshot, profile_name: Option<&str>) -> String {
        match (task.kind, &task.status, profile_name) {
            (TaskKind::Connect, TaskStatus::Completed, Some(name)) => format!(
                "{} \u{b7} {}",
                dbflux_i18n::t!("status_bar.connected_to", name = name),
                Self::format_elapsed(task.elapsed_secs)
            ),
            _ => Self::statement_text(task),
        }
    }

    /// `finished_profile_name` is the name of the profile `last_finished`
    /// ran for, when it ran for one.
    fn statement_summary(
        running: Option<&TaskSnapshot>,
        running_profile_name: Option<&str>,
        last_finished: Option<&TaskSnapshot>,
        finished_profile_name: Option<&str>,
    ) -> StatementSummary {
        if let Some(task) = running {
            return StatementSummary::Running(Self::running_text(task, running_profile_name));
        }

        match last_finished {
            Some(task) => StatementSummary::Finished {
                status: task.status.clone(),
                text: Self::finished_text(task, finished_profile_name),
            },
            None => StatementSummary::Ready,
        }
    }

    /// Counts the top-level tasks: the stages of a parent are part of it.
    fn task_counts(tasks: &[TaskSnapshot]) -> TaskCounts {
        TaskManager::top_level(tasks).fold(TaskCounts::default(), |counts, task| {
            match task.status {
                TaskStatus::Running => TaskCounts {
                    running: counts.running + 1,
                    ..counts
                },
                TaskStatus::Cancelling => TaskCounts {
                    cancelling: counts.cancelling + 1,
                    ..counts
                },
                TaskStatus::Failed(_) => TaskCounts {
                    failed: counts.failed + 1,
                    ..counts
                },
                TaskStatus::Completed
                | TaskStatus::Cancelled
                | TaskStatus::Pending
                | TaskStatus::Skipped => counts,
            }
        })
    }

    fn metadata_text(text: impl Into<SharedString>) -> Text {
        Text::caption(text)
    }

    /// Statements and counters stay in the data face so their digits line up.
    fn readout_text(text: impl Into<SharedString>) -> Text {
        Text::code(text).font_size(ShellMetrics::STATUS_FONT)
    }

    /// Compact badge label and tooltip explaining why the active connection
    /// is read-only, differentiated by `ReadOnlyReason`.
    fn read_only_copy(reason: dbflux_core::ReadOnlyReason) -> (SharedString, SharedString) {
        use dbflux_core::ReadOnlyReason;

        match reason {
            ReadOnlyReason::ProfileSetting => (
                dbflux_i18n::t!("status_bar.read_only.profile.label").into(),
                dbflux_i18n::t!("status_bar.read_only.profile.tooltip").into(),
            ),
            ReadOnlyReason::ServerEnforced => (
                dbflux_i18n::t!("status_bar.read_only.server.label").into(),
                dbflux_i18n::t!("status_bar.read_only.server.tooltip").into(),
            ),
        }
    }

    /// A chip of the bar (Isl* status bar): a 26 px island chip, cut 6,
    /// 12 px padding, 8 px gap. A clickable chip takes the raised fill on
    /// hover.
    fn chip(id: impl Into<ElementId>, clickable: bool, cx: &App) -> Stateful<Div> {
        StatusChip::new(id).clickable(clickable).build(cx)
    }

    /// How sync is, only while there is an account.
    fn render_sync(cx: &mut Context<Self>) -> Option<AnyElement> {
        let sync = sync::handle(cx)?;
        let sync = sync.read(cx);
        let item = sync::status_item(sync.state(), sync.starting())?;
        let theme = cx.theme();
        let (icon, color, key) = match item {
            StatusItem::Synced => (
                AppIcon::CircleCheck,
                theme.muted_foreground,
                "sync.status_bar.synced",
            ),
            StatusItem::Syncing => (
                AppIcon::Loader,
                theme.muted_foreground,
                "sync.status_bar.syncing",
            ),
            StatusItem::Review => (
                AppIcon::TriangleAlert,
                theme.warning,
                "sync.status_bar.review",
            ),
            StatusItem::Offline => (
                AppIcon::CircleSlash,
                theme.warning,
                "sync.status_bar.offline",
            ),
            StatusItem::Error => (AppIcon::CircleAlert, theme.danger, "sync.status_bar.error"),
        };

        let chip = Self::chip("status-bar-sync", true, cx)
            .debug_selector(|| "status-bar-sync".to_owned())
            .text_color(color)
            .child(Icon::new(icon).size(ShellMetrics::STATUS_ICON).color(color))
            .child(dbflux_i18n::t!(key))
            .on_click(cx.listener(|_this, _, _, cx| {
                cx.emit(OpenSyncRequested);
            }));

        Some(chip.into_any_element())
    }

    /// Calls waiting for a person: this computer's MCP ones and those the
    /// linked machines hold.
    fn pending_approvals_count(&self, cx: &App) -> usize {
        self.local_pending_approvals_count(cx) + self.app_state.read(cx).machine_approvals.count()
    }

    fn local_pending_approvals_count(&self, cx: &App) -> usize {
        #[cfg(feature = "mcp")]
        {
            match self.app_state.read(cx).cached_mcp_pending_executions() {
                Ok(pending) => pending.len(),
                Err(error) => {
                    log::debug!("Failed to list pending MCP approvals: {error}");
                    0
                }
            }
        }

        #[cfg(not(feature = "mcp"))]
        {
            let _unused = cx;
            0
        }
    }

    fn render_connection(&self, cx: &App) -> AnyElement {
        let theme = cx.theme();
        let app_state = self.app_state.read(cx);

        let Some(connection) = app_state.active_connection() else {
            return Self::chip("status-bar-connection", false, cx)
                .text_color(theme.muted_foreground)
                .child(
                    StatusIndicator::new(Status::Idle)
                        .label(dbflux_i18n::t!("status_bar.no_connection")),
                )
                .into_any_element();
        };

        let metadata = connection.connection.metadata();
        let icon = AppIcon::for_driver(metadata.icon, metadata.category);
        let environment = connection
            .profile
            .environment_ref()
            .and_then(|reference| app_state.environment_catalog().definition(reference));
        let accent = Self::connection_accent(environment, theme);

        let origin = connection.profile.runtime.origin.clone();
        let production = environment.is_some_and(is_production);
        let health = origin
            .as_ref()
            .map(|origin| app_state.machine_health(&origin.machine_id))
            .unwrap_or_default();

        StatusChip::new("status-bar-connection")
            .tone(accent)
            .wash(true)
            .build(cx)
            .child(
                Icon::new(icon)
                    .size(ShellMetrics::STATUS_ICON)
                    .color(accent),
            )
            .child(connection.profile.name.clone())
            .when_some(environment, |chip, definition| {
                chip.child(EnvTag::for_definition(definition))
            })
            .when_some(origin, |chip, origin| {
                chip.child(machine_segment(&origin.machine_name, health))
            })
            .when(production, |chip| {
                chip.child(production_ring("status-bar-production-ring", cx))
            })
            .into_any_element()
    }

    /// Color of the connection chip: the text color of the environment's
    /// tone, success for a connection without an environment.
    fn connection_accent(
        environment: Option<&dbflux_core::EnvironmentDefinition>,
        theme: &gpui_component::Theme,
    ) -> Hsla {
        match environment {
            Some(definition) => environment_tone_badge(definition.tone).text_color(theme),
            None => theme.success,
        }
    }

    fn render_statement(summary: StatementSummary, cx: &App) -> impl IntoElement {
        let theme = cx.theme();
        let tint = dbflux_components::tokens::ChromeColors::tint(theme);

        let (icon, icon_color, text) = match summary {
            StatementSummary::Running(text) => (AppIcon::Loader, tint, text),
            StatementSummary::Finished { status, text } => match status {
                TaskStatus::Failed(_) => (AppIcon::CircleX, theme.danger, text),
                TaskStatus::Cancelled | TaskStatus::Skipped => {
                    (AppIcon::CircleX, theme.muted_foreground, text)
                }
                TaskStatus::Completed
                | TaskStatus::Running
                | TaskStatus::Cancelling
                | TaskStatus::Pending => (AppIcon::Check, theme.success, text),
            },
            StatementSummary::Ready => (
                AppIcon::Check,
                theme.success,
                dbflux_i18n::t!("status_bar.ready"),
            ),
        };

        Self::chip("status-bar-statement", false, cx)
            .flex_shrink(1.0)
            .min_w_0()
            .overflow_hidden()
            .child(
                Icon::new(icon)
                    .size(ShellMetrics::STATUS_ICON)
                    .color(icon_color),
            )
            .child(
                div()
                    .min_w_0()
                    .overflow_hidden()
                    .text_ellipsis()
                    .child(Self::readout_text(text).color(theme.foreground)),
            )
    }

    fn render_task_segments(&self, counts: TaskCounts, cx: &mut Context<Self>) -> Vec<AnyElement> {
        let theme = cx.theme();
        let tint = dbflux_components::tokens::ChromeColors::tint(theme);
        let danger = theme.danger;
        let warning = theme.warning;
        let muted = theme.muted_foreground;

        let mut segments: Vec<(SharedString, AppIcon, Hsla, String)> = Vec::new();

        if counts.running > 0 {
            segments.push((
                "tasks-toggle".into(),
                AppIcon::Loader,
                tint,
                crate::ui::labels::tasks_running_label(counts.running),
            ));
        }

        if counts.cancelling > 0 {
            segments.push((
                "tasks-cancelling".into(),
                AppIcon::Loader,
                warning,
                crate::ui::labels::tasks_cancelling_label(counts.cancelling),
            ));
        }

        if counts.failed > 0 {
            segments.push((
                "tasks-failed".into(),
                AppIcon::CircleX,
                danger,
                dbflux_i18n::t!("status_bar.tasks_failed", count = counts.failed),
            ));
        }

        if segments.is_empty() {
            segments.push((
                "tasks-toggle".into(),
                AppIcon::Loader,
                muted,
                crate::ui::labels::background_tasks_label(0),
            ));
        }

        segments
            .into_iter()
            .map(|(id, icon, color, label)| {
                Self::chip(ElementId::Name(id.clone()), true, cx)
                    .debug_selector(move || id.to_string())
                    .text_color(color)
                    .child(Icon::new(icon).size(ShellMetrics::STATUS_ICON).color(color))
                    .child(label)
                    .on_click(cx.listener(|_this, _, _, cx| {
                        cx.emit(ToggleTasksPanel);
                    }))
                    .into_any_element()
            })
            .collect()
    }
}

impl Render for StatusBar {
    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let app_state = self.app_state.read(cx);

        let read_only_copy = app_state
            .active_connection()
            .filter(|c| c.mutation_policy == dbflux_core::MutationPolicy::ReadOnly)
            .and_then(|c| c.read_only_reason)
            .map(Self::read_only_copy);

        let all_tasks = app_state.tasks().recent_tasks(usize::MAX);
        let oldest_running = TaskManager::top_level(&all_tasks)
            .filter(|task| task.status.is_in_flight())
            .max_by(|left, right| left.elapsed_secs.total_cmp(&right.elapsed_secs));
        let running_profile_name = oldest_running
            .and_then(|task| crate::ui::labels::task_profile_name(app_state.profiles(), task));
        let last_finished = app_state.tasks().last_completed_task();
        let finished_profile_name = last_finished
            .as_ref()
            .and_then(|task| task.profile_id)
            .and_then(|profile_id| {
                app_state
                    .profiles()
                    .iter()
                    .find(|profile| profile.id == profile_id)
                    .map(|profile| profile.name.clone())
            });
        let summary = Self::statement_summary(
            oldest_running,
            running_profile_name.as_deref(),
            last_finished.as_ref(),
            finished_profile_name.as_deref(),
        );
        let counts = Self::task_counts(&app_state.tasks().recent_tasks(usize::MAX));
        let unread = app_state.unread_error_count;
        let approvals = self.pending_approvals_count(cx);

        // Segments contributed by the active document (DEC-23) — e.g. engine
        // + region, bucket path, key count, cursor position. Empty for every
        // document that does not populate `PaneHandle::status_segments`.
        let status_segments: Vec<StatusSegment> = self
            .tab_manager
            .read(cx)
            .active_tab()
            .map(|tab| tab.status_segments(cx))
            .unwrap_or_default();

        let theme = cx.theme();
        let tint = dbflux_components::tokens::ChromeColors::tint(theme);
        let danger = theme.danger;

        let task_segments = self.render_task_segments(counts, cx);
        let sync_segment = Self::render_sync(cx);

        div()
            .id("status-bar")
            .flex()
            .flex_shrink_0()
            .items_center()
            .gap(ShellMetrics::STATUS_BAR_GAP)
            .h(ShellMetrics::STATUS_BAR_HEIGHT)
            .px(ShellMetrics::STATUS_BAR_PADDING_X)
            .font_family(dbflux_components::fonts::ui_family(cx))
            .text_size(ShellMetrics::STATUS_FONT)
            .text_color(cx.theme().muted_foreground)
            .overflow_hidden()
            .child(self.render_connection(cx))
            .child(Self::render_statement(summary, cx))
            // Read-only indicator — shown only for the active connection,
            // differentiating whether the profile or the server enforced it.
            .when_some(read_only_copy, |this, (label, tooltip)| {
                this.child(
                    Self::chip("status-bar-read-only", false, cx)
                        .child(Self::metadata_text(label))
                        .tooltip(move |window, cx| Tooltip::new(tooltip.clone()).build(window, cx)),
                )
            })
            .child(div().flex_1())
            .children(sync_segment)
            .when(unread > 0, |this| {
                this.child(
                    Self::chip("error-badge", true, cx)
                        .text_color(danger)
                        .child(
                            Icon::new(AppIcon::CircleAlert)
                                .size(ShellMetrics::STATUS_ICON)
                                .color(danger),
                        )
                        .child(Self::readout_text(unread.to_string()).color(danger))
                        .on_click(cx.listener(|this, _, _, cx| {
                            this.app_state.update(cx, |s, cx| {
                                s.clear_unread_errors(cx);
                                s.request_open_audit(None, cx);
                            });
                        })),
                )
            })
            .children(task_segments)
            .when(approvals > 0, |this| {
                this.child(
                    Self::chip("status-bar-approvals", true, cx)
                        .text_color(tint)
                        .child(
                            Icon::new(AppIcon::Bell)
                                .size(ShellMetrics::STATUS_ICON)
                                .color(tint),
                        )
                        .child(crate::ui::labels::approvals_label(approvals))
                        .on_click(cx.listener(|_this, _, _, cx| {
                            cx.emit(OpenApprovalsRequested);
                        })),
                )
            })
            // Segments contributed by the active document, generically —
            // StatusBar never branches on document or driver type.
            .children(
                status_segments
                    .into_iter()
                    .enumerate()
                    .map(|(index, segment)| {
                        let mut el = Self::chip(
                            ElementId::Name(format!("status-segment-{index}").into()),
                            false,
                            cx,
                        )
                        .child(segment.text);

                        if let Some(tooltip) = segment.tooltip {
                            el = el.tooltip(move |window, cx| {
                                Tooltip::new(tooltip.clone()).build(window, cx)
                            });
                        }

                        el
                    }),
            )
    }
}

#[cfg(test)]
pub(in crate::ui::views) mod tests {
    use super::{StatementSummary, StatusBar, TaskCounts};
    use crate::app::{AppStateChanged, AppStateEntity};
    use crate::ui::document::TabManager;
    use dbflux_components::primitives::TextVariant;
    use dbflux_components::tokens::ShellMetrics;
    use dbflux_components::typography::AppFonts;
    use dbflux_core::{TaskKind, TaskManager, TaskSnapshot, TaskStatus};

    #[test]
    fn status_bar_metadata_uses_small_interface_meta_role() {
        let inspection = StatusBar::metadata_text("dbflux-postgres").inspect();

        assert_eq!(inspection.family, AppFonts::INTERFACE);
        assert!(inspection.fallbacks.is_empty());
        assert_eq!(inspection.variant, TextVariant::Caption);
        assert_eq!(inspection.size_override, None);
        assert_eq!(inspection.weight_override, None);
        assert!(inspection.uses_role_default_color);
    }

    #[test]
    fn status_bar_readouts_use_the_mono_face_at_status_size() {
        let inspection = StatusBar::readout_text("SELECT 1 \u{b7} 12 ms").inspect();

        assert_eq!(inspection.family, AppFonts::MONO);
        assert_eq!(
            inspection.size_override,
            Some(ShellMetrics::STATUS_FONT.into())
        );
    }

    fn task(status: TaskStatus, description: &str, elapsed_secs: f64) -> TaskSnapshot {
        let mut manager = TaskManager::new();
        let (id, _token) = manager.start(TaskKind::Query, description);
        let mut snapshot = manager.get(id).expect("started task");
        snapshot.status = status;
        snapshot.elapsed_secs = elapsed_secs;
        snapshot
    }

    #[test]
    fn statement_prefers_the_running_task_then_the_last_finished_one() {
        let running = task(TaskStatus::Running, "SELECT *\n  FROM tasks", 0.25);
        let finished = task(TaskStatus::Completed, "SELECT 1", 1.1);

        assert_eq!(
            StatusBar::statement_summary(Some(&running), None, Some(&finished), None),
            StatementSummary::Running("SELECT * FROM tasks \u{b7} 250 ms".into())
        );
        assert_eq!(
            StatusBar::statement_summary(None, None, Some(&finished), None),
            StatementSummary::Finished {
                status: TaskStatus::Completed,
                text: "SELECT 1 \u{b7} 1.1 s".into(),
            }
        );
        assert_eq!(
            StatusBar::statement_summary(None, None, None, None),
            StatementSummary::Ready
        );
    }

    fn connect_task(status: TaskStatus, elapsed_secs: f64) -> TaskSnapshot {
        let mut manager = TaskManager::new();
        let (id, _token) = manager.start(TaskKind::Connect, "Connecting to shop-pg");
        let mut snapshot = manager.get(id).expect("started task");
        snapshot.status = status;
        snapshot.elapsed_secs = elapsed_secs;
        snapshot
    }

    #[test]
    fn a_finished_connect_reads_connected_with_its_duration() {
        let connected = connect_task(TaskStatus::Completed, 0.087);

        assert_eq!(
            StatusBar::statement_summary(None, None, Some(&connected), Some("shop-pg")),
            StatementSummary::Finished {
                status: TaskStatus::Completed,
                text: format!(
                    "{} \u{b7} 87 ms",
                    dbflux_i18n::t!("status_bar.connected_to", name = "shop-pg")
                ),
            }
        );
    }

    #[test]
    fn a_failed_connect_keeps_its_connecting_text() {
        let failed = connect_task(TaskStatus::Failed("refused".into()), 0.087);

        assert_eq!(
            StatusBar::statement_summary(None, None, Some(&failed), Some("shop-pg")),
            StatementSummary::Finished {
                status: TaskStatus::Failed("refused".into()),
                text: "Connecting to shop-pg \u{b7} 87 ms".into(),
            }
        );
    }

    #[test]
    fn connection_chip_takes_the_tone_of_its_environment() {
        use dbflux_core::{EnvironmentCatalog, EnvironmentDefinition, EnvironmentRef};
        use dbflux_core::{EnvironmentRule, EnvironmentTone};

        let theme = gpui_component::Theme::default();
        let catalog = EnvironmentCatalog::default();
        let built_in = |environment| {
            catalog
                .definition(EnvironmentRef::BuiltIn(environment))
                .expect("built-in")
        };

        assert_eq!(StatusBar::connection_accent(None, &theme), theme.success);
        assert_eq!(
            StatusBar::connection_accent(
                Some(built_in(dbflux_core::ConnectionEnvironment::Production)),
                &theme
            ),
            theme.danger
        );
        assert_eq!(
            StatusBar::connection_accent(
                Some(built_in(dbflux_core::ConnectionEnvironment::Staging)),
                &theme
            ),
            theme.warning
        );
        assert_eq!(
            StatusBar::connection_accent(
                Some(built_in(dbflux_core::ConnectionEnvironment::Development)),
                &theme
            ),
            theme.info
        );

        let custom = |tone| EnvironmentDefinition {
            reference: EnvironmentRef::Custom(uuid::Uuid::nil()),
            name: Some("qa".into()),
            tone,
            rule: EnvironmentRule::None,
        };
        assert_eq!(
            StatusBar::connection_accent(Some(&custom(EnvironmentTone::Success)), &theme),
            theme.success
        );
        assert_eq!(
            StatusBar::connection_accent(Some(&custom(EnvironmentTone::Neutral)), &theme),
            theme.muted_foreground
        );
    }

    #[test]
    fn task_counts_include_a_stage_whose_parent_is_gone_and_skip_one_with_a_parent() {
        let parent = task(TaskStatus::Completed, "parent", 0.0);
        let mut anchored = task(TaskStatus::Running, "anchored", 0.0);
        anchored.parent_id = Some(parent.id);
        let mut orphan = task(TaskStatus::Running, "orphan", 0.0);
        orphan.parent_id = Some(uuid::Uuid::new_v4());

        assert_eq!(
            StatusBar::task_counts(&[parent, anchored, orphan]),
            TaskCounts {
                running: 1,
                cancelling: 0,
                failed: 0,
            }
        );
    }

    #[test]
    fn task_counts_split_running_cancelling_and_failed_tasks() {
        let mut stage = task(TaskStatus::Running, "stage", 0.0);
        stage.parent_id = Some(stage.id);
        let tasks = [
            task(TaskStatus::Running, "a", 0.0),
            task(TaskStatus::Running, "b", 0.0),
            task(TaskStatus::Cancelling, "c", 0.0),
            task(TaskStatus::Failed("refused".into()), "d", 0.0),
            task(TaskStatus::Completed, "e", 0.0),
            task(TaskStatus::Cancelled, "f", 0.0),
            stage,
        ];

        assert_eq!(
            StatusBar::task_counts(&tasks),
            TaskCounts {
                running: 2,
                cancelling: 1,
                failed: 1,
            }
        );
    }

    #[test]
    fn a_running_task_with_a_target_reads_target_kind_and_elapsed() {
        let mut running = task(TaskStatus::Running, "SELECT *\n  FROM tasks", 4.2);
        running.target = Some(dbflux_core::TaskTarget {
            profile_id: uuid::Uuid::new_v4(),
            database: None,
        });

        assert_eq!(
            StatusBar::statement_summary(Some(&running), Some("prod-pg"), None, None),
            StatementSummary::Running("prod-pg \u{b7} Query 4.2 s".into())
        );
        assert_eq!(
            StatusBar::statement_summary(Some(&running), None, None, None),
            StatementSummary::Running("SELECT * FROM tasks \u{b7} 4.2 s".into()),
            "without a profile the description stays"
        );
    }

    fn status_bar_window(
        cx: &mut gpui::TestAppContext,
    ) -> (gpui::Entity<AppStateEntity>, &mut gpui::VisualTestContext) {
        let (app_state, _, window) = status_bar_with_view(cx);

        (app_state, window)
    }

    fn status_bar_with_view(
        cx: &mut gpui::TestAppContext,
    ) -> (
        gpui::Entity<AppStateEntity>,
        gpui::Entity<StatusBar>,
        &mut gpui::VisualTestContext,
    ) {
        use gpui::AppContext as _;

        cx.update(dbflux_components::theme::init);
        let app_state = cx.update(|cx| {
            cx.new(|_| {
                AppStateEntity::new_with_storage_runtime(
                    dbflux_storage::bootstrap::StorageRuntime::in_memory()
                        .expect("test storage runtime"),
                )
                .expect("test app state")
            })
        });
        let (status_bar, window) = cx.add_window_view({
            let app_state = app_state.clone();
            move |window, cx| {
                let tab_manager = cx.new(|_| TabManager::new());
                StatusBar::new(app_state, tab_manager, window, cx)
            }
        });

        (app_state, status_bar, window)
    }

    fn publish_machine_calls(
        app_state: &gpui::Entity<AppStateEntity>,
        window: &mut gpui::VisualTestContext,
        machine_id: &str,
        ids: &[&str],
    ) {
        let approvals = ids
            .iter()
            .map(|id| dbflux_ui_base::machine_approvals::MachineApproval {
                machine_id: machine_id.to_string(),
                machine_name: "vps-agents".to_string(),
                pending_id: (*id).to_string(),
                tool_id: "delete_records".to_string(),
                actor_id: "claude".to_string(),
                connection: "shop-eu".to_string(),
                classification: "Destructive".to_string(),
                created_at_epoch_ms: 1_700_000_000_000,
                stale: false,
            })
            .collect();
        app_state.update(window, |state, cx| {
            state.publish_machine_approvals(machine_id, "vps-agents", false, approvals, cx)
        });
        window.run_until_parked();
    }

    #[gpui::test]
    fn the_approvals_chip_counts_the_calls_of_the_machines(cx: &mut gpui::TestAppContext) {
        let (app_state, status_bar, window) = status_bar_with_view(cx);
        window.run_until_parked();
        assert!(window.debug_bounds("status-bar-approvals").is_none());

        publish_machine_calls(&app_state, window, "m1", &["a", "b"]);

        assert!(window.debug_bounds("status-bar-approvals").is_some());
        let counted = window.update(|_, cx| status_bar.read(cx).pending_approvals_count(cx));
        assert_eq!(counted, 2);

        publish_machine_calls(&app_state, window, "m1", &["b"]);
        let counted = window.update(|_, cx| status_bar.read(cx).pending_approvals_count(cx));
        assert_eq!(counted, 1, "a decided call leaves the count");

        publish_machine_calls(&app_state, window, "m1", &[]);
        assert!(window.debug_bounds("status-bar-approvals").is_none());
    }

    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn the_approvals_chip_adds_local_and_machine_calls(cx: &mut gpui::TestAppContext) {
        let (app_state, status_bar, window) = status_bar_with_view(cx);

        app_state.update(window, |state, cx| {
            state
                .request_mcp_execution(
                    "agent-a".to_string(),
                    "conn-a".to_string(),
                    "update".to_string(),
                    serde_json::from_value(serde_json::json!("write")).expect("write"),
                    serde_json::json!({ "table": "items" }),
                )
                .expect("queue a pending execution");
            cx.emit(AppStateChanged);
        });
        window.run_until_parked();
        let counted = window.update(|_, cx| status_bar.read(cx).pending_approvals_count(cx));
        assert_eq!(counted, 1);

        publish_machine_calls(&app_state, window, "m1", &["a", "b"]);

        let counted = window.update(|_, cx| status_bar.read(cx).pending_approvals_count(cx));
        assert_eq!(counted, 3);
        assert!(window.debug_bounds("status-bar-approvals").is_some());
    }

    fn connect_fake(
        app_state: &gpui::Entity<AppStateEntity>,
        window: &mut gpui::VisualTestContext,
        on_machine: bool,
        production: bool,
    ) {
        let driver = dbflux_test_support::fake_driver::FakeDriver::new(dbflux_core::DbKind::SQLite);
        let mut profile = dbflux_core::ConnectionProfile::new(
            "shop-eu",
            dbflux_core::DbConfig::SQLite {
                path: ":memory:".into(),
                connection_id: None,
            },
        );
        if production {
            profile.environment = Some(dbflux_core::ConnectionEnvironment::Production);
        }
        if on_machine {
            profile.runtime.origin = Some(dbflux_core::ConnectionOrigin {
                machine_id: "m1".to_string(),
                machine_name: "vps-agents".to_string(),
                profile_id: "p1".to_string(),
            });
        }
        let connection = driver.connect_arc(&profile).expect("fake connection");
        app_state.update(window, |state, cx| {
            state.apply_connect_profile(
                profile,
                connection,
                None,
                None,
                false,
                dbflux_core::WritePrivilege::Unknown,
            );
            cx.emit(AppStateChanged);
        });
        window.run_until_parked();
    }

    #[gpui::test]
    fn a_connection_on_a_machine_shows_the_machine_inside_its_chip(cx: &mut gpui::TestAppContext) {
        let (app_state, window) = status_bar_window(cx);
        window.run_until_parked();
        assert!(window.debug_bounds("dropdown-label-segment").is_none());

        connect_fake(&app_state, window, true, false);

        let chip = window
            .debug_bounds("status-bar-connection")
            .expect("the connection chip is drawn");
        let machine = window
            .debug_bounds("dropdown-label-segment")
            .expect("the machine is a segment of the chip");

        assert!(chip.contains(&machine.origin) && chip.contains(&machine.bottom_right()));
        assert!(
            window.debug_bounds("status-bar-machine").is_none(),
            "the separate accent-filled machine chip is gone"
        );
    }

    #[gpui::test]
    fn a_local_connection_shows_no_machine(cx: &mut gpui::TestAppContext) {
        let (app_state, window) = status_bar_window(cx);

        connect_fake(&app_state, window, false, false);

        assert!(window.debug_bounds("status-bar-connection").is_some());
        assert!(window.debug_bounds("dropdown-label-segment").is_none());
    }

    #[gpui::test]
    fn a_production_connection_is_ringed_and_a_development_one_is_not(
        cx: &mut gpui::TestAppContext,
    ) {
        let (app_state, window) = status_bar_window(cx);
        connect_fake(&app_state, window, false, false);
        assert!(window.debug_bounds("status-bar-production-ring").is_none());

        let (app_state, window) = status_bar_window(cx);
        connect_fake(&app_state, window, true, true);
        assert!(window.debug_bounds("status-bar-production-ring").is_some());
    }

    #[gpui::test]
    fn a_machine_that_recovers_redraws_the_chip_without_its_state_word(
        cx: &mut gpui::TestAppContext,
    ) {
        let (app_state, window) = status_bar_window(cx);
        app_state.update(window, |state, _| {
            state.pin_machine_link_state("m1", dbflux_app::machine_links::LinkState::Stopped);
        });
        connect_fake(&app_state, window, true, false);
        let calm = window
            .debug_bounds("dropdown-label-segment")
            .expect("segment")
            .size
            .width;

        app_state.update(window, |state, _| {
            state.pin_machine_link_state(
                "m1",
                dbflux_app::machine_links::LinkState::Connecting { attempt: 1 },
            );
        });
        window.run_until_parked();

        let back = window
            .debug_bounds("dropdown-label-segment")
            .expect("segment")
            .size
            .width;
        assert!(
            back < calm,
            "the state word leaves the chip when the machine recovers"
        );
    }

    #[gpui::test]
    fn the_cancelling_chip_appears_only_while_a_task_is_cancelling(cx: &mut gpui::TestAppContext) {
        let (app_state, window) = status_bar_window(cx);
        let task_id = app_state.update(window, |state, cx| {
            let request = dbflux_core::TaskRequest::new(TaskKind::Query, "select 1")
                .policy(dbflux_core::CancelPolicy::WorkerAcknowledged)
                .cancel_hook(std::sync::Arc::new(|| {
                    dbflux_core::CancelOutcome::Requested
                }));
            let task_id = state.start_task_handle(request).id();
            cx.emit(AppStateChanged);
            task_id
        });
        window.run_until_parked();

        assert!(window.debug_bounds("tasks-cancelling").is_none());
        assert!(window.debug_bounds("tasks-toggle").is_some());

        app_state.update(window, |state, cx| {
            state.tasks_mut().request_cancel(task_id);
            cx.emit(AppStateChanged);
        });
        window.run_until_parked();

        assert!(window.debug_bounds("tasks-cancelling").is_some());
        assert!(
            window.debug_bounds("tasks-toggle").is_none(),
            "the task is no longer counted as running"
        );
        assert_eq!(
            crate::ui::labels::tasks_cancelling_label(2),
            dbflux_i18n::t!("status_bar.tasks_cancelling", count = 2)
        );
    }

    /// The badge follows the snapshot: a request another process queued does
    /// not reach the status bar through a render, and does once the snapshot
    /// is refreshed.
    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn the_approvals_badge_reads_the_snapshot_not_the_store(cx: &mut gpui::TestAppContext) {
        let (app_state, window) = status_bar_window(cx);
        window.run_until_parked();
        assert!(window.debug_bounds("status-bar-approvals").is_none());

        window.update(|_, cx| {
            crate::ui::approvals_fixture::queue_from_another_process(&app_state, "update", cx)
        });
        app_state.update(window, |_, cx| cx.emit(AppStateChanged));
        window.run_until_parked();
        assert!(
            window.debug_bounds("status-bar-approvals").is_none(),
            "a render must not read the store"
        );

        app_state.update(window, |state, cx| {
            state.refresh_pending_approvals_snapshot();
            cx.emit(AppStateChanged);
        });
        window.run_until_parked();
        assert!(window.debug_bounds("status-bar-approvals").is_some());
    }

    /// A local request leaves the snapshot current, so the badge shows it on
    /// the next render with no explicit refresh.
    #[cfg(feature = "mcp")]
    #[gpui::test]
    fn a_local_request_shows_in_the_approvals_badge(cx: &mut gpui::TestAppContext) {
        let (app_state, window) = status_bar_window(cx);

        app_state.update(window, |state, cx| {
            state
                .request_mcp_execution(
                    "agent-a".to_string(),
                    "conn-a".to_string(),
                    "update".to_string(),
                    serde_json::from_value(serde_json::json!("write")).expect("write"),
                    serde_json::json!({ "table": "items" }),
                )
                .expect("queue a pending execution");
            cx.emit(AppStateChanged);
        });
        window.run_until_parked();

        assert!(window.debug_bounds("status-bar-approvals").is_some());
    }

    #[test]
    fn read_only_copy_selects_profile_label_for_profile_setting() {
        let (label, tooltip) =
            StatusBar::read_only_copy(dbflux_core::ReadOnlyReason::ProfileSetting);

        assert_eq!(
            label,
            gpui::SharedString::from(dbflux_i18n::t!("status_bar.read_only.profile.label"))
        );
        assert_eq!(
            tooltip,
            gpui::SharedString::from(dbflux_i18n::t!("status_bar.read_only.profile.tooltip"))
        );
    }

    #[test]
    fn read_only_copy_selects_server_label_for_server_enforced() {
        let (label, tooltip) =
            StatusBar::read_only_copy(dbflux_core::ReadOnlyReason::ServerEnforced);

        assert_eq!(
            label,
            gpui::SharedString::from(dbflux_i18n::t!("status_bar.read_only.server.label"))
        );
        assert_eq!(
            tooltip,
            gpui::SharedString::from(dbflux_i18n::t!("status_bar.read_only.server.tooltip"))
        );
    }

    #[test]
    fn read_only_copy_keys_resolve_and_differ_between_reasons_and_locales() {
        let keys = [
            "status_bar.read_only.profile.label",
            "status_bar.read_only.profile.tooltip",
            "status_bar.read_only.server.label",
            "status_bar.read_only.server.tooltip",
        ];

        for key in keys {
            for locale in ["en", "es"] {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(!value.is_empty(), "{key} resolved empty in {locale}");
                assert_ne!(value, key, "{key} resolved to its own key");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "{key} missing from {locale} catalog"
                );
            }
        }

        let profile_label_en = dbflux_i18n::t!("status_bar.read_only.profile.label", locale = "en");
        let server_label_en = dbflux_i18n::t!("status_bar.read_only.server.label", locale = "en");
        assert_ne!(
            profile_label_en, server_label_en,
            "profile and server labels must be distinguishable"
        );
    }

    pub(in crate::ui::views) mod sync_item {
        use std::cell::Cell;
        use std::rc::Rc;
        use std::sync::Arc;

        use dbflux_app::sync::worker::{AccountInfo, KindInfo, Status, SyncEvent, SyncState};
        use dbflux_storage::SyncCollection;
        use dbflux_storage::bootstrap::StorageRuntime;
        use dbflux_sync_client::{KeyRef, Keyring, KeyringError};
        use dbflux_ui_base::sync::{DeviceId, KindState, SyncHandle};
        use gpui::{AppContext as _, Entity, Modifiers, TestAppContext, VisualTestContext};
        use zeroize::Zeroizing;

        use crate::app::AppStateEntity;
        use crate::ui::document::TabManager;
        use crate::ui::views::status_bar::{OpenSyncRequested, StatusBar};

        /// Never the keyring of the system. Without an account nothing asks it.
        pub(in crate::ui::views) struct NoKeyring;

        impl Keyring for NoKeyring {
            fn store(&self, _key: &KeyRef, _secret: &str) -> Result<(), KeyringError> {
                Err(KeyringError::Unavailable)
            }

            fn load(&self, _key: &KeyRef) -> Result<Zeroizing<String>, KeyringError> {
                Err(KeyringError::Unavailable)
            }

            fn delete(&self, _key: &KeyRef) -> Result<(), KeyringError> {
                Err(KeyringError::Unavailable)
            }
        }

        fn open(
            cx: &mut TestAppContext,
        ) -> (Entity<SyncHandle>, Rc<Cell<usize>>, &mut VisualTestContext) {
            cx.executor().allow_parking();
            cx.update(gpui_component::init);
            cx.update(dbflux_components::theme::init);
            let app_state = cx.update(|cx| {
                cx.new(|_| {
                    let runtime = StorageRuntime::in_memory().expect("in-memory storage");
                    AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
                })
            });
            let sync = cx.update(|cx| {
                dbflux_ui_base::sync::test_support::install(&app_state, Arc::new(NoKeyring), cx)
            });
            let opened = Rc::new(Cell::new(0));
            let (_, window) = cx.add_window_view({
                let opened = opened.clone();
                move |window, cx| {
                    let tabs = cx.new(|_| TabManager::new());
                    let bar = cx.new(|cx| StatusBar::new(app_state.clone(), tabs, window, cx));
                    cx.subscribe(&bar, move |_, _, _: &OpenSyncRequested, _| {
                        opened.set(opened.get() + 1);
                    })
                    .detach();
                    gpui_component::Root::new(bar, window, cx)
                }
            });
            window.run_until_parked();

            (sync, opened, window)
        }

        fn tell(sync: &Entity<SyncHandle>, window: &mut VisualTestContext, state: SyncState) {
            window
                .update(|_, cx| sync.update(cx, |sync, cx| sync.tell(SyncEvent::State(state), cx)));
            window.run_until_parked();
        }

        #[gpui::test]
        fn there_is_an_item_only_with_an_account_and_a_click_asks_for_the_section(
            cx: &mut TestAppContext,
        ) {
            let (sync, opened, window) = open(cx);
            let off = SyncState {
                status: Status::Off,
                ..SyncState::default()
            };
            tell(&sync, window, off.clone());
            assert!(window.debug_bounds("status-bar-sync").is_none());

            tell(
                &sync,
                window,
                SyncState {
                    status: Status::UpToDate,
                    account: Some(AccountInfo {
                        server: "https://sync.example.com".to_owned(),
                        device: DeviceId::new(uuid::Uuid::from_bytes([1; 16])),
                    }),
                    ..SyncState::default()
                },
            );
            let item = window.debug_bounds("status-bar-sync").expect("the item");
            window.simulate_click(item.center(), Modifiers::default());
            window.run_until_parked();
            assert_eq!(opened.get(), 1);

            tell(&sync, window, off);
            assert!(window.debug_bounds("status-bar-sync").is_none());
        }

        #[gpui::test]
        fn a_kind_the_person_ticked_is_not_synced_until_it_starts(cx: &mut TestAppContext) {
            let (sync, _opened, window) = open(cx);
            tell(
                &sync,
                window,
                SyncState {
                    status: Status::UpToDate,
                    account: Some(AccountInfo {
                        server: "https://sync.example.com".to_owned(),
                        device: DeviceId::new(uuid::Uuid::from_bytes([1; 16])),
                    }),
                    kinds: vec![KindInfo {
                        kind: SyncCollection::Snippet,
                        items: 1,
                        state: KindState::Off,
                        waiting: false,
                    }],
                    ..SyncState::default()
                },
            );
            let capture = dbflux_ui_base::keyboard_coverage::FrameCapture::observe(window);
            window.update(|_, cx| {
                sync.update(cx, |sync, cx| {
                    sync.ask_first_sync(Some(SyncCollection::Snippet), cx)
                })
            });
            window.update(|window, _| window.refresh());
            window.run_until_parked();

            let frame = capture.frame(window);
            let shown = frame
                .nodes()
                .find(|(_, node)| node.id() == "status-bar-sync")
                .map(|(_, node)| node.content_text().to_owned());
            assert_eq!(shown.as_deref(), Some("Syncing…"));
        }

        #[gpui::test]
        fn a_kind_that_waits_shows_the_item_that_asks_for_the_review(cx: &mut TestAppContext) {
            let (sync, opened, window) = open(cx);
            tell(
                &sync,
                window,
                SyncState {
                    status: Status::UpToDate,
                    account: Some(AccountInfo {
                        server: "https://sync.example.com".to_owned(),
                        device: DeviceId::new(uuid::Uuid::from_bytes([1; 16])),
                    }),
                    kinds: vec![KindInfo {
                        kind: SyncCollection::Snippet,
                        items: 0,
                        state: KindState::Off,
                        waiting: true,
                    }],
                    ..SyncState::default()
                },
            );
            let capture = dbflux_ui_base::keyboard_coverage::FrameCapture::observe(window);
            window.update(|window, _| window.refresh());
            window.run_until_parked();
            let frame = capture.frame(window);
            let shown = frame
                .nodes()
                .find(|(_, node)| node.id() == "status-bar-sync")
                .map(|(_, node)| node.content_text().to_owned());
            assert_eq!(shown.as_deref(), Some("Review sync"));

            let item = window.debug_bounds("status-bar-sync").expect("the item");
            window.simulate_click(item.center(), Modifiers::default());
            window.run_until_parked();
            assert_eq!(opened.get(), 1);
        }
    }
}
