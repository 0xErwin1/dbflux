//! Audit document module.

mod chart_view;
mod commands;
mod filters;
pub(crate) mod pane;
mod render;
mod source_adapter;
pub(crate) mod view;

pub(crate) use chart_view::{AuditChartState, AuditTimeline, AuditViewMode, TimelineBucket};
pub(crate) use filters::{AuditFilters, TimeRange, TimestampDisplayMode};
pub(crate) use source_adapter::AuditSourceAdapter;
pub(crate) use view::LogStreamView;

use std::collections::{HashMap, HashSet};

use dbflux_app::keymap::{Command, ContextId};
use dbflux_components::common::date::{from_naive_date, to_naive_date};
use dbflux_components::common::time_range::view::{TimeRangeChanged, TimeRangePanel};
use dbflux_components::components::filter_bar::{FilterBarItem, FilterBarMode, FilterBarState};
use dbflux_components::components::multi_select::{MultiSelect, MultiSelectChanged};
use dbflux_components::controls::{
    ButtonVariant, Dropdown, DropdownItem, DropdownSelectionChanged,
};
use dbflux_components::controls::{GpuiInput as Input, InputEvent, InputState};
use dbflux_components::icons::AppIcon;
use dbflux_core::{
    CollectionRef, EventQuery, EventRecord, EventStreamTarget, Pagination, RefreshPolicy,
    observability::{EventCategory, EventOutcome, EventSeverity},
};
use dbflux_storage::repositories::audit::{AuditEventDto, AuditQueryFilter, AuditRepository};
use dbflux_ui_base::SaveTargetOutcome;
use dbflux_ui_base::toast::{PendingToast, flush_pending_toast};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error_async};
use dbflux_ui_base::{AppStateEntity, AsyncUpdateResultExt};
use gpui::prelude::*;
use gpui::*;
use gpui_component::ActiveTheme;
use gpui_component::calendar::Date;
use gpui_component::date_picker::DatePickerState;
use gpui_component::input::{EditorState as GpuiEditorState, TextareaState};
use uuid::Uuid;

use dbflux_components::vim::{VimBinding, VimHost};

use super::handle::DocumentEvent;
use super::types::{DocumentIcon, DocumentId, DocumentKind, DocumentState};

// ── Context menu ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AuditContextMenuAction {
    CopyRowAsCsv,
    CopySummary,
    CopyJson,
    FilterByCorrelation,
    OpenApproval,
}

#[derive(Debug, Clone)]
struct AuditContextMenuState {
    /// Index into `AuditDocument::events` that the menu targets.
    row: usize,
    /// Index of the highlighted item in the menu (for keyboard nav).
    selected_index: usize,
    /// Screen position where the menu should appear.
    ///
    /// - Right-click: the actual mouse position from `event.position`.
    /// - Keyboard (m): approximated from `row * row_height`.
    position: Point<Pixels>,
}

/// Flat list of context menu items.  Separators carry `action: None`.
#[derive(Clone)]
struct AuditMenuItem {
    label: SharedString,
    action: Option<AuditContextMenuAction>,
    icon: Option<AppIcon>,
}

impl AuditMenuItem {
    fn item(label: impl Into<SharedString>, action: AuditContextMenuAction, icon: AppIcon) -> Self {
        Self {
            label: label.into(),
            action: Some(action),
            icon: Some(icon),
        }
    }

    fn separator() -> Self {
        Self {
            label: SharedString::default(),
            action: None,
            icon: None,
        }
    }

    fn is_separator(&self) -> bool {
        self.action.is_none()
    }
}

const DEFAULT_PAGE_SIZE: u32 = 100;

#[derive(Clone)]
enum AuditDocumentSource {
    Internal {
        adapter: AuditSourceAdapter,
    },
    ExternalEventStream {
        profile_id: Uuid,
        target: EventStreamTarget,
    },
}

#[derive(Clone, Copy)]
enum ToolbarSlot {
    Search,
    Time,
    CustomStart,
    CustomEnd,
    CustomApply,
    Timezone,
    Level,
    Category,
    Outcome,
    Refresh,
    RefreshPolicy,
    Clear,
}

struct LoadedEventPage {
    events: Vec<AuditEventDto>,
    total_events: u64,
}

/// Audit event viewer document.
pub struct AuditDocument {
    app_state: Entity<AppStateEntity>,
    source: AuditDocumentSource,
    filters: AuditFilters,
    events: Vec<AuditEventDto>,
    total_events: u64,
    expanded_event_ids: HashSet<i64>,
    external_message_inputs: HashMap<i64, Entity<TextareaState>>,
    external_details_inputs: HashMap<i64, Entity<GpuiEditorState>>,
    /// Vim motions in the external details editors, by input.
    external_details_vims: HashMap<EntityId, VimBinding>,
    pagination: Pagination,
    status_message: Option<String>,
    is_loading: bool,
    id: DocumentId,
    title: String,
    pending_initial_load: bool,
    pending_toast: Option<PendingToast>,
    export_menu_open: bool,
    /// Highlighted format of the open export menu, for the keyboard.
    export_menu_selected: usize,
    search_input: Entity<InputState>,
    /// Owns the time-range dropdown, date picker, and hour/minute dropdowns.
    /// The audit document reads sub-entities from it for rendering and
    /// subscribes to `TimeRangeChanged` for filter updates.
    time_range_panel: Entity<TimeRangePanel>,
    // Entity handles extracted from `time_range_panel` at construction.
    // Kept here so rendering and `FilterBarItem` wiring can access them
    // without needing `cx` on every render path.
    custom_date_range_picker: Entity<DatePickerState>,
    custom_start_hour_dropdown: Entity<Dropdown>,
    custom_start_minute_dropdown: Entity<Dropdown>,
    custom_end_hour_dropdown: Entity<Dropdown>,
    custom_end_minute_dropdown: Entity<Dropdown>,
    dropdown_time_range: Entity<Dropdown>,
    dropdown_timestamp_mode: Entity<Dropdown>,
    selected_time_range: Option<TimeRange>,
    timestamp_mode: TimestampDisplayMode,
    multi_select_level: Entity<MultiSelect>,
    multi_select_category: Entity<MultiSelect>,
    multi_select_outcome: Entity<MultiSelect>,
    refresh_policy: RefreshPolicy,
    refresh_dropdown: Entity<Dropdown>,
    load_request_id: u64,
    _refresh_timer: Option<Task<()>>,
    _subscriptions: Vec<Subscription>,

    suppress_load: bool,

    // ── Chart view-mode ──────────────────────────────────────────────────
    /// Current view mode: Table (default) or Chart.
    pub view_mode: AuditViewMode,
    /// Chart-specific state. Only used when `view_mode == Chart`.
    pub chart: AuditChartState,
    /// Group-by selector shown in the toolbar when in Chart mode.
    dropdown_chart_group_by: Entity<Dropdown>,
    /// Event and error counts behind the timeline strip.
    timeline: AuditTimeline,
    /// Bar indices spanned by a drag over the timeline (anchor, current).
    timeline_drag: Option<(usize, usize)>,

    // ── Keyboard navigation state ─────────────────────────────────────────
    focus_handle: FocusHandle,
    /// Currently highlighted row (0-based index into `events`).
    selected_row: Option<usize>,
    /// Open context menu, if any.
    context_menu: Option<AuditContextMenuState>,
    /// Toolbar focus-ring navigation (search input is item 0).
    filter_bar: FilterBarState,
    /// Absolute position of the document panel's top-left corner in window
    /// coordinates. Updated each frame via a canvas element, identical to
    /// `DataGridPanel::panel_origin`. Used to convert `event.position`
    /// (window-absolute) to panel-local coordinates for context menu placement.
    panel_origin: Point<Pixels>,
    /// Whether this document or any of its children currently hold GPUI focus.
    /// Updated in `Render` before rows are rendered, so row highlights are
    /// suppressed when focus moves to the sidebar or another panel.
    has_focus: bool,
}

impl AuditDocument {
    /// Creates a new audit document backed by the given audit repository.
    ///
    /// The caller is responsible for opening the `AuditRepository` (via
    /// `StorageRuntime::audit()`) and routing any storage error through
    /// `report_error` before calling this constructor.
    pub fn new(
        audit_repo: AuditRepository,
        app_state: Entity<AppStateEntity>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        Self::new_with_source(
            app_state,
            AuditDocumentSource::Internal {
                adapter: AuditSourceAdapter::new(audit_repo),
            },
            dbflux_i18n::t!("document.audit.title"),
            dbflux_i18n::t!("document.audit.filter.placeholder.search_events"),
            window,
            cx,
        )
    }

    pub fn new_for_event_stream(
        profile_id: Uuid,
        target: EventStreamTarget,
        title: String,
        app_state: Entity<AppStateEntity>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        Self::new_with_source(
            app_state,
            AuditDocumentSource::ExternalEventStream { profile_id, target },
            title,
            dbflux_i18n::t!("document.audit.filter.placeholder.filter_events"),
            window,
            cx,
        )
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn new_with_source(
        app_state: Entity<AppStateEntity>,
        source: AuditDocumentSource,
        title: String,
        search_placeholder: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let focus_handle = cx.focus_handle();

        let search_input = cx.new(|cx| InputState::new(window, cx).placeholder(search_placeholder));

        let initial_time_range = Self::initial_time_range(&source);
        let time_range_placeholder =
            if matches!(source, AuditDocumentSource::ExternalEventStream { .. }) {
                dbflux_i18n::t!("document.audit.filter.placeholder.all_time")
            } else {
                dbflux_i18n::t!("document.audit.filter.placeholder.last_12_hours")
            };

        // Construct the reusable time-range panel.  Sub-entities are extracted
        // below so rendering and FilterBarItem wiring can reference them
        // without going through cx on every access.
        let time_range_panel = cx
            .new(|cx| TimeRangePanel::new(time_range_placeholder, initial_time_range, window, cx));

        let (
            custom_date_range_picker,
            custom_start_hour_dropdown,
            custom_start_minute_dropdown,
            custom_end_hour_dropdown,
            custom_end_minute_dropdown,
            dropdown_time_range,
        ) = {
            let panel = time_range_panel.read(cx);
            (
                panel.custom_date_range_picker.clone(),
                panel.custom_start_hour_dropdown.clone(),
                panel.custom_start_minute_dropdown.clone(),
                panel.custom_end_hour_dropdown.clone(),
                panel.custom_end_minute_dropdown.clone(),
                panel.dropdown_time_range.clone(),
            )
        };

        let dropdown_timestamp_mode = cx.new(|_cx| {
            Dropdown::new("audit-timestamp-mode")
                .placeholder(dbflux_i18n::t!("document.audit.filter.placeholder.local"))
                .items(Self::timestamp_mode_items())
                .selected_index(Some(0))
                .leading_icon(AppIcon::Globe)
        });

        let multi_select_level = cx.new(|cx| {
            let items: Vec<DropdownItem> = Self::level_items();
            let mut ms = MultiSelect::new("audit-level")
                .placeholder(dbflux_i18n::t!("document.audit.detail.level"))
                .summary(dbflux_i18n::t!("document.audit.detail.level"))
                .leading_icon(AppIcon::ListFilter);
            ms.set_items(items, cx);
            ms
        });

        let multi_select_category = cx.new(|cx| {
            let items: Vec<DropdownItem> = Self::category_items();
            let mut ms = MultiSelect::new("audit-category")
                .placeholder(dbflux_i18n::t!("document.audit.detail.category"))
                .summary(dbflux_i18n::t!("document.audit.detail.category"));
            ms.set_items(items, cx);
            ms
        });

        let multi_select_outcome = cx.new(|cx| {
            let items: Vec<DropdownItem> = Self::outcome_items();
            let mut ms = MultiSelect::new("audit-outcome")
                .placeholder(dbflux_i18n::t!("document.audit.detail.outcome"))
                .summary(dbflux_i18n::t!("document.audit.detail.outcome"));
            ms.set_items(items, cx);
            ms
        });

        let search_sub = cx.subscribe(&search_input, |this, _, event: &InputEvent, cx| {
            match event {
                InputEvent::PressEnter {
                    secondary: false, ..
                } => {
                    this.handle_search_submit(cx);
                }
                // When the input loses focus (e.g. user presses Escape inside the input),
                // transition the filter bar from Editing back to Navigating so the focus
                // ring stays visible and the user can press Escape again to exit the toolbar.
                InputEvent::Blur => {
                    this.filter_bar.exit_editing();
                    cx.notify();
                }
                _ => {}
            }
        });

        // Single subscription replaces the six individual time-range
        // subscriptions (date picker, four hour/minute dropdowns, preset
        // dropdown).  The panel emits TimeRangeChanged only when the
        // effective window actually changes (preset or custom apply).
        let time_range_sub = cx.subscribe(
            &time_range_panel,
            |this, panel, event: &TimeRangeChanged, cx| {
                let selected = panel.read(cx).selected_time_range;
                this.selected_time_range = selected;
                this.status_message = None;
                this.refresh_filter_bar_items();

                this.filters.start_ms = event.start_ms;
                this.filters.end_ms = event.end_ms;
                this.reset_pagination();
                this.load_events(cx);

                if matches!(this.view_mode, AuditViewMode::Chart) {
                    this.trigger_chart_aggregate(cx);
                }
            },
        );

        let timestamp_mode_sub = cx.subscribe(
            &dropdown_timestamp_mode,
            |this, _, event: &DropdownSelectionChanged, cx| {
                if let Some(mode) = Self::timestamp_mode_for_index(event.index) {
                    this.timestamp_mode = mode;
                    cx.notify();
                }
            },
        );

        let level_sub = cx.subscribe(
            &multi_select_level,
            |this, entity, _event: &MultiSelectChanged, cx| {
                if this.suppress_load {
                    return;
                }

                let levels: Vec<EventSeverity> = entity
                    .read(cx)
                    .selected_values()
                    .iter()
                    .filter_map(|v| EventSeverity::from_str_repr(v.as_ref()))
                    .collect();

                if levels.is_empty() {
                    this.filters.levels = None;
                    this.filters.level = None;
                } else {
                    this.filters.levels = Some(levels);
                    this.filters.level = None;
                }

                this.reset_pagination();
                this.load_events(cx);

                if matches!(this.view_mode, AuditViewMode::Chart) {
                    this.trigger_chart_aggregate(cx);
                }
            },
        );

        let category_sub = cx.subscribe(
            &multi_select_category,
            |this, entity, _event: &MultiSelectChanged, cx| {
                if this.suppress_load {
                    return;
                }

                let categories: Vec<EventCategory> = entity
                    .read(cx)
                    .selected_values()
                    .iter()
                    .filter_map(|v| Self::category_for_value(v.as_ref()))
                    .collect();

                if categories.is_empty() {
                    this.filters.categories = None;
                    this.filters.category = None;
                } else {
                    this.filters.categories = Some(categories);
                    this.filters.category = None;
                }

                this.reset_pagination();
                this.load_events(cx);

                if matches!(this.view_mode, AuditViewMode::Chart) {
                    this.trigger_chart_aggregate(cx);
                }
            },
        );

        let outcome_sub = cx.subscribe(
            &multi_select_outcome,
            |this, _entity, event: &MultiSelectChanged, cx| {
                if this.suppress_load {
                    return;
                }

                let outcomes: Vec<EventOutcome> = event
                    .selected_values
                    .iter()
                    .filter_map(|v| EventOutcome::from_str_repr(v.as_ref()))
                    .collect();

                if outcomes.is_empty() {
                    this.filters.outcomes = None;
                    this.filters.outcome = None;
                } else {
                    this.filters.outcomes = Some(outcomes);
                    this.filters.outcome = None;
                }

                this.reset_pagination();
                this.load_events(cx);

                if matches!(this.view_mode, AuditViewMode::Chart) {
                    this.trigger_chart_aggregate(cx);
                }
            },
        );

        // Refresh policy dropdown — identical construction to DataGridPanel.
        let refresh_dropdown = cx.new(|_cx| {
            let items = RefreshPolicy::ALL
                .iter()
                .map(|policy| DropdownItem::new(crate::labels::refresh_policy_label(*policy)))
                .collect();

            Dropdown::new("audit-auto-refresh")
                .items(items)
                .selected_index(Some(RefreshPolicy::Manual.index()))
                .chevron_trigger(ButtonVariant::Primary)
        });

        let refresh_dropdown_sub = cx.subscribe(
            &refresh_dropdown,
            |this, _, event: &DropdownSelectionChanged, cx| {
                let policy = RefreshPolicy::from_index(event.index);
                this.set_refresh_policy(policy, cx);
            },
        );

        let selected_time_range = initial_time_range.and_then(Self::time_range_for_index);
        let filter_bar = FilterBarState::new(Self::toolbar_items_for_state(
            &source,
            selected_time_range,
            &search_input,
            &dropdown_timestamp_mode,
            &custom_date_range_picker,
            &custom_start_hour_dropdown,
            &custom_start_minute_dropdown,
            &custom_end_hour_dropdown,
            &custom_end_minute_dropdown,
            &refresh_dropdown,
        ));

        let filters = Self::default_filters_for_source(&source);

        // Chart group-by dropdown — visible only when in Chart mode.
        let dropdown_chart_group_by = cx.new(|_cx| {
            Dropdown::new("audit-chart-group-by")
                .items(vec![
                    DropdownItem::new(dbflux_i18n::t!("document.audit.detail.category")),
                    DropdownItem::new(dbflux_i18n::t!("document.audit.detail.outcome")),
                    DropdownItem::new(dbflux_i18n::t!("document.audit.detail.level")),
                ])
                .selected_index(Some(0))
                .toolbar_style(true)
        });

        let chart_group_by_sub = cx.subscribe(
            &dropdown_chart_group_by,
            |this, _, event: &DropdownSelectionChanged, cx| {
                use dbflux_components::chart::AuditGroupBy;
                let group_by = match event.index {
                    0 => AuditGroupBy::Category,
                    1 => AuditGroupBy::Outcome,
                    2 => AuditGroupBy::Level,
                    _ => AuditGroupBy::Category,
                };
                this.chart.group_by = group_by;
                // Reset binding seeded flag so the new group-by gets a fresh
                // BindingSpec seed after the next aggregate result arrives.
                this.chart.binding_seeded = false;
                if matches!(this.view_mode, AuditViewMode::Chart) {
                    this.trigger_chart_aggregate(cx);
                }
            },
        );

        Self {
            app_state,
            source,
            filters,
            events: Vec::new(),
            total_events: 0,
            expanded_event_ids: HashSet::new(),
            external_message_inputs: HashMap::new(),
            external_details_inputs: HashMap::new(),
            external_details_vims: HashMap::new(),
            pagination: Pagination::Offset {
                limit: DEFAULT_PAGE_SIZE,
                offset: 0,
            },
            status_message: None,
            is_loading: false,
            id: DocumentId::new(),
            title,
            pending_initial_load: true,
            pending_toast: None,
            export_menu_open: false,
            export_menu_selected: 0,
            search_input,
            time_range_panel,
            custom_date_range_picker,
            custom_start_hour_dropdown,
            custom_start_minute_dropdown,
            custom_end_hour_dropdown,
            custom_end_minute_dropdown,
            dropdown_time_range,
            dropdown_timestamp_mode,
            selected_time_range,
            timestamp_mode: TimestampDisplayMode::Local,
            multi_select_level,
            multi_select_category,
            multi_select_outcome,
            refresh_policy: RefreshPolicy::Manual,
            refresh_dropdown,
            load_request_id: 0,
            _refresh_timer: None,
            _subscriptions: vec![
                search_sub,
                time_range_sub,
                timestamp_mode_sub,
                level_sub,
                category_sub,
                outcome_sub,
                refresh_dropdown_sub,
                chart_group_by_sub,
            ],
            suppress_load: false,
            view_mode: AuditViewMode::Table,
            chart: AuditChartState::new(cx),
            dropdown_chart_group_by,
            timeline: AuditTimeline::default(),
            timeline_drag: None,
            focus_handle,
            selected_row: None,
            context_menu: None,
            filter_bar,
            panel_origin: Point::default(),
            has_focus: false,
        }
    }

    pub fn matches_event_stream(&self, profile_id: Uuid, target: &EventStreamTarget) -> bool {
        match &self.source {
            AuditDocumentSource::ExternalEventStream {
                profile_id: doc_profile_id,
                target: doc_target,
            } => *doc_profile_id == profile_id && doc_target == target,
            AuditDocumentSource::Internal { .. } => false,
        }
    }

    fn is_external_event_stream(&self) -> bool {
        matches!(self.source, AuditDocumentSource::ExternalEventStream { .. })
    }

    /// Returns `true` when this document is backed by the built-in audit
    /// store (as opposed to an external event stream). Used for deduplication:
    /// only one internal audit viewer may be open at a time.
    pub fn is_internal(&self) -> bool {
        matches!(self.source, AuditDocumentSource::Internal { .. })
    }

    #[allow(clippy::too_many_arguments)]
    fn toolbar_items_for_state(
        source: &AuditDocumentSource,
        selected_time_range: Option<TimeRange>,
        search_input: &Entity<InputState>,
        dropdown_timestamp_mode: &Entity<Dropdown>,
        custom_date_range_picker: &Entity<DatePickerState>,
        custom_start_hour_dropdown: &Entity<Dropdown>,
        custom_start_minute_dropdown: &Entity<Dropdown>,
        custom_end_hour_dropdown: &Entity<Dropdown>,
        custom_end_minute_dropdown: &Entity<Dropdown>,
        refresh_dropdown: &Entity<Dropdown>,
    ) -> Vec<FilterBarItem> {
        let mut toolbar_items = vec![
            FilterBarItem::input(
                dbflux_i18n::t!("document.audit.filter.bar.search"),
                search_input.clone(),
            ),
            FilterBarItem::button(dbflux_i18n::t!("document.audit.filter.bar.time")),
            FilterBarItem::dropdown(
                dbflux_i18n::t!("document.audit.filter.bar.timezone"),
                dropdown_timestamp_mode.clone(),
            ),
        ];

        if selected_time_range == Some(TimeRange::Custom) {
            toolbar_items.extend([
                FilterBarItem::date_picker(
                    dbflux_i18n::t!("document.audit.filter.bar.range"),
                    custom_date_range_picker.clone(),
                ),
                FilterBarItem::dropdown(
                    dbflux_i18n::t!("document.audit.filter.bar.start_hour"),
                    custom_start_hour_dropdown.clone(),
                ),
                FilterBarItem::dropdown(
                    dbflux_i18n::t!("document.audit.filter.bar.start_minute"),
                    custom_start_minute_dropdown.clone(),
                ),
                FilterBarItem::dropdown(
                    dbflux_i18n::t!("document.audit.filter.bar.end_hour"),
                    custom_end_hour_dropdown.clone(),
                ),
                FilterBarItem::dropdown(
                    dbflux_i18n::t!("document.audit.filter.bar.end_minute"),
                    custom_end_minute_dropdown.clone(),
                ),
                FilterBarItem::button(dbflux_i18n::t!("document.audit.filter.apply")),
            ]);
        }

        if matches!(source, AuditDocumentSource::Internal { .. }) {
            toolbar_items.extend([
                FilterBarItem::button(dbflux_i18n::t!("document.audit.detail.level")),
                FilterBarItem::button(dbflux_i18n::t!("document.audit.detail.category")),
                FilterBarItem::button(dbflux_i18n::t!("document.audit.detail.outcome")),
            ]);
        }

        toolbar_items.extend([
            FilterBarItem::button_with_icon(
                dbflux_i18n::t!("composites.refresh_split_button.label"),
                AppIcon::RefreshCcw,
            ),
            FilterBarItem::dropdown(
                dbflux_i18n::t!("document.audit.filter.bar.auto_refresh"),
                refresh_dropdown.clone(),
            ),
            FilterBarItem::button(dbflux_i18n::t!("document.audit.filter.clear")),
        ]);

        toolbar_items
    }

    fn refresh_filter_bar_items(&mut self) {
        self.filter_bar.set_items(Self::toolbar_items_for_state(
            &self.source,
            self.selected_time_range,
            &self.search_input,
            &self.dropdown_timestamp_mode,
            &self.custom_date_range_picker,
            &self.custom_start_hour_dropdown,
            &self.custom_start_minute_dropdown,
            &self.custom_end_hour_dropdown,
            &self.custom_end_minute_dropdown,
            &self.refresh_dropdown,
        ));
    }

    fn toolbar_index(&self, slot: ToolbarSlot) -> Option<usize> {
        let custom_offset = if self.selected_time_range == Some(TimeRange::Custom) {
            6
        } else {
            0
        };

        match (&self.source, slot) {
            (_, ToolbarSlot::Search) => Some(0),
            (_, ToolbarSlot::Time) => Some(1),
            (_, ToolbarSlot::Timezone) => Some(2),
            (_, ToolbarSlot::CustomStart) if custom_offset > 0 => Some(3),
            (_, ToolbarSlot::CustomEnd) if custom_offset > 0 => Some(6),
            (_, ToolbarSlot::CustomApply) if custom_offset > 0 => Some(8),
            (AuditDocumentSource::Internal { .. }, ToolbarSlot::Level) => Some(3 + custom_offset),
            (AuditDocumentSource::Internal { .. }, ToolbarSlot::Category) => {
                Some(4 + custom_offset)
            }
            (AuditDocumentSource::Internal { .. }, ToolbarSlot::Outcome) => Some(5 + custom_offset),
            (AuditDocumentSource::Internal { .. }, ToolbarSlot::Refresh) => Some(6 + custom_offset),
            (AuditDocumentSource::Internal { .. }, ToolbarSlot::RefreshPolicy) => {
                Some(7 + custom_offset)
            }
            (AuditDocumentSource::Internal { .. }, ToolbarSlot::Clear) => Some(8 + custom_offset),
            (AuditDocumentSource::ExternalEventStream { .. }, ToolbarSlot::Refresh) => {
                Some(3 + custom_offset)
            }
            (AuditDocumentSource::ExternalEventStream { .. }, ToolbarSlot::RefreshPolicy) => {
                Some(4 + custom_offset)
            }
            (AuditDocumentSource::ExternalEventStream { .. }, ToolbarSlot::Clear) => {
                Some(5 + custom_offset)
            }
            _ => None,
        }
    }

    fn slot_has_ring(&self, slot: ToolbarSlot) -> bool {
        if self.filter_bar.mode() != FilterBarMode::Navigating {
            return false;
        }

        let focused_index = self.filter_bar.focused_index();

        if self.selected_time_range == Some(TimeRange::Custom) {
            match slot {
                ToolbarSlot::CustomStart => return (3..=5).contains(&focused_index),
                ToolbarSlot::CustomEnd => return (6..=7).contains(&focused_index),
                _ => {}
            }
        }

        self.filter_bar.mode() == FilterBarMode::Navigating
            && self.toolbar_index(slot) == Some(focused_index)
    }

    pub fn set_category_filter(&mut self, category: Option<EventCategory>, cx: &mut Context<Self>) {
        match category {
            Some(cat) => {
                let value = cat.as_str().to_string();
                self.multi_select_category.update(cx, |ms, cx| {
                    ms.set_selected_values(&[value], cx);
                });
                self.filters.categories = Some(vec![cat]);
                self.filters.category = None;
            }
            None => {
                self.suppress_load = true;
                self.multi_select_category
                    .update(cx, |ms, cx| ms.clear_selection(cx));
                self.suppress_load = false;
                self.filters.categories = None;
                self.filters.category = None;
            }
        }

        self.reset_pagination();
        self.load_events(cx);
    }

    pub fn category_filter(&self) -> Option<EventCategory> {
        self.filters
            .categories
            .as_ref()
            .and_then(|cats| cats.first().copied())
    }

    fn set_refresh_policy(&mut self, policy: RefreshPolicy, cx: &mut Context<Self>) {
        if self.refresh_policy == policy {
            return;
        }
        self.refresh_policy = policy;
        self.update_refresh_timer(cx);
        cx.notify();
    }

    fn update_refresh_timer(&mut self, cx: &mut Context<Self>) {
        // Drop existing timer.
        self._refresh_timer = None;

        let Some(duration) = self.refresh_policy.duration() else {
            return;
        };

        self._refresh_timer = Some(cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(duration).await;

                cx.update(|cx| {
                    let Some(entity) = this.upgrade() else {
                        return;
                    };
                    entity.update(cx, |doc, cx| {
                        if !doc.refresh_policy.is_auto() || doc.is_loading {
                            return;
                        }
                        doc.load_events(cx);

                        if matches!(doc.view_mode, AuditViewMode::Chart) {
                            doc.trigger_chart_aggregate(cx);
                        }
                    });
                });
            }
        }));
    }

    fn initial_time_range(source: &AuditDocumentSource) -> Option<usize> {
        match source {
            AuditDocumentSource::ExternalEventStream { .. } => None,
            // Index 3 = Last24Hours in the new preset mapping.
            AuditDocumentSource::Internal { .. } => Some(3),
        }
    }

    fn default_filters_for_source(source: &AuditDocumentSource) -> AuditFilters {
        let mut filters = AuditFilters::default();

        if !matches!(source, AuditDocumentSource::ExternalEventStream { .. }) {
            let (start_ms, end_ms) = TimeRange::Last24Hours.to_filter_values();
            filters.start_ms = start_ms;
            filters.end_ms = end_ms;
        }

        filters
    }

    fn source_loading_label(&self) -> String {
        if self.is_external_event_stream() {
            dbflux_i18n::t!("document.audit.source.loading.external")
        } else {
            dbflux_i18n::t!("document.audit.source.loading.internal")
        }
    }

    fn source_error_heading(&self) -> String {
        if self.is_external_event_stream() {
            dbflux_i18n::t!("document.audit.source.error_heading.external")
        } else {
            dbflux_i18n::t!("document.audit.source.error_heading.internal")
        }
    }

    fn source_empty_label(&self) -> String {
        if self.is_external_event_stream() {
            dbflux_i18n::t!("document.audit.source.empty.external")
        } else {
            dbflux_i18n::t!("document.audit.source.empty.internal")
        }
    }

    fn source_row_label(&self) -> String {
        if self.is_external_event_stream() {
            dbflux_i18n::t!("document.audit.row.unit.events")
        } else {
            dbflux_i18n::t!("document.audit.row.unit.rows")
        }
    }

    fn external_page_to_loaded(page: dbflux_core::EventPage) -> LoadedEventPage {
        let events = page
            .events
            .into_iter()
            .map(Self::audit_event_from_record)
            .collect::<Vec<_>>();
        let total_events = page
            .total
            .map(|value| value as u64)
            .unwrap_or_else(|| page.offset as u64 + events.len() as u64 + u64::from(page.has_more));

        LoadedEventPage {
            events,
            total_events,
        }
    }

    fn audit_event_from_record(record: EventRecord) -> AuditEventDto {
        AuditEventDto {
            id: record.id.unwrap_or_default(),
            actor_id: record.actor_id.unwrap_or_default(),
            tool_id: record.action.clone(),
            decision: String::new(),
            reason: None,
            profile_id: None,
            classification: None,
            duration_ms: record.duration_ms,
            created_at: record.ts_ms.to_string(),
            created_at_epoch_ms: record.ts_ms,
            level: Some(record.level.as_str().to_string()),
            category: Some(record.category.as_str().to_string()),
            action: Some(record.action),
            outcome: Some(record.outcome.as_str().to_string()),
            actor_type: Some(record.actor_type.as_str().to_string()),
            source_id: Some(record.source_id.as_str().to_string()),
            summary: Some(record.summary),
            connection_id: record.connection_id,
            database_name: record.database_name,
            driver_id: record.driver_id,
            object_type: record.object_type,
            object_id: record.object_id,
            details_json: record.details_json,
            error_code: record.error_code,
            error_message: record.error_message,
            session_id: record.session_id,
            correlation_id: record.correlation_id,
        }
    }

    fn active_filter(&self, limit: Option<usize>, offset: Option<usize>) -> AuditQueryFilter {
        let level_str = self
            .filters
            .level
            .as_ref()
            .map(|level| level.as_str().to_string());
        let levels_str = self.filters.levels.as_ref().map(|levels| {
            levels
                .iter()
                .map(|level| level.as_str().to_string())
                .collect()
        });
        let category_str = self
            .filters
            .category
            .as_ref()
            .map(|category| category.as_str().to_string());
        let categories_str = self.filters.categories.as_ref().map(|categories| {
            categories
                .iter()
                .map(|category| category.as_str().to_string())
                .collect()
        });
        let source_str = self
            .filters
            .source
            .as_ref()
            .map(|source| source.as_str().to_string());

        AuditQueryFilter {
            id: None,
            actor_id: self.filters.actor.clone(),
            tool_id: None,
            decision: None,
            profile_id: None,
            classification: None,
            start_epoch_ms: self.filters.start_ms,
            end_epoch_ms: self.filters.end_ms,
            limit,
            offset,
            level: level_str,
            levels: levels_str,
            category: category_str,
            action: None,
            categories: categories_str,
            source_id: source_str,
            outcome: self
                .filters
                .outcome
                .as_ref()
                .map(|outcome| outcome.as_str().to_string()),
            outcomes: self.filters.outcomes.as_ref().map(|outcomes| {
                outcomes
                    .iter()
                    .map(|outcome| outcome.as_str().to_string())
                    .collect()
            }),
            connection_id: self.filters.connection_id.clone(),
            driver_id: self.filters.driver_id.clone(),
            actor_type: self
                .filters
                .actor_type
                .as_ref()
                .map(|actor_type| actor_type.as_str().to_string()),
            object_type: None,
            free_text: self.filters.free_text.clone(),
            correlation_id: self.filters.correlation_id.clone(),
            session_id: None,
        }
    }

    fn pagination_limit(&self) -> usize {
        self.pagination.limit() as usize
    }

    fn pagination_offset(&self) -> usize {
        self.pagination.offset() as usize
    }

    fn reset_pagination(&mut self) {
        self.pagination = self.pagination.reset_offset();
    }

    fn current_page_range(&self) -> Option<(u64, u64)> {
        if self.events.is_empty() || self.total_events == 0 {
            return None;
        }

        let start = self.pagination.offset() + 1;
        let end = self.pagination.offset() + self.events.len() as u64;
        Some((start, end))
    }

    fn total_pages(&self) -> Option<u64> {
        if self.total_events == 0 {
            return None;
        }

        Some(self.total_events.div_ceil(self.pagination.limit() as u64))
    }

    fn can_go_prev(&self) -> bool {
        !self.pagination.is_first_page()
    }

    fn can_go_next(&self) -> bool {
        self.pagination.offset() + (self.events.len() as u64) < self.total_events
    }

    #[expect(
        clippy::too_many_lines,
        reason = "legacy; split into helpers before extending"
    )]
    fn load_events(&mut self, cx: &mut Context<Self>) {
        self.load_request_id += 1;
        let request_id = self.load_request_id;
        self.is_loading = true;
        self.export_menu_open = false;
        self.status_message = Some(self.source_loading_label());
        cx.notify();

        self.trigger_timeline(cx);

        let page_filter = self.active_filter(
            Some(self.pagination_limit()),
            Some(self.pagination_offset()),
        );
        let count_filter = self.active_filter(None, None);

        let (task_id, task) = match &self.source {
            AuditDocumentSource::Internal { adapter } => {
                let adapter = adapter.clone();

                let task = cx.background_executor().spawn(async move {
                    let events = adapter.query_filter(&page_filter)?;
                    let total = adapter.count_filter(&count_filter)?;

                    Ok::<_, String>(LoadedEventPage {
                        events,
                        total_events: total,
                    })
                });

                (None, task)
            }
            AuditDocumentSource::ExternalEventStream { profile_id, target } => {
                // Resolve the connection before registering the background
                // task, so a missing connection never leaves a task running.
                let Some(connection) = self
                    .app_state
                    .read(cx)
                    .connections()
                    .get(profile_id)
                    .map(|connected| connected.connection.clone())
                else {
                    self.events.clear();
                    self.total_events = 0;
                    self.expanded_event_ids.clear();
                    self.is_loading = false;
                    self.status_message =
                        Some(crate::labels::audit_event_source_connection_not_found());
                    cx.notify();
                    return;
                };

                let task_id = self.app_state.update(cx, |state, _| {
                    let (task_id, _) = state.start_task_for_profile(
                        dbflux_core::TaskKind::Query,
                        crate::labels::audit_loading_event_stream_task_label(&self.title),
                        Some(*profile_id),
                    );
                    state.tasks_mut().mark_uncancellable(task_id);
                    task_id
                });

                let target = target.clone();
                let query = EventQuery {
                    from_ts_ms: self.filters.start_ms,
                    to_ts_ms: self.filters.end_ms,
                    free_text: self.filters.free_text.clone(),
                    limit: Some(self.pagination_limit()),
                    offset: Some(self.pagination_offset()),
                    ..EventQuery::default()
                };

                let task = cx.background_executor().spawn(async move {
                    let page = connection
                        .browse_event_stream(&target, &query)
                        .map_err(|error| format!("external event stream browse failed: {error}"))?;

                    Ok::<_, String>(Self::external_page_to_loaded(page))
                });

                (Some(task_id), task)
            }
        };

        // The background task ends with its own load, even when a newer load
        // has superseded it (a repeated refresh); only the page it returns is
        // dropped in that case.
        cx.spawn(async move |this, cx| match task.await {
            Ok(page) => {
                cx.update(|cx| {
                    this.update(cx, |doc, cx| {
                        if let Some(task_id) = task_id {
                            doc.app_state.update(cx, |state, _| {
                                state.complete_task(task_id);
                            });
                        }

                        if doc.load_request_id != request_id {
                            return;
                        }

                        let visible_ids: HashSet<i64> =
                            page.events.iter().map(|event| event.id).collect();

                        doc.events = page.events;
                        doc.total_events = page.total_events;
                        doc.is_loading = false;
                        doc.status_message = None;
                        doc.expanded_event_ids
                            .retain(|event_id| visible_ids.contains(event_id));
                        doc.retain_external_inline_inputs(&visible_ids);

                        cx.notify();
                    })
                })
                .log_if_dropped();
            }
            Err(error) => {
                cx.update(|cx| {
                    this.update(cx, |doc, cx| {
                        if let Some(task_id) = task_id {
                            let details = crate::labels::audit_events_load_failed(&error);
                            doc.app_state.update(cx, |state, _| {
                                state.fail_task_with_details(task_id, error.clone(), details);
                            });
                        }

                        if doc.load_request_id != request_id {
                            return;
                        }

                        doc.events.clear();
                        doc.total_events = 0;
                        doc.expanded_event_ids.clear();
                        doc.clear_external_inline_inputs();
                        doc.is_loading = false;
                        doc.status_message = Some(crate::labels::audit_events_load_failed(&error));

                        cx.notify();
                    })
                })
                .log_if_dropped();
            }
        })
        .detach();
    }

    fn handle_search_submit(&mut self, cx: &mut Context<Self>) {
        let search_text = self.search_input.read(cx).value().trim().to_string();
        self.filters.free_text = (!search_text.is_empty()).then_some(search_text);
        self.reset_pagination();
        self.load_events(cx);
    }

    fn custom_date_range(
        &self,
        cx: &App,
    ) -> Option<(
        dbflux_core::chrono::NaiveDate,
        dbflux_core::chrono::NaiveDate,
    )> {
        match self.custom_date_range_picker.read(cx).date() {
            Date::Range(Some(start), Some(end)) => {
                Some((to_naive_date(start)?, to_naive_date(end)?))
            }
            _ => None,
        }
    }

    fn selected_dropdown_number(dropdown: &Entity<Dropdown>, cx: &App) -> Option<u32> {
        dropdown.read(cx).selected_value()?.parse::<u32>().ok()
    }

    fn custom_time_parts(&self, cx: &App) -> Option<(u32, u32, u32, u32)> {
        Some((
            Self::selected_dropdown_number(&self.custom_start_hour_dropdown, cx)?,
            Self::selected_dropdown_number(&self.custom_start_minute_dropdown, cx)?,
            Self::selected_dropdown_number(&self.custom_end_hour_dropdown, cx)?,
            Self::selected_dropdown_number(&self.custom_end_minute_dropdown, cx)?,
        ))
    }

    fn can_apply_custom_time_range(&self, cx: &App) -> bool {
        self.custom_date_range(cx).is_some() && self.custom_time_parts(cx).is_some()
    }

    fn apply_custom_time_range(&mut self, cx: &mut Context<Self>) {
        // Sync the panel's timestamp_mode before delegating so the panel
        // validates using the same timezone the audit doc is displaying.
        let timestamp_mode = self.timestamp_mode;
        self.time_range_panel.update(cx, |panel, _cx| {
            panel.timestamp_mode = timestamp_mode;
        });

        match self
            .time_range_panel
            .update(cx, |panel, cx| panel.apply_custom_range(cx))
        {
            Ok((start_ms, end_ms)) => {
                self.filters.start_ms = Some(start_ms);
                self.filters.end_ms = Some(end_ms);
                self.selected_time_range = Some(TimeRange::Custom);
                self.status_message = None;
                self.reset_pagination();
                self.load_events(cx);
            }
            Err(error) => {
                self.status_message = Some(error.clone());
                self.pending_toast = Some(PendingToast {
                    message: error,
                    is_error: true,
                });
                cx.notify();
            }
        }
    }

    /// Selects the time preset at `index` of the `TimeRangePanel` list. A
    /// relative preset reloads through the panel's `TimeRangeChanged`;
    /// Custom reveals the date and time pickers and waits for Apply.
    fn select_time_preset(&mut self, index: usize, cx: &mut Context<Self>) {
        let Some(range) = Self::time_range_for_index(index) else {
            return;
        };

        self.selected_time_range = Some(range);
        self.refresh_filter_bar_items();
        self.time_range_panel
            .update(cx, |panel, cx| panel.select_preset(index, cx));
        cx.notify();
    }

    /// Moves the time preset one step along the list, wrapping after Custom:
    /// the keyboard activation of the time presets in the toolbar.
    fn cycle_time_preset(&mut self, cx: &mut Context<Self>) {
        let next = match self.selected_time_range {
            Some(range) => (crate::chrome::time_preset_index(range) + 1) % 6,
            None => 0,
        };

        self.select_time_preset(next, cx);
    }

    /// Zooms into the timeline bars `first..=last`: their window becomes a
    /// custom time range, shown in the custom pickers, and the list reloads.
    fn zoom_to_timeline_bars(
        &mut self,
        first: usize,
        last: usize,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let (first, last) = (first.min(last), first.max(last));

        let (Some(first_bucket), Some(last_bucket)) = (
            self.timeline.buckets.get(first),
            self.timeline.buckets.get(last),
        ) else {
            return;
        };

        let start_ms = first_bucket.start_ms;
        let end_ms = last_bucket.start_ms + self.timeline.bucket_ms;
        let Some((start_date, start_hour, start_minute)) =
            Self::date_hour_minute(start_ms, self.timestamp_mode)
        else {
            return;
        };
        let Some((end_date, end_hour, end_minute)) =
            Self::date_hour_minute(end_ms, self.timestamp_mode)
        else {
            return;
        };

        self.suppress_load = true;
        self.selected_time_range = Some(TimeRange::Custom);
        self.time_range_panel.update(cx, |panel, _cx| {
            panel.selected_time_range = Some(TimeRange::Custom);
        });
        self.dropdown_time_range.update(cx, |dropdown, cx| {
            dropdown.set_selected_index(
                Some(crate::chrome::time_preset_index(TimeRange::Custom)),
                cx,
            )
        });
        self.custom_date_range_picker.update(cx, |picker, cx| {
            picker.set_date(
                Date::Range(from_naive_date(start_date), from_naive_date(end_date)),
                window,
                cx,
            );
        });
        for (dropdown, value) in [
            (&self.custom_start_hour_dropdown, start_hour),
            (&self.custom_start_minute_dropdown, start_minute),
            (&self.custom_end_hour_dropdown, end_hour),
            (&self.custom_end_minute_dropdown, end_minute),
        ] {
            dropdown.update(cx, |dropdown, cx| {
                dropdown.set_selected_index(Some(value as usize), cx)
            });
        }
        self.suppress_load = false;
        self.refresh_filter_bar_items();

        self.filters.start_ms = Some(start_ms);
        self.filters.end_ms = Some(end_ms);
        self.reset_pagination();
        self.load_events(cx);

        if matches!(self.view_mode, AuditViewMode::Chart) {
            self.trigger_chart_aggregate(cx);
        }
    }

    /// Calendar date, hour and minute of `ms` in the display timezone.
    fn date_hour_minute(
        ms: i64,
        mode: TimestampDisplayMode,
    ) -> Option<(chrono::NaiveDate, u32, u32)> {
        use chrono::Timelike;

        let utc = chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)?;
        let naive = match mode {
            TimestampDisplayMode::Local => utc.with_timezone(&chrono::Local).naive_local(),
            TimestampDisplayMode::Utc => utc.naive_utc(),
        };

        Some((naive.date(), naive.hour(), naive.minute()))
    }

    /// Whether an event is an agent call parked for approval, which the
    /// detail offers to open in the approvals view.
    fn is_pending_approval(event: &AuditEventDto) -> bool {
        let pending = event
            .outcome
            .as_deref()
            .and_then(EventOutcome::from_str_repr)
            == Some(EventOutcome::Pending);
        let governed = matches!(
            event
                .category
                .as_deref()
                .and_then(EventCategory::from_str_repr),
            Some(EventCategory::Mcp | EventCategory::Governance)
        );

        pending && governed
    }

    pub fn clear_filters(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.filters = Self::default_filters_for_source(&self.source);
        self.reset_pagination();
        self.export_menu_open = false;

        self.suppress_load = true;
        let selected_time_range = Self::initial_time_range(&self.source);
        let selected_range_variant = selected_time_range.and_then(Self::time_range_for_index);
        self.selected_time_range = selected_range_variant;
        self.time_range_panel.update(cx, |panel, _cx| {
            panel.selected_time_range = selected_range_variant;
        });
        self.dropdown_time_range.update(cx, |dropdown, cx| {
            dropdown.set_selected_index(selected_time_range, cx)
        });
        self.refresh_filter_bar_items();
        self.multi_select_level
            .update(cx, |ms, cx| ms.clear_selection(cx));
        self.multi_select_category
            .update(cx, |ms, cx| ms.clear_selection(cx));
        self.multi_select_outcome
            .update(cx, |ms, cx| ms.clear_selection(cx));
        self.search_input
            .update(cx, |state, cx| state.set_value("", window, cx));
        self.custom_date_range_picker.update(cx, |picker, cx| {
            picker.set_date(Date::Range(None, None), window, cx);
        });
        self.custom_start_hour_dropdown
            .update(cx, |dropdown, cx| dropdown.set_selected_index(Some(0), cx));
        self.custom_start_minute_dropdown
            .update(cx, |dropdown, cx| dropdown.set_selected_index(Some(0), cx));
        self.custom_end_hour_dropdown
            .update(cx, |dropdown, cx| dropdown.set_selected_index(Some(23), cx));
        self.custom_end_minute_dropdown
            .update(cx, |dropdown, cx| dropdown.set_selected_index(Some(59), cx));
        self.suppress_load = false;

        self.load_events(cx);
    }

    fn toggle_event_expanded(&mut self, event_id: i64, cx: &mut Context<Self>) {
        if !self.expanded_event_ids.insert(event_id) {
            self.expanded_event_ids.remove(&event_id);
        }

        cx.notify();
    }

    fn retain_external_inline_inputs(&mut self, visible_ids: &HashSet<i64>) {
        Self::retain_event_input_cache(&mut self.external_message_inputs, visible_ids);
        Self::retain_event_input_cache(&mut self.external_details_inputs, visible_ids);
        self.retain_external_details_vims();
    }

    /// Drops the Vim bindings of details editors no longer cached.
    fn retain_external_details_vims(&mut self) {
        let live: HashSet<EntityId> = self
            .external_details_inputs
            .values()
            .map(|input| input.entity_id())
            .collect();

        self.external_details_vims
            .retain(|input, _| live.contains(input));
    }

    fn retain_event_input_cache<T>(cache: &mut HashMap<i64, T>, visible_ids: &HashSet<i64>) {
        cache.retain(|event_id, _| visible_ids.contains(event_id));
    }

    fn clear_external_inline_inputs(&mut self) {
        self.external_message_inputs.clear();
        self.external_details_inputs.clear();
        self.external_details_vims.clear();
    }

    fn go_to_prev_page(&mut self, cx: &mut Context<Self>) {
        let Some(prev) = self.pagination.prev_page() else {
            return;
        };

        self.pagination = prev;
        self.load_events(cx);
    }

    fn go_to_next_page(&mut self, cx: &mut Context<Self>) {
        if !self.can_go_next() {
            return;
        }

        self.pagination = self.pagination.next_page();
        self.load_events(cx);
    }

    fn toggle_export_menu(&mut self, cx: &mut Context<Self>) {
        self.export_menu_open = !self.export_menu_open;
        self.export_menu_selected = 0;
        cx.notify();
    }

    fn export_with_format(&mut self, format: &'static str, cx: &mut Context<Self>) {
        self.export_menu_open = false;
        self.do_export(format.to_string(), cx);
    }

    /// The export menu's formats, in the order it lists them.
    const EXPORT_FORMATS: [&'static str; 2] = ["csv", "json"];

    fn time_range_for_index(index: usize) -> Option<TimeRange> {
        match index {
            0 => Some(TimeRange::Last15min),
            1 => Some(TimeRange::LastHour),
            2 => Some(TimeRange::Last6Hours),
            3 => Some(TimeRange::Last24Hours),
            4 => Some(TimeRange::Last7Days),
            5 => Some(TimeRange::Custom),
            _ => None,
        }
    }

    fn timestamp_mode_items() -> Vec<DropdownItem> {
        vec![
            DropdownItem::new(dbflux_i18n::t!("document.audit.filter.timezone.local")),
            DropdownItem::new(dbflux_i18n::t!("document.audit.filter.timezone.utc")),
        ]
    }

    fn timestamp_mode_for_index(index: usize) -> Option<TimestampDisplayMode> {
        match index {
            0 => Some(TimestampDisplayMode::Local),
            1 => Some(TimestampDisplayMode::Utc),
            _ => None,
        }
    }

    fn level_items() -> Vec<DropdownItem> {
        [
            EventSeverity::Error,
            EventSeverity::Warn,
            EventSeverity::Info,
        ]
        .into_iter()
        .map(|level| {
            DropdownItem::with_value(crate::labels::audit_level_label(level), level.as_str())
        })
        .collect()
    }

    #[allow(dead_code)]
    fn level_for_index(index: usize) -> Option<EventSeverity> {
        match index {
            1 => Some(EventSeverity::Error),
            2 => Some(EventSeverity::Warn),
            3 => Some(EventSeverity::Info),
            _ => None,
        }
    }

    fn category_items() -> Vec<DropdownItem> {
        vec![
            DropdownItem::with_value(dbflux_i18n::t!("document.audit.category.config"), "config"),
            DropdownItem::with_value(
                dbflux_i18n::t!("document.audit.category.connection"),
                "connection",
            ),
            DropdownItem::with_value(dbflux_i18n::t!("document.audit.category.query"), "query"),
            DropdownItem::with_value(dbflux_i18n::t!("document.audit.category.hook"), "hook"),
            DropdownItem::with_value(dbflux_i18n::t!("document.audit.category.script"), "script"),
            DropdownItem::with_value(dbflux_i18n::t!("document.audit.category.system"), "system"),
            DropdownItem::with_value(dbflux_i18n::t!("document.audit.category.mcp"), "mcp"),
            DropdownItem::with_value(
                dbflux_i18n::t!("document.audit.category.governance"),
                "governance",
            ),
            DropdownItem::with_value(
                dbflux_i18n::t!("document.audit.category.object_storage"),
                "object_storage",
            ),
            DropdownItem::with_value(
                dbflux_i18n::t!("document.audit.category.secret_store"),
                "secret_store",
            ),
        ]
    }

    #[allow(dead_code)]
    fn category_index(category: Option<EventCategory>) -> usize {
        match category {
            Some(EventCategory::Config) => 1,
            Some(EventCategory::Connection) => 2,
            Some(EventCategory::Query) => 3,
            Some(EventCategory::Hook) => 4,
            Some(EventCategory::Script) => 5,
            Some(EventCategory::System) => 6,
            Some(EventCategory::Mcp) => 7,
            Some(EventCategory::Governance) => 8,
            Some(EventCategory::ObjectStorage) => 9,
            Some(EventCategory::SecretStore) => 10,
            None => 0,
        }
    }

    #[allow(dead_code)]
    fn category_for_index(index: usize) -> Option<EventCategory> {
        match index {
            1 => Some(EventCategory::Config),
            2 => Some(EventCategory::Connection),
            3 => Some(EventCategory::Query),
            4 => Some(EventCategory::Hook),
            5 => Some(EventCategory::Script),
            6 => Some(EventCategory::System),
            7 => Some(EventCategory::Mcp),
            8 => Some(EventCategory::Governance),
            9 => Some(EventCategory::ObjectStorage),
            10 => Some(EventCategory::SecretStore),
            _ => None,
        }
    }

    /// Maps a category string value (as stored in DropdownItem.value) to EventCategory.
    fn category_for_value(value: &str) -> Option<EventCategory> {
        EventCategory::from_str_repr(value)
    }

    fn outcome_items() -> Vec<DropdownItem> {
        vec![
            DropdownItem::with_value(dbflux_i18n::t!("document.audit.outcome.success"), "success"),
            DropdownItem::with_value(dbflux_i18n::t!("document.audit.outcome.failure"), "failure"),
            DropdownItem::with_value(
                dbflux_i18n::t!("document.audit.outcome.cancelled"),
                "cancelled",
            ),
        ]
    }

    #[allow(dead_code)]
    fn outcome_for_index(index: usize) -> Option<EventOutcome> {
        match index {
            1 => Some(EventOutcome::Success),
            2 => Some(EventOutcome::Failure),
            3 => Some(EventOutcome::Cancelled),
            _ => None,
        }
    }

    pub fn id(&self) -> DocumentId {
        self.id
    }

    pub fn title(&self) -> &str {
        &self.title
    }

    #[allow(dead_code)]
    pub fn kind(&self) -> DocumentKind {
        DocumentKind::Audit
    }

    #[allow(dead_code)]
    pub fn icon(&self) -> DocumentIcon {
        DocumentIcon::Audit
    }

    pub fn state(&self) -> DocumentState {
        if self.is_loading {
            DocumentState::Loading
        } else if self.status_message.is_some() && self.events.is_empty() {
            DocumentState::Error
        } else {
            DocumentState::Clean
        }
    }

    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        self.load_events(cx);
    }

    /// Returns the current auto-refresh policy.
    pub fn current_refresh_policy(&self) -> RefreshPolicy {
        self.refresh_policy
    }

    /// Applies a new refresh policy; no-op if the policy is unchanged.
    pub fn apply_refresh_policy(&mut self, policy: RefreshPolicy, cx: &mut Context<Self>) {
        self.set_refresh_policy(policy, cx);
    }

    // ── Focus ─────────────────────────────────────────────────────────────

    pub fn focus(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.focus_handle.focus(window, cx);
    }

    pub fn filter_by_correlation(&mut self, correlation_id: String, cx: &mut Context<Self>) {
        self.filters.correlation_id = Some(correlation_id);
        self.reset_pagination();
        self.load_events(cx);
    }

    /// Clears the correlation-id filter and reloads events.
    pub fn clear_correlation_filter(&mut self, cx: &mut Context<Self>) {
        if self.filters.correlation_id.is_none() {
            return;
        }
        self.filters.correlation_id = None;
        self.reset_pagination();
        self.load_events(cx);
    }

    /// Creates a new audit document pre-filtered by correlation id.
    ///
    /// The caller is responsible for opening the `AuditRepository` (via
    /// `StorageRuntime::audit()`) and routing any storage error through
    /// `report_error` before calling this constructor.
    pub fn new_with_correlation_id(
        correlation_id: uuid::Uuid,
        audit_repo: AuditRepository,
        app_state: Entity<AppStateEntity>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut doc = Self::new(audit_repo, app_state, window, cx);
        doc.filter_by_correlation(correlation_id.to_string(), cx);
        doc.pending_initial_load = false;
        doc
    }

    /// Asks for a destination with the shared save dialog, then fetches the
    /// filtered events and writes them off the UI thread.
    ///
    /// Cancelling the dialog is a no-op. Failures to fetch or write the export
    /// are reported through `report_error_async` as storage errors.
    fn do_export(&mut self, format: String, cx: &mut Context<Self>) {
        let AuditDocumentSource::Internal { adapter } = &self.source else {
            self.pending_toast = Some(PendingToast {
                message: crate::labels::audit_export_unsupported_source_toast(),
                is_error: true,
            });
            cx.notify();
            return;
        };

        let adapter = adapter.clone();
        let filter = self.active_filter(None, None);

        let extension = audit_export_extension(&format);
        let format_name = if extension == "csv" { "CSV" } else { "JSON" };
        let suggested_name = audit_export_default_file_name(&format, chrono::Local::now());
        let save_target_override = self.app_state.read(cx).save_target_override();
        let background = cx.background_executor().clone();

        cx.spawn(async move |this, cx| {
            let outcome = dbflux_ui_base::file_dialog::resolve_save_target(
                save_target_override,
                dbflux_ui_base::SaveTargetRequest {
                    suggested_name: &suggested_name,
                    language_name: format_name,
                    default_extension: extension,
                },
                async {
                    rfd::AsyncFileDialog::new()
                        .set_title(crate::labels::context_menu_export_dialog_title(format_name))
                        .set_file_name(&suggested_name)
                        .add_filter(format_name, &[extension])
                        .save_file()
                        .await
                        .map(|handle| handle.path().to_path_buf())
                },
            )
            .await;

            let (target_path, used_fallback) = match outcome {
                SaveTargetOutcome::Selected {
                    path,
                    used_fallback,
                } => (path, used_fallback),
                SaveTargetOutcome::Cancelled => return,
                SaveTargetOutcome::Failed(error) => {
                    report_error_async(
                        UserFacingError::new(
                            ErrorKind::Storage,
                            crate::labels::context_menu_export_dialog_fallback_failed_error(&error),
                        ),
                        cx,
                    );
                    return;
                }
            };

            let write_path = target_path.clone();
            let export_result = background
                .spawn(async move {
                    let event_count = adapter
                        .count_filter(&filter)
                        .map_err(|error| crate::labels::audit_export_failed_error(&error))?;
                    let bytes = adapter
                        .export_filtered(&filter, &format)
                        .map_err(|error| crate::labels::audit_export_failed_error(&error))?;

                    write_export_file(&write_path, &bytes).map_err(|error| {
                        crate::labels::audit_export_write_failed_error(&error.to_string())
                    })?;

                    Ok::<_, String>(event_count)
                })
                .await;

            let event_count = match export_result {
                Ok(event_count) => event_count,
                Err(message) => {
                    report_error_async(UserFacingError::new(ErrorKind::Storage, message), cx);
                    return;
                }
            };

            let path_display = target_path.display().to_string();
            let message = if used_fallback {
                crate::labels::context_menu_export_native_picker_fallback_toast(&path_display)
            } else {
                crate::labels::audit_export_exported_toast(event_count, &path_display)
            };

            this.update(cx, |doc, cx| {
                doc.pending_toast = Some(PendingToast {
                    message,
                    is_error: false,
                });
                cx.notify();
            })
            .ok();
        })
        .detach();
    }
}

/// File extension for an audit export format. Anything other than `csv`
/// exports as JSON, matching `AuditSourceAdapter::export_filtered`.
fn audit_export_extension(format: &str) -> &'static str {
    if format == "csv" { "csv" } else { "json" }
}

/// Default file name offered by the export dialog:
/// `audit_export_<YYYYMMDD-HHMMSS>.<csv|json>`, stamped with `now` so repeated
/// exports do not propose the same name.
fn audit_export_default_file_name<Tz>(format: &str, now: chrono::DateTime<Tz>) -> String
where
    Tz: chrono::TimeZone,
    Tz::Offset: std::fmt::Display,
{
    format!(
        "audit_export_{}.{}",
        now.format("%Y%m%d-%H%M%S"),
        audit_export_extension(format)
    )
}

impl Focusable for AuditDocument {
    fn focus_handle(&self, _cx: &App) -> FocusHandle {
        self.focus_handle.clone()
    }
}

/// Writes `bytes` to `path` and restricts the resulting file to owner read/write
/// (`0o600`) on Unix. The caller is responsible for routing errors to the UI.
///
/// Extracting the write + chmod into a single helper makes it testable without
/// any GPUI coupling and ensures the permission step cannot be accidentally
/// dropped when the write path changes.
fn write_export_file(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<()> {
    std::fs::write(path, bytes)?;

    dbflux_storage::paths::secure_file_permissions(path)
        .map_err(|e| std::io::Error::other(e.to_string()))
}

impl EventEmitter<DocumentEvent> for AuditDocument {}

/// An external event's details are shown read-only: Vim moves, selects and
/// yanks in them.
impl VimHost for AuditDocument {
    fn vim(&self, input: EntityId) -> Option<&VimBinding> {
        self.external_details_vims.get(&input)
    }

    fn vim_mut(&mut self, input: EntityId) -> Option<&mut VimBinding> {
        self.external_details_vims.get_mut(&input)
    }

    fn vim_read_only(&self, _input: EntityId, _cx: &App) -> bool {
        true
    }
}

impl Render for AuditDocument {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if self.pending_initial_load {
            self.pending_initial_load = false;
            self.load_events(cx);
        }

        // Drain any pending chart aggregate result before rendering.
        self.drain_chart_pending_result(cx);

        flush_pending_toast(self.pending_toast.take(), window, cx);

        // Update focus state before rendering rows so the selection highlight
        // is suppressed when focus moves to the sidebar or another panel.
        self.has_focus = self.focus_handle.contains_focused(window, cx);

        let theme = cx.theme().clone();
        let focus_handle = self.focus_handle.clone();

        // Build the content area based on the current view mode.
        let content_area: AnyElement = match self.view_mode {
            AuditViewMode::Table => {
                let context_menu = self.render_context_menu(cx);
                div()
                    .relative()
                    .flex_1()
                    .overflow_hidden()
                    .flex()
                    .flex_col()
                    .child(self.render_event_list(window, cx))
                    .children(context_menu)
                    .into_any_element()
            }
            AuditViewMode::Chart => self.render_chart_area(window, cx),
        };

        div()
            .size_full()
            .flex()
            .flex_col()
            .overflow_hidden()
            .bg(theme.popover)
            // Capture panel origin for context-menu coordinate conversion,
            // identical to DataGridPanel.
            .child({
                let this_entity = cx.entity().clone();
                canvas(
                    move |bounds, _, cx| {
                        this_entity.update(cx, |this, _cx| {
                            this.panel_origin = bounds.origin;
                        });
                    },
                    |_, _, _, _| {},
                )
                .absolute()
                .size_full()
            })
            // track_focus keeps the handle alive so focus() works correctly
            // when the workspace calls doc.focus() via set_focus(Document).
            // There is NO on_key_down here — the workspace on_key_down is the
            // single source of truth for keyboard dispatch, exactly as in
            // DataGridPanel and CodeDocument. Adding a second on_key_down would
            // cause both to fire with different context IDs, breaking navigation.
            .track_focus(&focus_handle)
            .child(self.render_header(cx))
            .child(self.render_toolbar(window, cx))
            .when(self.selected_time_range == Some(TimeRange::Custom), |d| {
                d.child(self.render_custom_range_row(cx))
            })
            .when(
                self.view_mode == AuditViewMode::Table && self.is_internal(),
                |d| d.child(self.render_timeline(cx)),
            )
            .child(content_area)
            .when(self.view_mode == AuditViewMode::Table, |d| {
                d.child(self.render_status_bar(cx))
            })
    }
}

#[cfg(test)]
mod tests {
    use super::AuditDocument;
    use std::collections::{HashMap, HashSet};

    use dbflux_core::{
        EventActorType, EventCategory, EventOutcome, EventRecord, EventSeverity, EventSourceId,
    };

    #[test]
    fn category_index_maps_none_to_all() {
        assert_eq!(AuditDocument::category_index(None), 0);
    }

    #[test]
    fn category_index_maps_mcp_to_mcp_dropdown_entry() {
        assert_eq!(AuditDocument::category_index(Some(EventCategory::Mcp)), 7);
    }

    #[test]
    fn audit_event_from_record_preserves_event_stream_fields() {
        let event = AuditDocument::audit_event_from_record(EventRecord {
            id: Some(7),
            ts_ms: 1000,
            level: EventSeverity::Info,
            category: EventCategory::System,
            action: "partition-a".to_string(),
            outcome: EventOutcome::Success,
            actor_type: EventActorType::System,
            actor_id: None,
            source_id: EventSourceId::System,
            connection_id: Some("source-a".to_string()),
            database_name: Some("logs".to_string()),
            driver_id: Some("cloudwatch".to_string()),
            object_type: Some("event_stream".to_string()),
            object_id: Some("event-123".to_string()),
            summary: "hello".to_string(),
            details_json: Some("{\"message\":\"hello\"}".to_string()),
            error_code: None,
            error_message: Some("2000".to_string()),
            duration_ms: None,
            session_id: None,
            correlation_id: None,
        });

        assert_eq!(event.id, 7);
        assert_eq!(event.created_at_epoch_ms, 1000);
        assert_eq!(event.action.as_deref(), Some("partition-a"));
        assert_eq!(event.summary.as_deref(), Some("hello"));
        assert_eq!(event.object_id.as_deref(), Some("event-123"));
        assert_eq!(event.connection_id.as_deref(), Some("source-a"));
    }

    fn fixed_time(
        year: i32,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
        second: u32,
    ) -> chrono::DateTime<chrono::FixedOffset> {
        use chrono::TimeZone;

        chrono::FixedOffset::east_opt(-3 * 3600)
            .and_then(|offset| {
                offset
                    .with_ymd_and_hms(year, month, day, hour, minute, second)
                    .single()
            })
            .expect("valid fixed timestamp")
    }

    #[test]
    fn audit_export_default_file_name_uses_local_timestamp_and_csv_extension() {
        let name = super::audit_export_default_file_name("csv", fixed_time(2026, 9, 23, 14, 5, 7));

        assert_eq!(name, "audit_export_20260923-140507.csv");
    }

    #[test]
    fn audit_export_default_file_name_uses_json_extension_for_json() {
        let name = super::audit_export_default_file_name("json", fixed_time(2026, 1, 2, 3, 4, 5));

        assert_eq!(name, "audit_export_20260102-030405.json");
    }

    #[test]
    fn audit_export_default_file_name_changes_between_seconds() {
        let first =
            super::audit_export_default_file_name("csv", fixed_time(2026, 9, 23, 23, 59, 58));
        let second =
            super::audit_export_default_file_name("csv", fixed_time(2026, 9, 23, 23, 59, 59));

        assert_ne!(first, second);
    }

    #[test]
    fn audit_export_extension_defaults_to_json_for_unknown_formats() {
        assert_eq!(super::audit_export_extension("csv"), "csv");
        assert_eq!(super::audit_export_extension("json"), "json");
        assert_eq!(super::audit_export_extension("xml"), "json");
    }

    /// The export destination comes from the save dialog. A fixed folder under
    /// the home directory must not come back, so the audit sources are scanned
    /// for it. The needles are assembled at runtime so this test does not match
    /// itself.
    #[test]
    fn audit_export_does_not_hardcode_home_downloads_path() {
        let sources = [
            ("mod.rs", include_str!("mod.rs")),
            ("render.rs", include_str!("render/mod.rs")),
            ("commands.rs", include_str!("commands.rs")),
            ("source_adapter.rs", include_str!("source_adapter.rs")),
        ];
        let downloads = ["Down", "loads"].concat();
        let home_lookup = ["var(\"", "HOME\")"].concat();

        for (file, source) in sources {
            assert!(
                !source.contains(&downloads),
                "{file} must not reference a fixed downloads folder"
            );
            assert!(
                !source.contains(&home_lookup),
                "{file} must not build export paths from $HOME"
            );
        }
    }

    #[test]
    fn retain_event_input_cache_drops_non_visible_entries() {
        let mut cache = HashMap::from([(1_i64, "message"), (2_i64, "details"), (3_i64, "extra")]);
        let visible_ids = HashSet::from([2_i64, 3_i64]);

        AuditDocument::retain_event_input_cache(&mut cache, &visible_ids);

        assert_eq!(cache, HashMap::from([(2_i64, "details"), (3_i64, "extra")]));
    }

    #[test]
    fn event_text_rows_adds_wrap_height_for_long_lines() {
        let long_line = "x".repeat(161);

        assert_eq!(AuditDocument::event_text_rows(&long_line, 2), 3);
    }

    #[test]
    fn event_code_rows_is_more_conservative_for_pretty_json_blocks() {
        let line = "a\nb\nc";

        assert_eq!(AuditDocument::event_code_rows(line, 2), 3);
    }

    #[cfg(unix)]
    #[test]
    fn write_export_file_sets_mode_0o600() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir();
        let path = dir.join(format!(
            "dbflux_audit_export_test_{}.json",
            std::process::id()
        ));

        super::write_export_file(&path, b"{}").expect("write succeeded");

        let mode = std::fs::metadata(&path)
            .expect("metadata")
            .permissions()
            .mode();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "legacy discard; handle the Result with ?, log_err or report_error"
        )]
        let _ = std::fs::remove_file(&path);

        assert_eq!(
            mode & 0o777,
            0o600,
            "export file must be owner read/write only"
        );
    }

    #[test]
    fn filter_dropdown_items_translate_labels_and_keep_values() {
        let level_items = AuditDocument::level_items();
        let category_items = AuditDocument::category_items();
        let outcome_items = AuditDocument::outcome_items();
        let timestamp_items = AuditDocument::timestamp_mode_items();

        assert_eq!(level_items[1].value.as_ref(), "warn");
        assert_eq!(
            level_items[1].label.as_ref(),
            dbflux_i18n::t!("document.audit.level.warn")
        );
        assert_eq!(category_items[8].value.as_ref(), "object_storage");
        assert_eq!(category_items[9].value.as_ref(), "secret_store");
        assert_eq!(
            category_items[9].label.as_ref(),
            dbflux_i18n::t!("document.audit.category.secret_store")
        );
        assert_eq!(
            category_items[8].label.as_ref(),
            dbflux_i18n::t!("document.audit.category.object_storage")
        );
        assert_eq!(outcome_items[2].value.as_ref(), "cancelled");
        assert_eq!(
            outcome_items[2].label.as_ref(),
            dbflux_i18n::t!("document.audit.outcome.cancelled")
        );
        assert_eq!(
            timestamp_items[0].label.as_ref(),
            dbflux_i18n::t!("document.audit.filter.timezone.local")
        );
        assert_ne!(
            dbflux_i18n::t!("document.audit.filter.timezone.local", locale = "en"),
            dbflux_i18n::t!("document.audit.filter.timezone.local", locale = "ko")
        );
    }

    const FILTER_BAR_AND_TITLE_KEYS: &[&str] = &[
        "document.audit.title",
        "document.audit.filter.bar.search",
        "document.audit.filter.bar.time",
        "document.audit.filter.bar.timezone",
        "document.audit.filter.bar.range",
        "document.audit.filter.bar.start_hour",
        "document.audit.filter.bar.start_minute",
        "document.audit.filter.bar.end_hour",
        "document.audit.filter.bar.end_minute",
        "document.audit.filter.bar.auto_refresh",
    ];

    #[test]
    fn filter_bar_and_title_keys_resolve_in_every_locale() {
        for key in FILTER_BAR_AND_TITLE_KEYS {
            for locale in ["en", "es", "ko", "zh_Hans"] {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(!value.is_empty(), "{key} resolved empty in {locale}");
                assert_ne!(value, *key, "{key} resolved to its own key in {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "{key} missing from {locale} catalog"
                );
            }
        }

        assert_eq!(
            dbflux_i18n::t!("document.audit.filter.bar.search", locale = "en"),
            "Search:"
        );
        assert_ne!(
            dbflux_i18n::t!("document.audit.title", locale = "en"),
            dbflux_i18n::t!("document.audit.title", locale = "es")
        );
    }

    #[test]
    fn row_chips_translate_known_values_and_keep_fallbacks() {
        assert_eq!(
            AuditDocument::category_label(Some("object_storage")),
            crate::labels::audit_category_label(EventCategory::ObjectStorage)
        );
        assert_eq!(
            AuditDocument::category_label(Some("connection")),
            dbflux_i18n::t!("document.audit.category.connection")
        );
        assert_eq!(AuditDocument::category_label(Some("unknown")), "NULL");
        assert_eq!(AuditDocument::category_label(None), "NULL");

        assert_eq!(
            AuditDocument::short_level_label("warn"),
            dbflux_i18n::t!("document.audit.level_chip.warn")
        );
        assert_eq!(AuditDocument::short_level_label("notice"), "NOTICE");
    }

    const SOURCE_AND_ROW_KEYS: &[&str] = &[
        "document.audit.row.unit.events",
        "document.audit.row.unit.rows",
        "document.audit.source.empty.external",
        "document.audit.source.empty.internal",
        "document.audit.source.error_heading.external",
        "document.audit.source.error_heading.internal",
        "document.audit.source.loading.external",
        "document.audit.source.loading.internal",
    ];

    #[test]
    fn audit_source_and_row_keys_resolve_in_both_locales() {
        for key in SOURCE_AND_ROW_KEYS {
            for locale in ["en", "es"] {
                let value = dbflux_i18n::t!(key, locale = locale);

                assert!(!value.is_empty(), "{key} resolved empty in {locale}");
                assert_ne!(value, *key, "{key} resolved to its own key in {locale}");
                assert_ne!(
                    value,
                    format!("{locale}.{key}"),
                    "{key} missing from {locale} catalog"
                );
            }
        }
    }

    #[test]
    fn audit_source_loading_internal_label_differs_between_locales() {
        let en = dbflux_i18n::t!("document.audit.source.loading.internal", locale = "en");
        let es = dbflux_i18n::t!("document.audit.source.loading.internal", locale = "es");

        assert_eq!(en, "Loading audit events…");
        assert_ne!(en, es);
    }

    #[test]
    fn audit_row_unit_rows_label_differs_between_locales() {
        let en = dbflux_i18n::t!("document.audit.row.unit.rows", locale = "en");
        let es = dbflux_i18n::t!("document.audit.row.unit.rows", locale = "es");

        assert_eq!(en, "rows");
        assert_ne!(en, es);
    }

    fn new_audit_document(
        cx: &mut gpui::TestAppContext,
        event_stream_profile: Option<uuid::Uuid>,
    ) -> (
        gpui::Entity<AuditDocument>,
        gpui::Entity<dbflux_ui_base::AppStateEntity>,
        &mut gpui::VisualTestContext,
    ) {
        use gpui::AppContext as _;

        cx.update(gpui_component::init);
        cx.update(dbflux_components::theme::init);
        cx.update(|cx| {
            let host = cx.new(|_cx| dbflux_ui_base::toast::ToastHost::new());
            cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
        });

        let app_state: gpui::Entity<dbflux_ui_base::AppStateEntity> = cx.update(|cx| {
            cx.new(|_| {
                let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                    .expect("in-memory storage");
                dbflux_ui_base::AppStateEntity::new_with_storage_runtime(runtime)
                    .expect("test storage setup")
            })
        });

        let (document, window) = cx.add_window_view({
            let app_state = app_state.clone();
            move |window, cx| match event_stream_profile {
                Some(profile_id) => AuditDocument::new_for_event_stream(
                    profile_id,
                    dbflux_core::EventStreamTarget {
                        collection: dbflux_core::CollectionRef::new("logs", "stream"),
                        child_id: None,
                    },
                    "Events".to_string(),
                    app_state,
                    window,
                    cx,
                ),
                None => {
                    let audit_repo = app_state
                        .read(cx)
                        .storage_runtime()
                        .audit()
                        .expect("audit repo should open in test");
                    AuditDocument::new(audit_repo, app_state, window, cx)
                }
            }
        });
        window.run_until_parked();

        (document, app_state, window)
    }

    /// An external event's details editor gets a Vim binding that follows
    /// the setting, and loses it when the editor leaves the cache.
    #[gpui::test]
    fn external_details_editors_follow_the_vim_setting(cx: &mut gpui::TestAppContext) {
        use dbflux_components::vim::VimMode;

        let (document, _app_state, window) = new_audit_document(cx, None);
        window.update(|_, cx| dbflux_components::vim::set_vim_enabled(cx, true));

        let input = window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.ensure_external_details_input(7, "{}", window, cx)
            })
        });
        let mode = |window: &mut gpui::VisualTestContext| {
            window.update(|_, cx| {
                document
                    .read(cx)
                    .external_details_vims
                    .get(&input.entity_id())
                    .and_then(|vim| vim.mode())
            })
        };
        assert_eq!(mode(window), Some(VimMode::Normal));

        window.update(|_, cx| dbflux_components::vim::set_vim_enabled(cx, false));
        window.run_until_parked();
        assert_eq!(mode(window), None);

        window.update(|_, cx| {
            document.update(cx, |document, _| {
                document.retain_external_inline_inputs(&HashSet::new())
            })
        });
        assert!(window.update(|_, cx| document.read(cx).external_details_vims.is_empty()));
    }

    /// With the toolbar ring on the time presets, Right and Left move the
    /// selected preset instead of the ring, and Right on the last preset
    /// moves the ring on to the next toolbar item.
    #[gpui::test]
    fn arrows_step_the_time_presets_in_the_toolbar(cx: &mut gpui::TestAppContext) {
        use crate::keyboard_test_support::{host_document, init_keyboard_runtime};
        use gpui::AppContext as _;

        init_keyboard_runtime(cx);
        let app_state: gpui::Entity<dbflux_ui_base::AppStateEntity> = cx.update(|cx| {
            cx.new(|_| {
                let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                    .expect("in-memory storage");
                dbflux_ui_base::AppStateEntity::new_with_storage_runtime(runtime)
                    .expect("test storage setup")
            })
        });

        let (host, window) = host_document(
            cx,
            move |window, cx| {
                let audit_repo = app_state
                    .read(cx)
                    .storage_runtime()
                    .audit()
                    .expect("audit repo should open in test");
                cx.new(|cx| AuditDocument::new(audit_repo, app_state, window, cx))
            },
            |document, _| document.active_context(),
            AuditDocument::dispatch_command,
        );
        let document = window.update(|_, cx| host.read(cx).document.clone());

        window.update(|window, cx| {
            let focus_handle = document.read(cx).focus_handle.clone();
            focus_handle.focus(window, cx);
        });
        window.run_until_parked();

        let preset = |window: &mut gpui::VisualTestContext| {
            window.update(|_, cx| {
                document
                    .read(cx)
                    .selected_time_range
                    .map(crate::chrome::time_preset_index)
            })
        };
        let ring_on_time = |window: &mut gpui::VisualTestContext| {
            window.update(|_, cx| document.read(cx).slot_has_ring(super::ToolbarSlot::Time))
        };

        window.simulate_keystrokes("f");
        window.simulate_keystrokes("right");
        assert!(
            ring_on_time(window),
            "the ring moves from search to the presets"
        );

        window.update(|_, cx| document.update(cx, |doc, cx| doc.select_time_preset(1, cx)));
        window.simulate_keystrokes("right");
        assert_eq!(preset(window), Some(2), "Right selects the next preset");
        assert!(ring_on_time(window), "the ring stays on the presets");

        window.simulate_keystrokes("left");
        assert_eq!(preset(window), Some(1), "Left selects the previous preset");

        window.update(|_, cx| document.update(cx, |doc, cx| doc.select_time_preset(5, cx)));
        window.simulate_keystrokes("right");
        assert_eq!(preset(window), Some(5), "the last preset stays selected");
        assert!(
            !ring_on_time(window),
            "Right on the last preset moves the ring on"
        );
    }

    /// Ctrl+E opens the export menu with the menu keys in it, and Alt+L /
    /// Alt+H switch the internal log between the table and the chart.
    #[gpui::test]
    fn export_menu_and_view_switch_keys(cx: &mut gpui::TestAppContext) {
        use crate::keyboard_test_support::{host_document, init_keyboard_runtime};
        use dbflux_app::keymap::ContextId;
        use gpui::AppContext as _;

        init_keyboard_runtime(cx);
        let app_state: gpui::Entity<dbflux_ui_base::AppStateEntity> = cx.update(|cx| {
            cx.new(|_| {
                let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                    .expect("in-memory storage");
                dbflux_ui_base::AppStateEntity::new_with_storage_runtime(runtime)
                    .expect("test storage setup")
            })
        });

        let (host, window) = host_document(
            cx,
            move |window, cx| {
                let audit_repo = app_state
                    .read(cx)
                    .storage_runtime()
                    .audit()
                    .expect("audit repo should open in test");
                cx.new(|cx| AuditDocument::new(audit_repo, app_state, window, cx))
            },
            |document, _| document.active_context(),
            AuditDocument::dispatch_command,
        );
        let document = window.update(|_, cx| host.read(cx).document.clone());

        window.update(|window, cx| {
            let focus_handle = document.read(cx).focus_handle.clone();
            focus_handle.focus(window, cx);
        });
        window.run_until_parked();

        let export_menu = |window: &mut gpui::VisualTestContext| {
            window.update(|_, cx| {
                let document = document.read(cx);
                document
                    .export_menu_open
                    .then_some(document.export_menu_selected)
            })
        };

        window.simulate_keystrokes(if cfg!(target_os = "macos") {
            "cmd-e"
        } else {
            "ctrl-e"
        });
        assert_eq!(export_menu(window), Some(0), "Ctrl+E opens the export menu");
        assert_eq!(
            window.update(|_, cx| document.read(cx).active_context()),
            ContextId::ContextMenu
        );

        window.simulate_keystrokes("j");
        assert_eq!(export_menu(window), Some(1), "j highlights JSON");

        window.simulate_keystrokes("j");
        assert_eq!(export_menu(window), Some(0), "the highlight wraps");

        window.simulate_keystrokes("escape");
        assert_eq!(export_menu(window), None, "Escape closes the export menu");

        window.simulate_keystrokes("alt-l");
        assert!(
            window.update(|_, cx| matches!(
                document.read(cx).view_mode,
                super::chart_view::AuditViewMode::Chart
            )),
            "Alt+L shows the chart"
        );

        window.simulate_keystrokes("alt-h");
        assert!(
            window.update(|_, cx| matches!(
                document.read(cx).view_mode,
                super::chart_view::AuditViewMode::Table
            )),
            "Alt+H shows the table again"
        );
    }

    /// In the audit viewer `r` resolves to the refresh command, and the
    /// document handles it by reloading the event list.
    #[gpui::test]
    fn refresh_key_reloads_the_audit_list(cx: &mut gpui::TestAppContext) {
        use dbflux_app::keymap::{Command, KeyChord};

        let (document, _app_state, window) = new_audit_document(cx, None);

        let context = window.update(|_, cx| document.read(cx).active_context());
        let chord = KeyChord::parse("r").expect("plain letter chord");
        assert_eq!(
            dbflux_ui_base::default_keymap().resolve(context, &chord),
            Some(Command::RefreshSchema)
        );

        let request_before = window.update(|_, cx| document.read(cx).load_request_id);

        let handled = window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.dispatch_command(Command::RefreshSchema, window, cx)
            })
        });
        window.run_until_parked();

        assert!(handled);
        window.update(|_, cx| {
            let document = document.read(cx);
            assert_eq!(document.load_request_id, request_before + 1);
            assert!(!document.is_loading);
        });
    }

    /// Refreshing an event stream whose connection is gone reports that in
    /// the status line and registers no background task, instead of leaving
    /// a "loading" task running forever.
    #[gpui::test]
    fn refresh_without_event_stream_connection_starts_no_task(cx: &mut gpui::TestAppContext) {
        use dbflux_app::keymap::Command;

        let (document, app_state, window) = new_audit_document(cx, Some(uuid::Uuid::new_v4()));

        let handled = window.update(|window, cx| {
            document.update(cx, |document, cx| {
                document.dispatch_command(Command::RefreshSchema, window, cx)
            })
        });
        window.run_until_parked();

        assert!(handled);
        window.update(|_, cx| {
            assert!(app_state.read(cx).running_tasks().is_empty());

            let document = document.read(cx);
            assert!(!document.is_loading);
            assert_eq!(
                document.status_message,
                Some(crate::labels::audit_event_source_connection_not_found())
            );
        });
    }

    /// Keeps the latest rendered accessibility frame of the window it observes.
    #[derive(Default)]
    struct FrameCapture(std::sync::Mutex<Option<gpui::AccessibilityFrame>>);

    impl gpui::FrameObserver for FrameCapture {
        fn accessibility_updated(&self, frame: &gpui::AccessibilityFrame) {
            *self.0.lock().expect("frame capture lock") = Some(frame.clone());
        }
    }

    fn detailed_event(id: i64) -> super::AuditEventDto {
        super::AuditEventDto {
            id,
            actor_id: "claude-desktop".to_string(),
            tool_id: "select_data".to_string(),
            decision: "allow".to_string(),
            reason: None,
            profile_id: None,
            classification: Some("read".to_string()),
            duration_ms: Some(12),
            created_at: "2026-01-01 00:00:00".to_string(),
            created_at_epoch_ms: 1_767_225_600_000 + id,
            level: Some("info".to_string()),
            category: Some("mcp".to_string()),
            action: Some("select_data".to_string()),
            outcome: Some("pending".to_string()),
            actor_type: Some("mcp_client".to_string()),
            source_id: Some("mcp".to_string()),
            summary: Some(format!("select_data {id}")),
            connection_id: Some("shop-pg".to_string()),
            database_name: None,
            driver_id: Some("postgres".to_string()),
            object_type: None,
            object_id: None,
            details_json: Some(r#"{"rows": 3}"#.to_string()),
            error_code: None,
            error_message: Some("statement timeout".to_string()),
            session_id: None,
            correlation_id: Some(format!("correlation-{id}")),
        }
    }

    /// Two expanded rows render the same detail actions; the per-event row
    /// id keeps their accessibility nodes distinct, so the debug assertion
    /// on duplicate node ids does not fire and both rows' actions are
    /// reported.
    #[gpui::test]
    fn two_expanded_rows_render_distinct_accessibility_nodes(cx: &mut gpui::TestAppContext) {
        let (document, _app_state, window) = new_audit_document(cx, None);

        let capture = std::sync::Arc::new(FrameCapture::default());
        window.update(|window, cx| {
            window.observe_frames(&capture);

            document.update(cx, |document, cx| {
                document.events = vec![detailed_event(1), detailed_event(2)];
                document.expanded_event_ids = [1, 2].into_iter().collect();
                cx.notify();
            });

            window.refresh();
        });
        window.run_until_parked();

        let frame = capture
            .0
            .lock()
            .expect("frame capture lock")
            .clone()
            .expect("the window rendered a frame");

        let copy_buttons = frame
            .nodes()
            .filter(|(_, node)| node.path().ends_with("audit-detail-copy-json"))
            .count();
        assert_eq!(copy_buttons, 2, "each expanded row reports its own action");
    }

    /// Two events, one expanded, under the audit keymap. The keyboard tests
    /// above prove the toolbar ring, the export menu and the row menu.
    #[gpui::test]
    fn the_audit_viewer_is_covered(cx: &mut gpui::TestAppContext) {
        use crate::keyboard_coverage::AUDIT;
        use dbflux_ui_base::keyboard_coverage::{Coverage, FrameCapture};

        cx.update(dbflux_ui_base::keymap::init_keymap);
        let (document, _app_state, window) = new_audit_document(cx, None);
        window.update(|_, cx| {
            document.update(cx, |document, cx| {
                document.events = vec![detailed_event(1), detailed_event(2)];
                document.expanded_event_ids = [1].into_iter().collect();
                cx.notify();
            })
        });
        window.run_until_parked();

        let menu: Vec<String> = window.update(|_, cx| {
            document
                .read(cx)
                .menu_items_for_row(0)
                .into_iter()
                .filter_map(|item| item.action)
                .map(|action| format!("{action:?}"))
                .collect()
        });

        let capture = FrameCapture::observe(window);
        let checked = Coverage::new(AUDIT)
            .with_menu_entries(menu)
            .assert_covered(&capture.frame(window));
        assert!(
            checked.iter().any(|id| id == "audit-detail-copy-json"),
            "{checked:?}"
        );
    }
}
