#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use dbflux_components::chart::{AxisKind, AxisSpec, ChartKind, ChartSpec, YScale};
use dbflux_components::common::time_range::view::TimeRangePanel;
use dbflux_components::saved_chart::SavedChart;
use dbflux_components::saved_chart::SavedChartRefreshPolicy;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use dbflux_ui_base::saved_chart_manager::SavedChartManager;
use dbflux_ui_base::saved_chart_manager::watch::{POLL_INTERVAL, watch_saved_charts};
use dbflux_ui_base::{AppStateEntity, DashboardPanelDraft};
use gpui::{AppContext as _, Entity, Task, TestAppContext, VisualTestContext};
use uuid::Uuid;

use super::super::{DashboardDocument, DashboardPanelSlot};

struct Fixture<'a> {
    dashboard: Entity<DashboardDocument>,
    window: &'a mut VisualTestContext,
    other: SavedChartManager,
    stored: SavedChart,
    _watch: Task<()>,
}

impl Fixture<'_> {
    fn poll(&mut self) {
        self.window.run_until_parked();
        self.window.executor().advance_clock(POLL_INTERVAL);
        self.window.run_until_parked();
    }
}

/// Connects the profile of the charts through a fake driver.
fn connect(fixture: &mut Fixture<'_>) {
    let mut profile = dbflux_core::ConnectionProfile::new(
        "test-profile",
        dbflux_core::DbConfig::SQLite {
            path: ":memory:".into(),
            connection_id: None,
        },
    );
    profile.id = fixture.stored.profile_id;
    let connection = dbflux_test_support::FakeDriver::new(dbflux_core::DbKind::SQLite)
        .connect_arc(&profile)
        .expect("fake connection");

    let dashboard = fixture.dashboard.clone();
    fixture.window.update(|_, cx| {
        let app_state = dashboard.read(cx).app_state.clone();
        app_state.update(cx, |state, _| {
            state.connections_mut().insert(
                profile.id,
                dbflux_core::ConnectedProfile {
                    profile,
                    connection,
                    schema: None,
                    mutation_policy: dbflux_core::MutationPolicy::default(),
                    read_only_reason: None,
                    database_schemas: Default::default(),
                    table_details: Default::default(),
                    collection_children: Default::default(),
                    schema_types: Default::default(),
                    schema_columns: Default::default(),
                    schema_indexes: Default::default(),
                    schema_foreign_keys: Default::default(),
                    schema_routines: Default::default(),
                    dependents_cache: Default::default(),
                    active_database: None,
                    redis_key_cache: Default::default(),
                    database_connections: Default::default(),
                    proxy_tunnel: None,
                },
            );
        });
    });
}

/// A dashboard with one panel of a saved query chart, open.
fn open_dashboard<'a>(cx: &'a mut TestAppContext) -> Fixture<'a> {
    cx.update(gpui_component::init);
    cx.update(dbflux_components::theme::init);
    cx.update(|cx| {
        let host = cx.new(|_| dbflux_ui_base::toast::ToastHost::new());
        cx.set_global(dbflux_ui_base::toast::ToastGlobal { host });
    });

    let profile_id = Uuid::new_v4();
    let runtime = StorageRuntime::in_memory().expect("storage runtime");
    test_support::insert_connection_profile(&runtime, &profile_id.to_string(), "test-profile")
        .expect("profile stored");
    let other_runtime = StorageRuntime::for_path(runtime.dbflux_db_path().to_path_buf())
        .expect("second runtime on the same file");
    let mut other = AppStateEntity::new_with_storage_runtime(other_runtime)
        .expect("other app state")
        .saved_charts;
    let stored = saved_chart(profile_id);
    other.upsert(stored.clone()).expect("chart stored");

    let app_state = cx.update(|cx| {
        cx.new(|_| AppStateEntity::new_with_storage_runtime(runtime).expect("app state"))
    });
    let dashboard_id = app_state.update(cx, |state, _| {
        let id = state
            .dashboards
            .create_dashboard(
                "Ops".to_string(),
                None,
                profile_id,
                None,
                SavedChartRefreshPolicy::Off,
            )
            .expect("dashboard created");
        state
            .dashboards
            .append_panels(
                id,
                vec![DashboardPanelDraft::Chart {
                    saved_chart_id: stored.id,
                    layout: None,
                }],
            )
            .expect("panel stored");
        id
    });
    let watch = cx.update(|cx| watch_saved_charts(&app_state, cx));

    let (dashboard, window) = cx.add_window_view(move |window, cx| {
        let shared_time_range = cx.new(|cx| TimeRangePanel::new("24h", Some(3), window, cx));
        let mut dashboard = DashboardDocument::new(
            dashboard_id,
            "Ops".to_string(),
            Vec::new(),
            shared_time_range,
            None,
            SavedChartRefreshPolicy::Off,
            false,
            app_state,
            cx,
        );
        dashboard.reconcile_panels_from_manager(window, cx);
        dashboard
    });

    Fixture {
        dashboard,
        window,
        other,
        stored,
        _watch: watch,
    }
}

fn saved_chart(profile_id: Uuid) -> SavedChart {
    let spec = ChartSpec {
        kind: ChartKind::Line,
        x_axis: AxisSpec {
            column_index: 0,
            label: "ts".to_string(),
            kind: AxisKind::Time,
            unit: None,
        },
        series: Vec::new(),
        legend_visible: false,
        decimation_threshold: 10_000,
        binding: Default::default(),
        track_source_indices: false,
        y_scale: YScale::Linear,
    };

    SavedChart::new_query(
        "latency".to_string(),
        profile_id,
        "SELECT 1".to_string(),
        spec,
        Default::default(),
    )
}

#[gpui::test]
fn an_open_panel_shows_the_chart_changed_elsewhere(cx: &mut TestAppContext) {
    let mut fixture = open_dashboard(cx);

    fixture.stored.name = "errors".to_string();
    fixture.stored.chart_spec.kind = ChartKind::Bar;
    fixture.other.upsert(fixture.stored.clone()).unwrap();
    fixture.poll();

    let dashboard = fixture.dashboard.clone();
    let shown = fixture.window.update(|_, cx| {
        let DashboardPanelSlot::Loaded { panel, .. } = &dashboard.read(cx).panel_slots[0] else {
            panic!("the panel stays loaded");
        };
        let panel = panel.read(cx);
        (panel.title(), panel.chart_kind(cx))
    });
    assert_eq!(shown, ("errors".to_string(), ChartKind::Bar));
}

#[gpui::test]
fn a_panel_of_a_chart_deleted_elsewhere_becomes_a_placeholder(cx: &mut TestAppContext) {
    let mut fixture = open_dashboard(cx);

    fixture.other.delete_chart(fixture.stored.id).unwrap();
    fixture.poll();

    let dashboard = fixture.dashboard.clone();
    let chart_id = fixture.stored.id;
    fixture.window.update(|_, cx| {
        assert!(matches!(
            dashboard.read(cx).panel_slots[0],
            DashboardPanelSlot::Orphan { saved_chart_id, .. } if saved_chart_id == chart_id
        ));
    });
}

/// A dashboard in the background holds its runs back until it is shown, so a
/// run waiting in its queue shows that the panel went through it, and with it
/// through the limit of concurrent runs.
#[gpui::test]
fn a_query_changed_elsewhere_runs_through_the_queue_of_the_dashboard(cx: &mut TestAppContext) {
    let mut fixture = open_dashboard(cx);
    connect(&mut fixture);
    fixture.window.run_until_parked();
    let dashboard = fixture.dashboard.clone();
    fixture.window.update(|_, cx| {
        dashboard.update(cx, |dashboard, _| {
            dashboard.pending_reexec.clear();
            dashboard.is_backgrounded = true;
        });
    });

    fixture.stored.source = dbflux_components::saved_chart::SavedChartSource::Query {
        query: "SELECT 2".to_string(),
    };
    fixture.other.upsert(fixture.stored.clone()).unwrap();
    fixture.poll();

    let queued = fixture
        .window
        .update(|_, cx| dashboard.read(cx).pending_reexec.clone());
    assert_eq!(queued, [0]);
}

fn in_flight(fixture: &mut Fixture<'_>) -> usize {
    let dashboard = fixture.dashboard.clone();
    fixture
        .window
        .update(|_, cx| dashboard.read(cx).inflight_reexec_count_for_testing())
}

#[gpui::test]
fn a_query_changed_during_a_run_leaves_no_place_taken(cx: &mut TestAppContext) {
    let mut fixture = open_dashboard(cx);
    connect(&mut fixture);
    fixture.window.run_until_parked();
    let dashboard = fixture.dashboard.clone();

    fixture.stored.source = dbflux_components::saved_chart::SavedChartSource::Query {
        query: "SELECT 2".to_string(),
    };
    let changed = fixture.stored.clone();
    fixture.window.update(|_, cx| {
        dashboard.update(cx, |dashboard, cx| {
            dashboard.request_reexec_for_slot(0, cx);
            let app_state = dashboard.app_state.clone();
            app_state.update(cx, |state, _| {
                state.saved_charts.upsert(changed.clone()).unwrap()
            });
            dashboard.follow_changed_charts(&[changed.id], cx);

            assert_eq!(dashboard.inflight_reexec_count_for_testing(), 1);
        });
    });
    fixture.window.run_until_parked();

    assert_eq!(in_flight(&mut fixture), 0);
}

#[gpui::test]
fn a_deleted_chart_gives_back_the_place_of_a_run_not_started_yet(cx: &mut TestAppContext) {
    let fixture = open_dashboard(cx);
    fixture.window.run_until_parked();
    let dashboard = fixture.dashboard.clone();
    let chart_id = fixture.stored.id;

    fixture.window.update(|_, cx| {
        dashboard.update(cx, |dashboard, cx| {
            dashboard.request_reexec_for_slot(0, cx);
            assert_eq!(dashboard.inflight_reexec_count_for_testing(), 1);

            let app_state = dashboard.app_state.clone();
            app_state.update(cx, |state, _| {
                state.saved_charts.delete_chart(chart_id).unwrap()
            });
            dashboard.drop_panels_of_deleted_charts(&[chart_id], cx);

            assert_eq!(dashboard.inflight_reexec_count_for_testing(), 0);
        });
    });
}

#[gpui::test]
fn a_removed_panel_gives_back_its_place_and_the_queue_keeps_its_panels(cx: &mut TestAppContext) {
    let fixture = open_dashboard(cx);
    fixture.window.run_until_parked();
    let dashboard = fixture.dashboard.clone();

    fixture.window.update(|_, cx| {
        dashboard.update(cx, |dashboard, cx| {
            dashboard.request_reexec_for_slot(0, cx);
            dashboard.pending_reexec.extend([0, 1]);
            dashboard.shift_indexes_after_removal(0, cx);
            assert_eq!(dashboard.pending_reexec, [0], "the second panel moved up");
            dashboard.pending_reexec.clear();

            let removed = dashboard.panel_slots.first().cloned();
            dashboard.finish_removal(0, removed, true, cx);

            assert!(dashboard.panel_slots.is_empty());
            assert_eq!(dashboard.inflight_reexec_count_for_testing(), 0);
        });
    });
}

/// A panel starts its run when it is drawn, so one in a collapsed section must
/// not hold a place that a visible panel could use.
#[gpui::test]
fn a_panel_in_a_collapsed_section_waits_without_a_place(cx: &mut TestAppContext) {
    let mut fixture = open_dashboard(cx);
    connect(&mut fixture);
    fixture.window.run_until_parked();
    let dashboard = fixture.dashboard.clone();

    fixture.window.update(|_, cx| {
        dashboard.update(cx, |dashboard, cx| {
            dashboard.panel_slots.push(DashboardPanelSlot::Divider {
                markdown: "Section".to_string(),
                grid_pos: super::super::PanelGridPos {
                    grid_row: 0,
                    grid_column: 0,
                    grid_width: 12,
                    grid_height: 1,
                },
            });
            dashboard.toggle_divider_collapse(1, cx);
            dashboard.request_reexec_for_slot(0, cx);
        });
    });
    fixture.window.run_until_parked();
    assert_eq!(in_flight(&mut fixture), 0);
    let queued = |fixture: &mut Fixture<'_>| {
        fixture
            .window
            .update(|_, cx| dashboard.read(cx).pending_reexec_count_for_testing())
    };
    assert_eq!(queued(&mut fixture), 1);

    fixture.window.update(|_, cx| {
        dashboard.update(cx, |dashboard, cx| dashboard.toggle_divider_collapse(1, cx));
    });
    fixture.window.run_until_parked();

    assert_eq!(queued(&mut fixture), 0, "the panel ran once it was shown");
    assert_eq!(in_flight(&mut fixture), 0);
}
