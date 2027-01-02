#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::cell::RefCell;
use std::rc::Rc;

use dbflux_components::saved_chart::SavedChartSource;
use dbflux_components::{SavedChart, SavedChartRefreshPolicy};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use gpui::{AppContext as _, Entity, Task, TestAppContext};
use uuid::Uuid;

use crate::app_state_entity::AppStateEntity;
use crate::saved_chart_manager::SavedChartManager;
use crate::saved_chart_manager::watch::{POLL_INTERVAL, SavedChartsChanged, watch_saved_charts};
use crate::saved_chart_manager::writes::save_chart;

type Events = Rc<RefCell<Vec<Vec<Uuid>>>>;

struct Fixture {
    app_state: Entity<AppStateEntity>,
    /// The other process: its own runtime on the same database file.
    other: StorageRuntime,
    other_charts: SavedChartManager,
    profile_id: Uuid,
    events: Events,
    _watch: Task<()>,
}

fn fixture(cx: &mut TestAppContext) -> Fixture {
    let profile_id = Uuid::new_v4();
    let runtime = StorageRuntime::in_memory().expect("storage runtime");
    test_support::insert_connection_profile(&runtime, &profile_id.to_string(), "test-profile")
        .expect("insert the profile the charts belong to");
    let other = StorageRuntime::for_path(runtime.dbflux_db_path().to_path_buf())
        .expect("second runtime on the same file");

    let app_state = cx.update(|cx| {
        cx.new(|_| AppStateEntity::new_with_storage_runtime(runtime).expect("app state"))
    });
    let other_charts = SavedChartManager::new(
        AppStateEntity::new_with_storage_runtime(
            StorageRuntime::for_path(other.dbflux_db_path().to_path_buf()).expect("runtime"),
        )
        .expect("other app state")
        .saved_charts
        .repo(),
    );

    let events = Events::default();
    let watch = cx.update(|cx| {
        let events = events.clone();
        cx.subscribe(&app_state, move |_, event: &SavedChartsChanged, _| {
            events.borrow_mut().push(event.ids.clone())
        })
        .detach();

        watch_saved_charts(&app_state, cx)
    });

    Fixture {
        app_state,
        other,
        other_charts,
        profile_id,
        events,
        _watch: watch,
    }
}

fn poll(cx: &mut TestAppContext) {
    cx.run_until_parked();
    cx.executor().advance_clock(POLL_INTERVAL);
    cx.run_until_parked();
}

fn chart(name: &str, profile_id: Uuid) -> SavedChart {
    let mut chart = SavedChart::new_query(
        name.to_string(),
        profile_id,
        "SELECT 1".to_string(),
        dbflux_components::chart::ChartSpec {
            kind: dbflux_components::chart::ChartKind::Line,
            x_axis: dbflux_components::chart::AxisSpec {
                column_index: 0,
                label: "ts".to_string(),
                kind: dbflux_components::chart::AxisKind::Time,
                unit: None,
            },
            series: Vec::new(),
            legend_visible: false,
            decimation_threshold: 10_000,
            binding: Default::default(),
            track_source_indices: false,
            y_scale: dbflux_components::chart::YScale::Linear,
        },
        Default::default(),
    );
    chart.refresh_policy = SavedChartRefreshPolicy::Off;
    chart
}

fn cached_names(fixture: &Fixture, cx: &mut TestAppContext) -> Vec<String> {
    cx.update(|cx| {
        fixture
            .app_state
            .read(cx)
            .saved_charts
            .all_charts()
            .iter()
            .map(|chart| chart.name.clone())
            .collect()
    })
}

#[gpui::test]
fn a_chart_created_by_another_process_reaches_the_manager(cx: &mut TestAppContext) {
    let mut fixture = fixture(cx);
    poll(cx);
    let created = chart("latency", fixture.profile_id);

    fixture.other_charts.upsert(created.clone()).unwrap();
    poll(cx);

    assert_eq!(cached_names(&fixture, cx), vec!["latency"]);
    assert_eq!(*fixture.events.borrow(), vec![vec![created.id]]);
}

#[gpui::test]
fn a_chart_changed_by_another_process_reaches_the_manager(cx: &mut TestAppContext) {
    let mut fixture = fixture(cx);
    let mut stored = chart("latency", fixture.profile_id);
    fixture.other_charts.upsert(stored.clone()).unwrap();
    poll(cx);

    stored.source = SavedChartSource::Query {
        query: "SELECT 2".to_string(),
    };
    fixture.other_charts.upsert(stored.clone()).unwrap();
    poll(cx);

    let source = cx.update(|cx| {
        fixture
            .app_state
            .read(cx)
            .saved_charts
            .chart_by_id(stored.id)
            .map(|chart| chart.source.clone())
    });
    assert_eq!(source, Some(stored.source));
    assert_eq!(fixture.events.borrow().len(), 2);
}

#[gpui::test]
fn a_chart_deleted_by_another_process_leaves_the_manager(cx: &mut TestAppContext) {
    let mut fixture = fixture(cx);
    let stored = chart("latency", fixture.profile_id);
    fixture.other_charts.upsert(stored.clone()).unwrap();
    poll(cx);

    fixture.other_charts.delete_chart(stored.id).unwrap();
    poll(cx);

    assert!(cached_names(&fixture, cx).is_empty());
    assert_eq!(fixture.events.borrow().last(), Some(&vec![stored.id]));
}

#[gpui::test]
fn an_unrelated_write_emits_nothing(cx: &mut TestAppContext) {
    let mut fixture = fixture(cx);
    fixture
        .other_charts
        .upsert(chart("latency", fixture.profile_id))
        .unwrap();
    poll(cx);
    fixture.events.borrow_mut().clear();

    test_support::insert_connection_profile(
        &fixture.other,
        &Uuid::new_v4().to_string(),
        "unrelated",
    )
    .unwrap();
    poll(cx);

    assert!(fixture.events.borrow().is_empty());
}

#[gpui::test]
fn a_reload_does_not_undo_a_pending_local_write(cx: &mut TestAppContext) {
    let mut fixture = fixture(cx);
    poll(cx);
    let local = chart("local", fixture.profile_id);

    let pending = cx.update(|cx| {
        fixture.app_state.update(cx, |state, _| {
            state
                .saved_charts
                .begin_upserts(std::slice::from_ref(&local))
        })
    });
    fixture
        .other_charts
        .upsert(chart("external", fixture.profile_id))
        .unwrap();
    poll(cx);

    let latest = cx.update(|cx| {
        fixture
            .app_state
            .read(cx)
            .saved_charts
            .latest_chart(local.id)
            .map(|chart| chart.name.clone())
    });
    assert_eq!(latest.as_deref(), Some("local"));
    assert!(fixture.events.borrow().is_empty(), "the reload waits");

    cx.update(|cx| {
        fixture.app_state.update(cx, |state, _| {
            state
                .saved_charts
                .complete_upserts(pending.sequence, Vec::new(), &[local.id]);
        })
    });
    poll(cx);

    assert_eq!(cached_names(&fixture, cx), vec!["external"]);
}

#[gpui::test]
fn the_apps_own_write_emits_nothing(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    poll(cx);

    cx.update(|cx| {
        save_chart(
            &fixture.app_state,
            chart("local", fixture.profile_id),
            cx,
            |result, _| result.unwrap(),
        );
    });
    poll(cx);

    assert_eq!(cached_names(&fixture, cx), vec!["local"]);
    assert!(fixture.events.borrow().is_empty());
}
