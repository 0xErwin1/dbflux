#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::cell::RefCell;
use std::rc::Rc;

use dbflux_components::saved_chart::SavedChartSource;
use dbflux_components::{SavedChart, SavedChartRefreshPolicy};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use gpui::{AppContext as _, Entity, TestAppContext};
use uuid::Uuid;

use crate::app_state_entity::AppStateEntity;
use crate::saved_chart_manager::writes::{
    BatchFailure, delete_chart, duplicate_chart, rename_chart, save_chart, save_charts,
};

type Results<T> = Rc<RefCell<Vec<Result<T, String>>>>;

struct Fixture {
    app_state: Entity<AppStateEntity>,
    profile_id: Uuid,
}

fn fixture(cx: &mut TestAppContext) -> Fixture {
    let profile_id = Uuid::new_v4();
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let runtime = StorageRuntime::in_memory().expect("in-memory storage runtime");
            test_support::insert_connection_profile(
                &runtime,
                &profile_id.to_string(),
                "test-profile",
            )
            .expect("insert the profile the charts belong to");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });

    Fixture {
        app_state,
        profile_id,
    }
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
            binding: dbflux_components::chart::BindingSpec::default(),
            track_source_indices: false,
            y_scale: dbflux_components::chart::YScale::Linear,
        },
        dbflux_components::chart::BindingSpec::default(),
    );
    chart.refresh_policy = SavedChartRefreshPolicy::Off;
    chart
}

fn query_of(chart: &SavedChart) -> &str {
    match &chart.source {
        SavedChartSource::Query { query } => query,
        other => panic!("expected a query chart, got {other:?}"),
    }
}

fn with_query(mut chart: SavedChart, query: &str) -> SavedChart {
    chart.source = SavedChartSource::Query {
        query: query.to_string(),
    };
    chart
}

/// What the repository holds, read fresh (not the cache).
fn stored(cx: &mut TestAppContext, fixture: &Fixture) -> Vec<SavedChart> {
    let manager = fixture.app_state.read_with(cx, |state, _| {
        crate::saved_chart_manager::SavedChartManager::new(state.saved_charts.repo())
    });

    let mut charts = manager.all_charts().to_vec();
    charts.sort_by(|a, b| a.name.cmp(&b.name));
    charts
}

fn cached(cx: &mut TestAppContext, fixture: &Fixture) -> Vec<SavedChart> {
    let mut charts = fixture
        .app_state
        .read_with(cx, |state, _| state.saved_charts.all_charts().to_vec());
    charts.sort_by(|a, b| a.name.cmp(&b.name));
    charts
}

/// What a chart is, for comparing the cache with the repository (`SavedChart`
/// has no `PartialEq`).
fn summary(charts: &[SavedChart]) -> Vec<(Uuid, String, String)> {
    charts
        .iter()
        .map(|chart| (chart.id, chart.name.clone(), query_of(chart).to_string()))
        .collect()
}

fn names(charts: &[SavedChart]) -> Vec<&str> {
    charts.iter().map(|chart| chart.name.as_str()).collect()
}

fn break_table(cx: &mut TestAppContext, fixture: &Fixture) {
    fixture.app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "ALTER TABLE viz_saved_charts RENAME TO viz_saved_charts_gone",
        )
        .expect("break the table");
    });
}

fn start_save(cx: &mut TestAppContext, fixture: &Fixture, chart: SavedChart) -> Results<()> {
    let results: Results<()> = Rc::default();
    let sink = results.clone();

    cx.update(|cx| {
        save_chart(&fixture.app_state, chart, cx, move |result, _| {
            sink.borrow_mut().push(result.map_err(|e| e.to_string()))
        })
    });

    results
}

fn start_delete(cx: &mut TestAppContext, fixture: &Fixture, id: Uuid) -> Results<()> {
    let results: Results<()> = Rc::default();
    let sink = results.clone();

    cx.update(|cx| {
        delete_chart(&fixture.app_state, id, cx, move |result, _| {
            sink.borrow_mut().push(result.map_err(|e| e.to_string()))
        })
    });

    results
}

fn start_rename(cx: &mut TestAppContext, fixture: &Fixture, id: Uuid, name: &str) -> Results<()> {
    let results: Results<()> = Rc::default();
    let sink = results.clone();

    cx.update(|cx| {
        rename_chart(
            &fixture.app_state,
            id,
            name.to_string(),
            cx,
            move |result, _| sink.borrow_mut().push(result.map_err(|e| e.to_string())),
        )
    })
    .expect("the chart is known");

    results
}

/// Seeds a chart through the repository and the cache, as a loaded one.
fn seed(cx: &mut TestAppContext, fixture: &Fixture, chart: SavedChart) -> SavedChart {
    start_save(cx, fixture, chart.clone());
    cx.run_until_parked();

    chart
}

// ---- requirement 1: the repository is written off the foreground ------------

#[gpui::test]
fn a_save_reaches_the_repository_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = chart("latency", fixture.profile_id);

    let results = start_save(cx, &fixture, chart.clone());

    assert!(stored(cx, &fixture).is_empty(), "nothing stored yet");
    assert!(
        cached(cx, &fixture).is_empty(),
        "the cache waits for the write"
    );
    assert!(results.borrow().is_empty(), "no result before the executor");

    cx.run_until_parked();

    assert_eq!(results.borrow().as_slice(), [Ok(())]);
    assert_eq!(names(&stored(cx, &fixture)), ["latency"]);
    assert_eq!(
        summary(&cached(cx, &fixture)),
        summary(&stored(cx, &fixture))
    );
    assert_eq!(cached(cx, &fixture)[0].id, chart.id);
}

#[gpui::test]
fn a_delete_reaches_the_repository_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = seed(cx, &fixture, chart("latency", fixture.profile_id));

    let results = start_delete(cx, &fixture, chart.id);

    assert_eq!(names(&stored(cx, &fixture)), ["latency"], "not deleted yet");
    assert_eq!(names(&cached(cx, &fixture)), ["latency"]);
    assert!(results.borrow().is_empty());

    cx.run_until_parked();

    assert_eq!(results.borrow().as_slice(), [Ok(())]);
    assert!(stored(cx, &fixture).is_empty());
    assert!(cached(cx, &fixture).is_empty());
}

#[gpui::test]
fn a_rename_reaches_the_repository_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = seed(cx, &fixture, chart("before", fixture.profile_id));

    let results = start_rename(cx, &fixture, chart.id, "after");

    assert_eq!(names(&stored(cx, &fixture)), ["before"]);
    assert_eq!(names(&cached(cx, &fixture)), ["before"]);
    assert!(results.borrow().is_empty());

    cx.run_until_parked();

    assert_eq!(results.borrow().as_slice(), [Ok(())]);
    assert_eq!(names(&stored(cx, &fixture)), ["after"]);
    assert_eq!(
        summary(&cached(cx, &fixture)),
        summary(&stored(cx, &fixture))
    );
    assert!(
        cached(cx, &fixture)[0].updated_at >= chart.updated_at,
        "a rename bumps updated_at"
    );
}

#[gpui::test]
fn a_duplicate_reaches_the_repository_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = seed(cx, &fixture, chart("original", fixture.profile_id));
    let results: Results<()> = Rc::default();
    let sink = results.clone();

    let new_id = cx
        .update(|cx| {
            duplicate_chart(&fixture.app_state, chart.id, cx, move |result, _| {
                sink.borrow_mut().push(result.map_err(|e| e.to_string()))
            })
        })
        .expect("the chart is known");

    assert_ne!(new_id, chart.id);
    assert_eq!(stored(cx, &fixture).len(), 1, "not duplicated yet");
    assert_eq!(cached(cx, &fixture).len(), 1);
    assert!(results.borrow().is_empty());

    cx.run_until_parked();

    assert_eq!(results.borrow().as_slice(), [Ok(())]);
    assert_eq!(
        names(&stored(cx, &fixture)),
        ["Copy of original", "original"]
    );
    assert_eq!(
        summary(&cached(cx, &fixture)),
        summary(&stored(cx, &fixture))
    );
    assert!(cached(cx, &fixture).iter().any(|c| c.id == new_id));
}

#[gpui::test]
fn a_batch_reaches_the_repository_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let charts = vec![
        chart("one", fixture.profile_id),
        chart("two", fixture.profile_id),
    ];
    let results: Results<()> = Rc::default();
    let sink = results.clone();

    cx.update(|cx| {
        save_charts(&fixture.app_state, charts, cx, move |result, _| {
            sink.borrow_mut()
                .push(result.map_err(|e| e.error.to_string()))
        })
    });

    assert!(stored(cx, &fixture).is_empty());
    assert!(cached(cx, &fixture).is_empty());

    cx.run_until_parked();

    assert_eq!(results.borrow().as_slice(), [Ok(())]);
    assert_eq!(names(&stored(cx, &fixture)), ["one", "two"]);
    assert_eq!(
        summary(&cached(cx, &fixture)),
        summary(&stored(cx, &fixture))
    );
}

// ---- requirement 2: order ---------------------------------------------------

#[gpui::test]
fn two_saves_of_one_chart_apply_in_request_order(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let first = with_query(chart("latency", fixture.profile_id), "SELECT 1");
    let second = with_query(first.clone(), "SELECT 2");

    start_save(cx, &fixture, first);
    start_save(cx, &fixture, second);
    cx.run_until_parked();

    assert_eq!(query_of(&stored(cx, &fixture)[0]), "SELECT 2");
    assert_eq!(query_of(&cached(cx, &fixture)[0]), "SELECT 2");
}

#[gpui::test]
fn a_delete_requested_after_a_save_wins_and_a_save_after_a_delete_wins(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let gone = chart("gone", fixture.profile_id);
    let back = seed(cx, &fixture, chart("back", fixture.profile_id));

    start_save(cx, &fixture, gone.clone());
    start_delete(cx, &fixture, gone.id);
    start_delete(cx, &fixture, back.id);
    start_save(cx, &fixture, with_query(back.clone(), "SELECT 9"));
    cx.run_until_parked();

    assert_eq!(names(&stored(cx, &fixture)), ["back"]);
    assert_eq!(query_of(&stored(cx, &fixture)[0]), "SELECT 9");
    assert_eq!(
        summary(&cached(cx, &fixture)),
        summary(&stored(cx, &fixture))
    );
}

#[gpui::test]
fn a_rename_keeps_a_save_that_is_still_waiting_for_its_turn(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = seed(cx, &fixture, chart("before", fixture.profile_id));

    start_save(cx, &fixture, with_query(chart.clone(), "SELECT 2"));
    start_rename(cx, &fixture, chart.id, "after");
    cx.run_until_parked();

    let stored = stored(cx, &fixture);
    assert_eq!(stored[0].name, "after");
    assert_eq!(
        query_of(&stored[0]),
        "SELECT 2",
        "the earlier edit survives"
    );
    assert_eq!(summary(&cached(cx, &fixture)), summary(&stored));
}

#[gpui::test]
fn renaming_or_duplicating_a_chart_with_a_pending_delete_is_refused(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = seed(cx, &fixture, chart("latency", fixture.profile_id));
    start_delete(cx, &fixture, chart.id);

    let renamed =
        cx.update(|cx| rename_chart(&fixture.app_state, chart.id, "x".into(), cx, |_, _| {}));
    let duplicated = cx.update(|cx| duplicate_chart(&fixture.app_state, chart.id, cx, |_, _| {}));
    cx.run_until_parked();

    assert!(renamed.is_err());
    assert!(duplicated.is_err());
    assert!(stored(cx, &fixture).is_empty());
}

#[gpui::test]
fn renaming_an_unknown_chart_is_refused_before_anything_is_requested(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let called = Rc::new(RefCell::new(false));
    let flag = called.clone();

    let refused = cx.update(|cx| {
        rename_chart(
            &fixture.app_state,
            Uuid::new_v4(),
            "x".into(),
            cx,
            move |_, _| *flag.borrow_mut() = true,
        )
    });
    cx.run_until_parked();

    assert!(refused.is_err());
    assert!(!*called.borrow());
}

#[gpui::test]
fn a_stale_result_never_replaces_a_newer_one(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let old = with_query(chart("latency", fixture.profile_id), "SELECT 1");
    let new = with_query(old.clone(), "SELECT 2");

    fixture.app_state.update(cx, |state, _| {
        let first = state.saved_charts.begin_upserts(std::slice::from_ref(&old));
        let second = state.saved_charts.begin_upserts(std::slice::from_ref(&new));

        // The completions reach the foreground in the opposite order.
        state
            .saved_charts
            .complete_upserts(second.sequence, vec![new.clone()], &[new.id]);
        state
            .saved_charts
            .complete_upserts(first.sequence, vec![old.clone()], &[old.id]);
    });

    assert_eq!(query_of(&cached(cx, &fixture)[0]), "SELECT 2");
}

#[gpui::test]
fn a_stale_save_never_brings_back_a_deleted_chart(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = chart("latency", fixture.profile_id);

    fixture.app_state.update(cx, |state, _| {
        let save = state
            .saved_charts
            .begin_upserts(std::slice::from_ref(&chart));
        let delete = state.saved_charts.begin_delete(chart.id);

        state
            .saved_charts
            .complete_delete(delete.sequence, chart.id, true);
        state
            .saved_charts
            .complete_upserts(save.sequence, vec![chart.clone()], &[chart.id]);
    });

    assert!(cached(cx, &fixture).is_empty());
}

// ---- requirement 3: cache and failures --------------------------------------

#[gpui::test]
fn a_failed_save_reports_the_error_and_leaves_the_cache(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let kept = seed(cx, &fixture, chart("kept", fixture.profile_id));
    break_table(cx, &fixture);

    let results = start_save(cx, &fixture, chart("new", fixture.profile_id));
    let overwrite = start_save(cx, &fixture, with_query(kept.clone(), "SELECT 2"));
    cx.run_until_parked();

    assert!(results.borrow()[0].is_err());
    assert!(overwrite.borrow()[0].is_err());
    assert_eq!(names(&cached(cx, &fixture)), ["kept"]);
    assert_eq!(query_of(&cached(cx, &fixture)[0]), "SELECT 1");
}

#[gpui::test]
fn a_failed_delete_keeps_the_chart_in_the_cache(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = seed(cx, &fixture, chart("kept", fixture.profile_id));
    break_table(cx, &fixture);

    let results = start_delete(cx, &fixture, chart.id);
    cx.run_until_parked();

    assert!(results.borrow()[0].is_err());
    assert_eq!(names(&cached(cx, &fixture)), ["kept"]);
    assert_eq!(
        fixture
            .app_state
            .read_with(cx, |state, _| state
                .saved_charts
                .latest_chart(chart.id)
                .cloned())
            .map(|c| c.name),
        Some("kept".to_string()),
        "a failed delete leaves no pending delete behind"
    );
}

#[gpui::test]
fn a_failed_rename_and_duplicate_leave_the_cache(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = seed(cx, &fixture, chart("before", fixture.profile_id));
    break_table(cx, &fixture);

    let renamed = start_rename(cx, &fixture, chart.id, "after");
    let duplicated: Results<()> = Rc::default();
    let sink = duplicated.clone();
    cx.update(|cx| {
        duplicate_chart(&fixture.app_state, chart.id, cx, move |result, _| {
            sink.borrow_mut().push(result.map_err(|e| e.to_string()))
        })
    })
    .expect("requested");
    cx.run_until_parked();

    assert!(renamed.borrow()[0].is_err());
    assert!(duplicated.borrow()[0].is_err());
    assert_eq!(names(&cached(cx, &fixture)), ["before"]);
}

#[gpui::test]
fn a_failed_batch_reports_the_failing_chart_and_caches_only_what_was_stored(
    cx: &mut TestAppContext,
) {
    let fixture = fixture(cx);
    let ok = chart("ok", fixture.profile_id);
    // A profile that does not exist violates the foreign key.
    let rejected = chart("rejected", Uuid::new_v4());
    let skipped = chart("skipped", fixture.profile_id);
    let failure: Rc<RefCell<Option<BatchFailure>>> = Rc::default();
    let sink = failure.clone();

    cx.update(|cx| {
        save_charts(
            &fixture.app_state,
            vec![ok, rejected, skipped],
            cx,
            move |result, _| *sink.borrow_mut() = result.err(),
        )
    });
    cx.run_until_parked();

    assert_eq!(
        failure.borrow().as_ref().expect("the batch failed").index,
        1
    );
    assert_eq!(names(&cached(cx, &fixture)), ["ok"]);
    assert_eq!(names(&stored(cx, &fixture)), ["ok"]);
}

// ---- the manager's own pending state ----------------------------------------

#[gpui::test]
fn the_latest_chart_includes_a_write_that_has_not_landed(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let chart = chart("latency", fixture.profile_id);

    start_save(cx, &fixture, chart.clone());

    let latest = fixture.app_state.read_with(cx, |state, _| {
        state.saved_charts.latest_chart(chart.id).cloned()
    });
    assert_eq!(latest.map(|c| c.name), Some("latency".to_string()));
    assert!(
        fixture.app_state.read_with(cx, |state, _| state
            .saved_charts
            .chart_by_id(chart.id)
            .is_none()),
        "reads of the cache stay as they were"
    );

    cx.run_until_parked();

    assert!(fixture.app_state.read_with(cx, |state, _| {
        state.saved_charts.chart_by_id(chart.id).is_some()
    }));
}

#[gpui::test]
fn a_write_waits_for_every_write_requested_before_it(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let first = chart("first", fixture.profile_id);
    let second = chart("second", fixture.profile_id);
    let (one, two) = fixture.app_state.update(cx, |state, _| {
        (
            state
                .saved_charts
                .begin_upserts(std::slice::from_ref(&first)),
            state
                .saved_charts
                .begin_upserts(std::slice::from_ref(&second)),
        )
    });
    assert!(one.sequence < two.sequence);
    let (one, mut two) = (one.turn, two.turn);
    let went: Rc<RefCell<bool>> = Rc::default();
    let flag = went.clone();

    cx.update(|cx| {
        cx.spawn(async move |_| {
            two.wait().await;
            *flag.borrow_mut() = true;
        })
        .detach();
    });
    cx.run_until_parked();
    assert!(
        !*went.borrow(),
        "the second holds back while the first runs"
    );

    drop(one);
    cx.run_until_parked();
    assert!(*went.borrow());
}
