#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use dbflux_components::chart::{AxisKind, AxisSpec, BindingSpec, ChartKind, ChartSpec};
use dbflux_components::saved_chart::{SavedChart, SavedChartSource};
use dbflux_core::{ColumnKind, ColumnMeta, QueryResult, Value};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::saved_chart_manager::SavedChartManager;
use dbflux_ui_base::saved_chart_manager::watch::{POLL_INTERVAL, watch_saved_charts};
use gpui::{AppContext as _, Entity, Task, TestAppContext, VisualTestContext};
use uuid::Uuid;

use super::super::{ChartDocument, ExecState, PendingResult};
use crate::handle::DocumentEvent;
use crate::types::DocumentState;

struct Fixture<'a> {
    document: Entity<ChartDocument>,
    window: &'a mut VisualTestContext,
    /// Writes as another process does, through its own database connection.
    other: SavedChartManager,
    stored: SavedChart,
    _watch: Task<()>,
}

fn bindings(y: Vec<usize>) -> BindingSpec {
    BindingSpec {
        x: 0,
        y,
        ..Default::default()
    }
}

fn saved_chart(profile_id: Uuid) -> SavedChart {
    let spec = ChartSpec {
        kind: ChartKind::Bar,
        x_axis: AxisSpec {
            column_index: 0,
            label: "ts".to_string(),
            kind: AxisKind::Time,
            unit: None,
        },
        series: Vec::new(),
        legend_visible: false,
        decimation_threshold: 10_000,
        binding: bindings(vec![2]),
        track_source_indices: false,
        y_scale: dbflux_components::chart::YScale::Linear,
    };

    SavedChart::new_query(
        "latency".to_string(),
        profile_id,
        "SELECT 1".to_string(),
        spec,
        bindings(vec![2]),
    )
}

fn result() -> QueryResult {
    let column = |name: &str, kind| ColumnMeta {
        name: name.to_string(),
        type_name: String::new(),
        kind,
        nullable: false,
        is_primary_key: false,
    };

    QueryResult::table(
        vec![
            column("ts", ColumnKind::Timestamp),
            column("p50", ColumnKind::Float),
            column("p99", ColumnKind::Float),
        ],
        vec![vec![Value::Int(1), Value::Float(1.0), Value::Float(2.0)]],
        None,
        std::time::Duration::ZERO,
    )
}

fn open_saved<'a>(cx: &'a mut TestAppContext) -> Fixture<'a> {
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
    let watch = cx.update(|cx| watch_saved_charts(&app_state, cx));

    let (document, window) = cx.add_window_view({
        let app_state = app_state.clone();
        let stored = stored.clone();
        move |window, cx| {
            ChartDocument::from_saved(&stored, app_state, window, cx).expect("query chart")
        }
    });
    window.update(|_, cx| {
        document.update(cx, |document, cx| {
            document.pending_run_on_first_render = false;
            document.show_result_for_test(result(), cx);
        })
    });

    Fixture {
        document,
        window,
        other,
        stored,
        _watch: watch,
    }
}

impl Fixture<'_> {
    fn poll(&mut self) {
        self.window.run_until_parked();
        self.window.executor().advance_clock(POLL_INTERVAL);
        self.window.run_until_parked();
    }

    fn change_elsewhere(&mut self) {
        self.stored.name = "errors".to_string();
        self.stored.source = SavedChartSource::Query {
            query: "SELECT 2".to_string(),
        };
        self.stored.chart_spec.kind = ChartKind::Scatter;
        self.stored.chart_spec.binding = bindings(vec![1, 2]);
        self.stored.bindings = bindings(vec![1, 2]);
        self.other
            .upsert(self.stored.clone())
            .expect("chart changed");
        self.poll();
    }

    fn toasts(&mut self) -> usize {
        self.window.run_until_parked();
        self.window.update(|_, cx| {
            let host = cx
                .global::<dbflux_ui_base::toast::ToastGlobal>()
                .host
                .clone();
            host.read(cx).toast_count()
        })
    }

    /// Title, query, kind and Y columns as the document shows them.
    fn shown(&mut self) -> (String, String, ChartKind, Vec<usize>) {
        let document = self.document.clone();
        self.window.update(|_, cx| {
            let document = document.read(cx);
            (
                document.title(),
                document.query.clone(),
                document.chart_kind(cx),
                document.active_bindings(cx).y,
            )
        })
    }
}

#[gpui::test]
fn a_saved_chart_opens_with_its_stored_kind_and_columns(cx: &mut TestAppContext) {
    let mut fixture = open_saved(cx);

    let (_, _, kind, y) = fixture.shown();

    assert_eq!((kind, y), (ChartKind::Bar, vec![2]));
}

#[gpui::test]
fn a_document_without_edits_follows_the_stored_chart(cx: &mut TestAppContext) {
    let mut fixture = open_saved(cx);

    fixture.change_elsewhere();

    assert_eq!(
        fixture.shown(),
        (
            "errors".to_string(),
            "SELECT 2".to_string(),
            ChartKind::Scatter,
            vec![1, 2]
        )
    );
}

#[gpui::test]
fn a_query_changed_elsewhere_does_not_run_while_disconnected(cx: &mut TestAppContext) {
    let mut fixture = open_saved(cx);
    let before = fixture.toasts();

    fixture.change_elsewhere();

    assert_eq!(fixture.toasts(), before);
}

#[gpui::test]
fn unsaved_edits_survive_a_change_made_elsewhere(cx: &mut TestAppContext) {
    let mut fixture = open_saved(cx);
    let document = fixture.document.clone();
    fixture.window.update(|_, cx| {
        document.update(cx, |document, cx| {
            document.apply_chart_kind(ChartKind::Line, cx);
            document.apply_binding_spec(bindings(vec![1]), cx);
        })
    });

    fixture.change_elsewhere();

    assert_eq!(
        fixture.shown(),
        (
            "errors".to_string(),
            "SELECT 2".to_string(),
            ChartKind::Line,
            vec![1]
        )
    );
}

#[gpui::test]
fn a_document_of_a_chart_deleted_elsewhere_stays_as_it_was(cx: &mut TestAppContext) {
    let mut fixture = open_saved(cx);
    let before = fixture.shown();

    fixture
        .other
        .delete_chart(fixture.stored.id)
        .expect("chart deleted");
    fixture.poll();

    assert_eq!(fixture.shown(), before);
}

#[gpui::test]
fn stored_columns_the_result_does_not_have_fall_back_to_detection(cx: &mut TestAppContext) {
    let mut fixture = open_saved(cx);

    fixture.stored.chart_spec.binding = bindings(vec![9]);
    fixture.stored.bindings = bindings(vec![9]);
    fixture
        .other
        .upsert(fixture.stored.clone())
        .expect("chart changed");
    fixture.poll();

    let (_, _, _, y) = fixture.shown();
    assert_eq!(y, [1, 2], "both numeric columns are detected");
}

/// The result of the old query arrived but was not drawn when the query
/// changed: it is dropped, and the run ends because no other one follows.
#[gpui::test]
fn a_result_of_the_old_query_is_dropped_when_the_query_changes(cx: &mut TestAppContext) {
    let fixture = open_saved(cx);
    let document = fixture.document.clone();
    let finished = std::rc::Rc::new(std::cell::Cell::new(0));

    let mut changed = fixture.stored.clone();
    changed.source = SavedChartSource::Query {
        query: "SELECT 2".to_string(),
    };
    fixture.window.update(|_, cx| {
        let seen = finished.clone();
        cx.subscribe(&document, move |_, event: &DocumentEvent, _| {
            if matches!(event, DocumentEvent::ExecutionFinished) {
                seen.set(seen.get() + 1);
            }
        })
        .detach();

        document.update(cx, |document, cx| {
            let (task_id, _token) = document.runner.start_primary_for_target(
                dbflux_core::TaskKind::Query,
                "chart",
                None,
                cx,
            );
            document.exec_state = ExecState::Running;
            document.state = DocumentState::Executing;
            document.pending_result = Some(PendingResult {
                task_id,
                result: Ok(result()),
            });

            let app_state = document.app_state.clone();
            app_state.update(cx, |state, _| {
                state.saved_charts.upsert(changed.clone()).expect("stored")
            });
            assert!(!document.follow_saved_chart(&[changed.id], cx));

            assert!(document.pending_result.is_none());
            assert!(!document.runner.has_primary_occupant());
            assert_eq!(document.state, DocumentState::Clean);
        });
    });
    fixture.window.run_until_parked();

    assert_eq!(finished.get(), 1, "the end of the run is announced once");
}

/// The driver cannot stop the query of the old source, so its worker answers
/// later. Its token is cancelled, which makes the worker drop the answer.
#[gpui::test]
fn a_run_of_the_old_query_that_cannot_be_stopped_is_not_waited_for(cx: &mut TestAppContext) {
    let fixture = open_saved(cx);
    let document = fixture.document.clone();
    let mut changed = fixture.stored.clone();
    changed.source = SavedChartSource::Query {
        query: "SELECT 2".to_string(),
    };

    fixture.window.update(|_, cx| {
        document.update(cx, |document, cx| {
            let (task_id, token) = document.runner.start_primary_for_target(
                dbflux_core::TaskKind::Query,
                "chart",
                None,
                cx,
            );
            document.app_state.update(cx, |state, _| {
                state
                    .tasks_mut()
                    .mark_point_of_no_return(task_id, "no way to stop it");
            });
            document.exec_state = ExecState::Running;
            document.state = DocumentState::Executing;

            let app_state = document.app_state.clone();
            app_state.update(cx, |state, _| {
                state.saved_charts.upsert(changed.clone()).expect("stored")
            });
            document.follow_saved_chart(&[changed.id], cx);

            assert!(token.is_cancelled());
            assert!(!document.runner.has_primary_occupant());
        });
    });
}

/// The run that replaces a stopped one ends for both, so a dashboard keeps the
/// place of the panel until then.
#[gpui::test]
fn a_stopped_run_does_not_announce_its_end_while_its_replacement_waits(cx: &mut TestAppContext) {
    let fixture = open_saved(cx);
    let document = fixture.document.clone();

    let finished = std::rc::Rc::new(std::cell::Cell::new(0));

    fixture.window.update(|_, cx| {
        let seen = finished.clone();
        cx.subscribe(&document, move |_, event: &DocumentEvent, _| {
            if matches!(event, DocumentEvent::ExecutionFinished) {
                seen.set(seen.get() + 1);
            }
        })
        .detach();

        document.update(cx, |document, cx| {
            let (task_id, _token) = document.runner.start_primary_for_target(
                dbflux_core::TaskKind::Query,
                "chart",
                None,
                cx,
            );
            document.state = DocumentState::Executing;
            document.runner.abandon_primary(cx);
            document.pending_chart_reexecute = true;
            document.cancelled_run_stopped(task_id, cx);

            assert_eq!(document.state, DocumentState::Executing);
        });
    });
    assert_eq!(finished.get(), 0, "the replacement still has to end");

    // Without a connection no run starts, which ends the wait.
    fixture.window.update(|window, cx| {
        document.update(cx, |document, cx| {
            document.pending_chart_reexecute = false;
            document.request_reexecute(window, cx);

            assert_eq!(document.state, DocumentState::Clean);
        });
    });
    assert_eq!(finished.get(), 1);
}
