#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::cell::RefCell;
use std::rc::Rc;

use chrono::Utc;
use dbflux_components::SavedChartRefreshPolicy;
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::test_support;
use gpui::{AppContext as _, Entity, TestAppContext};
use uuid::Uuid;

use crate::app_state_entity::AppStateEntity;
use crate::dashboard_manager::writes::{
    append_panels, create_dashboard, delete_dashboard, duplicate_dashboard, remove_panel,
    rename_dashboard, resize_panel, save_dashboard, update_panel_position,
    update_panel_title_override, update_shared_refresh_policy,
};
use crate::dashboard_manager::{
    Dashboard, DashboardManager, DashboardPanel, DashboardPanelDraft, DashboardPanelKind,
    DashboardWrite, NewDashboard, Stored,
};

type Results = Rc<RefCell<Vec<Result<(), String>>>>;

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
            .expect("insert the profile the dashboards belong to");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });

    Fixture {
        app_state,
        profile_id,
    }
}

fn dashboard(name: &str, profile_id: Uuid) -> Dashboard {
    let now = Utc::now();

    Dashboard {
        id: Uuid::new_v4(),
        name: name.to_string(),
        description: None,
        profile_id: Some(profile_id),
        shared_time_range_preset: None,
        shared_refresh_policy: SavedChartRefreshPolicy::Off,
        grid_columns: 12,
        created_at: now,
        updated_at: now,
    }
}

fn panel(dashboard_id: Uuid, index: u32) -> DashboardPanel {
    DashboardPanel {
        dashboard_id,
        panel_index: index,
        kind: DashboardPanelKind::Divider {
            markdown: format!("panel {index}"),
        },
        title_override: None,
        grid_row: index * 2,
        grid_column: 0,
        grid_width: 12,
        grid_height: 2,
    }
}

fn chart_draft() -> DashboardPanelDraft {
    DashboardPanelDraft::Chart {
        saved_chart_id: Uuid::new_v4(),
        layout: None,
    }
}

fn collect(
    results: &Results,
) -> impl FnOnce(Result<(), dbflux_storage::error::StorageError>, &mut gpui::App) + 'static {
    let sink = results.clone();

    move |result, _| sink.borrow_mut().push(result.map_err(|e| e.to_string()))
}

/// What the repositories hold, read fresh (not the cache).
fn stored(cx: &mut TestAppContext, fixture: &Fixture) -> DashboardManager {
    fixture.app_state.read_with(cx, |state, _| {
        let (dashboards, panels) = state.dashboards.repos();
        DashboardManager::new(dashboards, panels)
    })
}

fn names(manager: &DashboardManager) -> Vec<String> {
    let mut names: Vec<String> = manager
        .all_dashboards()
        .iter()
        .map(|d| d.name.clone())
        .collect();
    names.sort();
    names
}

fn indices(panels: &[DashboardPanel]) -> Vec<u32> {
    panels.iter().map(|p| p.panel_index).collect()
}

fn cached_names(cx: &mut TestAppContext, fixture: &Fixture) -> Vec<String> {
    fixture
        .app_state
        .read_with(cx, |state, _| names(&state.dashboards))
}

fn cached_panels(cx: &mut TestAppContext, fixture: &Fixture, id: Uuid) -> Vec<DashboardPanel> {
    fixture.app_state.read_with(cx, |state, _| {
        state.dashboards.panels_for_dashboard(id).to_vec()
    })
}

fn stored_panels(cx: &mut TestAppContext, fixture: &Fixture, id: Uuid) -> Vec<DashboardPanel> {
    stored(cx, fixture).panels_for_dashboard(id).to_vec()
}

fn cached_dashboard(cx: &mut TestAppContext, fixture: &Fixture, id: Uuid) -> Option<Dashboard> {
    fixture
        .app_state
        .read_with(cx, |state, _| state.dashboards.dashboard_by_id(id).cloned())
}

fn break_table(cx: &mut TestAppContext, fixture: &Fixture, table: &str) {
    fixture.app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            &format!("ALTER TABLE {table} RENAME TO {table}_gone"),
        )
        .expect("break the table");
    });
}

fn start_save(
    cx: &mut TestAppContext,
    fixture: &Fixture,
    dashboard: Dashboard,
    panels: Vec<DashboardPanel>,
) -> Results {
    let results = Results::default();

    cx.update(|cx| save_dashboard(&fixture.app_state, dashboard, panels, cx, collect(&results)))
        .expect("requested");

    results
}

fn start_delete(cx: &mut TestAppContext, fixture: &Fixture, id: Uuid) -> Results {
    let results = Results::default();

    cx.update(|cx| delete_dashboard(&fixture.app_state, id, cx, collect(&results)));

    results
}

fn start_rename(cx: &mut TestAppContext, fixture: &Fixture, id: Uuid, name: &str) -> Results {
    let results = Results::default();

    cx.update(|cx| {
        rename_dashboard(
            &fixture.app_state,
            id,
            name.to_string(),
            cx,
            collect(&results),
        )
    })
    .expect("the dashboard is known");

    results
}

fn start_append(cx: &mut TestAppContext, fixture: &Fixture, id: Uuid, count: usize) -> Results {
    let results = Results::default();
    let drafts = (0..count).map(|_| chart_draft()).collect();

    cx.update(|cx| append_panels(&fixture.app_state, id, drafts, cx, collect(&results)))
        .expect("the dashboard is known");

    results
}

/// Seeds a dashboard and its panels through the repositories and the cache.
fn seed(
    cx: &mut TestAppContext,
    fixture: &Fixture,
    name: &str,
    panel_count: u32,
) -> (Dashboard, Vec<DashboardPanel>) {
    let dashboard = dashboard(name, fixture.profile_id);
    let panels: Vec<DashboardPanel> = (0..panel_count).map(|i| panel(dashboard.id, i)).collect();

    start_save(cx, fixture, dashboard.clone(), panels.clone());
    cx.run_until_parked();

    (dashboard, panels)
}

// ---- requirement 1: the repositories are written off the foreground ---------

#[gpui::test]
fn a_save_reaches_the_repositories_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let dashboard = dashboard("ops", fixture.profile_id);
    let panels = vec![panel(dashboard.id, 0), panel(dashboard.id, 1)];

    let results = start_save(cx, &fixture, dashboard.clone(), panels);

    assert!(
        names(&stored(cx, &fixture)).is_empty(),
        "nothing stored yet"
    );
    assert!(cached_names(cx, &fixture).is_empty(), "the cache waits");
    assert!(results.borrow().is_empty(), "no result before the executor");

    cx.run_until_parked();

    assert_eq!(results.borrow().as_slice(), [Ok(())]);
    assert_eq!(names(&stored(cx, &fixture)), ["ops"]);
    assert_eq!(cached_names(cx, &fixture), ["ops"]);
    assert_eq!(indices(&stored_panels(cx, &fixture, dashboard.id)), [0, 1]);
    assert_eq!(indices(&cached_panels(cx, &fixture, dashboard.id)), [0, 1]);
}

#[gpui::test]
fn a_create_returns_its_id_at_once_and_stores_when_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let results = Results::default();

    let id = cx
        .update(|cx| {
            create_dashboard(
                &fixture.app_state,
                NewDashboard {
                    name: "fresh".into(),
                    description: None,
                    profile_id: fixture.profile_id,
                    shared_time_range_preset: None,
                    shared_refresh_policy: SavedChartRefreshPolicy::Off,
                },
                vec![chart_draft(), chart_draft()],
                cx,
                {
                    let sink = results.clone();
                    move |result, _| {
                        sink.borrow_mut()
                            .push(result.map(|_| ()).map_err(|e| e.to_string()))
                    }
                },
            )
        })
        .expect("requested");

    assert!(names(&stored(cx, &fixture)).is_empty());
    assert!(cached_dashboard(cx, &fixture, id).is_none());

    cx.run_until_parked();

    assert_eq!(results.borrow().as_slice(), [Ok(())]);
    assert_eq!(names(&stored(cx, &fixture)), ["fresh"]);
    assert_eq!(indices(&stored_panels(cx, &fixture, id)), [0, 1]);
    assert_eq!(indices(&cached_panels(cx, &fixture, id)), [0, 1]);
}

#[gpui::test]
fn a_delete_reaches_the_repositories_only_when_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "ops", 2);

    let results = start_delete(cx, &fixture, dashboard.id);

    assert_eq!(names(&stored(cx, &fixture)), ["ops"], "not deleted yet");
    assert_eq!(cached_names(cx, &fixture), ["ops"]);
    assert!(results.borrow().is_empty());

    cx.run_until_parked();

    assert_eq!(results.borrow().as_slice(), [Ok(())]);
    assert!(names(&stored(cx, &fixture)).is_empty());
    assert!(cached_names(cx, &fixture).is_empty());
    assert!(cached_panels(cx, &fixture, dashboard.id).is_empty());
}

#[gpui::test]
fn a_rename_and_a_policy_change_wait_for_the_executor(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "before", 0);

    let renamed = start_rename(cx, &fixture, dashboard.id, "after");
    let policy = Results::default();
    cx.update(|cx| {
        update_shared_refresh_policy(
            &fixture.app_state,
            dashboard.id,
            SavedChartRefreshPolicy::OnOpen,
            cx,
            collect(&policy),
        )
    })
    .expect("requested");

    assert_eq!(names(&stored(cx, &fixture)), ["before"]);
    assert_eq!(cached_names(cx, &fixture), ["before"]);
    assert!(renamed.borrow().is_empty() && policy.borrow().is_empty());

    cx.run_until_parked();

    assert_eq!(renamed.borrow().as_slice(), [Ok(())]);
    assert_eq!(policy.borrow().as_slice(), [Ok(())]);
    let manager = stored(cx, &fixture);
    assert_eq!(names(&manager), ["after"]);
    assert_eq!(
        manager.dashboards_for_profile(fixture.profile_id)[0].shared_refresh_policy,
        SavedChartRefreshPolicy::OnOpen,
        "the policy change started from the renamed dashboard"
    );
}

#[gpui::test]
fn a_duplicate_returns_its_id_at_once_and_stores_when_the_executor_runs(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "original", 2);
    let results = Results::default();

    let new_id = cx
        .update(|cx| duplicate_dashboard(&fixture.app_state, dashboard.id, cx, collect(&results)))
        .expect("the dashboard is known");

    assert_ne!(new_id, dashboard.id);
    assert_eq!(names(&stored(cx, &fixture)), ["original"], "not copied yet");
    assert!(results.borrow().is_empty());

    cx.run_until_parked();

    assert_eq!(results.borrow().as_slice(), [Ok(())]);
    assert_eq!(
        names(&stored(cx, &fixture)),
        ["Copy of original", "original"]
    );
    assert_eq!(indices(&stored_panels(cx, &fixture, new_id)), [0, 1]);
    assert_eq!(indices(&cached_panels(cx, &fixture, new_id)), [0, 1]);
}

#[gpui::test]
fn panel_edits_wait_for_the_executor(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "ops", 3);
    let results = Results::default();

    cx.update(|cx| {
        update_panel_position(
            &fixture.app_state,
            dashboard.id,
            1,
            (3, 7, 5, 4),
            cx,
            collect(&results),
        )
        .expect("position");
        resize_panel(
            &fixture.app_state,
            dashboard.id,
            2,
            6,
            3,
            cx,
            collect(&results),
        )
        .expect("resize");
        update_panel_title_override(
            &fixture.app_state,
            dashboard.id,
            0,
            Some("named".into()),
            cx,
            collect(&results),
        )
        .expect("title");
        remove_panel(&fixture.app_state, dashboard.id, 0, cx, collect(&results)).expect("remove");
    });

    assert_eq!(stored_panels(cx, &fixture, dashboard.id).len(), 3);
    assert_eq!(cached_panels(cx, &fixture, dashboard.id).len(), 3);
    assert!(results.borrow().is_empty());

    cx.run_until_parked();

    assert_eq!(results.borrow().len(), 4);
    assert!(results.borrow().iter().all(Result::is_ok));
    let stored = stored_panels(cx, &fixture, dashboard.id);
    assert_eq!(indices(&stored), [0, 1], "the removal re-indexed densely");
    assert_eq!(indices(&cached_panels(cx, &fixture, dashboard.id)), [0, 1]);
    assert_eq!(stored[1].grid_width, 6, "the resize survived the removal");
}

// ---- requirement 2: order, staleness, one unit ------------------------------

#[gpui::test]
fn two_renames_apply_in_request_order(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "start", 0);

    start_rename(cx, &fixture, dashboard.id, "first");
    start_rename(cx, &fixture, dashboard.id, "second");
    cx.run_until_parked();

    assert_eq!(names(&stored(cx, &fixture)), ["second"]);
    assert_eq!(cached_names(cx, &fixture), ["second"]);
}

#[gpui::test]
fn a_delete_requested_after_a_save_wins_and_a_save_after_a_delete_wins(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let gone = dashboard("gone", fixture.profile_id);
    let (back, _) = seed(cx, &fixture, "back", 0);

    start_save(cx, &fixture, gone.clone(), Vec::new());
    start_delete(cx, &fixture, gone.id);
    start_delete(cx, &fixture, back.id);
    start_save(
        cx,
        &fixture,
        Dashboard {
            name: "back again".into(),
            ..back.clone()
        },
        Vec::new(),
    );
    cx.run_until_parked();

    assert_eq!(names(&stored(cx, &fixture)), ["back again"]);
    assert_eq!(cached_names(cx, &fixture), ["back again"]);
}

#[gpui::test]
fn renaming_a_dashboard_keeps_its_panels_in_the_repository(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "before", 2);
    let policy = Results::default();

    start_rename(cx, &fixture, dashboard.id, "after");
    cx.update(|cx| {
        update_shared_refresh_policy(
            &fixture.app_state,
            dashboard.id,
            SavedChartRefreshPolicy::OnOpen,
            cx,
            collect(&policy),
        )
    })
    .expect("requested");
    cx.run_until_parked();

    assert_eq!(indices(&stored_panels(cx, &fixture, dashboard.id)), [0, 1]);
    assert_eq!(indices(&cached_panels(cx, &fixture, dashboard.id)), [0, 1]);
}

#[gpui::test]
fn a_rename_keeps_a_panel_write_that_is_still_waiting_for_its_turn(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "before", 1);

    start_append(cx, &fixture, dashboard.id, 1);
    start_rename(cx, &fixture, dashboard.id, "after");
    cx.run_until_parked();

    assert_eq!(names(&stored(cx, &fixture)), ["after"]);
    assert_eq!(
        indices(&stored_panels(cx, &fixture, dashboard.id)),
        [0, 1],
        "the earlier append survives"
    );
    assert_eq!(indices(&cached_panels(cx, &fixture, dashboard.id)), [0, 1]);
}

#[gpui::test]
fn a_panel_edit_keeps_a_rename_that_is_still_waiting_for_its_turn(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "before", 1);

    start_rename(cx, &fixture, dashboard.id, "after");
    start_append(cx, &fixture, dashboard.id, 1);
    cx.run_until_parked();

    assert_eq!(names(&stored(cx, &fixture)), ["after"]);
    assert_eq!(indices(&stored_panels(cx, &fixture, dashboard.id)), [0, 1]);
}

#[gpui::test]
fn two_appends_before_the_first_lands_both_apply_with_dense_indices(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "ops", 0);

    start_append(cx, &fixture, dashboard.id, 1);
    start_append(cx, &fixture, dashboard.id, 2);
    cx.run_until_parked();

    assert_eq!(
        indices(&stored_panels(cx, &fixture, dashboard.id)),
        [0, 1, 2]
    );
    assert_eq!(
        indices(&cached_panels(cx, &fixture, dashboard.id)),
        [0, 1, 2]
    );
}

#[gpui::test]
fn editing_or_duplicating_a_dashboard_with_a_pending_delete_or_unknown_is_refused(
    cx: &mut TestAppContext,
) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "ops", 1);
    start_delete(cx, &fixture, dashboard.id);
    let called = Rc::new(RefCell::new(false));
    let flag = called.clone();

    let outcomes = cx.update(|cx| {
        [
            rename_dashboard(&fixture.app_state, dashboard.id, "x".into(), cx, |_, _| {}),
            append_panels(&fixture.app_state, dashboard.id, vec![], cx, |_, _| {}),
            remove_panel(&fixture.app_state, dashboard.id, 0, cx, |_, _| {}),
            duplicate_dashboard(&fixture.app_state, dashboard.id, cx, |_, _| {}).map(|_| ()),
            rename_dashboard(
                &fixture.app_state,
                Uuid::new_v4(),
                "x".into(),
                cx,
                move |_, _| *flag.borrow_mut() = true,
            ),
        ]
    });
    cx.run_until_parked();

    assert!(outcomes.iter().all(Result::is_err));
    assert!(!*called.borrow(), "a refusal never calls on_done");
    assert!(names(&stored(cx, &fixture)).is_empty());
}

#[gpui::test]
fn a_dashboard_whose_panels_failed_to_load_refuses_panel_edits_but_not_row_edits(
    cx: &mut TestAppContext,
) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "damaged", 2);
    fixture.app_state.read_with(cx, |state, _| {
        test_support::execute(
            state.storage_runtime(),
            "UPDATE viz_dashboard_panels SET title_override = X'00' WHERE panel_index = 1",
            &[],
        )
        .expect("damage a panel row");
    });
    // A manager that loaded the damaged rows.
    fixture.app_state.update(cx, |state, _| {
        let (dashboards, panels) = state.dashboards.repos();
        state.dashboards = DashboardManager::new(dashboards, panels);
    });

    let refused =
        cx.update(|cx| append_panels(&fixture.app_state, dashboard.id, vec![], cx, |_, _| {}));
    let rename_results = Results::default();
    let renamed = cx.update(|cx| {
        rename_dashboard(
            &fixture.app_state,
            dashboard.id,
            "ok".into(),
            cx,
            collect(&rename_results),
        )
    });
    cx.run_until_parked();

    assert!(
        refused.is_err(),
        "a panel write would drop the unread panels"
    );
    assert!(renamed.is_ok(), "a row-only edit never touched the panels");
    cx.run_until_parked();
    assert_eq!(
        *rename_results.borrow(),
        [Ok(())],
        "the rename completed successfully"
    );
    assert_eq!(
        stored(cx, &fixture)
            .dashboard_by_id(dashboard.id)
            .map(|stored| stored.name.clone())
            .as_deref(),
        Some("ok"),
        "the new name is stored"
    );
    let rows: i64 = fixture.app_state.read_with(cx, |state, _| {
        test_support::query_i64(
            state.storage_runtime(),
            "SELECT COUNT(*) FROM viz_dashboard_panels",
            &[],
        )
        .expect("count panel rows")
    });
    assert_eq!(rows, 2, "the unread panels are still stored");
}

#[gpui::test]
fn a_stale_result_never_replaces_a_newer_one(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (old, _) = seed(cx, &fixture, "seed", 0);
    let first = Dashboard {
        name: "first".into(),
        ..old.clone()
    };
    let second = Dashboard {
        name: "second".into(),
        ..old.clone()
    };

    fixture.app_state.update(cx, |state, _| {
        let one = DashboardWrite {
            dashboard: Some(first.clone()),
            panels: Some(Vec::new()),
        };
        let two = DashboardWrite {
            dashboard: Some(second.clone()),
            panels: Some(Vec::new()),
        };
        let a = state.dashboards.begin_write(old.id, &one).unwrap();
        let b = state.dashboards.begin_write(old.id, &two).unwrap();
        let stored = Stored {
            dashboard: true,
            panels: false,
        };

        // The completions reach the foreground in the opposite order.
        state
            .dashboards
            .complete_write(b.sequence, old.id, two, stored);
        state
            .dashboards
            .complete_write(a.sequence, old.id, one, stored);
    });

    assert_eq!(cached_names(cx, &fixture), ["second"]);
}

#[gpui::test]
fn a_stale_save_never_brings_back_a_deleted_dashboard(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let dashboard = dashboard("ops", fixture.profile_id);
    let panels = vec![panel(dashboard.id, 0)];

    fixture.app_state.update(cx, |state, _| {
        let write = DashboardWrite {
            dashboard: Some(dashboard.clone()),
            panels: Some(panels),
        };
        let save = state.dashboards.begin_write(dashboard.id, &write).unwrap();
        let delete = state.dashboards.begin_delete(dashboard.id);

        state
            .dashboards
            .complete_delete(delete.sequence, dashboard.id, true);
        state.dashboards.complete_write(
            save.sequence,
            dashboard.id,
            write,
            Stored {
                dashboard: true,
                panels: true,
            },
        );
    });

    assert!(cached_names(cx, &fixture).is_empty());
    assert!(cached_panels(cx, &fixture, dashboard.id).is_empty());
}

#[gpui::test]
fn a_dashboard_and_its_panels_reach_the_cache_in_one_step(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (old, _) = seed(cx, &fixture, "v1", 1);
    let write = DashboardWrite {
        dashboard: Some(Dashboard {
            name: "v2".into(),
            ..old.clone()
        }),
        panels: Some(vec![panel(old.id, 0), panel(old.id, 1), panel(old.id, 2)]),
    };

    fixture.app_state.update(cx, |state, _| {
        let operation = state.dashboards.begin_write(old.id, &write).unwrap();

        let seen = (
            state
                .dashboards
                .dashboard_by_id(old.id)
                .map(|d| d.name.clone()),
            state.dashboards.panels_for_dashboard(old.id).len(),
        );
        assert_eq!(
            seen,
            (Some("v1".to_string()), 1),
            "both old before it lands"
        );

        state.dashboards.complete_write(
            operation.sequence,
            old.id,
            write,
            Stored {
                dashboard: true,
                panels: true,
            },
        );

        let seen = (
            state
                .dashboards
                .dashboard_by_id(old.id)
                .map(|d| d.name.clone()),
            state.dashboards.panels_for_dashboard(old.id).len(),
        );
        assert_eq!(seen, (Some("v2".to_string()), 3), "both new after it lands");
    });
}

// ---- requirement 3: cache and failures --------------------------------------

fn refuse_panel_inserts(cx: &mut TestAppContext, fixture: &Fixture) {
    fixture.app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "CREATE TRIGGER refuse_panels BEFORE INSERT ON viz_dashboard_panels
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("trigger");
    });
}

#[gpui::test]
fn a_failed_panel_insert_stores_neither_the_row_nor_the_panels(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (kept, _) = seed(cx, &fixture, "ops", 1);
    refuse_panel_inserts(cx, &fixture);

    let results = start_save(
        cx,
        &fixture,
        Dashboard {
            name: "changed".into(),
            ..kept.clone()
        },
        vec![panel(kept.id, 0), panel(kept.id, 1)],
    );
    cx.run_until_parked();

    assert_eq!(results.borrow().len(), 1, "reported once");
    assert!(results.borrow()[0].is_err());
    assert_eq!(names(&stored(cx, &fixture)), ["ops"], "the row rolled back");
    assert_eq!(cached_names(cx, &fixture), ["ops"]);
    assert_eq!(stored_panels(cx, &fixture, kept.id).len(), 1);
    assert_eq!(cached_panels(cx, &fixture, kept.id).len(), 1);
}

#[gpui::test]
fn a_rename_does_not_need_the_panels_and_an_append_whose_insert_fails_changes_nothing(
    cx: &mut TestAppContext,
) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "ops", 2);
    refuse_panel_inserts(cx, &fixture);

    let renamed = start_rename(cx, &fixture, dashboard.id, "renamed");
    let appended = start_append(cx, &fixture, dashboard.id, 1);
    cx.run_until_parked();

    assert_eq!(renamed.borrow().as_slice(), [Ok(())]);
    assert_eq!(appended.borrow().len(), 1, "reported once");
    assert!(appended.borrow()[0].is_err());
    assert_eq!(names(&stored(cx, &fixture)), ["renamed"]);
    assert_eq!(cached_names(cx, &fixture), ["renamed"]);
    assert_eq!(stored_panels(cx, &fixture, dashboard.id).len(), 2);
    assert_eq!(cached_panels(cx, &fixture, dashboard.id).len(), 2);
}

#[gpui::test]
fn a_rejected_dashboard_row_skips_its_panels_and_leaves_the_cache(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (kept, _) = seed(cx, &fixture, "kept", 1);
    let rejected = dashboard("rejected", Uuid::new_v4());
    let results = start_save(cx, &fixture, rejected.clone(), vec![panel(rejected.id, 0)]);
    cx.run_until_parked();

    assert!(results.borrow()[0].is_err(), "the profile does not exist");
    assert_eq!(cached_names(cx, &fixture), ["kept"]);
    assert!(cached_panels(cx, &fixture, rejected.id).is_empty());
    assert_eq!(names(&stored(cx, &fixture)), ["kept"]);
    assert!(stored_panels(cx, &fixture, rejected.id).is_empty());
    assert_eq!(indices(&cached_panels(cx, &fixture, kept.id)), [0]);
}

#[gpui::test]
fn a_failed_delete_keeps_the_dashboard_and_its_panels(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "kept", 2);
    break_table(cx, &fixture, "viz_dashboards");

    let results = start_delete(cx, &fixture, dashboard.id);
    cx.run_until_parked();

    assert!(results.borrow()[0].is_err());
    assert_eq!(cached_names(cx, &fixture), ["kept"]);
    assert_eq!(cached_panels(cx, &fixture, dashboard.id).len(), 2);
    assert!(
        fixture.app_state.read_with(cx, |state, _| state
            .dashboards
            .latest_dashboard(dashboard.id)
            .is_some()),
        "a failed delete leaves no pending delete behind"
    );
}

#[gpui::test]
fn a_failed_rename_and_duplicate_leave_the_cache(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "before", 1);
    break_table(cx, &fixture, "viz_dashboards");

    let renamed = start_rename(cx, &fixture, dashboard.id, "after");
    let duplicated = Results::default();
    cx.update(|cx| duplicate_dashboard(&fixture.app_state, dashboard.id, cx, collect(&duplicated)))
        .expect("requested");
    cx.run_until_parked();

    assert!(renamed.borrow()[0].is_err());
    assert!(duplicated.borrow()[0].is_err());
    assert_eq!(cached_names(cx, &fixture), ["before"]);
    assert_eq!(cached_panels(cx, &fixture, dashboard.id).len(), 1);
}

// ---- a pending write carries only the parts it stores -----------------------

#[gpui::test]
fn after_a_failed_row_write_the_latest_dashboard_is_the_cached_row_whatever_followed(
    cx: &mut TestAppContext,
) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "Ops", 2);
    let renamed = DashboardWrite {
        dashboard: Some(Dashboard {
            name: "Renamed".into(),
            ..dashboard.clone()
        }),
        panels: None,
    };
    let moved = DashboardWrite {
        dashboard: None,
        panels: Some(vec![panel(dashboard.id, 0)]),
    };

    fixture.app_state.update(cx, |state, _| {
        let manager = &mut state.dashboards;
        let row = manager.begin_write(dashboard.id, &renamed).unwrap();
        let panels = manager.begin_write(dashboard.id, &moved).unwrap();
        let name = |manager: &DashboardManager| {
            manager
                .latest_dashboard(dashboard.id)
                .map(|d| d.name.clone())
        };

        assert_eq!(name(manager).as_deref(), Some("Renamed"), "pending row");

        // The row write fails while the panel write is still pending.
        manager.complete_write(row.sequence, dashboard.id, renamed, Stored::default());
        assert_eq!(name(manager).as_deref(), Some("Ops"), "panel write pending");

        // The panel write succeeds.
        let stored = Stored {
            dashboard: false,
            panels: true,
        };
        manager.complete_write(panels.sequence, dashboard.id, moved, stored);
        assert_eq!(name(manager).as_deref(), Some("Ops"), "panel write landed");
    });
}

#[gpui::test]
fn after_a_failed_panel_write_the_latest_panels_are_the_cached_ones_whatever_followed(
    cx: &mut TestAppContext,
) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "Ops", 3);
    let removed = DashboardWrite {
        dashboard: None,
        panels: Some(vec![panel(dashboard.id, 0), panel(dashboard.id, 1)]),
    };
    let renamed = DashboardWrite {
        dashboard: Some(Dashboard {
            name: "Renamed".into(),
            ..dashboard.clone()
        }),
        panels: None,
    };

    fixture.app_state.update(cx, |state, _| {
        let manager = &mut state.dashboards;
        let panels = manager.begin_write(dashboard.id, &removed).unwrap();
        let row = manager.begin_write(dashboard.id, &renamed).unwrap();
        let count = |manager: &DashboardManager| manager.latest_panels(dashboard.id).unwrap().len();

        assert_eq!(count(manager), 2, "pending panels");

        // The panel write fails while the row write is still pending.
        manager.complete_write(panels.sequence, dashboard.id, removed, Stored::default());
        assert_eq!(count(manager), 3, "row write pending");

        let stored = Stored {
            dashboard: true,
            panels: false,
        };
        manager.complete_write(row.sequence, dashboard.id, renamed, stored);
        assert_eq!(count(manager), 3, "row write landed");
    });
}

#[gpui::test]
fn a_rename_then_a_delete_leaves_nothing_and_a_late_rename_does_not_bring_it_back(
    cx: &mut TestAppContext,
) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "ops", 2);

    start_rename(cx, &fixture, dashboard.id, "renamed");
    start_delete(cx, &fixture, dashboard.id);
    cx.run_until_parked();

    assert!(names(&stored(cx, &fixture)).is_empty());
    assert!(cached_names(cx, &fixture).is_empty());
    assert!(cached_panels(cx, &fixture, dashboard.id).is_empty());
    fixture.app_state.read_with(cx, |state, _| {
        assert!(state.dashboards.latest_dashboard(dashboard.id).is_none());
        assert!(
            state
                .dashboards
                .latest_panels(dashboard.id)
                .unwrap()
                .is_empty()
        );
    });
}

#[gpui::test]
fn two_reorders_before_the_first_lands_apply_in_order(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "ops", 3);
    let results = Results::default();

    cx.update(|cx| {
        crate::dashboard_manager::writes::reorder_panels(
            &fixture.app_state,
            dashboard.id,
            0,
            2,
            cx,
            collect(&results),
        )
        .expect("first");
        crate::dashboard_manager::writes::reorder_panels(
            &fixture.app_state,
            dashboard.id,
            0,
            2,
            cx,
            collect(&results),
        )
        .expect("second");
    });
    cx.run_until_parked();

    assert_eq!(results.borrow().len(), 2);
    let order = |panels: &[DashboardPanel]| -> Vec<String> {
        panels
            .iter()
            .map(|p| match &p.kind {
                DashboardPanelKind::Divider { markdown } => markdown.clone(),
                _ => String::new(),
            })
            .collect()
    };
    // [p0 p1 p2] -> [p1 p2 p0] -> [p2 p0 p1]
    assert_eq!(
        order(&stored_panels(cx, &fixture, dashboard.id)),
        ["panel 2", "panel 0", "panel 1"]
    );
    assert_eq!(
        order(&cached_panels(cx, &fixture, dashboard.id)),
        ["panel 2", "panel 0", "panel 1"]
    );
}

#[gpui::test]
fn a_create_followed_at_once_by_an_append_stores_the_dashboard_then_the_panel(
    cx: &mut TestAppContext,
) {
    let fixture = fixture(cx);
    let created = Results::default();
    let sink = created.clone();

    let id = cx
        .update(|cx| {
            create_dashboard(
                &fixture.app_state,
                NewDashboard {
                    name: "fresh".into(),
                    description: None,
                    profile_id: fixture.profile_id,
                    shared_time_range_preset: None,
                    shared_refresh_policy: SavedChartRefreshPolicy::Off,
                },
                Vec::new(),
                cx,
                move |result, _| {
                    sink.borrow_mut()
                        .push(result.map(|_| ()).map_err(|e| e.to_string()))
                },
            )
        })
        .expect("requested");
    let appended = start_append(cx, &fixture, id, 1);
    cx.run_until_parked();

    assert_eq!(created.borrow().as_slice(), [Ok(())]);
    assert_eq!(appended.borrow().as_slice(), [Ok(())]);
    assert_eq!(names(&stored(cx, &fixture)), ["fresh"]);
    assert_eq!(indices(&stored_panels(cx, &fixture, id)), [0]);
    assert_eq!(indices(&cached_panels(cx, &fixture, id)), [0]);
}

#[gpui::test]
fn pending_panels_are_true_only_while_a_panel_write_is_in_flight(cx: &mut TestAppContext) {
    let fixture = fixture(cx);
    let (dashboard, _) = seed(cx, &fixture, "ops", 1);
    let pending = |cx: &mut TestAppContext| {
        fixture.app_state.read_with(cx, |state, _| {
            state.dashboards.has_pending_panels(dashboard.id)
        })
    };

    assert!(!pending(cx));

    start_rename(cx, &fixture, dashboard.id, "renamed");
    assert!(!pending(cx), "a row-only write is not a panel write");

    start_append(cx, &fixture, dashboard.id, 1);
    assert!(pending(cx));
    cx.run_until_parked();
    assert!(!pending(cx), "settled");

    break_table(cx, &fixture, "viz_dashboard_panels");
    start_append(cx, &fixture, dashboard.id, 1);
    assert!(pending(cx));
    cx.run_until_parked();
    assert!(!pending(cx), "a failed write settles too");
}
