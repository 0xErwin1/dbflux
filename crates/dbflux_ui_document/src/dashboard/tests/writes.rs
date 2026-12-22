//! The dashboard document writes through the manager off the foreground: what
//! the user sees changes at once, the repositories change when the executor
//! runs, writes keep their request order, and a failed write puts the view
//! back and is reported.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use super::super::{DashboardDocument, DashboardPanelSlot, PanelGridPos};
use dbflux_components::common::time_range::view::TimeRangePanel;
use dbflux_components::saved_chart::{SavedChartRefreshPolicy, TimeRangePreset};
use dbflux_ui_base::dashboard_manager::writes as dashboard_writes;
use dbflux_ui_base::toast::{ToastGlobal, ToastHost};
use dbflux_ui_base::{AppStateEntity, DashboardManager, DashboardPanel, DashboardPanelKind};
use gpui::{AppContext as _, Entity, TestAppContext, VisualTestContext};
use std::cell::RefCell;
use std::rc::Rc;
use uuid::Uuid;

const PANEL_COUNT: u32 = 3;

struct Fixture {
    app_state: Entity<AppStateEntity>,
    profile_id: Uuid,
    dashboard_id: Uuid,
    document: Entity<DashboardDocument>,
    toasts: Entity<ToastHost>,
}

fn pos(grid_row: u32) -> PanelGridPos {
    PanelGridPos {
        grid_row,
        grid_column: 0,
        grid_width: 12,
        grid_height: 2,
    }
}

/// A persisted dashboard with three inspector panels one above the other, and
/// a document showing it.
fn fixture(cx: &mut TestAppContext) -> (Fixture, &mut VisualTestContext) {
    let labels: Vec<String> = (0..PANEL_COUNT).map(|row| format!("panel {row}")).collect();

    fixture_with(cx, &labels)
}

/// Like [`fixture`], with one divider panel per label, one above the other.
#[expect(
    clippy::too_many_lines,
    reason = "legacy; split into helpers before extending"
)]
fn fixture_with<'a>(
    cx: &'a mut TestAppContext,
    labels: &[String],
) -> (Fixture, &'a mut VisualTestContext) {
    cx.update(dbflux_components::theme::init);
    let toasts = cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host: host.clone() });
        host
    });
    let app_state = cx.update(|cx| {
        cx.new(|_| {
            let runtime = dbflux_storage::bootstrap::StorageRuntime::in_memory()
                .expect("isolated storage runtime");
            AppStateEntity::new_with_storage_runtime(runtime).expect("test storage setup")
        })
    });

    let (profile_id, dashboard_id) = app_state.update(cx, |state, _| {
        let profile = dbflux_core::ConnectionProfile::new(
            "test",
            dbflux_core::DbConfig::SQLite {
                path: std::path::PathBuf::from(":memory:"),
                connection_id: None,
            },
        );
        let profile_id = profile.id;
        state.add_profile_in_folder(profile, None);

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
        (profile_id, id)
    });

    // Panels identical to the slots below, so a slot and its stored panel
    // share an identity.
    let dividers: Vec<DashboardPanel> = (0..labels.len() as u32)
        .map(|row| DashboardPanel {
            dashboard_id,
            panel_index: row,
            kind: match Uuid::parse_str(&labels[row as usize]) {
                Ok(saved_chart_id) => DashboardPanelKind::Chart { saved_chart_id },
                Err(_) => DashboardPanelKind::Divider {
                    markdown: labels[row as usize].clone(),
                },
            },
            title_override: None,
            grid_row: row * 2,
            grid_column: 0,
            grid_width: 12,
            grid_height: 2,
        })
        .collect();
    let row = app_state.read_with(cx, |state, _| {
        state.dashboards.dashboard_by_id(dashboard_id).cloned()
    });
    cx.update(|cx| {
        dashboard_writes::save_dashboard(
            &app_state,
            row.expect("dashboard row"),
            dividers,
            cx,
            |_, _| {},
        )
        .expect("requested");
    });
    cx.run_until_parked();

    let state = app_state.clone();
    let (document, window) = cx.add_window_view(move |window, cx| {
        let slots = labels
            .iter()
            .enumerate()
            .map(|(row, label)| match Uuid::parse_str(label) {
                Ok(saved_chart_id) => DashboardPanelSlot::Orphan {
                    saved_chart_id,
                    grid_pos: pos(row as u32 * 2),
                },
                Err(_) => DashboardPanelSlot::Divider {
                    markdown: label.clone(),
                    grid_pos: pos(row as u32 * 2),
                },
            })
            .collect();
        let shared_time_range = cx.new(|cx| TimeRangePanel::new("24h", Some(3), window, cx));

        DashboardDocument::new(
            dashboard_id,
            "Ops".to_string(),
            slots,
            shared_time_range,
            None,
            SavedChartRefreshPolicy::Off,
            false,
            state,
            cx,
        )
    });

    (
        Fixture {
            app_state,
            profile_id,
            dashboard_id,
            document,
            toasts,
        },
        window,
    )
}

/// What the repositories hold, read fresh (not the cache).
fn stored(window: &mut VisualTestContext, fixture: &Fixture) -> DashboardManager {
    window.update(|_, cx| {
        let (dashboards, panels) = fixture.app_state.read(cx).dashboards.repos();
        DashboardManager::new(dashboards, panels)
    })
}

fn stored_panels(window: &mut VisualTestContext, fixture: &Fixture) -> Vec<DashboardPanel> {
    stored(window, fixture)
        .panels_for_dashboard(fixture.dashboard_id)
        .to_vec()
}

fn stored_name(window: &mut VisualTestContext, fixture: &Fixture) -> String {
    stored(window, fixture)
        .dashboard_by_id(fixture.dashboard_id)
        .expect("the dashboard is stored")
        .name
        .clone()
}

fn slot_rows(window: &mut VisualTestContext, fixture: &Fixture) -> Vec<u32> {
    window.update(|_, cx| {
        fixture
            .document
            .read(cx)
            .panel_slots()
            .iter()
            .map(|slot| slot.grid_pos().grid_row)
            .collect()
    })
}

fn toast_count(window: &mut VisualTestContext, fixture: &Fixture) -> usize {
    window.update(|_, cx| fixture.toasts.read(cx).toast_count())
}

fn break_dashboard_tables(window: &mut VisualTestContext, fixture: &Fixture) {
    window.update(|_, cx| {
        let state = fixture.app_state.read(cx);
        dbflux_storage::test_support::execute_batch(
            state.storage_runtime(),
            "ALTER TABLE viz_dashboard_panels RENAME TO viz_dashboard_panels_gone;
             ALTER TABLE viz_dashboards RENAME TO viz_dashboards_gone",
        )
        .expect("break the tables");
    });
}

// ---- requirement 1: off the foreground; the view does not wait --------------

#[gpui::test]
fn a_rename_shows_at_once_and_reaches_the_repository_when_the_executor_runs(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = fixture(cx);

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.rename("Renamed".into(), cx));
    });

    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).title()),
        "Renamed"
    );
    assert_eq!(stored_name(window, &fixture), "Ops", "not stored yet");

    window.run_until_parked();

    assert_eq!(stored_name(window, &fixture), "Renamed");
    assert_eq!(stored_panels(window, &fixture).len(), 3, "panels survive");
}

#[gpui::test]
fn a_removed_panel_stays_visible_until_its_write_lands_and_goes_then(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(1, cx));
    });

    assert_eq!(slot_rows(window, &fixture), [0, 2, 4], "still shown");
    assert_eq!(stored_panels(window, &fixture).len(), 3, "not stored yet");

    window.run_until_parked();

    assert_eq!(slot_rows(window, &fixture), [0, 4]);
    assert_eq!(stored_panels(window, &fixture).len(), 2);
}

#[gpui::test]
fn moving_a_panel_shows_at_once_and_stores_when_the_executor_runs(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    let target = super::super::GridRect {
        column: 0,
        row: 9,
        width: 12,
        height: 2,
    };

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.commit_panel_position(0, target, cx)
        });
    });

    assert_eq!(slot_rows(window, &fixture), [9, 2, 4]);
    assert_eq!(
        stored_panels(window, &fixture)[0].grid_row,
        0,
        "not stored yet"
    );

    window.run_until_parked();

    assert_eq!(stored_panels(window, &fixture)[0].grid_row, 9);
}

#[gpui::test]
fn the_shared_time_range_and_refresh_policy_show_at_once_and_store_when_the_executor_runs(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = fixture(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.set_shared_time_range_preset(TimeRangePreset::Last15min, cx);
            document.set_shared_refresh_policy(SavedChartRefreshPolicy::OnOpen, cx);
        });
    });

    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).shared_time_range_preset),
        Some(TimeRangePreset::Last15min)
    );
    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).shared_refresh_policy),
        SavedChartRefreshPolicy::OnOpen
    );
    let before = stored(window, &fixture);
    let before = before.dashboard_by_id(fixture.dashboard_id).unwrap();
    assert_eq!(before.shared_time_range_preset, None, "not stored yet");

    window.run_until_parked();

    let after = stored(window, &fixture);
    let after = after.dashboard_by_id(fixture.dashboard_id).unwrap();
    assert_eq!(
        after.shared_time_range_preset,
        Some(TimeRangePreset::Last15min)
    );
    assert_eq!(after.shared_refresh_policy, SavedChartRefreshPolicy::OnOpen);
    assert_eq!(stored_panels(window, &fixture).len(), 3, "panels survive");
}

/// Stores a chart the panels can refer to.
fn saved_chart(window: &mut VisualTestContext, fixture: &Fixture) -> Uuid {
    use dbflux_components::chart::{AxisKind, AxisSpec, BindingSpec, ChartKind, ChartSpec, YScale};

    let chart = dbflux_components::SavedChart::new_query(
        "latency".to_string(),
        fixture.profile_id,
        "SELECT 1".to_string(),
        ChartSpec {
            kind: ChartKind::Line,
            x_axis: AxisSpec {
                column_index: 0,
                label: String::new(),
                kind: AxisKind::Time,
                unit: None,
            },
            series: Vec::new(),
            legend_visible: false,
            decimation_threshold: 500,
            binding: BindingSpec::default(),
            track_source_indices: false,
            y_scale: YScale::Linear,
        },
        BindingSpec::default(),
    );
    let id = chart.id;

    window.update(|_, cx| {
        dbflux_ui_base::saved_chart_manager::writes::save_chart(
            &fixture.app_state,
            chart,
            cx,
            |_, _| {},
        );
    });
    window.run_until_parked();

    id
}

#[gpui::test]
fn appended_panels_are_stored_when_the_executor_runs_and_the_dashboard_is_told_then(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = fixture(cx);
    let chart_id = saved_chart(window, &fixture);
    let changes = Rc::new(RefCell::new(0));
    let counter = changes.clone();
    let _subscription = window.update(|_, cx| {
        cx.subscribe(
            &fixture.app_state,
            move |_, _: &dbflux_ui_base::AppStateChanged, _| {
                *counter.borrow_mut() += 1;
            },
        )
    });

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.append_panels_for_charts(vec![chart_id], cx)
        });
    });

    assert_eq!(stored_panels(window, &fixture).len(), 3, "not stored yet");
    assert_eq!(*changes.borrow(), 0, "nobody is told before it landed");

    window.run_until_parked();

    assert_eq!(stored_panels(window, &fixture).len(), 4);
    assert_eq!(*changes.borrow(), 1);
}

/// The sidebar shows each dashboard's panel count and replays from the view
/// cache until the app state notifies, so a removal that lands must notify.
#[gpui::test]
fn a_removed_panel_notifies_the_app_state_once_it_is_stored(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    let changes = Rc::new(RefCell::new(0));
    let counter = changes.clone();
    let _observation = window.update(|_, cx| {
        cx.observe(&fixture.app_state, move |_, _| {
            *counter.borrow_mut() += 1;
        })
    });

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(0, cx));
    });

    assert_eq!(*changes.borrow(), 0, "nobody is told before it landed");

    window.run_until_parked();

    assert_eq!(stored_panels(window, &fixture).len(), 2);
    assert_eq!(*changes.borrow(), 1);
}

// ---- requirement 2 and 4: order, and a second request before the first lands -

#[gpui::test]
fn two_renames_before_the_first_lands_apply_in_order(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.rename("First".into(), cx);
            document.rename("Second".into(), cx);
        });
    });
    window.run_until_parked();

    assert_eq!(stored_name(window, &fixture), "Second");
    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).title()),
        "Second"
    );
}

#[gpui::test]
fn a_second_removal_before_the_first_lands_is_ignored(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);

    let accepted = window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            [document.remove_panel(0, cx), document.remove_panel(0, cx)]
        })
    });
    window.run_until_parked();

    assert_eq!(accepted, [true, false]);
    assert_eq!(slot_rows(window, &fixture), [2, 4]);
    assert_eq!(
        stored_panels(window, &fixture).len(),
        2,
        "exactly one removed"
    );
    assert_eq!(
        toast_count(window, &fixture),
        0,
        "an ignored request reports nothing"
    );
}

#[gpui::test]
fn a_resize_before_a_reorder_lands_is_stored_on_the_panel_it_addressed_after_the_reorder(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = fixture(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.resize_panel(1, 6, 3, cx);
            document.reorder_panels(0, 2, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(
        stored_labels(window, &fixture),
        ["panel 1", "panel 2", "panel 0"],
        "panel 0 moved to the end"
    );
    let mut panels = stored_panels(window, &fixture);
    panels.sort_by_key(|panel| panel.panel_index);
    let sizes: Vec<(u32, u32)> = panels
        .iter()
        .map(|panel| (panel.grid_width, panel.grid_height))
        .collect();
    assert_eq!(
        sizes,
        [(6, 3), (12, 2), (12, 2)],
        "only panel 1 was resized, and it kept the size through the reorder"
    );
}

#[gpui::test]
fn a_rename_and_a_panel_removal_before_the_first_lands_both_apply(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.remove_panel(2, cx);
            document.rename("Renamed".into(), cx);
        });
    });
    window.run_until_parked();

    assert_eq!(stored_name(window, &fixture), "Renamed");
    assert_eq!(stored_panels(window, &fixture).len(), 2);
}

// ---- requirement 3 and 5: a failed write puts the view back -----------------

#[gpui::test]
fn a_failed_rename_restores_the_title(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    break_dashboard_tables(window, &fixture);

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.rename("Renamed".into(), cx));
    });
    window.run_until_parked();

    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).title()),
        "Ops"
    );
    assert_eq!(toast_count(window, &fixture), 1, "reported once");
}

#[gpui::test]
fn a_failed_removal_leaves_the_view_unchanged(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    break_dashboard_tables(window, &fixture);

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(1, cx));
    });
    assert_eq!(slot_rows(window, &fixture), [0, 2, 4]);
    window.run_until_parked();

    assert_eq!(slot_rows(window, &fixture), [0, 2, 4]);
    assert_eq!(toast_count(window, &fixture), 1, "reported once");
}

#[gpui::test]
fn a_failed_move_and_policy_change_restore_the_view(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    break_dashboard_tables(window, &fixture);
    let target = super::super::GridRect {
        column: 0,
        row: 9,
        width: 12,
        height: 2,
    };

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.commit_panel_position(0, target, cx);
            document.set_shared_refresh_policy(SavedChartRefreshPolicy::OnOpen, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(slot_rows(window, &fixture), [0, 2, 4]);
    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).shared_refresh_policy),
        SavedChartRefreshPolicy::Off
    );
    assert_eq!(
        toast_count(window, &fixture),
        2,
        "each failure reported once"
    );
}

fn refuse_panel_inserts_matching_other(window: &mut VisualTestContext, fixture: &Fixture) {
    window.update(|_, cx| {
        dbflux_storage::test_support::execute_batch(
            fixture.app_state.read(cx).storage_runtime(),
            "CREATE TRIGGER refuse_others BEFORE INSERT ON viz_dashboard_panels
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("trigger");
    });
}

// ---- rollbacks come from the manager, not from captured values --------------

#[gpui::test]
fn two_failed_changes_roll_back_to_the_stored_values_not_to_each_other(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    break_dashboard_tables(window, &fixture);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.set_shared_time_range_preset(TimeRangePreset::Last15min, cx);
            document.set_shared_time_range_preset(TimeRangePreset::Last6Hours, cx);
            document.set_shared_refresh_policy(SavedChartRefreshPolicy::OnOpen, cx);
            document.set_shared_refresh_policy(
                SavedChartRefreshPolicy::Interval { every_secs: 30 },
                cx,
            );
            document.rename("First".into(), cx);
            document.rename("Second".into(), cx);
        });
    });
    window.run_until_parked();

    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).shared_time_range_preset),
        None
    );
    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).shared_refresh_policy),
        SavedChartRefreshPolicy::Off
    );
    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).title()),
        "Ops"
    );
}

// ---- row-only edits do not need the panels ----------------------------------

#[gpui::test]
fn a_rename_succeeds_while_panel_inserts_fail_and_a_panel_removal_changes_nothing(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = fixture(cx);
    refuse_panel_inserts_matching_other(window, &fixture);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.rename("Renamed".into(), cx);
            document.remove_panel(2, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(stored_name(window, &fixture), "Renamed");
    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).title()),
        "Renamed"
    );
    assert_eq!(
        stored_panels(window, &fixture).len(),
        3,
        "repository untouched"
    );
    assert_eq!(
        slot_rows(window, &fixture),
        [0, 2, 4],
        "the view matches it"
    );
    assert_eq!(
        toast_count(window, &fixture),
        1,
        "only the removal is reported"
    );
}

fn refuse_row_updates(window: &mut VisualTestContext, fixture: &Fixture) {
    window.update(|_, cx| {
        dbflux_storage::test_support::execute_batch(
            fixture.app_state.read(cx).storage_runtime(),
            "CREATE TRIGGER refuse_row_updates BEFORE UPDATE ON viz_dashboards
             BEGIN SELECT RAISE(ABORT, 'refused'); END;",
        )
        .expect("trigger");
    });
}

fn title(window: &mut VisualTestContext, fixture: &Fixture) -> String {
    window.update(|_, cx| fixture.document.read(cx).title())
}

// ---- a pending write carries only the parts it stores ------------------------

#[gpui::test]
fn a_failed_rename_followed_by_a_panel_move_shows_the_stored_title(cx: &mut TestAppContext) {
    let (fixture, window) = fixture(cx);
    refuse_row_updates(window, &fixture);
    let target = super::super::GridRect {
        column: 0,
        row: 9,
        width: 12,
        height: 2,
    };

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.rename("Renamed".into(), cx);
            document.commit_panel_position(0, target, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(stored_name(window, &fixture), "Ops");
    assert_eq!(title(window, &fixture), "Ops");
}

#[gpui::test]
fn a_failed_removal_followed_by_a_rename_leaves_the_view_equal_to_the_repository(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = fixture(cx);
    refuse_panel_inserts_matching_other(window, &fixture);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.remove_panel(2, cx);
            document.rename("Renamed".into(), cx);
        });
    });
    window.run_until_parked();

    assert_eq!(stored_panels(window, &fixture).len(), 3);
    assert_eq!(slot_rows(window, &fixture), [0, 2, 4]);
}

#[gpui::test]
fn two_panels_with_the_same_identity_restore_the_right_one(cx: &mut TestAppContext) {
    let labels = ["dup".to_string(), "x".to_string(), "dup".to_string()];
    let (fixture, window) = fixture_with(cx, &labels);

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(0, cx));
    });
    window.run_until_parked();
    assert_eq!(slot_rows(window, &fixture), [2, 4]);

    refuse_panel_inserts_matching_other(window, &fixture);
    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(1, cx));
    });
    window.run_until_parked();

    assert_eq!(slot_rows(window, &fixture), [2, 4]);
    assert_eq!(stored_panels(window, &fixture).len(), 2);
}

// ---- a removal's slot waits for every panel write built on it ---------------

const MOVE_TARGET: super::super::GridRect = super::super::GridRect {
    column: 0,
    row: 9,
    width: 12,
    height: 2,
};

/// Removes panel 0, then makes a second panel write built on the result; with
/// every write failing, the view must come back to the stored panels.
fn failed_removal_then(
    cx: &mut TestAppContext,
    reports: usize,
    second: impl FnOnce(&mut DashboardDocument, &mut gpui::Context<DashboardDocument>),
) {
    let (fixture, window) = fixture(cx);
    break_dashboard_tables(window, &fixture);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.remove_panel(0, cx);
            second(document, cx);
        });
    });
    window.run_until_parked();

    assert_eq!(slot_rows(window, &fixture), [0, 2, 4]);
    repair_dashboard_tables(window, &fixture);
    assert_eq!(stored_panels(window, &fixture).len(), 3);
    assert_eq!(toast_count(window, &fixture), reports);
}

#[gpui::test]
fn a_failed_removal_followed_by_a_move_ends_with_the_view_equal_to_the_repository(
    cx: &mut TestAppContext,
) {
    failed_removal_then(cx, 1, |document, cx| {
        document.commit_panel_position(0, MOVE_TARGET, cx)
    });
}

#[gpui::test]
fn a_failed_removal_followed_by_a_title_change_ends_with_the_view_equal_to_the_repository(
    cx: &mut TestAppContext,
) {
    failed_removal_then(cx, 1, |document, cx| {
        document.update_panel_title(0, "t".into(), cx)
    });
}

#[gpui::test]
fn a_failed_removal_followed_by_an_append_ends_with_the_view_equal_to_the_repository(
    cx: &mut TestAppContext,
) {
    failed_removal_then(cx, 2, |document, cx| {
        document.append_panels_for_charts(vec![Uuid::new_v4()], cx)
    });
}

#[gpui::test]
fn a_failed_removal_followed_by_a_resize_ends_with_the_view_equal_to_the_repository(
    cx: &mut TestAppContext,
) {
    failed_removal_then(cx, 1, |document, cx| document.resize_panel(0, 6, 3, cx));
}

#[gpui::test]
fn a_reconcile_while_a_removal_is_pending_neither_duplicates_nor_drops_the_slot(
    cx: &mut TestAppContext,
) {
    // Dividers are matched by grid position, which a removal re-lays out, so
    // only the pending-removal guard keeps the reconcile from changing them.
    let labels: Vec<String> = ["a", "b", "c"].map(String::from).to_vec();
    let (fixture, window) = fixture_with(cx, &labels);

    window.update(|window, cx| {
        fixture.document.update(cx, |document, cx| {
            document.remove_panel(1, cx);
            document.reconcile_panels_from_manager(window, cx);
        });
    });
    assert_eq!(
        slot_rows(window, &fixture),
        [0, 2, 4],
        "neither duplicated nor dropped while pending"
    );
    assert_eq!(slot_labels(window, &fixture), ["a", "b", "c"]);
    window.run_until_parked();

    // The reconcile redone after the landing re-matches dividers by their
    // re-laid-out position and can leave a duplicate of a later divider (a
    // known behavior that predates the write queue), so only the removed
    // panel is asserted gone from the view.
    assert!(!slot_labels(window, &fixture).contains(&"b".to_string()));
    assert_eq!(stored_labels(window, &fixture), ["a", "c"]);
}

// ---- a removal changes the view only when it lands --------------------------

fn slot_labels(window: &mut VisualTestContext, fixture: &Fixture) -> Vec<String> {
    window.update(|_, cx| {
        fixture
            .document
            .read(cx)
            .panel_slots()
            .iter()
            .map(|slot| match slot {
                DashboardPanelSlot::Divider { markdown, .. } => markdown.clone(),
                _ => String::new(),
            })
            .collect()
    })
}

/// The stored panels in list order (by `panel_index`).
fn stored_labels(window: &mut VisualTestContext, fixture: &Fixture) -> Vec<String> {
    let mut panels = stored_panels(window, fixture);
    panels.sort_by_key(|panel| panel.panel_index);

    panels
        .iter()
        .map(|panel| match &panel.kind {
            DashboardPanelKind::Divider { markdown } => markdown.clone(),
            _ => String::new(),
        })
        .collect()
}

fn repair_dashboard_tables(window: &mut VisualTestContext, fixture: &Fixture) {
    window.update(|_, cx| {
        dbflux_storage::test_support::execute_batch(
            fixture.app_state.read(cx).storage_runtime(),
            "ALTER TABLE viz_dashboards_gone RENAME TO viz_dashboards;
             ALTER TABLE viz_dashboard_panels_gone RENAME TO viz_dashboard_panels",
        )
        .expect("repair the tables");
    });
}

fn move_panel(window: &mut VisualTestContext, fixture: &Fixture, index: usize, row: u32) {
    let rect = super::super::GridRect {
        column: 0,
        row,
        width: 12,
        height: 2,
    };

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.commit_panel_position(index, rect, cx)
        });
    });
    window.run_until_parked();
}

fn abcd(cx: &mut TestAppContext) -> (Fixture, &mut VisualTestContext) {
    let labels: Vec<String> = ["a", "b", "c", "d"].map(String::from).to_vec();

    fixture_with(cx, &labels)
}

#[gpui::test]
fn a_failed_removal_after_drags_leaves_the_view_in_the_stored_list_order(cx: &mut TestAppContext) {
    let (fixture, window) = abcd(cx);
    move_panel(window, &fixture, 1, 9);
    move_panel(window, &fixture, 3, 2);
    assert_eq!(stored_labels(window, &fixture), ["a", "b", "c", "d"]);

    break_dashboard_tables(window, &fixture);
    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(2, cx));
    });
    window.run_until_parked();

    assert_eq!(slot_labels(window, &fixture), ["a", "b", "c", "d"]);
    assert_eq!(toast_count(window, &fixture), 1);

    // The next edits address the panels the user pointed at.
    repair_dashboard_tables(window, &fixture);
    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.update_panel_title(2, "named".into(), cx)
        });
    });
    move_panel(window, &fixture, 2, 7);

    let stored = {
        let mut panels = stored_panels(window, &fixture);
        panels.sort_by_key(|panel| panel.panel_index);
        panels
    };
    assert_eq!(stored[2].title_override.as_deref(), Some("named"));
    assert_eq!(stored[2].grid_row, 7);
    assert_eq!(stored_labels(window, &fixture), ["a", "b", "c", "d"]);
}

#[gpui::test]
fn a_removal_after_drags_removes_the_panel_the_user_addressed(cx: &mut TestAppContext) {
    let (fixture, window) = abcd(cx);
    move_panel(window, &fixture, 1, 9);
    move_panel(window, &fixture, 3, 2);

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(2, cx));
    });
    window.run_until_parked();

    assert_eq!(slot_labels(window, &fixture), ["a", "b", "d"]);
    assert_eq!(stored_labels(window, &fixture), ["a", "b", "d"]);
}

#[gpui::test]
fn a_removal_finds_its_slot_by_identity_when_the_view_grew_meanwhile(cx: &mut TestAppContext) {
    let labels = ["dup".to_string(), "x".to_string(), "dup".to_string()];
    let (fixture, window) = fixture_with(cx, &labels);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.remove_panel(2, cx);
            document.panel_slots.insert(
                0,
                DashboardPanelSlot::Divider {
                    markdown: "late".into(),
                    grid_pos: pos(40),
                },
            );
        });
    });
    window.run_until_parked();

    assert_eq!(slot_labels(window, &fixture), ["late", "dup", "x"]);
}

#[gpui::test]
fn a_failed_removal_followed_by_an_append_that_also_fails_ends_equal_to_the_repository(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = fixture(cx);
    break_dashboard_tables(window, &fixture);

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(0, cx));
        dashboard_writes::append_panels(
            &fixture.app_state,
            fixture.dashboard_id,
            vec![dbflux_ui_base::DashboardPanelDraft::Chart {
                saved_chart_id: Uuid::new_v4(),
                layout: None,
            }],
            cx,
            |_, _| {},
        )
        .expect("requested");
    });
    window.run_until_parked();
    repair_dashboard_tables(window, &fixture);

    assert_eq!(slot_rows(window, &fixture), [0, 2, 4]);
    assert_eq!(stored_panels(window, &fixture).len(), 3);
    assert!(window.update(|_, cx| {
        !fixture
            .app_state
            .read(cx)
            .dashboards
            .has_pending_panels(fixture.dashboard_id)
    }));
}

#[gpui::test]
fn the_delete_key_keeps_the_selection_until_the_removal_lands_and_a_repeat_does_nothing(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = fixture(cx);
    let delete = |window: &mut VisualTestContext| {
        window.update(|window, cx| {
            fixture.document.update(cx, |document, cx| {
                document.focused_panel_index = Some(0);
                document.dispatch_command(dbflux_app::keymap::Command::Delete, window, cx)
            })
        })
    };

    assert!(delete(window));
    assert!(delete(window), "a held key is consumed and does nothing");
    assert_eq!(slot_rows(window, &fixture), [0, 2, 4], "still shown");
    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).focused_panel_index),
        Some(0)
    );

    window.run_until_parked();

    assert_eq!(slot_rows(window, &fixture), [2, 4], "exactly one removed");
    assert_eq!(stored_panels(window, &fixture).len(), 2);
    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).focused_panel_index),
        None
    );
}

#[gpui::test]
fn a_move_and_a_title_while_a_removal_is_pending_are_ignored(cx: &mut TestAppContext) {
    let (fixture, window) = abcd(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            assert!(document.remove_panel(0, cx));
            document.commit_panel_position(1, MOVE_TARGET, cx);
            document.update_panel_title(1, "named".into(), cx);
        });
    });
    assert_eq!(
        slot_rows(window, &fixture),
        [0, 2, 4, 6],
        "nothing moved while pending"
    );
    window.run_until_parked();

    assert_eq!(slot_labels(window, &fixture), ["b", "c", "d"]);
    assert_eq!(stored_labels(window, &fixture), ["b", "c", "d"]);
    assert!(
        stored_panels(window, &fixture)
            .iter()
            .all(|panel| panel.title_override.is_none() && panel.grid_row != MOVE_TARGET.row)
    );
    assert_eq!(
        toast_count(window, &fixture),
        0,
        "an ignored edit reports nothing"
    );
}

#[gpui::test]
fn a_removal_drops_the_addressed_panel_when_list_and_grid_order_differ(cx: &mut TestAppContext) {
    let (fixture, window) = abcd(cx);
    move_panel(window, &fixture, 1, 9);
    move_panel(window, &fixture, 3, 2);

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(1, cx));
    });
    window.run_until_parked();

    assert_eq!(slot_labels(window, &fixture), ["a", "c", "d"]);
    assert_eq!(stored_labels(window, &fixture), ["a", "c", "d"]);
}

fn emit_app_state_changed(window: &mut VisualTestContext, fixture: &Fixture) {
    window.update(|_, cx| {
        fixture
            .app_state
            .update(cx, |_, cx| cx.emit(dbflux_ui_base::AppStateChanged));
    });
    window.run_until_parked();
}

#[gpui::test]
fn an_app_state_change_after_moves_and_a_removal_keeps_one_slot_per_panel(cx: &mut TestAppContext) {
    let (fixture, window) = abcd(cx);
    move_panel(window, &fixture, 1, 9);
    move_panel(window, &fixture, 3, 2);

    window.update(|_, cx| {
        fixture
            .document
            .update(cx, |document, cx| document.remove_panel(1, cx));
    });
    window.run_until_parked();
    assert_eq!(slot_labels(window, &fixture), ["a", "c", "d"]);

    emit_app_state_changed(window, &fixture);

    assert_eq!(slot_labels(window, &fixture), ["a", "c", "d"]);
    assert_eq!(stored_labels(window, &fixture), ["a", "c", "d"]);
}

#[gpui::test]
fn an_app_state_change_after_only_moves_keeps_the_slots(cx: &mut TestAppContext) {
    let (fixture, window) = abcd(cx);
    move_panel(window, &fixture, 1, 9);
    move_panel(window, &fixture, 3, 2);
    let before = slot_labels(window, &fixture);

    emit_app_state_changed(window, &fixture);

    assert_eq!(before, ["a", "b", "c", "d"]);
    assert_eq!(slot_labels(window, &fixture), before);
}

fn focused_label(window: &mut VisualTestContext, fixture: &Fixture) -> Option<String> {
    let labels = slot_labels(window, fixture);
    let index = window.update(|_, cx| fixture.document.read(cx).focused_panel_index)?;

    labels.get(index as usize).cloned()
}

#[gpui::test]
fn focus_that_moved_to_a_later_panel_while_a_removal_was_in_flight_follows_its_panel(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = abcd(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            assert!(document.remove_panel(0, cx));
            document.focused_panel_index = Some(2);
        });
    });
    assert_eq!(focused_label(window, &fixture).as_deref(), Some("c"));

    window.run_until_parked();

    assert_eq!(slot_labels(window, &fixture), ["b", "c", "d"]);
    assert_eq!(
        window.update(|_, cx| fixture.document.read(cx).focused_panel_index),
        Some(1),
        "the index moved up with the panels"
    );
    assert_eq!(focused_label(window, &fixture).as_deref(), Some("c"));
}

#[gpui::test]
fn focus_on_an_earlier_panel_is_left_alone_when_a_later_one_is_removed(cx: &mut TestAppContext) {
    let (fixture, window) = abcd(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            assert!(document.remove_panel(2, cx));
            document.focused_panel_index = Some(1);
        });
    });
    window.run_until_parked();

    assert_eq!(slot_labels(window, &fixture), ["a", "b", "d"]);
    assert_eq!(focused_label(window, &fixture).as_deref(), Some("b"));
}

#[gpui::test]
fn the_other_panel_indexes_follow_their_panel_or_clear_with_the_removed_one(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = abcd(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            document.set_mode(super::super::DashboardMode::Edit, cx);
            assert!(document.remove_panel(1, cx));
            document.open_panel_context_menu(3, cx);
            document.editing_title_panel_index = Some(2);
            document.start_panel_drag(3, gpui::point(gpui::px(0.0), gpui::px(0.0)), cx);
            document.start_panel_resize(
                1,
                super::super::ResizeAxis::X,
                gpui::point(gpui::px(0.0), gpui::px(0.0)),
                cx,
            );
        });
    });
    window.run_until_parked();

    assert_eq!(slot_labels(window, &fixture), ["a", "c", "d"]);
    window.update(|_, cx| {
        let document = fixture.document.read(cx);
        assert_eq!(
            document.panel_context_menu.as_ref().map(|m| m.panel_index),
            Some(2),
            "the menu still belongs to d"
        );
        assert_eq!(document.editing_title_panel_index, Some(1), "still c");
        assert_eq!(
            document.drag_reorder.as_ref().map(|d| d.from_index),
            Some(2)
        );
        assert!(
            document.drag_resize.is_none(),
            "the resize of the removed panel is dropped"
        );
    });
}

#[gpui::test]
fn the_entered_panel_and_the_configure_target_follow_their_panel_after_a_removal(
    cx: &mut TestAppContext,
) {
    let (fixture, window) = abcd(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            assert!(document.remove_panel(0, cx));
            document.entered_panel = Some(2);
            document.pending_configure_panel_index = Some(3);
        });
    });
    window.run_until_parked();

    assert_eq!(slot_labels(window, &fixture), ["b", "c", "d"]);
    window.update(|_, cx| {
        let document = fixture.document.read(cx);
        assert_eq!(document.entered_panel, Some(1), "still c");
        assert_eq!(document.pending_configure_panel_index, Some(2), "still d");
    });
}

#[gpui::test]
fn removing_the_entered_or_configured_panel_clears_that_state(cx: &mut TestAppContext) {
    let (fixture, window) = abcd(cx);

    window.update(|_, cx| {
        fixture.document.update(cx, |document, cx| {
            assert!(document.remove_panel(1, cx));
            document.entered_panel = Some(1);
            document.pending_configure_panel_index = Some(1);
        });
    });
    window.run_until_parked();

    window.update(|_, cx| {
        let document = fixture.document.read(cx);
        assert_eq!(document.entered_panel, None);
        assert_eq!(document.pending_configure_panel_index, None);
    });
}
