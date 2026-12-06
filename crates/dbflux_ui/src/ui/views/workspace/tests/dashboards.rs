//! Dashboard writes started from the workspace reach the repositories off the
//! foreground, in request order, and open the dashboard only after they landed.

use super::new_workspace;
use crate::ui::document::DocumentKey;
use crate::ui::views::workspace::Workspace;
use dbflux_components::SavedChartRefreshPolicy;
use dbflux_ui_base::modals::RenameTarget;
use dbflux_ui_base::{
    AppStateEntity, Dashboard, DashboardManager, DashboardPanel, DashboardPanelKind,
};
use gpui::{Entity, TestAppContext, VisualTestContext};
use uuid::Uuid;

fn add_profile(window: &mut VisualTestContext, app_state: &Entity<AppStateEntity>) -> Uuid {
    let profile_id = Uuid::new_v4();

    window.update(|_, cx| {
        app_state.update(cx, |state, _| {
            dbflux_storage::test_support::insert_connection_profile(
                state.storage_runtime(),
                &profile_id.to_string(),
                "dashboards-test",
            )
            .expect("the profile the dashboards belong to");
        });
    });

    profile_id
}

/// What the repositories hold, read fresh (not the cache).
fn stored(window: &mut VisualTestContext, app_state: &Entity<AppStateEntity>) -> DashboardManager {
    window.update(|_, cx| {
        let (dashboards, panels) = app_state.read(cx).dashboards.repos();
        DashboardManager::new(dashboards, panels)
    })
}

fn stored_names(window: &mut VisualTestContext, app_state: &Entity<AppStateEntity>) -> Vec<String> {
    let mut names: Vec<String> = stored(window, app_state)
        .all_dashboards()
        .iter()
        .map(|d| d.name.clone())
        .collect();
    names.sort();
    names
}

fn cached_names(window: &mut VisualTestContext, app_state: &Entity<AppStateEntity>) -> Vec<String> {
    window.update(|_, cx| {
        let mut names: Vec<String> = app_state
            .read(cx)
            .dashboards
            .all_dashboards()
            .iter()
            .map(|d| d.name.clone())
            .collect();
        names.sort();
        names
    })
}

fn dashboard_named(
    window: &mut VisualTestContext,
    app_state: &Entity<AppStateEntity>,
    name: &str,
) -> Dashboard {
    window.update(|_, cx| {
        app_state
            .read(cx)
            .dashboards
            .all_dashboards()
            .iter()
            .find(|d| d.name == name)
            .cloned()
            .expect("the dashboard is cached")
    })
}

fn open_dashboard_tabs(window: &mut VisualTestContext, workspace: &Entity<Workspace>) -> usize {
    window.update(|_, cx| {
        let tabs = workspace.read(cx).tab_manager.read(cx);
        let dashboards = workspace
            .read(cx)
            .app_state
            .read(cx)
            .dashboards
            .all_dashboards()
            .to_vec();

        dashboards
            .iter()
            .filter(|dashboard| {
                tabs.find_by_key(
                    &DocumentKey::Dashboard {
                        dashboard_id: dashboard.id,
                    },
                    cx,
                )
                .is_some()
            })
            .count()
    })
}

fn create(
    window: &mut VisualTestContext,
    workspace: &Entity<Workspace>,
    profile_id: Uuid,
    name: &str,
) {
    window.update(|window, cx| {
        workspace.update(cx, |workspace, cx| {
            workspace.on_create_dashboard_confirmed(profile_id, name.to_string(), window, cx);
        });
    });
}

/// Creates a dashboard with `panel_count` dividers and lets it land.
fn seed(
    window: &mut VisualTestContext,
    app_state: &Entity<AppStateEntity>,
    profile_id: Uuid,
    name: &str,
    panel_count: u32,
) -> Dashboard {
    let now = chrono::Utc::now();
    let dashboard = Dashboard {
        id: Uuid::new_v4(),
        name: name.to_string(),
        description: None,
        profile_id: Some(profile_id),
        shared_time_range_preset: None,
        shared_refresh_policy: SavedChartRefreshPolicy::Off,
        grid_columns: 12,
        created_at: now,
        updated_at: now,
    };
    let panels: Vec<DashboardPanel> = (0..panel_count)
        .map(|index| DashboardPanel {
            dashboard_id: dashboard.id,
            panel_index: index,
            kind: DashboardPanelKind::Divider {
                markdown: format!("divider {index}"),
            },
            title_override: None,
            grid_row: index * 2,
            grid_column: 0,
            grid_width: 12,
            grid_height: 2,
        })
        .collect();

    window.update(|_, cx| {
        dbflux_ui_base::dashboard_manager::writes::save_dashboard(
            app_state,
            dashboard.clone(),
            panels,
            cx,
            |_, _| {},
        )
        .expect("requested");
    });
    window.run_until_parked();

    dashboard
}

fn panel_indices(
    window: &mut VisualTestContext,
    app_state: &Entity<AppStateEntity>,
    dashboard_id: Uuid,
    from_repository: bool,
) -> Vec<u32> {
    if from_repository {
        stored(window, app_state)
            .panels_for_dashboard(dashboard_id)
            .iter()
            .map(|p| p.panel_index)
            .collect()
    } else {
        window.update(|_, cx| {
            app_state
                .read(cx)
                .dashboards
                .panels_for_dashboard(dashboard_id)
                .iter()
                .map(|p| p.panel_index)
                .collect()
        })
    }
}

#[gpui::test]
fn creating_a_dashboard_stores_it_off_the_foreground_and_opens_it_once_it_landed(
    cx: &mut TestAppContext,
) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);

    create(window, &workspace, profile_id, "ops");

    assert!(
        stored_names(window, &app_state).is_empty(),
        "not stored yet"
    );
    assert!(cached_names(window, &app_state).is_empty());
    assert!(window.update(|_, cx| workspace.read(cx).tab_manager.read(cx).is_empty()));

    window.run_until_parked();

    assert_eq!(stored_names(window, &app_state), ["ops"]);
    assert_eq!(cached_names(window, &app_state), ["ops"]);
    assert_eq!(open_dashboard_tabs(window, &workspace), 1);
}

#[gpui::test]
fn two_creations_before_the_first_lands_make_two_dashboards_and_open_both(cx: &mut TestAppContext) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);

    create(window, &workspace, profile_id, "first");
    create(window, &workspace, profile_id, "second");
    window.run_until_parked();

    assert_eq!(stored_names(window, &app_state), ["first", "second"]);
    assert_eq!(cached_names(window, &app_state), ["first", "second"]);
    assert_eq!(open_dashboard_tabs(window, &workspace), 2);
}

#[gpui::test]
fn renaming_a_dashboard_stores_it_off_the_foreground_and_the_last_rename_wins(
    cx: &mut TestAppContext,
) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);
    let dashboard = seed(window, &app_state, profile_id, "before", 2);

    for name in ["first", "second"] {
        window.update(|window, cx| {
            workspace.update(cx, |workspace, cx| {
                workspace.on_rename_item_confirmed(
                    RenameTarget::Dashboard {
                        dashboard_id: dashboard.id,
                    },
                    name.to_string(),
                    window,
                    cx,
                );
            });
        });
    }

    assert_eq!(
        stored_names(window, &app_state),
        ["before"],
        "not stored yet"
    );
    assert_eq!(cached_names(window, &app_state), ["before"]);

    window.run_until_parked();

    assert_eq!(stored_names(window, &app_state), ["second"]);
    assert_eq!(cached_names(window, &app_state), ["second"]);
    assert_eq!(
        panel_indices(window, &app_state, dashboard.id, true),
        [0, 1],
        "the rename keeps the stored panels"
    );
}

#[gpui::test]
fn deleting_a_dashboard_stores_it_off_the_foreground(cx: &mut TestAppContext) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);
    let dashboard = seed(window, &app_state, profile_id, "ops", 1);

    window.update(|window, cx| {
        workspace.update(cx, |workspace, cx| {
            workspace.on_delete_dashboard_confirmed(dashboard.id, window, cx);
        });
    });

    assert_eq!(stored_names(window, &app_state), ["ops"], "not deleted yet");
    assert_eq!(cached_names(window, &app_state), ["ops"]);

    window.run_until_parked();

    assert!(stored_names(window, &app_state).is_empty());
    assert!(cached_names(window, &app_state).is_empty());
}

#[gpui::test]
fn duplicating_a_dashboard_stores_it_off_the_foreground(cx: &mut TestAppContext) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);
    let dashboard = seed(window, &app_state, profile_id, "ops", 2);

    window.update(|_, cx| {
        workspace.update(cx, |workspace, cx| {
            workspace.duplicate_dashboard(dashboard.id, cx);
        });
    });

    assert_eq!(stored_names(window, &app_state), ["ops"], "not copied yet");

    window.run_until_parked();

    assert_eq!(stored_names(window, &app_state), ["Copy of ops", "ops"]);
    assert_eq!(cached_names(window, &app_state), ["Copy of ops", "ops"]);
    let copy = dashboard_named(window, &app_state, "Copy of ops");
    assert_eq!(panel_indices(window, &app_state, copy.id, true), [0, 1]);
}

#[gpui::test]
fn adding_panels_stores_them_off_the_foreground_and_two_requests_both_apply(
    cx: &mut TestAppContext,
) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);
    let dashboard = seed(window, &app_state, profile_id, "ops", 0);

    for _ in 0..2 {
        window.update(|window, cx| {
            workspace.update(cx, |workspace, cx| {
                workspace.on_add_panels_confirmed(dashboard.id, vec![Uuid::new_v4()], window, cx);
            });
        });
    }

    assert!(panel_indices(window, &app_state, dashboard.id, true).is_empty());

    window.run_until_parked();

    assert_eq!(
        panel_indices(window, &app_state, dashboard.id, true),
        [0, 1]
    );
    assert_eq!(
        panel_indices(window, &app_state, dashboard.id, false),
        [0, 1]
    );
}

#[gpui::test]
fn a_panel_from_a_query_is_appended_only_after_its_chart_landed(cx: &mut TestAppContext) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);
    let dashboard = seed(window, &app_state, profile_id, "ops", 0);

    for name in ["one", "two"] {
        window.update(|window, cx| {
            workspace.update(cx, |workspace, cx| {
                workspace.on_create_panel_from_query(
                    dashboard.id,
                    profile_id,
                    name.to_string(),
                    "SELECT 1".to_string(),
                    dbflux_components::chart::ChartKind::Line,
                    window,
                    cx,
                );
            });
        });
    }

    assert!(panel_indices(window, &app_state, dashboard.id, true).is_empty());

    window.run_until_parked();

    assert_eq!(
        panel_indices(window, &app_state, dashboard.id, true),
        [0, 1]
    );
    assert_eq!(
        panel_indices(window, &app_state, dashboard.id, false),
        [0, 1]
    );
    let chart_ids: Vec<Uuid> = stored(window, &app_state)
        .panels_for_dashboard(dashboard.id)
        .iter()
        .filter_map(|panel| panel.saved_chart_id())
        .collect();
    let mut stored_chart_ids: Vec<Uuid> = window.update(|_, cx| {
        app_state
            .read(cx)
            .saved_charts
            .all_charts()
            .iter()
            .map(|chart| chart.id)
            .collect()
    });
    assert_eq!(stored_chart_ids.len(), 2, "both charts were stored first");
    let mut panel_chart_ids = chart_ids;
    panel_chart_ids.sort();
    stored_chart_ids.sort();
    assert_eq!(
        panel_chart_ids, stored_chart_ids,
        "each panel points at its own chart, none twice"
    );
}

#[gpui::test]
fn a_panel_from_a_query_whose_chart_failed_adds_no_panel(cx: &mut TestAppContext) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);
    let dashboard = seed(window, &app_state, profile_id, "ops", 0);
    let missing_profile = Uuid::new_v4();

    window.update(|window, cx| {
        workspace.update(cx, |workspace, cx| {
            workspace.on_create_panel_from_query(
                dashboard.id,
                missing_profile,
                "rejected".to_string(),
                "SELECT 1".to_string(),
                dbflux_components::chart::ChartKind::Line,
                window,
                cx,
            );
        });
    });
    window.run_until_parked();

    assert!(panel_indices(window, &app_state, dashboard.id, true).is_empty());
    assert!(panel_indices(window, &app_state, dashboard.id, false).is_empty());
}

fn request_metric_panel(
    window: &mut VisualTestContext,
    workspace: &Entity<Workspace>,
    dashboard_id: Uuid,
    profile_id: Uuid,
    name: &str,
) {
    window.update(|window, cx| {
        workspace.update(cx, |workspace, cx| {
            workspace.on_create_panel_from_metric(
                dashboard_id,
                profile_id,
                name.to_string(),
                "AWS/EC2".to_string(),
                "CPUUtilization".to_string(),
                vec![("InstanceId".to_string(), "i-1".to_string())],
                60,
                "Average".to_string(),
                window,
                cx,
            );
        });
    });
}

#[gpui::test]
fn two_requests_for_one_metric_before_the_first_lands_make_one_chart_and_one_panel(
    cx: &mut TestAppContext,
) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);
    let dashboard = seed(window, &app_state, profile_id, "ops", 0);

    request_metric_panel(window, &workspace, dashboard.id, profile_id, "cpu");
    request_metric_panel(window, &workspace, dashboard.id, profile_id, "cpu again");
    window.run_until_parked();

    let charts = window.update(|_, cx| app_state.read(cx).saved_charts.all_charts().len());
    assert_eq!(charts, 1, "the second request was refused");
    assert_eq!(panel_indices(window, &app_state, dashboard.id, true), [0]);
    assert_eq!(panel_indices(window, &app_state, dashboard.id, false), [0]);

    // Once it settled the pending mark is gone; the cache guard refuses a
    // third request, so still one panel.
    request_metric_panel(window, &workspace, dashboard.id, profile_id, "cpu third");
    window.run_until_parked();
    assert_eq!(panel_indices(window, &app_state, dashboard.id, true), [0]);
}

#[gpui::test]
fn a_metric_request_whose_chart_failed_can_be_retried(cx: &mut TestAppContext) {
    let (workspace, app_state, window) = new_workspace(cx);
    let profile_id = add_profile(window, &app_state);
    let dashboard = seed(window, &app_state, profile_id, "ops", 0);
    let missing_profile = Uuid::new_v4();

    request_metric_panel(window, &workspace, dashboard.id, missing_profile, "cpu");
    window.run_until_parked();
    assert!(panel_indices(window, &app_state, dashboard.id, true).is_empty());

    request_metric_panel(window, &workspace, dashboard.id, profile_id, "cpu");
    window.run_until_parked();

    assert_eq!(panel_indices(window, &app_state, dashboard.id, true), [0]);
}
