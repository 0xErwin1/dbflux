#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use crate::dashboard_manager::*;
use dbflux_storage::{bootstrap::StorageRuntime, test_support};

fn sample_dashboard(name: &str) -> Dashboard {
    let now = Utc::now();
    Dashboard {
        id: Uuid::new_v4(),
        name: name.to_string(),
        description: None,
        profile_id: None,
        shared_time_range_preset: None,
        shared_refresh_policy: SavedChartRefreshPolicy::Off,
        grid_columns: 12,
        created_at: now,
        updated_at: now,
    }
}

fn sample_panel(dashboard_id: Uuid, saved_chart_id: Uuid, index: u32) -> DashboardPanel {
    DashboardPanel {
        dashboard_id,
        panel_index: index,
        kind: DashboardPanelKind::Chart { saved_chart_id },
        title_override: None,
        grid_row: 0,
        grid_column: index * 4,
        grid_width: 4,
        grid_height: 3,
    }
}

fn make_manager_with_rt() -> (DashboardManager, StorageRuntime) {
    let rt = StorageRuntime::in_memory().unwrap();
    let repositories = rt
        .shared_repositories()
        .expect("shared repositories should open in test");
    let dashboards_repo = Arc::new(repositories.dashboards);
    let panels_repo = Arc::new(repositories.dashboard_panels);
    let mgr = DashboardManager::new(dashboards_repo, panels_repo);
    (mgr, rt)
}

/// Inserts a minimal profile row and returns its UUID.
fn insert_profile(rt: &StorageRuntime) -> Uuid {
    let id = Uuid::new_v4();
    test_support::insert_connection_profile(rt, &id.to_string(), "test-profile").unwrap();
    id
}

#[test]
fn a_dashboard_whose_panels_failed_to_load_refuses_panel_writes() {
    let rt = StorageRuntime::in_memory().unwrap();
    let repositories = rt
        .shared_repositories()
        .expect("shared repositories should open in test");
    let dashboards_repo = Arc::new(repositories.dashboards);
    let panels_repo = Arc::new(repositories.dashboard_panels);

    let mut writer = DashboardManager::new(Arc::clone(&dashboards_repo), Arc::clone(&panels_repo));
    let dashboard = sample_dashboard("damaged");
    let dashboard_id = dashboard.id;
    writer
        .upsert_dashboard(dashboard)
        .expect("upsert dashboard");
    writer
        .replace_panels(
            dashboard_id,
            vec![
                sample_panel(dashboard_id, Uuid::new_v4(), 0),
                sample_panel(dashboard_id, Uuid::new_v4(), 1),
            ],
        )
        .expect("store two panels");

    // A BLOB keeps its storage class in a TEXT column, so reading
    // `title_override` fails for this panel row only.
    test_support::execute(
        &rt,
        "UPDATE viz_dashboard_panels SET title_override = X'00' WHERE panel_index = 1",
        &[],
    )
    .unwrap();

    let mut manager = DashboardManager::new(Arc::clone(&dashboards_repo), Arc::clone(&panels_repo));

    assert!(manager.remove_panel(dashboard_id, 0).is_err());
    assert!(
        manager
            .append_panels(
                dashboard_id,
                vec![DashboardPanelDraft::Chart {
                    saved_chart_id: Uuid::new_v4(),
                    layout: None,
                }],
            )
            .is_err()
    );

    let stored_panels = test_support::query_i64(
        &rt,
        "SELECT COUNT(*) FROM viz_dashboard_panels WHERE dashboard_id = ?1",
        &[dashboard_id.to_string().into()],
    )
    .unwrap();
    assert_eq!(
        stored_panels, 2,
        "a refused write must leave the stored panels alone"
    );
}

// ---- create_dashboard ---------------------------------------------------

#[test]
fn test_create_dashboard_persists_and_returns_id() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let id = mgr
        .create_dashboard(
            "Alpha".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    let found = mgr.dashboard_by_id(id).expect("must be in cache");
    assert_eq!(found.name, "Alpha");
    assert_eq!(found.profile_id, Some(profile_id));
    assert_eq!(mgr.panels_for_dashboard(id).len(), 0);
}

#[test]
fn test_create_dashboard_appears_in_dashboards_for_profile() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let id = mgr
        .create_dashboard(
            "Beta".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    let list = mgr.dashboards_for_profile(profile_id);
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].id, id);
}

// ---- rename_dashboard ---------------------------------------------------

#[test]
fn test_rename_dashboard_updates_name_in_cache() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let id = mgr
        .create_dashboard(
            "Old".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    mgr.rename_dashboard(id, "New".to_string()).unwrap();

    assert_eq!(mgr.dashboard_by_id(id).unwrap().name, "New");
}

#[test]
fn test_rename_dashboard_not_found_returns_err() {
    let (mut mgr, _rt) = make_manager_with_rt();
    let result = mgr.rename_dashboard(Uuid::new_v4(), "X".to_string());
    assert!(result.is_err());
}

// ---- delete_dashboard ---------------------------------------------------

#[test]
fn test_delete_dashboard_removes_from_cache() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let id = mgr
        .create_dashboard(
            "D".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    mgr.delete_dashboard(id).unwrap();

    assert!(mgr.dashboard_by_id(id).is_none());
    assert!(mgr.dashboards_for_profile(profile_id).is_empty());
}

// ---- duplicate_dashboard ------------------------------------------------

#[test]
fn test_duplicate_dashboard_creates_copy_with_copy_of_prefix() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let orig_id = mgr
        .create_dashboard(
            "Orig".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    let dup_id = mgr.duplicate_dashboard(orig_id).unwrap();

    assert_ne!(orig_id, dup_id);
    let dup = mgr.dashboard_by_id(dup_id).unwrap();
    assert_eq!(dup.name, "Copy of Orig");
    assert_eq!(dup.profile_id, Some(profile_id));
}

// ---- append / remove / reorder / resize / title_override ---------------

#[test]
fn test_append_panels_assigns_dense_indices() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let dash_id = mgr
        .create_dashboard(
            "D".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    let drafts = vec![
        DashboardPanelDraft::Chart {
            saved_chart_id: Uuid::new_v4(),
            layout: None,
        },
        DashboardPanelDraft::Chart {
            saved_chart_id: Uuid::new_v4(),
            layout: None,
        },
    ];
    mgr.append_panels(dash_id, drafts).unwrap();

    let panels = mgr.panels_for_dashboard(dash_id);
    assert_eq!(panels.len(), 2);
    assert_eq!(panels[0].panel_index, 0);
    assert_eq!(panels[1].panel_index, 1);
}

#[test]
fn test_remove_panel_reindexes_remaining() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let dash_id = mgr
        .create_dashboard(
            "D".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    let chart_a = Uuid::new_v4();
    let chart_b = Uuid::new_v4();
    let chart_c = Uuid::new_v4();
    mgr.append_panels(
        dash_id,
        vec![
            DashboardPanelDraft::Chart {
                saved_chart_id: chart_a,
                layout: None,
            },
            DashboardPanelDraft::Chart {
                saved_chart_id: chart_b,
                layout: None,
            },
            DashboardPanelDraft::Chart {
                saved_chart_id: chart_c,
                layout: None,
            },
        ],
    )
    .unwrap();

    // Remove middle panel (index 1 = chart_b).
    mgr.remove_panel(dash_id, 1).unwrap();

    let panels = mgr.panels_for_dashboard(dash_id);
    assert_eq!(panels.len(), 2);
    assert_eq!(panels[0].panel_index, 0);
    assert_eq!(panels[0].saved_chart_id(), Some(chart_a));
    assert_eq!(panels[1].panel_index, 1);
    assert_eq!(panels[1].saved_chart_id(), Some(chart_c));
}

#[test]
fn test_reorder_panels_insert_at_position_semantics() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let dash_id = mgr
        .create_dashboard(
            "D".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    let chart_a = Uuid::new_v4();
    let chart_b = Uuid::new_v4();
    let chart_c = Uuid::new_v4();
    mgr.append_panels(
        dash_id,
        vec![
            DashboardPanelDraft::Chart {
                saved_chart_id: chart_a,
                layout: None,
            },
            DashboardPanelDraft::Chart {
                saved_chart_id: chart_b,
                layout: None,
            },
            DashboardPanelDraft::Chart {
                saved_chart_id: chart_c,
                layout: None,
            },
        ],
    )
    .unwrap();

    // Move panel 0 (chart_a) to position 2 → [B, C, A].
    mgr.reorder_panels(dash_id, 0, 2).unwrap();

    let panels = mgr.panels_for_dashboard(dash_id);
    assert_eq!(panels[0].saved_chart_id(), Some(chart_b));
    assert_eq!(panels[1].saved_chart_id(), Some(chart_c));
    assert_eq!(panels[2].saved_chart_id(), Some(chart_a));
}

#[test]
fn test_resize_panel_clamps_to_grid_bounds() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let dash_id = mgr
        .create_dashboard(
            "D".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    mgr.append_panels(
        dash_id,
        vec![DashboardPanelDraft::Chart {
            saved_chart_id: Uuid::new_v4(),
            layout: None,
        }],
    )
    .unwrap();

    // grid_columns defaults to 12; requesting width=99, height=99 should be clamped.
    mgr.resize_panel(dash_id, 0, 99, 99).unwrap();

    let panel = &mgr.panels_for_dashboard(dash_id)[0];
    assert_eq!(panel.grid_width, 12); // clamped to grid_columns
    assert_eq!(panel.grid_height, 4); // clamped to max 4
}

#[test]
fn test_update_panel_title_override_empty_string_becomes_none() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let dash_id = mgr
        .create_dashboard(
            "D".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    mgr.append_panels(
        dash_id,
        vec![DashboardPanelDraft::Chart {
            saved_chart_id: Uuid::new_v4(),
            layout: None,
        }],
    )
    .unwrap();

    // Set a title override.
    mgr.update_panel_title_override(dash_id, 0, Some("Custom".to_string()))
        .unwrap();
    assert_eq!(
        mgr.panels_for_dashboard(dash_id)[0]
            .title_override
            .as_deref(),
        Some("Custom")
    );

    // Clear with empty string.
    mgr.update_panel_title_override(dash_id, 0, Some(String::new()))
        .unwrap();
    assert!(
        mgr.panels_for_dashboard(dash_id)[0]
            .title_override
            .is_none()
    );
}

#[test]
fn test_append_panels_defaults_to_full_width_on_new_row() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let dash_id = mgr
        .create_dashboard(
            "D".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    mgr.append_panels(
        dash_id,
        vec![
            DashboardPanelDraft::Chart {
                saved_chart_id: Uuid::new_v4(),
                layout: None,
            },
            DashboardPanelDraft::Chart {
                saved_chart_id: Uuid::new_v4(),
                layout: None,
            },
        ],
    )
    .unwrap();

    let panels = mgr.panels_for_dashboard(dash_id);
    assert_eq!(panels.len(), 2);
    // Both panels span the full 12-column row, stacked vertically.
    assert_eq!(panels[0].grid_column, 0);
    assert_eq!(panels[0].grid_row, 0);
    assert_eq!(panels[0].grid_width, 12);
    assert_eq!(panels[0].grid_height, 2);
    assert_eq!(panels[1].grid_column, 0);
    assert_eq!(panels[1].grid_row, 2);
    assert_eq!(panels[1].grid_width, 12);
    assert_eq!(panels[1].grid_height, 2);
}

#[test]
fn test_append_panels_with_layout_override_preserves_exact_positions() {
    // P3 regression guard: the save-as-editable flow calls append_panels with
    // DraftGridLayout on every panel (mirroring the driver's default dashboard
    // descriptor). If the positions are not preserved verbatim the rendered
    // dashboard shows visually overlapping panels.
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let dash_id = mgr
        .create_dashboard(
            "PG editable copy".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    // Mirror the PG default layout from PgInstanceCatalog::static_default_dashboard():
    //   panel 0: col=0, row=0, w=6, h=3
    //   panel 1: col=6, row=0, w=6, h=3
    //   panel 2: col=0, row=3, w=6, h=3
    //   panel 3: col=6, row=3, w=6, h=3
    //   panel 4: col=0, row=6, w=12, h=4  (full-width inspector)
    let layouts = [
        DraftGridLayout {
            grid_row: 0,
            grid_column: 0,
            grid_width: 6,
            grid_height: 3,
        },
        DraftGridLayout {
            grid_row: 0,
            grid_column: 6,
            grid_width: 6,
            grid_height: 3,
        },
        DraftGridLayout {
            grid_row: 3,
            grid_column: 0,
            grid_width: 6,
            grid_height: 3,
        },
        DraftGridLayout {
            grid_row: 3,
            grid_column: 6,
            grid_width: 6,
            grid_height: 3,
        },
        DraftGridLayout {
            grid_row: 6,
            grid_column: 0,
            grid_width: 12,
            grid_height: 4,
        },
    ];

    let drafts: Vec<DashboardPanelDraft> = layouts
        .iter()
        .enumerate()
        .map(|(i, layout)| {
            if i == 4 {
                DashboardPanelDraft::Inspector {
                    metric_id: "pg_active_connections".to_string(),
                    layout: Some(layout.clone()),
                }
            } else {
                DashboardPanelDraft::Chart {
                    saved_chart_id: Uuid::new_v4(),
                    layout: Some(layout.clone()),
                }
            }
        })
        .collect();

    mgr.append_panels(dash_id, drafts).unwrap();

    let panels = mgr.panels_for_dashboard(dash_id);
    assert_eq!(panels.len(), 5, "all five panels must be persisted");

    for (i, (panel, expected)) in panels.iter().zip(layouts.iter()).enumerate() {
        assert_eq!(
            panel.grid_row, expected.grid_row,
            "panel {i}: grid_row mismatch — panels would overlap"
        );
        assert_eq!(
            panel.grid_column, expected.grid_column,
            "panel {i}: grid_column mismatch — panels would overlap"
        );
        assert_eq!(
            panel.grid_width, expected.grid_width,
            "panel {i}: grid_width mismatch — panels would overlap"
        );
        assert_eq!(
            panel.grid_height, expected.grid_height,
            "panel {i}: grid_height mismatch — panels would overlap"
        );
    }
}

#[test]
fn test_update_panel_position_clamps_and_persists() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let dash_id = mgr
        .create_dashboard(
            "D".to_string(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();

    mgr.append_panels(
        dash_id,
        vec![DashboardPanelDraft::Chart {
            saved_chart_id: Uuid::new_v4(),
            layout: None,
        }],
    )
    .unwrap();

    // Request out-of-range values; expect clamping.
    mgr.update_panel_position(dash_id, 0, 99, 5, 0, 999)
        .unwrap();
    let panel = &mgr.panels_for_dashboard(dash_id)[0];
    assert_eq!(panel.grid_column, 11);
    assert_eq!(panel.grid_row, 5);
    assert_eq!(panel.grid_width, 1);
    assert_eq!(panel.grid_height, 12);
}

// ---- panel_index_to_grid ------------------------------------------------

#[test]
fn test_panel_index_to_grid_two_columns() {
    assert_eq!(panel_index_to_grid(0, 2), (0, 0));
    assert_eq!(panel_index_to_grid(1, 2), (0, 1));
    assert_eq!(panel_index_to_grid(2, 2), (1, 0));
    assert_eq!(panel_index_to_grid(3, 2), (1, 1));
}

#[test]
fn test_panel_index_to_grid_zero_columns_does_not_panic() {
    // grid_columns = 0 should be clamped to 1.
    assert_eq!(panel_index_to_grid(0, 0), (0, 0));
    assert_eq!(panel_index_to_grid(3, 0), (3, 0));
}

/// Design test #31: replace_panels is atomic; cache is updated only on
/// success.
///
/// We trigger a FK violation by using a dashboard_id that does not match
/// the panel's dashboard_id in the DTO. However, SQLite FK enforcement
/// on `viz_dashboard_panels` only checks the `dashboard_id → viz_dashboards`
/// relationship. A simpler way to force failure is to use `grid_width = 0`
/// which violates the `CHECK (grid_width >= 1)` constraint.
#[test]
fn test_replace_panels_atomic_cache_update() {
    let rt = StorageRuntime::in_memory().unwrap();
    let repositories = rt
        .shared_repositories()
        .expect("shared repositories should open in test");
    let dashboards_repo = Arc::new(repositories.dashboards);
    let panels_repo = Arc::new(repositories.dashboard_panels);
    let mut manager = DashboardManager::new(Arc::clone(&dashboards_repo), Arc::clone(&panels_repo));

    let dashboard = sample_dashboard("test");
    let dashboard_id = dashboard.id;
    manager
        .upsert_dashboard(dashboard)
        .expect("upsert should persist the dashboard");

    let chart_id1 = Uuid::new_v4();
    let chart_id2 = Uuid::new_v4();

    // Insert 2 valid panels.
    let initial_panels = vec![
        sample_panel(dashboard_id, chart_id1, 0),
        sample_panel(dashboard_id, chart_id2, 1),
    ];
    manager
        .replace_panels(dashboard_id, initial_panels)
        .unwrap();
    assert_eq!(manager.panels_for_dashboard(dashboard_id).len(), 2);

    // Attempt replace with an invalid panel (grid_width = 0 → CHECK violation).
    let bad_panel = DashboardPanel {
        dashboard_id,
        panel_index: 0,
        kind: DashboardPanelKind::Chart {
            saved_chart_id: Uuid::new_v4(),
        },
        title_override: None,
        grid_row: 0,
        grid_column: 0,
        grid_width: 0, // violates CHECK (grid_width >= 1)
        grid_height: 3,
    };
    let result = manager.replace_panels(dashboard_id, vec![bad_panel]);

    // The repo write must have failed.
    assert!(result.is_err(), "bad panel must return Err");

    // The in-memory cache must still have the original 2 panels.
    assert_eq!(
        manager.panels_for_dashboard(dashboard_id).len(),
        2,
        "cache must not be updated on failure"
    );
}

#[test]
fn renaming_or_changing_a_dashboard_keeps_its_stored_panels() {
    let (mut mgr, rt) = make_manager_with_rt();
    let profile_id = insert_profile(&rt);
    let id = mgr
        .create_dashboard(
            "before".into(),
            None,
            profile_id,
            None,
            SavedChartRefreshPolicy::Off,
        )
        .unwrap();
    mgr.replace_panels(id, vec![sample_panel(id, Uuid::new_v4(), 0)])
        .unwrap();

    mgr.rename_dashboard(id, "after".into()).unwrap();
    mgr.update_shared_refresh_policy(id, SavedChartRefreshPolicy::OnOpen)
        .unwrap();

    assert_eq!(mgr.panels_for_dashboard(id).len(), 1);
    let (dashboards, panels) = mgr.repos();
    let reloaded = DashboardManager::new(dashboards, panels);
    assert_eq!(
        reloaded.panels_for_dashboard(id).len(),
        1,
        "replacing the row must not drop the stored panels"
    );
}
