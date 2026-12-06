//! Async entry points to dashboard writes.
//!
//! Each runs its repository calls on the background executor through clones
//! of the manager's repository handles and applies the result on the
//! foreground: the manager's cache first, then the caller's `on_done`. The
//! cache holds only rows the repository accepted, so a failed write leaves it
//! as it was, and `on_done` is where a caller reports the error.
//!
//! A dashboard and its panels are written as one unit in one place of the
//! line: the dashboard row first, then the panels, and both reach the cache in
//! the same step. Writes reach the repositories in the order they were
//! requested (see [`DashboardManager`](super::DashboardManager)). Actions that
//! modify what a dashboard is (rename, panel edits, duplicate) start from the
//! dashboard as the user last asked it to be, including a write still waiting
//! for its turn, so they never undo it.
//!
//! Writes are detached on purpose: a row the repository accepted must reach
//! the cache even when the view that asked for it is gone, so no caller-owned
//! task can cancel the work. `on_done` is where a caller reaches back to its
//! own, possibly dropped, entities.

use std::sync::Arc;

use dbflux_components::{SavedChartRefreshPolicy, TimeRangePreset};
use dbflux_storage::error::StorageError;
use dbflux_storage::repositories::viz_dashboard_panels::{
    DashboardPanelDto, DashboardPanelsRepository,
};
use dbflux_storage::repositories::viz_dashboards::DashboardsRepository;
use gpui::{App, Entity};
use uuid::Uuid;

use super::{
    Dashboard, DashboardManager, DashboardPanel, DashboardPanelDraft, DashboardWrite, NewDashboard,
    Operation, Stored, appended_panels, dashboard_not_found, dashboard_to_dto, duplicate_of,
    panel_to_dto, panels_reordered, panels_resized, panels_with_position, panels_with_title,
    panels_without, touched,
};
use crate::app_state_entity::AppStateEntity;

/// What the background step of a write reports back.
struct Written {
    stored: Stored,
    error: Option<StorageError>,
}

/// Stores `dashboard` (insert or update by id) and its whole panel set in one
/// repository transaction, off the foreground. Then updates the cache and
/// calls `on_done` with the repository result. On failure neither part is
/// stored and the cache keeps what it had.
/// Never refused today (the write carries its own dashboard row); the `Result`
/// is the manager's refusal contract shared by every entry point.
pub fn save_dashboard(
    app_state: &Entity<AppStateEntity>,
    dashboard: Dashboard,
    panels: Vec<DashboardPanel>,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    let id = dashboard.id;
    let write = DashboardWrite {
        dashboard: Some(dashboard),
        panels: Some(panels),
    };

    request(app_state, |_| Ok((id, write)), cx, on_done).map(|_| ())
}

/// Creates a dashboard with one panel per draft off the foreground. `on_done`
/// gets the new dashboard's id once it landed; the id is also returned now, so
/// a second request made before it lands can already refer to the dashboard.
pub fn create_dashboard(
    app_state: &Entity<AppStateEntity>,
    new_dashboard: NewDashboard,
    drafts: Vec<DashboardPanelDraft>,
    cx: &mut App,
    on_done: impl FnOnce(Result<Uuid, StorageError>, &mut App) + 'static,
) -> Result<Uuid, StorageError> {
    let dashboard = new_dashboard.into_dashboard();
    let id = dashboard.id;
    let panels = appended_panels(id, Vec::new(), drafts);

    save_dashboard(app_state, dashboard, panels, cx, move |result, cx| {
        on_done(result.map(|()| id), cx)
    })?;

    Ok(id)
}

/// Renames dashboard `id` and bumps its `updated_at` off the foreground.
///
/// Refused with the manager's error, before anything is requested and without
/// calling `on_done`, when the dashboard is unknown or a delete of it is
/// pending. The same holds for every other edit below.
pub fn rename_dashboard(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    new_name: String,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    edit_dashboard(app_state, id, cx, on_done, |dashboard| {
        touched(dashboard, |d| d.name = new_name)
    })
}

/// Updates the shared time-range preset of dashboard `id` off the foreground.
pub fn update_shared_time_range(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    preset: Option<TimeRangePreset>,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    edit_dashboard(app_state, id, cx, on_done, |dashboard| {
        touched(dashboard, |d| d.shared_time_range_preset = preset)
    })
}

/// Updates the shared refresh policy of dashboard `id` off the foreground.
pub fn update_shared_refresh_policy(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    policy: SavedChartRefreshPolicy,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    edit_dashboard(app_state, id, cx, on_done, |dashboard| {
        touched(dashboard, |d| d.shared_refresh_policy = policy)
    })
}

/// Copies dashboard `id` and its panels as a new dashboard named "Copy of …"
/// off the foreground and returns the new dashboard's id.
pub fn duplicate_dashboard(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<Uuid, StorageError> {
    request(
        app_state,
        |manager| {
            let source = manager
                .latest_dashboard(id)
                .ok_or_else(|| dashboard_not_found(id))?;
            let source_panels = manager.latest_panels(id)?;
            let (dashboard, panels) = duplicate_of(source, &source_panels);

            Ok((
                dashboard.id,
                DashboardWrite {
                    dashboard: Some(dashboard),
                    panels: Some(panels),
                },
            ))
        },
        cx,
        on_done,
    )
}

/// Appends one panel per draft to dashboard `id` off the foreground.
pub fn append_panels(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    drafts: Vec<DashboardPanelDraft>,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    edit_panels(app_state, id, cx, on_done, |_, panels| {
        Ok(appended_panels(id, panels, drafts))
    })
}

/// Moves and resizes a panel off the foreground (see
/// [`DashboardManager::update_panel_position`] for the clamping).
pub fn update_panel_position(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    panel_index: u32,
    (grid_column, grid_row, grid_width, grid_height): (u32, u32, u32, u32),
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    edit_panels(app_state, id, cx, on_done, |_, panels| {
        panels_with_position(
            panels,
            id,
            panel_index,
            grid_column,
            grid_row,
            grid_width,
            grid_height,
        )
    })
}

/// Removes a panel and re-indexes the rest off the foreground.
pub fn remove_panel(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    panel_index: u32,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    edit_panels(app_state, id, cx, on_done, |dashboard, panels| {
        Ok(panels_without(panels, dashboard.grid_columns, panel_index))
    })
}

/// Moves a panel to another position off the foreground.
pub fn reorder_panels(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    from_index: u32,
    to_index: u32,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    edit_panels(app_state, id, cx, on_done, |dashboard, panels| {
        panels_reordered(panels, dashboard.grid_columns, from_index, to_index)
    })
}

/// Resizes a panel off the foreground.
pub fn resize_panel(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    panel_index: u32,
    new_width: u32,
    new_height: u32,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    edit_panels(app_state, id, cx, on_done, |dashboard, panels| {
        panels_resized(
            panels,
            id,
            dashboard.grid_columns,
            panel_index,
            new_width,
            new_height,
        )
    })
}

/// Sets or clears the title override of a panel off the foreground.
pub fn update_panel_title_override(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    panel_index: u32,
    override_text: Option<String>,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    edit_panels(app_state, id, cx, on_done, |_, panels| {
        panels_with_title(panels, id, panel_index, override_text)
    })
}

/// Deletes dashboard `id` off the foreground, then evicts it and its panels
/// from the cache and calls `on_done` with the repository result.
///
/// Callers must emit `AppStateChanged` from `on_done` on success, so open
/// views rebuild.
pub fn delete_dashboard(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) {
    let (dashboards_repo, operation) = app_state.update(cx, |state, _| {
        (
            state.dashboards.repos().0,
            state.dashboards.begin_delete(id),
        )
    });
    let Operation { mut turn, sequence } = operation;

    let background = cx.background_executor().spawn(async move {
        turn.wait().await;

        dashboards_repo.delete(id)
    });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let result = background.await;

        cx.update(|cx| {
            app_state.update(cx, |state, _| {
                state
                    .dashboards
                    .complete_delete(sequence, id, result.is_ok());
            });

            on_done(result, cx);
        });
    })
    .detach();
}

fn latest_dashboard(manager: &DashboardManager, id: Uuid) -> Result<&Dashboard, StorageError> {
    manager
        .latest_dashboard(id)
        .ok_or_else(|| dashboard_not_found(id))
}

/// A write of the dashboard row alone, built from the dashboard as it last was.
fn edit_dashboard(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
    change: impl FnOnce(&Dashboard) -> Dashboard,
) -> Result<(), StorageError> {
    request(
        app_state,
        |manager| {
            let updated = change(latest_dashboard(manager, id)?);

            Ok((
                id,
                DashboardWrite {
                    dashboard: Some(updated),
                    panels: None,
                },
            ))
        },
        cx,
        on_done,
    )
    .map(|_| ())
}

/// A write of the panel set alone, built from the panels as they last were.
fn edit_panels(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
    change: impl FnOnce(&Dashboard, Vec<DashboardPanel>) -> Result<Vec<DashboardPanel>, StorageError>,
) -> Result<(), StorageError> {
    request(
        app_state,
        |manager| {
            let dashboard = latest_dashboard(manager, id)?;
            let panels = change(dashboard, manager.latest_panels(id)?)?;

            Ok((
                id,
                DashboardWrite {
                    dashboard: None,
                    panels: Some(panels),
                },
            ))
        },
        cx,
        on_done,
    )
    .map(|_| ())
}

/// Plans a write from the latest state, takes its place in the line, runs it
/// on the background executor and applies it. Returns the id of the dashboard
/// written; a refused plan returns its error and requests nothing.
fn request(
    app_state: &Entity<AppStateEntity>,
    plan: impl FnOnce(&DashboardManager) -> Result<(Uuid, DashboardWrite), StorageError>,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<Uuid, StorageError> {
    let (id, write, repos, operation) = app_state.update(cx, |state, _| {
        let (id, write) = plan(&state.dashboards)?;
        let operation = state.dashboards.begin_write(id, &write)?;

        Ok::<_, StorageError>((id, write, state.dashboards.repos(), operation))
    })?;
    let Operation { mut turn, sequence } = operation;
    let to_store = write.clone();

    let background = cx.background_executor().spawn(async move {
        turn.wait().await;

        write_unit(&repos.0, &repos.1, id, &to_store)
    });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let Written { stored, error } = background.await;

        cx.update(|cx| {
            app_state.update(cx, |state, _| {
                state.dashboards.complete_write(sequence, id, write, stored);
            });

            on_done(error.map_or(Ok(()), Err), cx);
        });
    })
    .detach();

    Ok(id)
}

/// The parts of `write`, in one transaction when both are present.
fn write_unit(
    dashboards_repo: &Arc<DashboardsRepository>,
    panels_repo: &Arc<DashboardPanelsRepository>,
    id: Uuid,
    write: &DashboardWrite,
) -> Written {
    let panel_dtos = write.panels.as_ref().map(|panels| {
        panels
            .iter()
            .map(panel_to_dto)
            .collect::<Vec<DashboardPanelDto>>()
    });

    let result = match (&write.dashboard, &panel_dtos) {
        (Some(dashboard), Some(dtos)) => {
            dashboards_repo.upsert_with_panels(&dashboard_to_dto(dashboard), dtos)
        }
        (Some(dashboard), None) => dashboards_repo.upsert(&dashboard_to_dto(dashboard)),
        (None, Some(dtos)) => panels_repo.replace_panels_for_dashboard(id, dtos),
        (None, None) => Ok(()),
    };

    match result {
        Ok(()) => Written {
            stored: Stored {
                dashboard: write.dashboard.is_some(),
                panels: write.panels.is_some(),
            },
            error: None,
        },
        Err(error) => Written {
            stored: Stored::default(),
            error: Some(error),
        },
    }
}
