//! Async entry points to saved-chart writes.
//!
//! Each runs its repository calls on the background executor through a clone
//! of the manager's repository handle and applies the result on the
//! foreground: the manager's cache first, then the caller's `on_done`. The
//! cache holds only rows the repository accepted, so a failed write leaves it
//! as it was, and `on_done` is where a caller reports the error.
//!
//! Writes reach the repository in the order they were requested (see
//! [`SavedChartManager`](super::SavedChartManager)). Rename and duplicate
//! start from the chart as the user last asked it to be, including a write
//! still waiting for its turn, so they never undo it.
//!
//! Writes are detached on purpose: a row the repository accepted must reach
//! the cache even when the view that asked for it is gone, so no caller-owned
//! task can cancel the work. `on_done` is where a caller reaches back to its
//! own, possibly dropped, entities.

use chrono::Utc;
use dbflux_components::SavedChart;
use dbflux_storage::error::StorageError;
use dbflux_storage::repositories::viz_saved_charts::SavedChartsRepository;
use gpui::{App, Entity, Task};
use std::sync::Arc;
use uuid::Uuid;

use super::{Operation, chart_to_binding_y_dtos, chart_to_dto, chart_to_series_dtos};
use crate::app_state_entity::AppStateEntity;

/// The chart of a batch that was rejected, and why. Charts before it were
/// stored; charts after it were not attempted.
#[derive(Debug)]
pub struct BatchFailure {
    pub index: usize,
    pub error: StorageError,
}

/// What a background upsert returns: the charts it attempted, how many of
/// them the repository accepted, and the first rejection.
struct Upserted {
    charts: Vec<SavedChart>,
    stored: usize,
    failure: Option<(usize, StorageError)>,
}

/// Stores `chart` (insert or replace by id) off the foreground, then updates
/// the cache and calls `on_done` with the repository result.
pub fn save_chart(
    app_state: &Entity<AppStateEntity>,
    chart: SavedChart,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) {
    request_upserts(app_state, vec![chart], cx, move |result, cx| {
        on_done(result.map_err(|failure| failure.error), cx)
    });
}

/// Stores `charts` in order in one place of the line, stopping at the first
/// rejection. The cache gets the charts the repository accepted; `on_done`
/// gets the first failure, if any.
pub fn save_charts(
    app_state: &Entity<AppStateEntity>,
    charts: Vec<SavedChart>,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), BatchFailure>, &mut App) + 'static,
) {
    request_upserts(app_state, charts, cx, on_done);
}

/// Renames chart `id` and bumps its `updated_at` off the foreground.
///
/// Refused with the manager's error, before anything is requested and without
/// calling `on_done`, when the chart is unknown or a delete of it is pending.
pub fn rename_chart(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    new_name: String,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    let mut chart = latest_chart(app_state, id, cx)?;
    chart.name = new_name;
    chart.updated_at = Utc::now();

    save_chart(app_state, chart, cx, on_done);

    Ok(())
}

/// Copies chart `id` as a new chart named "Copy of …" off the foreground and
/// returns the new chart's id. Refused like [`rename_chart`].
pub fn duplicate_chart(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) -> Result<Uuid, StorageError> {
    let source = latest_chart(app_state, id, cx)?;
    let now = Utc::now();
    let copy = SavedChart {
        id: Uuid::new_v4(),
        name: format!("Copy of {}", source.name),
        created_at: now,
        updated_at: now,
        ..source
    };
    let new_id = copy.id;

    save_chart(app_state, copy, cx, on_done);

    Ok(new_id)
}

/// Deletes chart `id` off the foreground, then evicts it from the cache and
/// calls `on_done` with the repository result.
///
/// Callers must emit `AppStateChanged` from `on_done` on success, so open
/// views rebuild (dashboards show a placeholder for panels of the chart).
pub fn delete_chart(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), StorageError>, &mut App) + 'static,
) {
    let (repo, operation) = app_state.update(cx, |state, _| {
        (
            state.saved_charts.repo(),
            state.saved_charts.begin_delete(id),
        )
    });
    let Operation { mut turn, sequence } = operation;

    let background = cx.background_executor().spawn(async move {
        turn.wait().await;

        repo.delete(id)
    });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let result = background.await;

        cx.update(|cx| {
            app_state.update(cx, |state, _| {
                state
                    .saved_charts
                    .complete_delete(sequence, id, result.is_ok());
            });

            on_done(result, cx);
        });
    })
    .detach();
}

fn latest_chart(
    app_state: &Entity<AppStateEntity>,
    id: Uuid,
    cx: &App,
) -> Result<SavedChart, StorageError> {
    app_state
        .read(cx)
        .saved_charts
        .latest_chart(id)
        .cloned()
        .ok_or_else(|| StorageError::Data(format!("saved chart not found: {id}")))
}

fn request_upserts(
    app_state: &Entity<AppStateEntity>,
    charts: Vec<SavedChart>,
    cx: &mut App,
    on_done: impl FnOnce(Result<(), BatchFailure>, &mut App) + 'static,
) {
    let (repo, operation) = app_state.update(cx, |state, _| {
        (
            state.saved_charts.repo(),
            state.saved_charts.begin_upserts(&charts),
        )
    });
    let Operation { mut turn, sequence } = operation;

    let background: Task<Upserted> = cx.background_executor().spawn(async move {
        turn.wait().await;

        write_upserts(&repo, charts)
    });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let Upserted {
            mut charts,
            stored,
            failure,
        } = background.await;

        cx.update(|cx| {
            let requested: Vec<Uuid> = charts.iter().map(|chart| chart.id).collect();
            charts.truncate(stored);

            app_state.update(cx, |state, _| {
                state
                    .saved_charts
                    .complete_upserts(sequence, charts, &requested);
            });

            on_done(
                match failure {
                    Some((index, error)) => Err(BatchFailure { index, error }),
                    None => Ok(()),
                },
                cx,
            );
        });
    })
    .detach();
}

fn write_upserts(repo: &Arc<SavedChartsRepository>, charts: Vec<SavedChart>) -> Upserted {
    let mut stored = 0;
    let mut failure = None;

    for (index, chart) in charts.iter().enumerate() {
        let dto = chart_to_dto(
            chart,
            chart_to_series_dtos(chart),
            chart_to_binding_y_dtos(chart),
        );

        match repo.upsert(&dto) {
            Ok(()) => stored += 1,
            Err(error) => {
                failure = Some((index, error));
                break;
            }
        }
    }

    Upserted {
        charts,
        stored,
        failure,
    }
}
