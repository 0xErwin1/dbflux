//! Picking up saved charts that another process wrote to the database.

use std::time::Duration;

use dbflux_components::SavedChart;
use dbflux_storage::ChangeTracking;
use dbflux_storage::error::StorageError;
use dbflux_storage::repositories::viz_saved_charts::SavedChartsRepository;
use gpui::{App, Entity, EventEmitter, Task};
use uuid::Uuid;

use super::read_charts;
use crate::app_state_entity::{AppStateChanged, AppStateEntity};

/// How often the database is asked whether another connection wrote to it.
pub const POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Emitted by the app state when stored charts changed behind the cache, with
/// the ids of the charts created, changed or deleted.
pub struct SavedChartsChanged {
    pub ids: Vec<Uuid>,
}

impl EventEmitter<SavedChartsChanged> for AppStateEntity {}

/// Keeps the saved-chart cache up to date until the returned task is dropped.
///
/// Every [`POLL_INTERVAL`] it checks off the foreground whether another
/// connection wrote to the database and, if so, reads the charts again. A read
/// that a local write overtook is discarded and made again at the next tick.
/// When charts differ from the cache it emits [`SavedChartsChanged`] and
/// [`AppStateChanged`].
pub fn watch_saved_charts(app_state: &Entity<AppStateEntity>, cx: &mut App) -> Task<()> {
    let db_path = app_state
        .read(cx)
        .storage_runtime()
        .dbflux_db_path()
        .to_path_buf();
    let app_state = app_state.downgrade();

    cx.spawn(async move |cx| {
        let opened = cx
            .background_executor()
            .spawn(async move { ChangeTracking::open(&db_path) })
            .await;
        let mut tracking = match opened {
            Ok(tracking) => tracking,
            Err(error) => {
                log::warn!("Saved charts will not follow outside changes: {error}");
                return;
            }
        };
        let mut seen_version = None;

        loop {
            cx.background_executor().timer(POLL_INTERVAL).await;

            let Some(app_state) = app_state.upgrade() else {
                return;
            };
            let (mark, repo) = cx.update(|cx| {
                let charts = &app_state.read(cx).saved_charts;
                (charts.read_mark(), charts.repo())
            });
            let Some(mark) = mark else {
                continue;
            };

            let (returned, read) = cx
                .background_executor()
                .spawn(async move {
                    let read = read_if_written(&tracking, &repo, seen_version);
                    (tracking, read)
                })
                .await;
            tracking = returned;

            match read {
                Ok(Some((version, stored))) => {
                    if cx.update(|cx| adopt(&app_state, mark, stored, cx)) {
                        seen_version = Some(version);
                    }
                }
                Ok(None) => {}
                Err(error) => log::warn!("Failed to read the saved charts again: {error}"),
            }
        }
    })
}

/// The stored charts with the database version they were read at, or `None`
/// when no other connection wrote since `seen_version`.
fn read_if_written(
    tracking: &ChangeTracking,
    repo: &SavedChartsRepository,
    seen_version: Option<i64>,
) -> Result<Option<(i64, Vec<SavedChart>)>, StorageError> {
    // Read before the rows, so a write made in between is seen next time.
    let version = tracking.data_version()?;

    if seen_version == Some(version) {
        return Ok(None);
    }

    Ok(Some((version, read_charts(repo)?)))
}

/// Gives the read to the cache and announces what changed. `false` when the
/// read was outdated.
fn adopt(
    app_state: &Entity<AppStateEntity>,
    mark: u64,
    stored: Vec<SavedChart>,
    cx: &mut App,
) -> bool {
    app_state.update(cx, |state, cx| {
        let Some(ids) = state.saved_charts.adopt_stored(mark, stored) else {
            return false;
        };

        if !ids.is_empty() {
            cx.emit(SavedChartsChanged { ids });
            cx.emit(AppStateChanged);
            cx.notify();
        }

        true
    })
}
