//! Async entry points to the saved visual queries.
//!
//! Each runs its repository calls on the background executor through a clone
//! of the manager's repository handle and applies the result on the
//! foreground: the manager's cache first, then the caller's `on_done`. The
//! synchronous `SavedQueryManager` methods stay for callers without an
//! executor.
//!
//! Writes are detached on purpose: a row the repository accepted must reach
//! the cache even when the view that asked for it is gone, so no
//! caller-owned task can cancel the work. `on_done` is where a caller reaches
//! back to its own (possibly dropped) entities.

use dbflux_core::VisualQuerySpec;
use dbflux_storage::{SavedQuerySummary, error::StorageError};
use gpui::{App, Entity, Task};

use crate::app_state_entity::AppStateEntity;
use crate::saved_query_manager::{read_import_source, write_import};

#[cfg(test)]
mod tests;

/// Saves `spec` under `name` for `profile_id` (upsert by name) off the
/// foreground, then updates the manager's cache and calls `on_done` with the
/// stored summary or the repository error.
///
/// Saves reach the repository in the order they were requested.
pub fn save_query(
    app_state: &Entity<AppStateEntity>,
    profile_id: String,
    name: String,
    spec: VisualQuerySpec,
    cx: &mut App,
    on_done: impl FnOnce(Result<SavedQuerySummary, StorageError>, &mut App) + 'static,
) {
    let (repo, mut turn) = app_state.update(cx, |state, _| {
        (
            state.saved_queries.repo(),
            state.saved_queries.next_write_turn(),
        )
    });
    let background = cx.background_executor().spawn(async move {
        turn.wait().await;

        repo.upsert_by_name(&profile_id, &name, &spec)
    });

    finish_write(app_state, background, cx, on_done);
}

/// Imports the saved query `source_id` into `target_profile_id` in three
/// steps, in the order `SavedQueryManager::import_to` runs them: the source is
/// read on the background, `probe` runs on the foreground (it may borrow a
/// live connection) and the copy is written on the background. Any step that
/// fails ends the import with its error and writes nothing further.
pub fn import_query(
    app_state: &Entity<AppStateEntity>,
    source_id: String,
    target_profile_id: String,
    probe: impl FnOnce(&VisualQuerySpec) -> Result<(), StorageError> + 'static,
    cx: &mut App,
    on_done: impl FnOnce(Result<SavedQuerySummary, StorageError>, &mut App) + 'static,
) {
    let repo = app_state.read(cx).saved_queries.repo();
    let read = cx.background_executor().spawn({
        let repo = repo.clone();
        let source_id = source_id.clone();

        async move { read_import_source(&repo, &source_id) }
    });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let source_spec = match read.await.and_then(|spec| probe(&spec).map(|()| spec)) {
            Ok(spec) => spec,
            Err(error) => {
                cx.update(|cx| on_done(Err(error), cx));
                return;
            }
        };

        cx.update(|cx| {
            let mut turn = app_state.update(cx, |state, _| state.saved_queries.next_write_turn());
            let background = cx.background_executor().spawn(async move {
                turn.wait().await;

                write_import(&repo, &source_id, &source_spec, &target_profile_id)
            });

            finish_write(&app_state, background, cx, on_done);
        });
    })
    .detach();
}

fn finish_write(
    app_state: &Entity<AppStateEntity>,
    background: Task<Result<SavedQuerySummary, StorageError>>,
    cx: &mut App,
    on_done: impl FnOnce(Result<SavedQuerySummary, StorageError>, &mut App) + 'static,
) {
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let result = background.await;

        cx.update(|cx| {
            if let Ok(summary) = &result {
                app_state.update(cx, |state, _| state.saved_queries.apply_saved(summary));
            }

            on_done(result, cx);
        });
    })
    .detach();
}
