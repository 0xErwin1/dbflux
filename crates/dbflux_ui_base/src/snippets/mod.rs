//! Async entry points to the code snippets.
//!
//! Each runs its repository calls on the background executor through a clone
//! of the manager's repository handle and applies the result on the
//! foreground: the manager's cache first, then the caller's `on_done`. The
//! synchronous `SnippetManager` methods stay for tests.
//!
//! Writes are detached on purpose: a row the repository accepted must reach
//! the cache even when the view that asked for it is gone, so no
//! caller-owned task can cancel the work. `on_done` is where a caller reaches
//! back to its own, possibly dropped, entities.
//!
//! The cache is warmed by [`warm`] and read again by [`reload`];
//! [`SavedItemsReloaded`] tells whoever shows a snippet list to read it again.

use dbflux_storage::{SnippetDraft, SnippetError, SnippetRecord, SnippetRepo};
use gpui::{App, Entity};
use std::sync::Arc;

use crate::app_state_entity::AppStateEntity;
use crate::saved_items::SavedItemsReloaded;
use crate::snippet_manager::Operation;

#[cfg(test)]
mod tests;

/// What a background write returns: its result and the fresh list, `None`
/// when that list could not be read after the write committed.
struct Written<T> {
    value: T,
    rows: Option<Vec<SnippetRecord>>,
}

/// Reads every snippet on the background executor, adopts them into the
/// manager's cache and emits [`SavedItemsReloaded`]. Does nothing while a warm-up
/// is in flight or once one succeeded. When the attempt fails, `on_failed`
/// reports the error where the caller reports a listing failure, and a later
/// request may try again. A failure that leaves the cache loaded by a newer
/// operation is not reported.
pub fn warm(
    app_state: &Entity<AppStateEntity>,
    cx: &mut App,
    on_failed: impl FnOnce(&SnippetError, &mut App) + 'static,
) {
    let Some((repo, operation)) = app_state.update(cx, |state, _| {
        let operation = state.snippets.next_warm_up()?;

        Some((state.snippets.repo(), operation))
    }) else {
        return;
    };

    let Operation { mut turn, sequence } = operation;
    let background = cx.background_executor().spawn(async move {
        turn.wait().await;

        repo.list_all()
    });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| match background.await {
        Ok(rows) => {
            cx.update(|cx| {
                app_state.update(cx, |state, cx| {
                    state.snippets.apply_rows(sequence, rows);
                    cx.emit(SavedItemsReloaded);
                });
            });
        }
        Err(error) => {
            cx.update(|cx| {
                let left_unloaded =
                    app_state.update(cx, |state, _| state.snippets.warm_up_failed());

                if left_unloaded {
                    on_failed(&error, cx);
                }
            });
        }
    })
    .detach();
}

/// Reads every snippet again, for changes that did not come through this
/// manager, then adopts them and emits [`SavedItemsReloaded`]. A failure keeps
/// the cache as it is and goes to `on_failed`.
pub fn reload(
    app_state: &Entity<AppStateEntity>,
    cx: &mut App,
    on_failed: impl FnOnce(&SnippetError, &mut App) + 'static,
) {
    let (repo, Operation { mut turn, sequence }) = begin(app_state, cx);
    let background = cx.background_executor().spawn(async move {
        turn.wait().await;

        repo.list_all()
    });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let listed = background.await;

        cx.update(|cx| match listed {
            Ok(rows) => app_state.update(cx, |state, cx| {
                state.snippets.apply_rows(sequence, rows);
                cx.emit(SavedItemsReloaded);
            }),
            Err(error) => on_failed(&error, cx),
        });
    })
    .detach();
}

/// Called when a snippet list is read. Starts a new warm-up when the last one
/// failed (or a committed write could not re-read the list) and none is in
/// flight; does nothing otherwise. A cache that was never requested is left
/// to the startup hook.
pub fn ensure_loaded(
    app_state: &Entity<AppStateEntity>,
    cx: &mut App,
    on_failed: impl FnOnce(&SnippetError, &mut App) + 'static,
) {
    if app_state.update(cx, |state, _| state.snippets.needs_warm_up()) {
        warm(app_state, cx, on_failed);
    }
}

/// Stores a new snippet off the foreground, then updates the manager's cache
/// and calls `on_done` with the stored record or the repository error.
/// Writes reach the repository in the order they were requested.
pub fn create_snippet(
    app_state: &Entity<AppStateEntity>,
    draft: SnippetDraft,
    cx: &mut App,
    on_done: impl FnOnce(Result<SnippetRecord, SnippetError>, &mut App) + 'static,
) {
    write(app_state, cx, move |repo| repo.insert(&draft), on_done);
}

/// Replaces `previous`, the record the edit started from, off the foreground;
/// fails with [`SnippetError::Changed`] when the stored one is no longer that.
/// See [`create_snippet`].
pub fn update_snippet(
    app_state: &Entity<AppStateEntity>,
    previous: SnippetRecord,
    draft: SnippetDraft,
    cx: &mut App,
    on_done: impl FnOnce(Result<SnippetRecord, SnippetError>, &mut App) + 'static,
) {
    write(
        app_state,
        cx,
        move |repo| repo.update_if_unchanged(&previous, &draft),
        on_done,
    );
}

/// Deletes snippet `id` off the foreground, then updates the cache and calls
/// `on_done` with whether it existed.
pub fn delete_snippet(
    app_state: &Entity<AppStateEntity>,
    id: String,
    cx: &mut App,
    on_done: impl FnOnce(Result<bool, SnippetError>, &mut App) + 'static,
) {
    write(app_state, cx, move |repo| repo.delete(&id), on_done);
}

fn write<T: Send + 'static>(
    app_state: &Entity<AppStateEntity>,
    cx: &mut App,
    step: impl FnOnce(&SnippetRepo) -> Result<T, SnippetError> + Send + 'static,
    on_done: impl FnOnce(Result<T, SnippetError>, &mut App) + 'static,
) {
    let (repo, operation) = begin(app_state, cx);
    let Operation { mut turn, sequence } = operation;

    let background = cx.background_executor().spawn(async move {
        turn.wait().await;

        let value = step(&repo)?;

        Ok(Written {
            value,
            rows: list_after_write(&repo),
        })
    });
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let result: Result<Written<T>, SnippetError> = background.await;

        cx.update(|cx| {
            let result = result.map(|written| {
                app_state.update(cx, |state, _| match written.rows {
                    Some(rows) => {
                        state.snippets.apply_rows(sequence, rows);
                    }
                    None => {
                        state.snippets.mark_unloaded(sequence);
                    }
                });

                written.value
            });

            on_done(result, cx);
        });
    })
    .detach();
}

fn begin(app_state: &Entity<AppStateEntity>, cx: &mut App) -> (Arc<SnippetRepo>, Operation) {
    app_state.update(cx, |state, _| {
        let operation = state.snippets.next_operation();

        (state.snippets.repo(), operation)
    })
}

/// The list after a committed write. A failure is logged and the write still
/// succeeds; the cache is then marked not loaded.
fn list_after_write(repo: &SnippetRepo) -> Option<Vec<SnippetRecord>> {
    match repo.list_all() {
        Ok(rows) => Some(rows),
        Err(error) => {
            log::warn!("snippets could not be reloaded after a write: {error}");
            None
        }
    }
}
