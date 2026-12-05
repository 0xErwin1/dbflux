//! Async entry points to the queries saved from the document query builder.
//!
//! Each runs its repository calls on the background executor through a clone
//! of the manager's repository handle and applies the result on the
//! foreground: the manager's cache first, then the caller's `on_done`. The
//! synchronous `SavedDocumentQueryManager` methods stay for tests.
//!
//! Writes are detached on purpose: a row the repository accepted must reach
//! the cache (and its caller's audit trail) even when the view that asked for
//! it is gone, so no caller-owned task can cancel the work. `on_done` is where
//! a caller reaches back to its own, possibly dropped, entities.
//!
//! The cache is warmed by [`warm`] at startup and again by a list request
//! after a failed attempt; [`SavedDocumentQueriesWarmed`] tells whoever shows
//! a saved list to read it again.

use dbflux_core::DocumentQuerySpec;
use dbflux_storage::{
    DocumentQueryRepo, DocumentQueryScope, SavedDocumentQuery, SavedDocumentQuerySummary,
    error::StorageError,
};
use gpui::{App, Entity, EventEmitter, Task};
use std::sync::Arc;

use crate::app_state_entity::AppStateEntity;
use crate::saved_document_query_manager::{Operation, validated_name};
use crate::user_error::{ErrorKind, UserFacingError, report_error_async};

#[cfg(test)]
mod tests;

/// Emitted by the app state when a warm-up or the re-read of one scope
/// filled the cache.
pub struct SavedDocumentQueriesWarmed;

impl EventEmitter<SavedDocumentQueriesWarmed> for AppStateEntity {}

/// A stored save: the row, and whether a query of that name existed before.
#[derive(Debug, Clone, PartialEq)]
pub struct SaveOutcome {
    pub summary: SavedDocumentQuerySummary,
    pub existed: bool,
}

/// What a background write returns: its result and the fresh list of its
/// scope, `None` when that list could not be read after the write committed.
struct Written<T> {
    value: T,
    rows: Option<Vec<SavedDocumentQuerySummary>>,
}

/// Reads every saved query on the background executor, adopts them into the
/// manager's cache and emits [`SavedDocumentQueriesWarmed`]. Does nothing
/// while a warm-up is in flight or once one succeeded; a failed one may be
/// requested again.
pub fn warm(app_state: &Entity<AppStateEntity>, cx: &mut App) {
    let Some((repo, operation)) = app_state.update(cx, |state, _| {
        let operation = state.saved_document_queries.next_warm_up()?;

        Some((state.saved_document_queries.repo(), operation))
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
                    state.saved_document_queries.apply_warm_up(sequence, rows);
                    cx.emit(SavedDocumentQueriesWarmed);
                });
            });
        }
        Err(error) => {
            cx.update(|cx| {
                app_state.update(cx, |state, _| state.saved_document_queries.warm_up_failed());
            });
            report_error_async(list_failed(&error), cx);
        }
    })
    .detach();
}

/// Called when the saved list of `scope` is asked for. Starts at most one
/// background attempt to make it readable: a warm-up after a failed one when none is
/// in flight, otherwise a re-read of `scope` when a
/// committed write left it not loaded and no re-read is in flight. Does
/// nothing when the list is loaded. When the attempt lands,
/// [`SavedDocumentQueriesWarmed`] tells the caller to read the list again; when
/// it fails, the error is reported and the next request tries again.
///
/// A warm-up is preferred even when `scope` is unloaded: one read refills
/// every scope, and a later request re-reads `scope` alone if it is still
/// not loaded.
pub fn ensure_loaded(app_state: &Entity<AppStateEntity>, scope: &DocumentQueryScope, cx: &mut App) {
    if app_state.update(cx, |state, _| state.saved_document_queries.needs_warm_up()) {
        warm(app_state, cx);
    } else {
        reload_scope(app_state, scope, cx);
    }
}

fn reload_scope(app_state: &Entity<AppStateEntity>, scope: &DocumentQueryScope, cx: &mut App) {
    let Some((repo, operation)) = app_state.update(cx, |state, _| {
        let operation = state.saved_document_queries.next_scope_reload(scope)?;

        Some((state.saved_document_queries.repo(), operation))
    }) else {
        return;
    };

    let Operation { mut turn, sequence } = operation;
    let background = cx.background_executor().spawn({
        let scope = scope.clone();

        async move {
            turn.wait().await;

            repo.list_for_scope(&scope)
        }
    });
    let app_state = app_state.clone();
    let scope = scope.clone();

    cx.spawn(async move |cx| match background.await {
        Ok(rows) => {
            cx.update(|cx| {
                app_state.update(cx, |state, cx| {
                    state
                        .saved_document_queries
                        .apply_scope(sequence, &scope, rows);
                    cx.emit(SavedDocumentQueriesWarmed);
                });
            });
        }
        Err(error) => {
            cx.update(|cx| {
                app_state.update(cx, |state, _| {
                    state.saved_document_queries.scope_reload_failed(&scope)
                });
            });
            report_error_async(list_failed(&error), cx);
        }
    })
    .detach();
}

fn list_failed(error: &StorageError) -> UserFacingError {
    UserFacingError::new(
        ErrorKind::Storage,
        dbflux_i18n::t!("document.collection.builder.saved.error.list_failed"),
    )
    .with_cause(error.to_string())
}

/// Saves `spec` as `name` in `scope` (upsert by name) off the foreground, then
/// updates the manager's cache and calls `on_done` with the stored row and
/// whether the name existed, or with the repository error. The existence check
/// runs inside the write's turn, against the repository.
///
/// A blank name is refused here with the manager's error, before anything is
/// requested; `on_done` is not called then. Saves reach the repository in the
/// order they were requested.
pub fn save_query(
    app_state: &Entity<AppStateEntity>,
    scope: DocumentQueryScope,
    name: &str,
    spec: DocumentQuerySpec,
    cx: &mut App,
    on_done: impl FnOnce(Result<SaveOutcome, StorageError>, &mut App) + 'static,
) -> Result<(), StorageError> {
    let name = validated_name(name)?.to_string();
    let (repo, operation) = begin(app_state, cx);
    let Operation { mut turn, sequence } = operation;

    let background = cx.background_executor().spawn({
        let scope = scope.clone();

        async move {
            turn.wait().await;

            write_save(&repo, &scope, &name, &spec)
        }
    });

    finish_write(app_state, background, sequence, scope, cx, on_done);

    Ok(())
}

/// Deletes the saved query `id` of `scope` off the foreground, then updates the
/// cache and calls `on_done` with whether it existed.
pub fn delete_query(
    app_state: &Entity<AppStateEntity>,
    scope: DocumentQueryScope,
    id: String,
    cx: &mut App,
    on_done: impl FnOnce(Result<bool, StorageError>, &mut App) + 'static,
) {
    let (repo, operation) = begin(app_state, cx);
    let Operation { mut turn, sequence } = operation;

    let background = cx.background_executor().spawn({
        let scope = scope.clone();

        async move {
            turn.wait().await;

            let deleted = repo.delete(&id, &scope)?;

            Ok(Written {
                value: deleted,
                rows: reload(&repo, &scope),
            })
        }
    });

    finish_write(app_state, background, sequence, scope, cx, on_done);
}

/// Reads the saved query `id` of `scope` on the background executor. A read:
/// it takes no place in the line of writes, and dropping the task cancels it.
pub fn load_query(
    app_state: &Entity<AppStateEntity>,
    scope: DocumentQueryScope,
    id: String,
    cx: &App,
) -> Task<Result<Option<SavedDocumentQuery>, StorageError>> {
    let repo = app_state.read(cx).saved_document_queries.repo();

    cx.background_executor()
        .spawn(async move { repo.get(&id, &scope) })
}

fn begin(app_state: &Entity<AppStateEntity>, cx: &mut App) -> (Arc<DocumentQueryRepo>, Operation) {
    app_state.update(cx, |state, _| {
        let operation = state.saved_document_queries.next_operation();

        (state.saved_document_queries.repo(), operation)
    })
}

fn write_save(
    repo: &DocumentQueryRepo,
    scope: &DocumentQueryScope,
    name: &str,
    spec: &DocumentQuerySpec,
) -> Result<Written<SaveOutcome>, StorageError> {
    let existed = repo
        .list_for_scope(scope)?
        .iter()
        .any(|saved| saved.name == name);
    let summary = repo.upsert_by_name(scope, name, spec)?;

    Ok(Written {
        value: SaveOutcome { summary, existed },
        rows: reload(repo, scope),
    })
}

/// The list of `scope` after a committed write. A failure is logged and the
/// write still succeeds; the scope is then marked not loaded.
fn reload(
    repo: &DocumentQueryRepo,
    scope: &DocumentQueryScope,
) -> Option<Vec<SavedDocumentQuerySummary>> {
    match repo.list_for_scope(scope) {
        Ok(rows) => Some(rows),
        Err(error) => {
            log::warn!(
                "saved document queries of {}.{} could not be reloaded after a write: {error}",
                scope.database,
                scope.collection
            );
            None
        }
    }
}

fn finish_write<T: 'static>(
    app_state: &Entity<AppStateEntity>,
    background: Task<Result<Written<T>, StorageError>>,
    sequence: u64,
    scope: DocumentQueryScope,
    cx: &mut App,
    on_done: impl FnOnce(Result<T, StorageError>, &mut App) + 'static,
) {
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        let result = background.await;

        cx.update(|cx| {
            let result = result.map(|written| {
                app_state.update(cx, |state, _| match written.rows {
                    Some(rows) => {
                        state
                            .saved_document_queries
                            .apply_scope(sequence, &scope, rows);
                    }
                    None => {
                        state.saved_document_queries.mark_unloaded(sequence, &scope);
                    }
                });

                written.value
            });

            on_done(result, cx);
        });
    })
    .detach();
}
