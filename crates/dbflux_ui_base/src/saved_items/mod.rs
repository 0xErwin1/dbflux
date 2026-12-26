//! Telling the views that a list of saved items was read from the database
//! again: the saved SQL queries and the snippets.

use dbflux_storage::error::StorageError;
use gpui::{App, Entity, EventEmitter};

use crate::app_state_entity::AppStateEntity;

#[cfg(test)]
mod tests;

/// Emitted by the app state when the snippets or the saved SQL queries were
/// read from the database into their cache.
pub struct SavedItemsReloaded;

impl EventEmitter<SavedItemsReloaded> for AppStateEntity {}

/// Reads the saved SQL queries again off the foreground, adopts them and emits
/// [`SavedItemsReloaded`]. A failure keeps the cache as it is and goes to
/// `on_failed`.
pub fn reload_saved_sql_queries(
    app_state: &Entity<AppStateEntity>,
    cx: &mut App,
    on_failed: impl FnOnce(&StorageError, &mut App) + 'static,
) {
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        loop {
            let reload = cx.update(|cx| app_state.read(cx).saved_queries_reload());
            let read = cx
                .background_executor()
                .spawn(async move { reload.read() })
                .await;

            let read = match read {
                Ok(read) => read,
                Err(error) => {
                    cx.update(|cx| on_failed(&error, cx));
                    return;
                }
            };

            // A write made during the read leaves it behind; read again.
            let adopted = cx.update(|cx| {
                app_state.update(cx, |state, cx| {
                    let adopted = state.apply_saved_queries(read);
                    if adopted {
                        cx.emit(SavedItemsReloaded);
                    }
                    adopted
                })
            });
            if adopted {
                return;
            }
        }
    })
    .detach();
}
