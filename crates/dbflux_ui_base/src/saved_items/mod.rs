//! Reading a list of saved items from the database again, and telling the
//! views: the saved SQL queries, the snippets and the SSH tunnels.

use dbflux_storage::error::StorageError;
use gpui::{App, Entity, EventEmitter};
use std::time::Duration;

use crate::app_state_entity::{AppStateChanged, AppStateEntity};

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

/// How long to wait for a write that is on its way before reading again.
const WRITE_WAIT: Duration = Duration::from_millis(100);

/// Reads the SSH tunnels again off the foreground, with the tunnel of each
/// connection, adopts them and emits [`AppStateChanged`]. A failure keeps the
/// lists as they are and goes to `on_failed`.
pub fn reload_ssh_access(
    app_state: &Entity<AppStateEntity>,
    cx: &mut App,
    on_failed: impl FnOnce(&StorageError, &mut App) + 'static,
) {
    let app_state = app_state.clone();

    cx.spawn(async move |cx| {
        loop {
            let reload = cx.update(|cx| app_state.update(cx, |state, _| state.ssh_access_reload()));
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

            let adopted = cx.update(|cx| {
                app_state.update(cx, |state, cx| {
                    let adopted = state.apply_ssh_access(read);
                    if adopted {
                        cx.emit(AppStateChanged);
                        cx.notify();
                    }
                    adopted
                })
            });
            if adopted {
                return;
            }

            cx.background_executor().timer(WRITE_WAIT).await;
        }
    })
    .detach();
}
