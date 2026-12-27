//! A handle for the tests of the screens: a real worker on the database of the
//! test whose events go nowhere, so that the test says what the state is.

use std::sync::Arc;

use dbflux_sync_client::Keyring;
use gpui::{App, Entity};

use super::{SyncGlobal, SyncHandle, listen, worker};
use crate::app_state_entity::AppStateEntity;

/// Installs the handle that [`super::handle`] gives. Tell it what happens with
/// [`SyncHandle::tell`] and read what was asked of it with [`SyncHandle::sent`].
/// `keyring` is a double: never the one of the system.
pub fn install(
    app_state: &Entity<AppStateEntity>,
    keyring: Arc<dyn Keyring>,
    cx: &mut App,
) -> Entity<SyncHandle> {
    let (sync, _events) = listen(app_state.clone(), cx);
    let dropped = Box::new(|_| {});

    match worker(app_state, keyring, "test".to_owned(), dropped, cx) {
        Ok(worker) => sync.update(cx, |sync, _| sync.worker = Some(worker)),
        Err(error) => log::error!("the test worker could not start: {error}"),
    }
    cx.set_global(SyncGlobal(sync.clone()));

    sync
}

/// [`install`] with a worker that is heard, for a test against a server
/// double. `keyring` is a double: never the one of the system.
pub fn start_live(
    app_state: &Entity<AppStateEntity>,
    keyring: Arc<dyn Keyring>,
    cx: &mut App,
) -> Entity<SyncHandle> {
    let (sync, events) = listen(app_state.clone(), cx);

    match worker(app_state, keyring, "test".to_owned(), events, cx) {
        Ok(worker) => sync.update(cx, |sync, _| sync.worker = Some(worker)),
        Err(error) => log::error!("the test worker could not start: {error}"),
    }
    cx.set_global(SyncGlobal(sync.clone()));

    sync
}
