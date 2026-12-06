//! Writes the connection tree to `dbflux.db` off the UI thread.
//!
//! The tree in memory stays the source of truth. A caller changes it on the
//! foreground exactly as before, and each change hands a complete snapshot of
//! the tree to [`ConnectionTreeWriter`], which stores it on the background
//! executor. The store rewrites the whole tree, so only the latest snapshot
//! matters: one waiting slot holds it, a newer snapshot replaces an older one
//! that no write has taken yet, and one drain task writes one snapshot at a
//! time.
//!
//! Every snapshot gets a sequence number, and a write that finds a newer one
//! already stored skips itself, so an older tree never lands after a newer one
//! even when the app quits while a write is in flight and stores the latest
//! snapshot on the spot.
//!
//! A failed write is reported to the user once, when the drain finishes it.
//! Edits that arrive while a write is running coalesce into the next one, so a
//! burst of edits against broken storage costs a few reports at most. Nothing
//! retries a failed snapshot: the next edit stores the whole current tree, and
//! a crash before that loses the edits since the last stored snapshot, as it
//! did when every edit wrote on the foreground.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use dbflux_core::{ConnectionTree, DbError, TreeSnapshotSink, TreeStore};
use dbflux_storage::sqlite_tree_store::SqliteTreeStore;
use futures::StreamExt as _;
use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use gpui::{App, Entity};

use crate::app_state_entity::AppStateEntity;
use crate::user_error::{ErrorKind, UserFacingError, report_error};

#[cfg(test)]
mod tests;

type SharedStore = Arc<dyn TreeStore + Send + Sync>;

/// A tree as of one change, numbered in the order the changes were made.
#[derive(Clone)]
struct Snapshot {
    seq: u64,
    tree: Arc<ConnectionTree>,
}

#[derive(Default)]
struct Slots {
    /// The newest snapshot no write has taken yet.
    pending: Option<Snapshot>,
    /// The snapshot a drain write is storing, kept so quitting can store it.
    in_flight: Option<Snapshot>,
}

/// Receives the snapshots of the connection tree and stores the latest one in
/// the background. Created by [`start`] and handed to the tree manager.
pub struct ConnectionTreeWriter {
    store: SharedStore,
    slots: Mutex<Slots>,
    next_seq: AtomicU64,
    /// The sequence number of the newest snapshot in the store. Held for the
    /// whole of every write, so writes never overlap and a stale one sees it.
    last_written: Mutex<u64>,
    wake: UnboundedSender<()>,
}

impl ConnectionTreeWriter {
    fn slots(&self) -> std::sync::MutexGuard<'_, Slots> {
        self.slots.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes the waiting snapshot, if any, to write it.
    fn begin_next(&self) -> Option<Snapshot> {
        let mut slots = self.slots();
        let snapshot = slots.pending.take()?;
        slots.in_flight = Some(snapshot.clone());

        Some(snapshot)
    }

    fn finish(&self, seq: u64) {
        let mut slots = self.slots();
        if slots
            .in_flight
            .as_ref()
            .is_some_and(|snapshot| snapshot.seq == seq)
        {
            slots.in_flight = None;
        }
    }

    /// Stores `snapshot` unless a newer one is already stored, in which case
    /// the newer one stands for it and the write succeeds without touching
    /// the store.
    fn write_guarded(&self, snapshot: &Snapshot) -> Result<(), Box<DbError>> {
        let mut last_written = self
            .last_written
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if snapshot.seq <= *last_written {
            return Ok(());
        }

        self.store.save(&snapshot.tree).map_err(Box::new)?;
        *last_written = snapshot.seq;
        Ok(())
    }

    /// Stores the newest snapshot on the calling thread: the waiting one, or
    /// else the one a drain write is still storing, which a background task
    /// may not finish before the process exits. A failure is reported like any
    /// other, so it reaches the audit log even with no window left to show it.
    pub(crate) fn flush(&self, cx: &mut App) {
        let snapshot = {
            let mut slots = self.slots();
            slots.pending.take().or_else(|| slots.in_flight.clone())
        };
        let Some(snapshot) = snapshot else {
            return;
        };

        if let Err(error) = self.write_guarded(&snapshot) {
            report_failed_save(&error, cx);
        }
    }
}

impl TreeSnapshotSink for ConnectionTreeWriter {
    fn submit(&self, tree: ConnectionTree) {
        let seq = self.next_seq.fetch_add(1, Ordering::SeqCst) + 1;
        self.slots().pending = Some(Snapshot {
            seq,
            tree: Arc::new(tree),
        });

        if let Err(error) = self.wake.unbounded_send(()) {
            log::warn!("Connection tree writer is gone; snapshot {seq} stays unsaved: {error}");
        }
    }
}

fn report_failed_save(error: &DbError, cx: &mut App) {
    report_error(
        UserFacingError::new(ErrorKind::Storage, failed_save_message(error)),
        cx,
    );
}

/// The text of the toast for a tree write that failed.
fn failed_save_message(error: &DbError) -> String {
    dbflux_i18n::t!("sidebar.tree.save_failed", error = error).to_string()
}

/// Starts storing the connection tree of `app_state` in the background, in
/// `dbflux.db`. Does nothing when it already runs. Until it is called the tree
/// saves synchronously, which is what bootstrap and non-UI callers rely on.
pub fn persist_connection_tree_in_background(app_state: &Entity<AppStateEntity>, cx: &mut App) {
    if app_state.read(cx).connection_tree_saves_are_deferred() {
        return;
    }

    let db_path: &Path = app_state.read(cx).storage_runtime().dbflux_db_path();
    let store = Arc::new(SqliteTreeStore::new(db_path.to_path_buf()));

    start_with_store(app_state, store, cx);
}

/// Starts the writer over `store`, switches the tree of `app_state` to it and
/// registers the quit flush.
fn start_with_store(
    app_state: &Entity<AppStateEntity>,
    store: SharedStore,
    cx: &mut App,
) -> Arc<ConnectionTreeWriter> {
    let (wake, wakes) = unbounded();
    let writer = Arc::new(ConnectionTreeWriter {
        store,
        slots: Mutex::new(Slots::default()),
        next_seq: AtomicU64::new(0),
        last_written: Mutex::new(0),
        wake,
    });

    app_state.update(cx, |state, _| {
        state.defer_connection_tree_saves(writer.clone());
    });

    cx.spawn({
        let writer = writer.clone();
        async move |cx| drain(writer, wakes, cx).await
    })
    .detach();

    cx.on_app_quit({
        let writer = writer.clone();
        move |cx| {
            writer.flush(cx);
            async {}
        }
    })
    .detach();

    writer
}

/// Writes the waiting snapshots one at a time, for as long as the app runs.
async fn drain(
    writer: Arc<ConnectionTreeWriter>,
    mut wakes: UnboundedReceiver<()>,
    cx: &mut gpui::AsyncApp,
) {
    while wakes.next().await.is_some() {
        while let Some(snapshot) = writer.begin_next() {
            let result = cx
                .background_executor()
                .spawn({
                    let writer = writer.clone();
                    let snapshot = snapshot.clone();
                    async move { writer.write_guarded(&snapshot) }
                })
                .await;

            writer.finish(snapshot.seq);

            if let Err(error) = result {
                cx.update(|cx| report_failed_save(&error, cx));
            }
        }
    }
}
