//! Writes proxy profiles, SSH tunnel profiles, auth profiles and connection
//! profiles to `dbflux.db` off the UI thread.
//!
//! The in-memory lists in `AppState` stay the source of truth. A caller
//! changes them on the foreground exactly as before, and each change hands
//! one [`AccessWrite`] (save this profile, or delete this id) to
//! [`AccessWriter`], which stores it on the background executor over a
//! connection of its own.
//!
//! Writes reach the database in the order they were requested, one at a time,
//! so the last change the user asked for to a profile is the one that is
//! stored, and a delete asked for after a save is not undone by it. Nothing is
//! applied to the lists when a write finishes, so there is no completion that
//! could replace a newer in-memory value or bring back a deleted profile; the
//! completion records the audit event, reports a failure, and, for an auth
//! profile, runs the keyring steps that depend on the row write and gives the
//! caller its answer (see [`crate::auth_profile_writes`]). The secret values
//! of an auth profile never enter a write: `AppState` keeps them on the
//! foreground until the completion.
//!
//! A connection profile is one write of its own: the profile that changed with
//! all its child rows in one transaction, or the delete of its row. Because
//! every kind of write shares this queue, a profile is stored after the proxy
//! or tunnel row that was requested before it, and no write has to wait for
//! another. A profile is stored even when the save of the piece it names
//! failed: it keeps the id, and connecting reports that the piece was not
//! found until it is saved. A stored profile hands the connection
//! tree to the tree writer again, since the tree stores a folder item only once
//! the profile row exists, and a caller that waits for the outcome gets it
//! from [`crate::profile_writes`].
//!
//! A failed write is reported to the user once. The list keeps the change, so
//! the next save of that profile stores it again. A failed delete has no such
//! retry: the profile is gone from the list and its row stays until it is
//! deleted again. This is what a failed save did before the write moved off
//! the foreground, except that it is now reported.
//!
//! Every write gets a sequence number. A write that finds a newer one already
//! stored skips itself, so the quit flush, which stores everything that has
//! not been stored yet on the spot, never repeats a write a background task
//! already finished.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use dbflux_app::access_write::{
    AccessWrite, AccessWriteSink, AccessWriteSubject, ProfileWriteOutcome,
};
use dbflux_storage::error::StorageError;
use futures::StreamExt as _;
use futures::channel::mpsc::{UnboundedReceiver, UnboundedSender, unbounded};
use gpui::{App, AsyncApp, Entity};

use crate::app_state_entity::AppStateEntity;
use crate::user_error::{ErrorKind, UserFacingError, report_error};

#[cfg(test)]
mod tests;

/// A write as requested, numbered in request order.
#[derive(Clone)]
struct Entry {
    seq: u64,
    write: AccessWrite,
}

#[derive(Default)]
struct Slots {
    /// Writes no drain step has taken yet, oldest first.
    pending: VecDeque<Entry>,
    /// The write a drain step is storing, kept so quitting can store it.
    in_flight: Option<Entry>,
}

/// Receives the proxy and SSH tunnel writes of `AppState` and stores them in
/// the background. Created by [`persist_access_writes_in_background`].
pub struct AccessWriter {
    db_path: std::path::PathBuf,
    slots: Mutex<Slots>,
    next_seq: AtomicU64,
    /// The sequence number of the newest write in the database. Held for the
    /// whole of every write, so writes never overlap and a stale one sees it.
    last_written: Mutex<u64>,
    wake: UnboundedSender<()>,
    #[cfg(test)]
    writes_made: std::sync::atomic::AtomicUsize,
}

impl AccessWriter {
    fn slots(&self) -> MutexGuard<'_, Slots> {
        self.slots.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes the oldest waiting write, if any, to store it.
    fn begin_next(&self) -> Option<Entry> {
        let mut slots = self.slots();
        let entry = slots.pending.pop_front()?;
        slots.in_flight = Some(entry.clone());

        Some(entry)
    }

    /// Gives the in-flight write back. `true` only when the drain still owned
    /// it, so a write the quit flush already completed is not completed again.
    fn finish(&self, seq: u64) -> bool {
        let mut slots = self.slots();
        if slots
            .in_flight
            .as_ref()
            .is_some_and(|entry| entry.seq == seq)
        {
            slots.in_flight = None;
            return true;
        }

        false
    }

    /// Stores `entry` unless a newer write is already stored, in which case
    /// the newer one stands for it and the write succeeds without touching
    /// the database.
    fn write_guarded(&self, entry: &Entry) -> Result<(), StorageError> {
        let mut last_written = self
            .last_written
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if entry.seq <= *last_written {
            return Ok(());
        }

        #[cfg(test)]
        self.writes_made.fetch_add(1, Ordering::SeqCst);

        entry.write.apply_at(&self.db_path)?;
        *last_written = entry.seq;
        Ok(())
    }

    /// Stores every write that is not stored yet on the calling thread, in
    /// request order: the one a drain step is still storing, which a
    /// background task may not finish before the process exits, then the
    /// waiting ones. Each is completed here, so its audit event is recorded,
    /// a failure is reported, and the connection profile save that waited for
    /// it has run before this returns. At quit the drain never gets back to
    /// the foreground, so it cannot do that. The in-flight write is taken
    /// from the drain, which then finds it gone and completes nothing.
    pub(crate) fn flush(&self, app_state: &Entity<AppStateEntity>, cx: &mut App) {
        let (in_flight, waiting) = {
            let mut slots = self.slots();
            (slots.in_flight.take(), std::mem::take(&mut slots.pending))
        };

        for entry in in_flight.into_iter().chain(waiting) {
            let result = self.write_guarded(&entry);
            complete(app_state, &entry.write, result, cx);
        }
    }

    #[cfg(test)]
    pub(crate) fn writes_made(&self) -> usize {
        self.writes_made.load(Ordering::SeqCst)
    }
}

impl AccessWriteSink for AccessWriter {
    fn submit(&self, write: AccessWrite) {
        let seq = self.next_seq.fetch_add(1, Ordering::SeqCst) + 1;
        self.slots().pending.push_back(Entry { seq, write });

        if let Err(error) = self.wake.unbounded_send(()) {
            log::warn!("Access profile writer is gone; write {seq} stays unsaved: {error}");
        }
    }
}

/// Records the outcome of a write in `AppState`, reports a failure, and gives
/// an auth profile save its answer. The answer comes last: it is known only
/// after the keyring steps that depend on the row write, and a failure has
/// already been reported by then.
fn complete(
    app_state: &Entity<AppStateEntity>,
    write: &AccessWrite,
    result: Result<(), StorageError>,
    cx: &mut App,
) {
    let completion = app_state.update(cx, |state, _| state.finish_access_write(write, &result));

    if let Err(error) = &result {
        report_failed_write(write, error, cx);
    }

    if let Some(ticket) = write.profile_ticket() {
        let on_done = app_state.update(cx, |state, _| state.profile_write_completions.take(ticket));
        if let Some(on_done) = on_done {
            let outcome = if result.is_ok() {
                ProfileWriteOutcome::Stored
            } else {
                ProfileWriteOutcome::NotStored
            };
            on_done(outcome, cx);
        }
    }

    let Some(completion) = completion else {
        return;
    };
    let on_done = app_state.update(cx, |state, _| {
        state.auth_write_completions.take(completion.ticket)
    });
    if let Some(on_done) = on_done {
        on_done(completion.outcome, cx);
    }
}

fn report_failed_write(write: &AccessWrite, error: &StorageError, cx: &mut App) {
    report_error(
        UserFacingError::new(ErrorKind::Storage, failed_write_message(write, error)),
        cx,
    );
}

/// The text of the toast for a write that failed: the save text for a save,
/// the delete text for a delete.
fn failed_write_message(write: &AccessWrite, error: &StorageError) -> String {
    match (write.subject(), write.is_save()) {
        (AccessWriteSubject::SshTunnel, true) => {
            dbflux_i18n::t!("settings.ssh_tunnels.error.save_failed", error = error).to_string()
        }
        (AccessWriteSubject::SshTunnel, false) => {
            dbflux_i18n::t!("settings.ssh_tunnels.error.delete_failed", error = error).to_string()
        }
        (AccessWriteSubject::Proxy, true) => {
            dbflux_i18n::t!("settings.proxies.error.save_failed", error = error).to_string()
        }
        (AccessWriteSubject::Proxy, false) => {
            dbflux_i18n::t!("settings.proxies.error.delete_failed", error = error).to_string()
        }
        (AccessWriteSubject::AuthProfile, true) => {
            dbflux_i18n::t!("settings.auth_profiles.error.save_failed", error = error).to_string()
        }
        (AccessWriteSubject::AuthProfile, false) => {
            dbflux_i18n::t!("settings.auth_profiles.error.delete_failed", error = error).to_string()
        }
        (AccessWriteSubject::ConnectionProfile, true) => dbflux_i18n::t!(
            "connection_manager.profile_error.save_failed",
            error = error
        )
        .to_string(),
        (AccessWriteSubject::ConnectionProfile, false) => dbflux_i18n::t!(
            "connection_manager.profile_error.delete_failed",
            error = error
        )
        .to_string(),
    }
}

/// Starts storing the proxy and SSH tunnel profiles of `app_state` in the
/// background, in `dbflux.db`. Does nothing when it already runs. Until it is
/// called, `AppState` writes them synchronously, which is what bootstrap and
/// non-UI callers rely on.
pub fn persist_access_writes_in_background(app_state: &Entity<AppStateEntity>, cx: &mut App) {
    if app_state.read(cx).access_writes_are_deferred() {
        return;
    }

    start(app_state, cx);
}

/// Starts the writer, switches `app_state` to it and registers the quit flush.
fn start(app_state: &Entity<AppStateEntity>, cx: &mut App) -> Arc<AccessWriter> {
    let (wake, wakes) = unbounded();
    let writer = Arc::new(AccessWriter {
        db_path: app_state
            .read(cx)
            .storage_runtime()
            .dbflux_db_path()
            .to_path_buf(),
        slots: Mutex::new(Slots::default()),
        next_seq: AtomicU64::new(0),
        last_written: Mutex::new(0),
        wake,
        #[cfg(test)]
        writes_made: std::sync::atomic::AtomicUsize::new(0),
    });

    app_state.update(cx, |state, _| state.defer_access_writes(writer.clone()));

    cx.spawn({
        let writer = writer.clone();
        let app_state = app_state.clone();
        async move |cx| drain(writer, app_state, wakes, cx).await
    })
    .detach();

    cx.on_app_quit({
        let writer = writer.clone();
        let app_state = app_state.clone();
        move |cx| {
            writer.flush(&app_state, cx);
            async {}
        }
    })
    .detach();

    writer
}

/// Stores the waiting writes one at a time, for as long as the app runs.
async fn drain(
    writer: Arc<AccessWriter>,
    app_state: Entity<AppStateEntity>,
    mut wakes: UnboundedReceiver<()>,
    cx: &mut AsyncApp,
) {
    while wakes.next().await.is_some() {
        while let Some(entry) = writer.begin_next() {
            let result = cx
                .background_executor()
                .spawn({
                    let writer = writer.clone();
                    let entry = entry.clone();
                    async move { writer.write_guarded(&entry) }
                })
                .await;

            if writer.finish(entry.seq) {
                cx.update(|cx| complete(&app_state, &entry.write, result, cx));
            }
        }
    }
}
