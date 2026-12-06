//! Writes the driver overrides and driver settings to `dbflux.db` off the UI
//! thread.
//!
//! The Settings > Drivers section hands the complete maps it wants stored to
//! [`persist_driver_settings`]. The save reads the stored rows, diffs and
//! writes in one background step, and the maps reach `AppState` only once that
//! step has stored them, so a failed write leaves `AppState` exactly as it was.
//!
//! The write replaces every stored row, so only the latest request matters:
//! one waiting slot holds it, a newer request replaces an older one that no
//! write has taken yet, and one drain task per database writes one request at
//! a time. Every request gets a sequence number. A write that finds a newer
//! one already stored skips itself, and a completion applies its maps to
//! `AppState` only when no newer request has been applied, so older values
//! never land over newer ones, not even when the app quits while a write is
//! in flight and stores the latest request on the spot.
//!
//! This is a dedicated copy of the `settings_writer` shape rather than a
//! generalisation of it: that writer is typed to one payload and owns a global
//! with its own tests, and parameterising it would refactor a unit this one
//! does not otherwise touch.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use dbflux_app::config_loader::save_driver_settings_at;
use dbflux_core::{DriverKey, FormValues, GlobalOverrides};
use dbflux_storage::error::StorageError;
use gpui::{App, AsyncApp, Entity, Global};

use crate::app_state_entity::AppStateEntity;
use crate::user_error::{ErrorKind, UserFacingError, report_error};

#[cfg(test)]
mod tests;

/// Runs on the foreground once the write holding a request has finished, with
/// whether the request reached the disk (and so `AppState`).
type SavedCallback = Box<dyn FnOnce(bool, &mut App)>;

/// The complete driver maps one save stores.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DriverSettingsRequest {
    pub overrides: HashMap<DriverKey, GlobalOverrides>,
    pub settings: HashMap<DriverKey, FormValues>,
}

struct PendingWrite {
    seq: u64,
    request: Arc<DriverSettingsRequest>,
    app_state: Entity<AppStateEntity>,
    callbacks: Vec<SavedCallback>,
}

/// The request a drain task is writing, kept so quitting can write it too.
struct InFlightWrite {
    seq: u64,
    request: Arc<DriverSettingsRequest>,
}

/// The writes of one database. Each database has its own, so a request for
/// one never replaces a request queued for another.
#[derive(Default)]
struct DatabaseWriter {
    next_seq: u64,
    pending: Option<PendingWrite>,
    in_flight: Option<InFlightWrite>,
    /// Whether a drain task is running. It keeps running until no write is
    /// pending, so a second one is never started next to it.
    draining: bool,
    /// The sequence number of the newest request on disk. Held for the whole
    /// of every write, so writes never overlap and a stale one sees it.
    last_written: Arc<Mutex<u64>>,
    /// The sequence number of the newest request applied to `AppState`.
    last_applied: u64,
}

#[derive(Default)]
struct DriverSettingsWriter {
    databases: HashMap<PathBuf, DatabaseWriter>,
    quit_hook_registered: bool,
    #[cfg(test)]
    writes_started: usize,
}

impl Global for DriverSettingsWriter {}

/// Saves the driver maps to the database of `app_state` on a background
/// thread and applies them to `app_state` once they are stored.
///
/// `on_saved` runs on the foreground when the write that holds this request
/// has finished: `true` once the maps are on disk and applied, `false` when
/// the write failed. A failure is reported to the user here, so callers must
/// not report it again.
///
/// When the app quits while the request is being written, the quit hook
/// writes it on the spot, but `on_saved` may never run: the background write
/// that owns the callback can be cut short by the process exiting. A request
/// that no write has taken yet still has its `on_saved` run on quit.
pub fn persist_driver_settings(
    app_state: &Entity<AppStateEntity>,
    request: DriverSettingsRequest,
    on_saved: impl FnOnce(bool, &mut App) + 'static,
    cx: &mut App,
) {
    let db_path = database_path(app_state, cx);

    enqueue(db_path, app_state.clone(), request, on_saved, cx);
}

/// The driver maps the user has saved, as far as the app knows: the newest
/// request that is waiting or being written for the database of `app_state`,
/// or else the maps `AppState` holds. `AppState` lags behind a request until
/// its write lands, so a caller asking "does the screen differ from what is
/// saved?" compares against this instead of against `AppState`. A request
/// whose write fails stops being outstanding, and the answer falls back to
/// what `AppState` holds.
pub fn driver_settings_as_saved(
    app_state: &Entity<AppStateEntity>,
    cx: &App,
) -> DriverSettingsRequest {
    match outstanding_driver_settings(app_state, cx) {
        Some(request) => (*request).clone(),
        None => {
            let state = app_state.read(cx);
            DriverSettingsRequest {
                overrides: state.driver_overrides().clone(),
                settings: state.driver_settings().clone(),
            }
        }
    }
}

fn outstanding_driver_settings(
    app_state: &Entity<AppStateEntity>,
    cx: &App,
) -> Option<Arc<DriverSettingsRequest>> {
    let db_path = database_path(app_state, cx);
    let writer = cx
        .try_global::<DriverSettingsWriter>()?
        .databases
        .get(&db_path)?;

    writer
        .pending
        .as_ref()
        .map(|write| write.request.clone())
        .or_else(|| writer.in_flight.as_ref().map(|write| write.request.clone()))
}

fn database_path(app_state: &Entity<AppStateEntity>, cx: &App) -> PathBuf {
    app_state
        .read(cx)
        .storage_runtime()
        .dbflux_db_path()
        .to_path_buf()
}

fn enqueue(
    db_path: PathBuf,
    app_state: Entity<AppStateEntity>,
    request: DriverSettingsRequest,
    on_saved: impl FnOnce(bool, &mut App) + 'static,
    cx: &mut App,
) {
    register_quit_hook(cx);

    let writer = cx
        .default_global::<DriverSettingsWriter>()
        .databases
        .entry(db_path.clone())
        .or_default();
    let callback: SavedCallback = Box::new(on_saved);
    writer.next_seq += 1;
    let seq = writer.next_seq;
    let request = Arc::new(request);

    match &mut writer.pending {
        Some(pending) => {
            pending.seq = seq;
            pending.request = request;
            pending.app_state = app_state;
            pending.callbacks.push(callback);
        }
        None => {
            writer.pending = Some(PendingWrite {
                seq,
                request,
                app_state,
                callbacks: vec![callback],
            });
        }
    }

    if !writer.draining {
        writer.draining = true;
        cx.spawn(async move |cx| drain(db_path, cx).await).detach();
    }
}

/// Writes the pending requests of one database one at a time until none is
/// left.
async fn drain(db_path: PathBuf, cx: &mut AsyncApp) {
    while let Some((write, last_written)) = cx.update(|cx| take_pending(&db_path, cx)) {
        let result = cx
            .background_executor()
            .spawn({
                let db_path = db_path.clone();
                let request = write.request.clone();
                let seq = write.seq;
                async move { write_guarded(&last_written, seq, &db_path, &request) }
            })
            .await;

        cx.update(|cx| finish(&db_path, write, result, cx));
    }
}

/// The next write of `db_path` and the lock it runs under, or `None` after
/// marking that database idle. Both happen in one foreground update, so a
/// request enqueued after this sees an idle writer and starts a new drain.
fn take_pending(db_path: &Path, cx: &mut App) -> Option<(PendingWrite, Arc<Mutex<u64>>)> {
    let driver_writer = cx.default_global::<DriverSettingsWriter>();
    let writer = driver_writer.databases.get_mut(db_path)?;

    let Some(write) = writer.pending.take() else {
        writer.draining = false;
        return None;
    };

    writer.in_flight = Some(InFlightWrite {
        seq: write.seq,
        request: write.request.clone(),
    });
    let last_written = writer.last_written.clone();

    #[cfg(test)]
    {
        driver_writer.writes_started += 1;
    }

    Some((write, last_written))
}

/// Writes request `seq` unless a newer one is already on disk, in which case
/// the newer one stands for it and the write succeeds without touching the
/// database. Runs on the background executor, over a connection of its own.
fn write_guarded(
    last_written: &Mutex<u64>,
    seq: u64,
    db_path: &Path,
    request: &DriverSettingsRequest,
) -> Result<(), StorageError> {
    let mut last_written = last_written.lock().unwrap_or_else(PoisonError::into_inner);
    if seq <= *last_written {
        return Ok(());
    }

    save_driver_settings_at(db_path, &request.overrides, &request.settings)?;
    *last_written = seq;
    Ok(())
}

fn finish(db_path: &Path, write: PendingWrite, result: Result<(), StorageError>, cx: &mut App) {
    if let Some(writer) = cx
        .default_global::<DriverSettingsWriter>()
        .databases
        .get_mut(db_path)
        && writer
            .in_flight
            .as_ref()
            .is_some_and(|in_flight| in_flight.seq == write.seq)
    {
        writer.in_flight = None;
    }

    complete(db_path, write, result, cx);
}

/// Reports a failed write once. After a stored write, applies its maps to
/// `AppState` unless a newer request was applied already, then tells every
/// caller of the write whether their request was saved.
fn complete(db_path: &Path, write: PendingWrite, result: Result<(), StorageError>, cx: &mut App) {
    let PendingWrite {
        seq,
        request,
        app_state,
        callbacks,
    } = write;

    let saved = match result {
        Ok(()) => {
            let fresh = cx
                .default_global::<DriverSettingsWriter>()
                .databases
                .get_mut(db_path)
                .is_some_and(|writer| {
                    let fresh = seq > writer.last_applied;
                    if fresh {
                        writer.last_applied = seq;
                    }
                    fresh
                });
            if fresh {
                apply_to_app_state(&app_state, &request, cx);
            }
            true
        }
        Err(error) => {
            report_error(
                UserFacingError::new(
                    ErrorKind::Storage,
                    dbflux_i18n::t!("settings.drivers.error.save_failed", error = error),
                ),
                cx,
            );
            false
        }
    };

    for callback in callbacks {
        callback(saved, cx);
    }
}

/// Makes the stored maps the live ones: drivers the request no longer holds
/// are reset, the others take the new values.
fn apply_to_app_state(
    app_state: &Entity<AppStateEntity>,
    request: &DriverSettingsRequest,
    cx: &mut App,
) {
    app_state.update(cx, |state, _cx| {
        let existing_override_keys: Vec<DriverKey> =
            state.driver_overrides().keys().cloned().collect();
        for key in existing_override_keys {
            if !request.overrides.contains_key(&key) {
                state.update_driver_overrides(key, GlobalOverrides::default());
            }
        }

        for (key, overrides) in &request.overrides {
            state.update_driver_overrides(key.clone(), overrides.clone());
        }

        let existing_setting_keys: Vec<DriverKey> =
            state.driver_settings().keys().cloned().collect();
        for key in existing_setting_keys {
            if !request.settings.contains_key(&key) {
                state.update_driver_settings(key, FormValues::new());
            }
        }

        for (key, values) in &request.settings {
            state.update_driver_settings(key.clone(), values.clone());
        }
    });
}

/// A background task does not survive the app quitting, so the pending write
/// is made on the spot instead.
fn register_quit_hook(cx: &mut App) {
    let writer = cx.default_global::<DriverSettingsWriter>();
    if writer.quit_hook_registered {
        return;
    }
    writer.quit_hook_registered = true;

    cx.on_app_quit(|cx| {
        flush_pending(cx);
        async {}
    })
    .detach();
}

/// Writes the newest request of every database on the calling thread: the
/// pending one, or else the one a drain task is still writing, which a
/// background task may not finish before the process exits. A drain write
/// that starts later finds this one on disk and skips itself. A failure is
/// reported like any other, so it reaches the audit log even though no
/// window is left to show it.
fn flush_pending(cx: &mut App) {
    let Some(writer) = cx.try_global::<DriverSettingsWriter>() else {
        return;
    };
    let db_paths: Vec<PathBuf> = writer.databases.keys().cloned().collect();

    for db_path in db_paths {
        let Some(writer) = cx
            .default_global::<DriverSettingsWriter>()
            .databases
            .get_mut(&db_path)
        else {
            continue;
        };
        let last_written = writer.last_written.clone();

        if let Some(write) = writer.pending.take() {
            let result = write_guarded(&last_written, write.seq, &db_path, &write.request);
            complete(&db_path, write, result, cx);
        } else if let Some(in_flight) = &writer.in_flight {
            let (seq, request) = (in_flight.seq, in_flight.request.clone());
            if let Err(error) = write_guarded(&last_written, seq, &db_path, &request) {
                report_error(
                    UserFacingError::new(
                        ErrorKind::Storage,
                        dbflux_i18n::t!("settings.drivers.error.save_failed", error = error),
                    ),
                    cx,
                );
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn writes_started(cx: &App) -> usize {
    cx.try_global::<DriverSettingsWriter>()
        .map_or(0, |writer| writer.writes_started)
}
