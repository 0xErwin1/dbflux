//! This device was revoked: what the revocation ordered, and leaving.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::Path,
    thread,
    time::Duration,
};

use dbflux_storage::{
    GateReason, PendingChange, RemoteBatch, RemoteOp, SyncCollection, error::StorageError,
};
use dbflux_sync::{KindState, kind_states};
use dbflux_sync_client::{FlowError, FlowStore, flow::leave};
use dbflux_sync_protocol::{CollectionName, DeviceName, Signer};

use super::{
    Runner,
    flow::{Backup, backup_directory, backup_of},
};
use crate::sync::worker::{
    answer::Reason,
    failure::Fault,
    state::{StoppedReason, SyncEvent},
};

/// How often the database is rewritten after a deletion, and the pause
/// between: some seconds in all.
const ERASE_ATTEMPTS: u32 = 5;
const ERASE_PAUSE: Duration = Duration::from_millis(500);

impl Runner {
    pub(super) fn leave_revoked(&mut self) -> Result<(), Fault> {
        self.schedule.halt();
        self.close_gate(GateReason::Stopped);
        self.end_flow(Reason::Revoked);
        let (Some(account), Some(store)) = (self.account.take(), self.store.clone()) else {
            return Err(Fault::stop(
                StoppedReason::Refused,
                "this device is revoked",
            ));
        };
        let mut leaving = leave::revoked(account.host.clone(), &account.replica)?;
        // Kept with the notice: the names go with the account.
        leaving.revoked_by_name = leaving
            .revoked_by
            .as_ref()
            .and_then(|by| match by.signer {
                Signer::Device { device_id } => self.view.names.get(&device_id),
                _ => None,
            })
            .and_then(|name| DeviceName::new(name.as_str()).ok());

        let doomed = match leaving.wipe {
            true => self.doomed(false)?,
            false => Doomed::default(),
        };
        // Saved before anything is deleted, so that a cut tells no less.
        let counts = doomed
            .counts
            .iter()
            .map(|(kind, count)| Ok((CollectionName::new(kind.name())?, *count)))
            .collect::<Result<_, dbflux_sync_protocol::Error>>()
            .map_err(FlowError::from)?;
        if leaving.tell_revoked(counts)? {
            self.audit("Sync turned off: this device was revoked", "revoked");
        }

        let wipe = leaving.wipe;
        self.stop_tracking(doomed)?;
        if wipe {
            // Also when nothing was left to delete: a cut may have come between.
            self.erase_deleted();
            self.delete_backups();
        }

        leaving.finish(&store)?;
        let saved = FlowStore::load(&store)?;
        self.tell_dropped_notices(saved.notices());
        self.tell_account_notices(saved.notices());
        self.off(Vec::new());

        Ok(())
    }

    /// Leaves nothing of what was deleted readable in the database. It is tried
    /// for a few seconds while another connection is in the way, then audited,
    /// and the leave goes on.
    pub(super) fn erase_deleted(&self) {
        let Some(tracking) = &self.tracking else {
            return;
        };
        let mut attempt = 1;
        while let Err(error) = tracking.erase_free_space() {
            if attempt == ERASE_ATTEMPTS {
                log::warn!("sync: what was deleted could not be erased: {error}");
                self.audit(
                    "What sync deleted here stays readable in the database file",
                    &error.to_string(),
                );
                return;
            }
            attempt += 1;
            thread::sleep(ERASE_PAUSE);
        }
    }

    /// Deletes the backups that sync made of this database before first syncs,
    /// which hold what the items held. Only regular files with a name of
    /// sync's own go, in its own directory. One that cannot be deleted, or
    /// that names no database, is audited, with where it is, and stays: the
    /// leave goes on. It is tried again only if this leave runs again before it
    /// ended.
    fn delete_backups(&self) {
        let directory = backup_directory(&self.config.database);
        let stayed = |path: &Path, error: io::Error| {
            let detail = format!("{}: {error}", path.display());
            log::warn!("sync: a backup stayed: {detail}");
            self.audit("A backup that sync made stayed on this device", &detail);
        };
        // A link is not a directory of sync's own.
        match fs::symlink_metadata(&directory) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(metadata) if metadata.is_symlink() => {
                let link = io::Error::other("it is a link, which is not followed");
                return stayed(&directory, link);
            }
            Ok(_) => return,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return,
            Err(error) => return stayed(&directory, error),
        }
        let entries = match fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) => return stayed(&directory, error),
        };

        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(error) => {
                    stayed(&directory, error);
                    continue;
                }
            };
            let name = entry.file_name();
            let Some(backup) = name
                .to_str()
                .and_then(|name| backup_of(name, &self.config.database))
            else {
                continue;
            };
            // The type of the entry itself: a link is not followed.
            match entry.file_type() {
                Ok(kind) if kind.is_file() => match backup {
                    Backup::Own => {
                        if let Err(error) = fs::remove_file(entry.path()) {
                            stayed(&entry.path(), error);
                        }
                    }
                    Backup::Unnamed => {
                        let unknown = io::Error::other("it does not say of which database it is");
                        stayed(&entry.path(), unknown);
                    }
                },
                Ok(_) => {}
                Err(error) => stayed(&entry.path(), error),
            }
        }
    }

    /// Deletes what is doomed and stops tracking every kind: what a wipe and
    /// turning off with deletion both do, before the account goes. A cut here
    /// leaves a member without tracking, not tracking without an account.
    pub(super) fn stop_tracking(&self, doomed: Doomed) -> Result<(), StorageError> {
        let kinds: BTreeSet<SyncCollection> = doomed.counts.keys().copied().collect();
        if let Some(tracking) = &self.tracking {
            // The space is the one tracking is for: the copy of the account may
            // not read.
            if !doomed.operations.is_empty()
                && let Some(space_id) = tracking.space_id()?
            {
                tracking.apply(&RemoteBatch {
                    space_id,
                    operations: doomed.operations,
                    resolved: doomed.resolved,
                    ..RemoteBatch::default()
                })?;
                // At once: a later try finds nothing left to tell of.
                (self.config.events)(SyncEvent::ItemsChanged(kinds));
            }
            for kind in tracking.enabled()? {
                tracking.disable(kind.collection)?;
            }
        }
        Ok(())
    }

    /// Every item of the tracked kinds that the account has a version of. What
    /// was never synced stays, and so does a kind that is being deleted from
    /// the server: the person chose to keep those copies. With `keep_waiting`
    /// an item with a change that did not go up, or whose upload has no answer,
    /// stays too, as nobody else has it.
    pub(super) fn doomed(&self, keep_waiting: bool) -> Result<Doomed, Fault> {
        let mut doomed = Doomed::default();
        let Some(tracking) = &self.tracking else {
            return Ok(doomed);
        };
        let kept: Vec<SyncCollection> = kind_states(tracking)?
            .into_iter()
            .filter(|(_, state)| matches!(state, KindState::Deleting { .. }))
            .map(|(kind, _)| kind)
            .collect();
        let snapshot = tracking.snapshot(&[])?;

        for item in snapshot.items {
            let collection = item.record.content.collection();
            let waits = keep_waiting
                && snapshot.pending.iter().any(|change| {
                    change.collection == collection && change.record_id == item.record.id
                });
            if item.version == 0 || waits || kept.contains(&collection) {
                continue;
            }
            *doomed.counts.entry(collection).or_default() += 1;
            doomed.operations.push(RemoteOp::Delete {
                collection,
                id: item.record.id,
                version: item.version,
            });
        }
        doomed.resolved = snapshot.pending;

        Ok(doomed)
    }
}

/// What a wipe deletes.
#[derive(Default)]
pub(super) struct Doomed {
    operations: Vec<RemoteOp>,
    resolved: Vec<PendingChange>,
    counts: BTreeMap<SyncCollection, u64>,
}
