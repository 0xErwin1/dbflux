//! This device was revoked: what the revocation ordered, and leaving.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::Path,
};

use dbflux_storage::{
    GateReason, PendingChange, RemoteBatch, RemoteOp, SyncCollection, error::StorageError,
};
use dbflux_sync::{KindState, kind_states};
use dbflux_sync_client::{FlowError, FlowStore, flow::leave};
use dbflux_sync_protocol::{CollectionName, DeviceName, Signer, SpaceId};

use super::{
    Runner,
    flow::{backup_directory, is_sync_backup},
};
use crate::sync::worker::{
    answer::Reason,
    failure::Fault,
    state::{StoppedReason, SyncEvent},
};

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
        self.stop_tracking(&account.space_id, doomed)?;
        if wipe {
            self.delete_backups();
        }

        leaving.finish(&store)?;
        let saved = FlowStore::load(&store)?;
        self.tell_dropped_notices(saved.notices());
        self.tell_account_notices(saved.notices());
        self.off(Vec::new());

        Ok(())
    }

    /// Deletes the backups that sync made before first syncs, which hold what
    /// the items held. Only regular files with a name of sync's own go, in its
    /// own directory. One that cannot be deleted is audited, with where it is,
    /// and stays: the leave goes on. It is tried again only if this leave runs
    /// again before it ended.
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
            if !entry.file_name().to_str().is_some_and(is_sync_backup) {
                continue;
            }
            // The type of the entry itself: a link is not followed.
            match entry.file_type() {
                Ok(kind) if kind.is_file() => {
                    if let Err(error) = fs::remove_file(entry.path()) {
                        stayed(&entry.path(), error);
                    }
                }
                Ok(_) => {}
                Err(error) => stayed(&entry.path(), error),
            }
        }
    }

    /// Deletes what is doomed and stops tracking every kind: what a wipe and
    /// turning off with deletion both do, before the account goes. A cut here
    /// leaves a member without tracking, not tracking without an account.
    pub(super) fn stop_tracking(
        &self,
        space_id: &SpaceId,
        doomed: Doomed,
    ) -> Result<(), StorageError> {
        let kinds: BTreeSet<SyncCollection> = doomed.counts.keys().copied().collect();
        if let Some(tracking) = &self.tracking {
            if !doomed.operations.is_empty() {
                tracking.apply_erasing(&RemoteBatch {
                    space_id: space_id.to_string(),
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
