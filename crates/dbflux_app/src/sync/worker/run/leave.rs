//! This device was revoked: what the revocation ordered, and leaving.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_storage::{
    GateReason, PendingChange, RemoteBatch, RemoteOp, SyncCollection, error::StorageError,
};
use dbflux_sync::{KindState, kind_states};
use dbflux_sync_client::{FlowError, FlowStore, flow::leave};
use dbflux_sync_protocol::{CollectionName, DeviceName, Signer, SpaceId};

use super::Runner;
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

        self.stop_tracking(&account.space_id, doomed)?;

        leaving.finish(&store)?;
        self.tell_account_notices(FlowStore::load(&store)?.notices());
        self.off(Vec::new());

        Ok(())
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
                tracking.apply(&RemoteBatch {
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
