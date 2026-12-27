//! This device was revoked: what the revocation ordered, and leaving.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_storage::{GateReason, PendingChange, RemoteBatch, RemoteOp, SyncCollection};
use dbflux_sync::{KindState, kind_states};
use dbflux_sync_client::{FlowError, FlowStore, flow::leave};
use dbflux_sync_protocol::CollectionName;

use super::Runner;
use crate::sync::worker::{
    failure::Fault,
    state::{StoppedReason, SyncEvent},
};

impl Runner {
    pub(super) fn leave_revoked(&mut self) -> Result<(), Fault> {
        self.schedule.halt();
        self.close_gate(GateReason::Stopped);
        let (Some(account), Some(store)) = (self.account.take(), self.store.clone()) else {
            return Err(Fault::stop(
                StoppedReason::Refused,
                "this device is revoked",
            ));
        };
        let leaving = leave::revoked(account.host.clone(), &account.replica)?;

        let doomed = match leaving.wipe {
            true => self.doomed()?,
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

        let kinds: BTreeSet<SyncCollection> = doomed.counts.keys().copied().collect();
        if let Some(tracking) = &self.tracking {
            if !doomed.operations.is_empty() {
                tracking.apply(&RemoteBatch {
                    space_id: account.space_id.to_string(),
                    operations: doomed.operations,
                    resolved: doomed.resolved,
                    ..RemoteBatch::default()
                })?;
                // At once: a later try finds nothing left to tell of.
                (self.config.events)(SyncEvent::ItemsChanged(kinds));
            }
            // Before the account goes: a cut leaves a member that is revoked
            // again, not tracking without an account.
            for kind in tracking.enabled()? {
                tracking.disable(kind.collection)?;
            }
        }
        leaving.finish(&store)?;
        self.tell_account_notices(FlowStore::load(&store)?.notices());
        self.off(Vec::new());

        Ok(())
    }

    /// Every item of the tracked kinds that the account has a version of. What
    /// was never synced stays, and so does a kind that is being deleted from
    /// the server: the person chose to keep those copies.
    fn doomed(&self) -> Result<Doomed, Fault> {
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
            if item.version == 0 || kept.contains(&collection) {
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
struct Doomed {
    operations: Vec<RemoteOp>,
    resolved: Vec<PendingChange>,
    counts: BTreeMap<SyncCollection, u64>,
}
