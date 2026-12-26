//! This device was revoked: what the revocation ordered, and leaving.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_storage::{GateReason, RemoteBatch, RemoteOp, SyncCollection};
use dbflux_sync_client::flow::leave;
use dbflux_sync_protocol::SpaceId;

use super::Runner;
use crate::sync::worker::{
    failure::Fault,
    state::{Revocation, StoppedReason, SyncEvent},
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

        let deleted = match leaving.wipe {
            true => self.delete_tracked(account.space_id)?,
            false => BTreeMap::new(),
        };
        // Before the account goes: a cut leaves a member that is revoked again,
        // not tracking without an account.
        if let Some(tracking) = &self.tracking {
            for kind in tracking.enabled()? {
                tracking.disable(kind.collection)?;
            }
        }
        if !deleted.is_empty() {
            let kinds: BTreeSet<SyncCollection> = deleted.keys().copied().collect();
            (self.config.events)(SyncEvent::ItemsChanged(kinds));
        }
        let revocation = self.revoked.get_or_insert(Revocation {
            by: None,
            deleted: BTreeMap::new(),
        });
        revocation.by.clone_from(&leaving.revoked_by);
        revocation.deleted.extend(deleted);
        self.audit("Sync turned off: this device was revoked", "revoked");

        leaving.finish(&store)?;
        self.off(Vec::new());

        Ok(())
    }

    /// Deletes every item of the tracked kinds that the account has a version
    /// of, without recording it as a change of this device. What was never
    /// synced stays.
    fn delete_tracked(&self, space_id: SpaceId) -> Result<BTreeMap<SyncCollection, usize>, Fault> {
        let mut deleted = BTreeMap::new();
        let Some(tracking) = &self.tracking else {
            return Ok(deleted);
        };
        let snapshot = tracking.snapshot(&[])?;
        let operations: Vec<RemoteOp> = snapshot
            .items
            .into_iter()
            .filter(|item| item.version > 0)
            .map(|item| {
                let collection = item.record.content.collection();
                *deleted.entry(collection).or_default() += 1;

                RemoteOp::Delete {
                    collection,
                    id: item.record.id,
                    version: item.version,
                }
            })
            .collect();

        if !operations.is_empty() {
            tracking.apply(&RemoteBatch {
                space_id: space_id.to_string(),
                operations,
                resolved: snapshot.pending,
                ..RemoteBatch::default()
            })?;
        }

        Ok(deleted)
    }
}
