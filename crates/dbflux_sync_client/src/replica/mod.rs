//! One device's verified copy of an account, and how it grows.

mod anchor;
mod budget;
mod envelopes;
mod paging;
mod pull;

#[cfg(test)]
mod tests;

use dbflux_sync_protocol::{AccountId, DeviceEntry, DeviceId, IdentityEntry, RecordId, SpaceId};
use dbflux_sync_verify::{Feed, IdentityChain, Revocation, SpaceChain};

use crate::copy::{Broken, CopyStore, Marks, StoreError, Verified};

pub use anchor::{Anchor, AnchorError};
pub use budget::Bound;
pub(crate) use budget::Budget;
pub(crate) use envelopes::IDS_PER_REQUEST;
pub use envelopes::{Envelopes, Unusable};
pub use pull::{PullError, Pulled};

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OpenError {
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The saved messages do not verify: the local copy cannot be used.
    #[error("the local copy is damaged: {0}")]
    Damaged(#[from] Broken),
}

/// The verified copy of one device. Only a pull adds to it.
pub struct Replica<S> {
    store: S,
    device: DeviceEntry,
    anchor: Option<Anchor>,
    budget: Budget,
    held: Verified,
    marks: Marks,
}

impl<S> std::fmt::Debug for Replica<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Replica").finish_non_exhaustive()
    }
}

impl<S: CopyStore> Replica<S> {
    /// Verifies every saved message again, from the first one. This takes time
    /// that grows with the copy: call it off the UI thread.
    ///
    /// `device` is this device's public entry, from its own keys. A copy that
    /// holds no identity chain needs an `anchor` before a pull takes anything;
    /// otherwise it is not used.
    pub fn open(
        account_id: AccountId,
        device: DeviceEntry,
        anchor: Option<Anchor>,
        store: S,
    ) -> Result<Self, OpenError> {
        let saved = store.load()?;
        let held = Verified::replay(account_id, &device, &saved)?;

        Ok(Self {
            store,
            device,
            anchor,
            budget: Budget::default(),
            held,
            marks: saved.marks(),
        })
    }

    pub fn identity(&self) -> Option<&IdentityChain> {
        self.held.identity.as_ref()
    }

    pub fn space_ids(&self) -> impl Iterator<Item = SpaceId> + '_ {
        self.held.spaces.keys().copied()
    }

    pub fn space(&self, space_id: &SpaceId) -> Option<(&SpaceChain, &Feed)> {
        self.held
            .spaces
            .get(space_id)
            .map(|space| (&space.chain, &space.feed))
    }

    /// The records of a space the verified feed has a version of.
    pub(crate) fn record_ids(&self, space_id: &SpaceId) -> impl Iterator<Item = RecordId> + '_ {
        self.held
            .spaces
            .get(space_id)
            .into_iter()
            .flat_map(|space| space.records.iter().copied())
    }

    /// The time the applied commit at `seq` of a space says.
    pub(crate) fn written_at(&self, space_id: &SpaceId, seq: u64) -> Option<i64> {
        let index = usize::try_from(seq.checked_sub(1)?).ok()?;

        self.held
            .spaces
            .get(space_id)?
            .written_at
            .get(index)
            .copied()
    }

    /// An identity entry as the store holds it now, which is not verified again.
    pub(crate) fn identity_entry(&self, seq: u64) -> Result<Option<IdentityEntry>, StoreError> {
        let mut entries = self.store.load()?.identity;
        entries.retain(|entry| entry.seq == seq);

        Ok(entries.pop())
    }

    /// The identity entries after `seq`, as [`Replica::identity_entry`] gives
    /// one. The store is read once for all of them.
    pub(crate) fn identity_entries_after(
        &self,
        seq: u64,
    ) -> Result<Vec<IdentityEntry>, StoreError> {
        let mut entries = self.store.load()?.identity;
        entries.retain(|entry| entry.seq > seq);

        Ok(entries)
    }

    /// Whether this is the copy that `device_id` keeps of `account_id`.
    pub(crate) fn is_of(&self, account_id: AccountId, device_id: DeviceId) -> bool {
        self.held.account_id == account_id && self.device.device_id == device_id
    }

    /// The revocation of this device, if the copy verified one.
    pub fn revocation(&self) -> Option<&Revocation> {
        self.held.revocation(&self.device.device_id)
    }
}
