//! The records of one space, as an engine reads and writes them: what the feed
//! brought is opened, and changes go up in commits (README "Records", "Record
//! feed", "Revocation"). It knows no collection: a record is a header, a body
//! in bytes, and whether it is deleted.
//!
//! # One worker per account
//!
//! An application runs the records and the flows of one account from one
//! worker, one call after the other. A call checks what is saved and what its
//! replica knows, and only then writes. Beside another call, a second replica
//! of the same store may already know a revocation that the one given to
//! [`Records::send`] does not, or a rotation may be saved between that check
//! and the upload: the commit would then go under a key that is to be replaced.
//!
//! # Reading
//!
//! The caller keeps, next to its rows, the position of the feed up to which it
//! has applied: 0 at first. [`Records::read`] gives a piece of what changed
//! since, with the position after it. The caller saves both at once and reads
//! again while [`Read::more`] says so. An error gives nothing, so the saved
//! position stays. What could not be used is in [`Read::unread`]: keep its
//! record ids and ask for them with [`Records::again`], in batches: it holds
//! all that it is asked for in memory.
//!
//! A rotation seals every record again, which raises its version and changes
//! nothing else. Only the content tells that apart from a change.
//!
//! # Pushing
//!
//! [`Records::prepare`] takes changes, each with the version it is based on (0
//! for a new record), and builds at most one commit of them. It tells which
//! ones will not go and why. The caller drops those and the ones the commit
//! carries, and calls again until none is left.
//!
//! In a full space [`Records::send`] fails with
//! [`Refusal::SpaceFull`](crate::Refusal::SpaceFull), and deletions are still
//! taken on their own. Prepare the deletions alone then: a commit is built from
//! the first change on, so one that cannot go would otherwise stay ahead of
//! them for ever. The order is kept because a change may have to go up before a
//! deletion.
//!
//! Keep one [`Records`] between attempts: it remembers how small a commit a
//! slow link takes.
//!
//! # A lost answer
//!
//! Save [`Outgoing::pending`] before [`Records::send`], with whatever links its
//! records to rows. It holds ids, versions and the hash of the commit, no body.
//! After an error, or at the next start, read and then ask
//! [`Pending::landed`]. Ask every `Pending` that is still kept again after each
//! [`Records::prepare`], which pulls, and before a
//! [`NotSent::Conflict`] is believed: a server may store a commit late, or lie
//! about it, and the device then meets its own commit.
//!
//! - [`Landed::Stored`]: the records have the versions it names. Nothing is
//!   sent again.
//! - [`Landed::Never`]: another commit took its place, so it cannot be stored
//!   any more. Forget it: its changes are still to be pushed.
//! - [`Landed::NotYet`]: the feed has not reached its place, and a server may
//!   still be storing it. Its changes may be pushed again, but keep it until it
//!   is one of the other two: only one commit ever takes a place.

mod push;
mod read;

#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use dbflux_sync_crypto::{DeviceKeys, RecordIdsKey};
use dbflux_sync_protocol::{DeviceId, IdentityOp, KeyPurpose, RecordHeader, RecordId, SpaceId};
use zeroize::Zeroizing;

pub use push::{Carried, Landed, NotSent, Outgoing, Pending, Prepared};
pub use read::{Read, Record, Unread, Why};

use crate::{
    copy::CopyStore,
    flow::{
        FlowError, Host, LostKey, Member,
        build::PushSize,
        pull,
        wrap::{Held, held_keys},
    },
    replica::Replica,
    session::Session,
};

/// What one version of a record is to hold.
pub struct Change {
    pub header: RecordHeader,
    /// `None` deletes the record.
    pub body: Option<Zeroizing<Vec<u8>>>,
    /// The version this change was made from, 0 for a new record.
    pub base: u64,
}

impl fmt::Debug for Change {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Change")
            .field("deletes", &self.body.is_none())
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

/// The records of one space, for a member of the account.
pub struct Records {
    host: Host,
    member: Member,
    space_id: SpaceId,
    size: PushSize,
    /// Of the identity chain, which only grows: the last entry read and the
    /// devices added up to it.
    added: (u64, BTreeSet<DeviceId>),
}

impl Records {
    pub fn of(host: Host, space_id: SpaceId) -> Result<Self, FlowError> {
        let member = host.saved()?.staying()?;

        Ok(Self {
            host,
            member,
            space_id,
            size: PushSize::default(),
            added: (0, BTreeSet::new()),
        })
    }

    pub fn device_id(&self) -> DeviceId {
        self.member.device_id
    }

    /// The id that the record of `header` has in this space, also before
    /// there is one: the one [`Records::prepare`] writes it under. It pulls,
    /// as the other calls do, so the caller need not have, and fails with
    /// [`FlowError::KeysNotHeld`] without the record-ids key.
    pub fn record_id<S: CopyStore>(
        &self,
        replica: &mut Replica<S>,
        session: &mut Session,
        header: &RecordHeader,
    ) -> Result<RecordId, FlowError> {
        let keys = self.host.member_keys(self.member)?;
        let held = self.pulled(&keys, replica, session)?;
        let ids = self.ids_key(&held, replica)?;

        Ok(ids.record_id(&self.space_id, header)?)
    }

    /// The id of `header` as [`Records::record_id`] gives it, and that of the
    /// header `per_device` gives for each device the account has had, revoked
    /// ones too. One pull for all.
    pub fn record_ids_with_devices<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        header: &RecordHeader,
        per_device: impl Fn(DeviceId) -> Result<RecordHeader, FlowError>,
    ) -> Result<(RecordId, BTreeMap<DeviceId, RecordId>), FlowError> {
        let keys = self.host.member_keys(self.member)?;
        let held = self.pulled(&keys, replica, session)?;
        self.note_devices(replica)?;
        let ids = self.ids_key(&held, replica)?;
        let of_devices = self
            .added
            .1
            .iter()
            .map(|&device_id| {
                let header = per_device(device_id)?;
                Ok((device_id, ids.record_id(&self.space_id, &header)?))
            })
            .collect::<Result<_, FlowError>>()?;

        Ok((ids.record_id(&self.space_id, header)?, of_devices))
    }

    /// Reads the entries of the identity chain that were not read yet.
    fn note_devices<S: CopyStore>(&mut self, replica: &Replica<S>) -> Result<(), FlowError> {
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        if identity.head().seq <= self.added.0 {
            return Ok(());
        }
        for entry in replica.identity_entries_after(self.added.0)? {
            match entry.op {
                IdentityOp::Genesis { first_device, .. } => {
                    self.added.1.insert(first_device.device_id);
                }
                IdentityOp::AddDevice { device } => {
                    self.added.1.insert(device.device_id);
                }
                IdentityOp::RevokeDevice { .. } | IdentityOp::SetRecovery { .. } => {}
            }
            self.added.0 = entry.seq;
        }

        Ok(())
    }

    fn ids_key<'a, S: CopyStore>(
        &self,
        held: &'a Held,
        replica: &Replica<S>,
    ) -> Result<&'a RecordIdsKey, FlowError> {
        let (chain, _) = replica.space(&self.space_id).ok_or(FlowError::NotMember)?;
        let Some(ids) = held.record_ids(&self.space_id) else {
            let unretired = chain.unretired_keys();
            let needed = |lost: &&LostKey| {
                lost.space_id == self.space_id
                    && unretired.contains(&(lost.key_id, KeyPurpose::RecordIds))
            };
            let lost = held.lost.iter().filter(needed).copied().collect();
            return Err(FlowError::KeysNotHeld(lost));
        };

        Ok(ids)
    }

    /// The copy at the heads the server has now, and the keys this device holds.
    fn pulled<S: CopyStore>(
        &self,
        keys: &DeviceKeys,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<Held, FlowError> {
        self.host.saved_for(self.member)?;
        Host::require_own(self.member, replica, session)?;
        pull(replica, session)?;

        held_keys(replica, session, self.member.device_id, keys)
    }
}

impl fmt::Debug for Records {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Records").finish_non_exhaustive()
    }
}
