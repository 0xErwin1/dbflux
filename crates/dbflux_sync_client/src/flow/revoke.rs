//! Another device of the account is revoked (README "Revocation").
//!
//! [`start`] pulls and gives [`Asking`], which says what the device left. The
//! person decides there whether it is to keep or wipe its data, and that is
//! saved. [`Revoking::run`] then wraps again what only the device may have
//! passed on, to recovery, to every other device and to this one, and appends
//! `revoke_device` with the cutoffs of the verified copy.
//!
//! A server deletes every wrap the revoked device sent. So this device also
//! wraps to itself each key it got from that device only, and nothing of the
//! account is wrapped to the target while its revocation is saved.
//!
//! The revocation is done when the verified chain has it, whoever signed it,
//! and no answer of a server says so. One save then forgets it and makes a
//! rotation of every space due: see [`rotate`](super::rotate). The devices the
//! target added stay, each to be revoked by a decision of its own, and if it
//! set the words in force the person is told to change them.
//!
//! A server can store an entry whose answer never arrived, so a revocation that
//! was sent and not refused is forgotten only once the chain is past its place.
//! One refused over keys, which the next pull does not show, can be cancelled.

use dbflux_sync_crypto::DeviceKeys;
use dbflux_sync_protocol::{DeviceId, IdentityEntry, IdentityOp, Signer, SpaceCutoff};
use dbflux_sync_verify::IdentityChain;
use serde::{Deserialize, Serialize};

use super::{
    FlowError, Host, LostKey, Member, build::identity_entry, change::by_space, pull,
    wrap::wrap_before_revoking,
};
use crate::{
    client::IdentityAppend,
    copy::CopyStore,
    error::{ApiError, Refusal, ServerFault, SpaceKeys},
    replica::{Pulled, Replica},
    session::Session,
};

/// How often the entry is sent in one run: a target that keeps writing is held
/// after the first refusal, and keys to give up take two more.
const SENDS: usize = 5;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RevocationRecord {
    pub(crate) target: DeviceId,
    wipe: bool,
    /// Keys the person decided to give up.
    given_up: Vec<LostKey>,
    /// The seq of an entry that was sent and may still be stored.
    sent: Option<u64>,
}

/// What a device leaves behind that revoking it does not undo.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Left {
    /// Devices it added that are still active: whoever held it can use them.
    pub added: Vec<DeviceId>,
    /// It set the words in force: a person who did not make that change has to
    /// change them.
    pub set_words: bool,
}

/// The verified chain has the revocation. A rotation of every space is saved:
/// [`rotate::resumed`](super::rotate::resumed) gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revoked {
    pub device_id: DeviceId,
    /// What the chain orders, which another device may have decided.
    pub wipe: bool,
    pub left: Left,
}

/// The device to revoke, before the person decides. Dropping this changes
/// nothing.
pub struct Asking {
    host: Host,
    target: DeviceId,
    left: Left,
}

impl Asking {
    pub fn left(&self) -> &Left {
        &self.left
    }

    /// The person decided. An approval of this device that is still saved is
    /// over.
    pub fn revoke(self, wipe: bool) -> Result<Revoking, FlowError> {
        let record = RevocationRecord {
            target: self.target,
            wipe,
            given_up: Vec::new(),
            sent: None,
        };
        self.host.update(|saved| {
            if saved.revocation.is_some() {
                return Err(FlowError::RevocationPending);
            }
            saved
                .approval
                .take_if(|approval| approval.device.device_id == record.target);
            saved.revocation = Some(record.clone());
            Ok(())
        })?;

        Ok(Revoking {
            host: self.host,
            record,
            told: Vec::new(),
        })
    }
}

/// Pulls and says what `target` left. One revocation is saved at a time.
pub fn start<S: CopyStore>(
    host: Host,
    target: DeviceId,
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<Asking, FlowError> {
    let saved = host.saved()?;
    let member = saved.member.ok_or(FlowError::NotMember)?;
    if target == member.device_id {
        return Err(FlowError::OwnDevice);
    }
    if saved.revocation.is_some() {
        return Err(FlowError::RevocationPending);
    }
    pull(replica, session)?;
    let identity = replica.identity().ok_or(FlowError::NotMember)?;
    if identity.device_entry(&target).is_none() {
        return Err(FlowError::UnknownDevice);
    }
    if identity.revocation(&target).is_some() {
        return Err(FlowError::AlreadyRevoked);
    }
    let left = left_by(identity, target);

    Ok(Asking { host, target, left })
}

/// The revocation that is saved, if there is one. Call it at start.
pub fn resumed(host: Host) -> Result<Option<Revoking>, FlowError> {
    let record = host.saved()?.revocation;

    Ok(record.map(|record| Revoking {
        host,
        record,
        told: Vec::new(),
    }))
}

/// A revocation the person asked for.
pub struct Revoking {
    host: Host,
    record: RevocationRecord,
    /// The keys last reported and not given up.
    told: Vec<LostKey>,
}

impl Revoking {
    pub fn target(&self) -> DeviceId {
        self.record.target
    }

    pub fn wipe(&self) -> bool {
        self.record.wipe
    }

    /// Goes on until the verified chain has the revocation. After an error, run
    /// it again. While the person is asked about [`FlowError::KeysNotHeld`],
    /// running it again every 20 seconds keeps the server holding the writes of
    /// the target.
    pub fn run<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<Revoked, FlowError> {
        let member = self.host.saved()?.member.ok_or(FlowError::NotMember)?;
        let keys = self.host.member_keys(member)?;
        let mut missing = Vec::new();
        let mut refused = ApiError::Server(ServerFault::Unexpected);
        let mut taken = false;

        for send in 0..=SENDS {
            let revoked = matches!(replica.pull(session)?, Pulled::Revoked(_));
            if revoked {
                return Err(FlowError::Revoked);
            }
            if let Some(done) = self.settle(replica)? {
                return Ok(done);
            }
            // A write the server took and does not show.
            if taken {
                return Err(ApiError::Server(ServerFault::Unexpected).into());
            }
            if self.host.saved()?.revocation.map(|held| held.target) != Some(self.record.target) {
                return Err(FlowError::InProgress);
            }
            if send == SENDS {
                break;
            }
            match self.send(member, &keys, &missing, replica, session) {
                Ok(()) => taken = true,
                // A revocation of this device says why, and the pull verifies it.
                Err(FlowError::Api(error @ ApiError::Refused(Refusal::NotAllowed))) => {
                    pull(replica, session)?;
                    return Err(error.into());
                }
                Err(FlowError::Api(
                    ref error @ ApiError::Refused(Refusal::RecoveryKeysMissing(ref listed)),
                )) => {
                    missing = listed.clone();
                    refused = error.clone();
                }
                // The next round sees what another device did.
                Err(FlowError::Api(
                    error @ (ApiError::PullFirst { .. } | ApiError::Refused(Refusal::Rejected)),
                )) => {
                    missing.clear();
                    refused = error;
                }
                Err(error) => return Err(error),
            }
        }

        Err(refused.into())
    }

    /// The wraps that recovery and the others need, then the entry. Only keys
    /// the server said recovery would lose, and the person gave up, are named
    /// as abandoned.
    fn send<S: CopyStore>(
        &mut self,
        member: Member,
        keys: &DeviceKeys,
        missing: &[SpaceKeys],
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<(), FlowError> {
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let target = self.record.target;
        let held = wrap_before_revoking(member, keys, target, replica, session)?;
        let entry = self.sign(replica, identity, member, keys)?;
        identity.clone().extend(&entry)?;
        // Keys this device cannot open may have a wrap to recovery from another
        // device, which only the server knows: it names those that have none.
        let lost: Vec<LostKey> = held
            .lost
            .into_iter()
            .filter(|key| names(missing, key))
            .collect();
        self.told = lost
            .iter()
            .filter(|key| !self.gives_up(key))
            .copied()
            .collect();
        if !self.told.is_empty() {
            // The entry sent before was refused and is not in the chain.
            self.keep(None)?;
            return Err(FlowError::KeysNotHeld(self.told.clone()));
        }
        self.keep(Some(entry.seq))?;

        session.append_identity(&IdentityAppend {
            entry: &entry,
            key_wraps: &[],
            abandoned_keys: &by_space(&lost),
        })?;

        Ok(())
    }

    /// `revoke_device` after the head, with a cutoff for every space at the
    /// heads this device has verified.
    fn sign<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        identity: &IdentityChain,
        member: Member,
        keys: &DeviceKeys,
    ) -> Result<IdentityEntry, FlowError> {
        let cutoffs = replica
            .space_ids()
            .filter_map(|space_id| {
                replica.space(&space_id).map(|(chain, feed)| {
                    let (chain, feed) = (chain.head(), feed.head());
                    SpaceCutoff {
                        space_id,
                        last_space_seq: chain.seq,
                        last_space_head: chain.hash,
                        last_feed_seq: feed.seq,
                        last_feed_head: feed.hash,
                    }
                })
            })
            .collect();
        let signer = Signer::Device {
            device_id: member.device_id,
        };
        let op = IdentityOp::RevokeDevice {
            device_id: self.record.target,
            wipe: self.record.wipe,
            cutoffs,
        };

        identity_entry(&member.account_id, identity.head(), signer, op, |input| {
            keys.sign(input)
        })
    }

    fn gives_up(&self, key: &LostKey) -> bool {
        self.record
            .given_up
            .iter()
            .any(|given| given.space_id == key.space_id && given.key_id == key.key_id)
    }

    /// Saves what may be stored: the entry about to be sent, or none.
    fn keep(&mut self, sent: Option<u64>) -> Result<(), FlowError> {
        self.record.sent = sent;
        self.host.update(|saved| match &mut saved.revocation {
            Some(held) if held.target == self.record.target => {
                *held = self.record.clone();
                Ok(())
            }
            _ => Err(FlowError::InProgress),
        })
    }

    /// The end, once the verified chain revokes the target.
    fn settle<S: CopyStore>(&self, replica: &Replica<S>) -> Result<Option<Revoked>, FlowError> {
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let target = self.record.target;
        let Some(revocation) = identity.revocation(&target) else {
            return Ok(None);
        };
        let seq = revocation.seq;
        self.host.update(|saved| {
            saved.revocation.take_if(|held| held.target == target);
            saved.rotation.get_or_insert_default().account(seq);
            Ok(())
        })?;

        Ok(Some(Revoked {
            device_id: target,
            wipe: revocation.wipe,
            left: left_by(identity, target),
        }))
    }

    /// Gives up the keys of the last [`FlowError::KeysNotHeld`].
    pub fn give_up(&mut self) {
        self.record.given_up.append(&mut self.told);
    }

    /// Forgets the revocation, if it cannot happen any more without a new run:
    /// nothing that was sent may still be stored, or `replica` is past its
    /// place. `false` if it stays saved.
    pub fn close<S: CopyStore>(self, replica: &Replica<S>) -> Result<bool, FlowError> {
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let dead = identity.revocation(&self.record.target).is_none()
            && self
                .record
                .sent
                .is_none_or(|seq| identity.head().seq >= seq);
        if dead {
            self.host.update(|saved| {
                saved
                    .revocation
                    .take_if(|held| held.target == self.record.target);
                Ok(())
            })?;
        }

        Ok(dead)
    }
}

fn names(listed: &[SpaceKeys], key: &LostKey) -> bool {
    listed
        .iter()
        .any(|space| space.space_id == key.space_id && space.key_ids.contains(&key.key_id))
}

fn left_by(identity: &IdentityChain, target: DeviceId) -> Left {
    let by_target = Some(Signer::Device { device_id: target });

    Left {
        added: identity
            .active_devices()
            .filter(|device| identity.added_by(&device.device_id) == by_target)
            .map(|device| device.device_id)
            .collect(),
        set_words: identity.recovery_set_by() == by_target,
    }
}

opaque_debug!(Asking, Revoking);
