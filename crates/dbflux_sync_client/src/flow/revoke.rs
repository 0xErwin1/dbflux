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
//! account is wrapped to the target while its revocation is saved. The keys it
//! does not hold are listed in [`Revoked::unopened`].
//!
//! The revocation is done when the verified chain has it, whoever signed it,
//! and no answer of a server says so. One save then forgets it and makes a
//! rotation of every space due: see [`rotate`](super::rotate). The devices that
//! descend from the target stay, each to be revoked by a decision of its own,
//! and if it or one of them set the words in force the person is told to change
//! them: see [`Left`], which [`left_by`] gives again at any time.
//!
//! A server can store an entry whose answer never arrived, so a revocation that
//! was sent and not refused is forgotten only once the chain is past its place.
//! A refused one can be cancelled. While the decision is saved, this device
//! passes the target no key, so a cancel passes it the ones it missed: see
//! [`Revoking::close`].
//!
//! A run is bounded. If others wrote while it ran, it ends in
//! [`FlowError::StillChanging`] and is run again: a target that writes is held
//! by the server once late writes or missing recovery keys are the only fault of
//! an entry, and stops at the quota of its day at the latest. A refusal with
//! nothing moving is given as it is.
//!
//! One value of a revocation lives at a time in a process.

use std::collections::BTreeMap;

use dbflux_sync_crypto::DeviceKeys;
use dbflux_sync_protocol::{
    DeviceId, Head, IdentityEntry, IdentityOp, Signer, SpaceCutoff, SpaceId,
};
use dbflux_sync_verify::IdentityChain;
use serde::{Deserialize, Serialize};

use super::{
    FlowError, Host, LostKey, Member, Notice, Running, Saved,
    build::identity_entry,
    change::by_space,
    pull,
    rotate::all_heads,
    wrap::{held_keys, wrap_before_revoking, wrap_held_back},
};
use crate::{
    client::IdentityAppend,
    copy::CopyStore,
    error::{ApiError, Refusal, ServerFault, SpaceKeys},
    replica::{Pulled, Replica},
    session::Session,
};

/// How often the entry is sent in one run: a target that keeps writing is held
/// after the first refusal, and each change of which keys are named takes up to
/// two more.
const SENDS: usize = 5;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RevocationRecord {
    pub(crate) target: DeviceId,
    wipe: bool,
    /// Keys the person decided to give up.
    given_up: Vec<LostKey>,
    /// The seq of an entry that was sent and may still be stored.
    pub(crate) sent: Option<u64>,
    /// Devices to revoke after the target, one at a time.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) then: Vec<DeviceId>,
    /// The devices of the account when the person was asked, and those told as
    /// added since.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    known: Vec<DeviceId>,
}

impl RevocationRecord {
    fn new(target: DeviceId, wipe: bool, then: Vec<DeviceId>, known: Vec<DeviceId>) -> Self {
        Self {
            target,
            wipe,
            given_up: Vec::new(),
            sent: None,
            then,
            known,
        }
    }
}

/// What a device leaves behind that revoking it does not undo.
///
/// The chain says who added whom, not who holds a device. To tell the person
/// fairly: a device here may be their own, added by a device that was stolen
/// later or added one of their own, also this one. So each is shown to be
/// recognised, never as hostile. A device that the 24 words added descends from
/// no device and is not here: if `set_words`, whoever knows the words may have
/// added one, so the whole list is to be looked at.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Left {
    /// Active devices that descend from it: it added them, or a device that
    /// does, whether that one is still active or not.
    pub added: Vec<DeviceId>,
    /// It, or a device that descends from it, set the words in force: a person
    /// who did not make that change has to change them.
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
    /// Active devices the target added after the person was asked, so that the
    /// question did not show them.
    pub added_since: Vec<DeviceId>,
    /// Keys that are not retired and this device cannot open. Also saved as a
    /// [`Notice::KeysNotOpened`].
    pub unopened: Vec<LostKey>,
}

/// The device to revoke, before the person decides. Dropping this changes
/// nothing.
pub struct Asking {
    host: Host,
    member: Member,
    target: DeviceId,
    left: Left,
    /// The devices that are active, as the question was made.
    active: Vec<DeviceId>,
}

impl Asking {
    pub fn left(&self) -> &Left {
        &self.left
    }

    /// The person decided. An approval of this device that is still saved is
    /// over.
    pub fn revoke(self, wipe: bool) -> Result<Revoking, FlowError> {
        self.revoke_then(wipe, Vec::new())
    }

    /// As [`Asking::revoke`], and `then` are revoked after the target, one at a
    /// time and with the same `wipe`. What is not an active device of the
    /// account is dropped from `then`.
    pub fn revoke_then(self, wipe: bool, then: Vec<DeviceId>) -> Result<Revoking, FlowError> {
        let mut next = Vec::new();
        for device in then {
            if device != self.target
                && device != self.member.device_id
                && self.active.contains(&device)
                && !next.contains(&device)
            {
                next.push(device);
            }
        }
        let running =
            Running::claim_revocation(self.member.device_id).ok_or(FlowError::RevocationPending)?;
        let record = RevocationRecord::new(self.target, wipe, next, self.active);
        self.host.update_member(self.member, |saved| {
            if saved.revocation.is_some() {
                return Err(FlowError::RevocationPending);
            }
            saved.end_approval(|approval| {
                let device = approval.device.device_id;
                device == record.target || record.then.contains(&device)
            });
            saved.revocation = Some(record.clone());
            Ok(())
        })?;

        Ok(Revoking {
            host: self.host,
            member: self.member,
            record,
            told: Vec::new(),
            running: Some(running),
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
    let member = saved.staying()?;
    Host::require_own(member, replica, session)?;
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
    let active = identity
        .active_devices()
        .map(|device| device.device_id)
        .collect();

    Ok(Asking {
        host,
        member,
        target,
        left,
        active,
    })
}

/// What [`resumed`] finds.
#[derive(Debug)]
pub enum Pending {
    /// No revocation is saved.
    Nothing,
    /// A revocation of this process is at work: go on with that value.
    Running,
    Revocation(Box<Revoking>),
}

/// The revocation that is saved, if there is one. Call it at start.
pub fn resumed(host: Host) -> Result<Pending, FlowError> {
    let saved = host.saved()?;
    if saved.member.is_none() {
        return Ok(Pending::Nothing);
    }
    let member = saved.staying()?;
    let Some(running) = Running::claim_revocation(member.device_id) else {
        return Ok(Pending::Running);
    };
    // Read after the claim: the value that held it may have just gone on.
    let Some(record) = host.saved_for(member)?.revocation else {
        return Ok(Pending::Nothing);
    };

    Ok(Pending::Revocation(Box::new(Revoking {
        host,
        member,
        record,
        told: Vec::new(),
        running: Some(running),
    })))
}

/// A revocation the person asked for.
pub struct Revoking {
    host: Host,
    member: Member,
    record: RevocationRecord,
    /// The keys last reported and not given up.
    told: Vec<LostKey>,
    /// Given back once the chain has the revocation.
    running: Option<Running>,
}

/// Which keys the next entry names as given up.
struct Naming {
    /// Those the server last said recovery would lose.
    missing: Vec<SpaceKeys>,
    /// Also those the person gave up, until the server refuses such an entry: a
    /// key may have got a wrap meanwhile.
    given_up: bool,
}

impl Revoking {
    pub fn target(&self) -> DeviceId {
        self.record.target
    }

    pub fn wipe(&self) -> bool {
        self.record.wipe
    }

    /// Goes on until the verified chain has the revocation. After an error, run
    /// it again. A value that ended gives [`FlowError::AlreadyRevoked`]. While
    /// the person is asked about [`FlowError::KeysNotHeld`], running it again
    /// every 20 seconds keeps the server holding the writes of the target.
    pub fn run<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<Revoked, FlowError> {
        self.host.saved_for(self.member)?;
        Host::require_own(self.member, replica, session)?;
        // Its end again would bring back what was shown and closed since.
        if self.running.is_none() {
            return Err(FlowError::AlreadyRevoked);
        }
        let keys = self.host.member_keys(self.member)?;
        let mut naming = Naming {
            missing: Vec::new(),
            given_up: true,
        };
        let mut refused = ApiError::Server(ServerFault::Unexpected);
        let mut taken = false;
        let mut read = None;
        let mut moved = false;

        for send in 0..=SENDS {
            let revoked = matches!(replica.pull(session)?, Pulled::Revoked(_));
            if revoked {
                return Err(FlowError::Revoked);
            }
            let heads = all_heads(replica);
            moved |= read.as_ref().is_some_and(|before| *before != heads);
            read = Some(heads);
            if let Some(done) = self.settle(&keys, replica, session)? {
                return Ok(done);
            }
            // A write the server took and does not show.
            if taken {
                return Err(ApiError::Server(ServerFault::Unexpected).into());
            }
            let saved = self.host.saved_for(self.member)?.revocation;
            if saved.map(|held| held.target) != Some(self.record.target) {
                return Err(FlowError::InProgress);
            }
            if send == SENDS {
                break;
            }
            match self.send(&keys, &mut naming, replica, session) {
                Ok(()) => taken = true,
                // A revocation of this device says why, and the pull verifies it.
                Err(FlowError::Api(error @ ApiError::Refused(Refusal::NotAllowed))) => {
                    pull(replica, session)?;
                    return Err(error.into());
                }
                // The next round sees what another device did.
                Err(FlowError::Api(
                    error @ (ApiError::PullFirst { .. }
                    | ApiError::Refused(Refusal::Rejected | Refusal::RecoveryKeysMissing(_))),
                )) => refused = error,
                Err(error) => return Err(error),
            }
        }

        // Giving up on the revocation is no remedy while others still act.
        if moved {
            Err(FlowError::StillChanging)
        } else {
            Err(refused.into())
        }
    }

    /// The wraps that recovery and the others need, then the entry. Only keys
    /// the person gave up, or the server said recovery would lose, are named as
    /// abandoned.
    fn send<S: CopyStore>(
        &mut self,
        keys: &DeviceKeys,
        naming: &mut Naming,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<(), FlowError> {
        let target = self.record.target;
        let wrapped_at: BTreeMap<SpaceId, Head> = replica
            .space_ids()
            .filter_map(|space_id| {
                let (chain, _) = replica.space(&space_id)?;
                Some((space_id, chain.head()))
            })
            .collect();
        let held = wrap_before_revoking(self.member, keys, target, replica, session)?;
        // The feeds are cut at what is read now, with nothing between the pull
        // and the entry: the target can hardly write in between.
        pull(replica, session)?;
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        if identity.revocation(&target).is_some() {
            return Ok(());
        }
        // The keys of a space that appeared since were not wrapped.
        if replica
            .space_ids()
            .any(|space_id| !wrapped_at.contains_key(&space_id))
        {
            return Err(FlowError::StillChanging);
        }
        let entry = self.sign(replica, identity, keys, &wrapped_at)?;
        identity.clone().extend(&entry)?;
        // Keys this device cannot open may have a wrap to recovery from another
        // device, which only the server knows: it names those that have none.
        let lost: Vec<LostKey> = held
            .lost
            .into_iter()
            .filter(|key| names(&naming.missing, key) || (naming.given_up && self.gives_up(key)))
            .collect();
        self.told = lost
            .iter()
            .filter(|key| !self.gives_up(key))
            .copied()
            .collect();
        if !self.told.is_empty() {
            return Err(FlowError::KeysNotHeld(self.told.clone()));
        }
        // An earlier entry that got no answer stays what may still be stored.
        let unanswered = self.record.sent;
        self.keep(Some(entry.seq))?;

        let appended = session.append_identity(&IdentityAppend {
            entry: &entry,
            key_wraps: &[],
            abandoned_keys: &by_space(&lost),
        });
        match &appended {
            Err(ApiError::Refused(Refusal::RecoveryKeysMissing(listed))) => {
                naming.missing.clone_from(listed);
            }
            Err(ApiError::Refused(Refusal::Rejected)) => {
                naming.missing.clear();
                naming.given_up = false;
            }
            Err(ApiError::PullFirst { .. }) => naming.missing.clear(),
            _ => {}
        }
        if matches!(
            appended,
            Err(ApiError::Refused(_) | ApiError::PullFirst { .. })
        ) {
            self.keep(unanswered)?;
        }

        Ok(appended?)
    }

    /// `revoke_device` after the head, with a cutoff for every space: its feed at
    /// the head this device has verified, and its chain where it was when the
    /// keys were wrapped. A key the target introduced since has no wrap of this
    /// device, so it is a late write, for which the server holds the target.
    fn sign<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        identity: &IdentityChain,
        keys: &DeviceKeys,
        wrapped_at: &BTreeMap<SpaceId, Head>,
    ) -> Result<IdentityEntry, FlowError> {
        let member = self.member;
        let cutoffs = wrapped_at
            .iter()
            .filter_map(|(space_id, chain)| {
                let (_, feed) = replica.space(space_id)?;
                let feed = feed.head();
                Some(SpaceCutoff {
                    space_id: *space_id,
                    last_space_seq: chain.seq,
                    last_space_head: chain.hash,
                    last_feed_seq: feed.seq,
                    last_feed_head: feed.hash,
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
        let record = RevocationRecord {
            sent,
            ..self.record.clone()
        };
        self.host
            .update_member(self.member, |saved| match &mut saved.revocation {
                Some(held) if held.target == record.target => {
                    *held = record.clone();
                    Ok(())
                }
                _ => Err(FlowError::InProgress),
            })?;
        // Only now: an entry whose save failed is not sent.
        self.record = record;

        Ok(())
    }

    /// The end, once the verified chain revokes the target.
    fn settle<S: CopyStore>(
        &mut self,
        keys: &DeviceKeys,
        replica: &Replica<S>,
        session: &mut Session,
    ) -> Result<Option<Revoked>, FlowError> {
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let target = self.record.target;
        let Some(revocation) = identity.revocation(&target) else {
            return Ok(None);
        };
        let seq = revocation.seq;
        let unopened = held_keys(replica, session, self.member.device_id, keys)?.lost;
        let left = left_by(identity, target);
        let added_since: Vec<DeviceId> = left
            .added
            .iter()
            .copied()
            .filter(|device| !self.record.known.contains(device))
            .collect();
        // Who set the words, not who was revoked: one change of them is told
        // once, however many devices of a decision it descends from.
        let setter = match identity.recovery_set_by() {
            Some(Signer::Device { device_id }) if left.set_words => Some(device_id),
            _ => None,
        };
        self.host.update_member(self.member, |saved| {
            // The next device of the decision is saved with the end of this one.
            if let Some(held) = saved.revocation.take_if(|held| held.target == target)
                && let Some((next, rest)) = held.then.split_first()
            {
                // The next one does not tell again what this one tells.
                let mut known = held.known;
                known.extend(&added_since);
                let record = RevocationRecord::new(*next, held.wipe, rest.to_vec(), known);
                saved.revocation = Some(record);
            }
            saved.rotation.get_or_insert_default().account(seq);
            // With this save, so that no cut loses who was added.
            for device_id in &added_since {
                saved.tell(Notice::AddedMeanwhile {
                    account_id: self.member.account_id,
                    device_id: *device_id,
                });
            }
            // Also when the question did not say so: the words may have been
            // set since, and a cut leaves no question to look back at.
            if let Some(device_id) = setter {
                saved.tell(Notice::WordsSetByRevoked {
                    account_id: self.member.account_id,
                    device_id,
                });
            }
            if !unopened.is_empty() {
                saved.tell(Notice::KeysNotOpened {
                    account_id: self.member.account_id,
                    keys: unopened.clone(),
                });
            }
            Ok(())
        })?;
        self.running = None;

        Ok(Some(Revoked {
            device_id: target,
            wipe: revocation.wipe,
            left,
            added_since,
            unopened,
        }))
    }

    /// Gives up the keys of the last [`FlowError::KeysNotHeld`].
    pub fn give_up(&mut self) {
        self.record.given_up.append(&mut self.told);
    }

    /// Cancels the revocation, if it cannot happen any more without a new run:
    /// nothing that was sent may still be stored, or the chain is past its
    /// place. The devices that were to follow it are dropped in either case. `false` if it stays saved, also when another device revoked the
    /// target meanwhile: [`Revoking::run`] then ends it.
    ///
    /// The target stays a device of the account, so it is first given the keys
    /// that were kept from it while the decision was saved. The decision is
    /// forgotten last: after an error it is still saved, and this is done again.
    pub fn close<S: CopyStore>(
        self,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<bool, FlowError> {
        let saved = self.host.saved_for(self.member)?;
        Host::require_own(self.member, replica, session)?;
        let target = self.record.target;
        // What is saved says what was sent, not what this value remembers.
        let Some(held) = saved.revocation.filter(|held| held.target == target) else {
            return Ok(true);
        };
        pull(replica, session)?;
        if !cancellable(replica, target)?(held.sent) {
            if !held.then.is_empty() {
                self.host.update_member(self.member, |saved| {
                    drop_next(saved, target);
                    Ok(())
                })?;
            }
            return Ok(false);
        }
        let keys = self.host.member_keys(self.member)?;
        wrap_held_back(self.member, &keys, target, replica, session)?;
        // Another device may have revoked the target meanwhile: no cancel then.
        pull(replica, session)?;
        let over = cancellable(replica, target)?;

        let mut stays = false;
        self.host.update_member(self.member, |saved| {
            saved
                .revocation
                .take_if(|held| held.target == target && over(held.sent));
            stays = drop_next(saved, target);
            Ok(())
        })?;

        Ok(!stays)
    }
}

/// Drops the devices that were to be revoked after `target`, which did not
/// begin. `true` if its revocation is saved.
fn drop_next(saved: &mut Saved, target: DeviceId) -> bool {
    let held = saved
        .revocation
        .as_mut()
        .filter(|held| held.target == target);

    held.map(|held| held.then.clear()).is_some()
}

/// By the chain of `replica`: whether it does not revoke `target` and, for an
/// entry sent at that seq, is past its place.
fn cancellable<S: CopyStore>(
    replica: &Replica<S>,
    target: DeviceId,
) -> Result<impl Fn(Option<u64>) -> bool + use<S>, FlowError> {
    let identity = replica.identity().ok_or(FlowError::NotMember)?;
    let in_chain = identity.revocation(&target).is_some();
    let head = identity.head().seq;

    Ok(move |sent: Option<u64>| !in_chain && sent.is_none_or(|seq| head >= seq))
}

fn names(listed: &[SpaceKeys], key: &LostKey) -> bool {
    listed
        .iter()
        .any(|space| space.space_id == key.space_id && space.key_ids.contains(&key.key_id))
}

/// What `target` left, by the verified chain. It can be asked at any time, also
/// when the result of a revocation was lost to a crash.
pub fn left_by(identity: &IdentityChain, target: DeviceId) -> Left {
    let setter = match identity.recovery_set_by() {
        Some(Signer::Device { device_id }) => Some(device_id),
        _ => None,
    };

    Left {
        added: identity
            .active_devices()
            .map(|device| device.device_id)
            .filter(|device| descends(identity, *device, target))
            .collect(),
        set_words: setter
            .is_some_and(|setter| setter == target || descends(identity, setter, target)),
    }
}

/// Whether the additions that led to `device` pass through `ancestor`.
fn descends(identity: &IdentityChain, mut device: DeviceId, ancestor: DeviceId) -> bool {
    while let Some(Signer::Device { device_id: adder }) = identity.added_by(&device) {
        // The first device added itself.
        if adder == device {
            break;
        }
        if adder == ancestor {
            return true;
        }
        device = adder;
    }

    false
}

opaque_debug!(Asking, Revoking);
