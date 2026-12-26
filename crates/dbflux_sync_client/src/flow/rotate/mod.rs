//! The records and audit keys of a space are replaced (README "Rotation").
//!
//! [`start`] saves which spaces are due and gives [`Rotating`], which introduces
//! the new keys of every space with their wraps to every active device and to
//! recovery, seals every record again under the new records key, byte for byte,
//! and only then retires the old keys. The record-ids key stays. A space whose
//! chain takes no new key stops the run only after all the rest is done.
//!
//! Only public data is saved, and no counter: what is old is read in the
//! verified chains and feeds, so [`resumed`] goes on after a restart. A change
//! of the words whose old ones may have been seen leaves the same saved state.
//! A key is old when its writer knew less of the identity chain than those
//! words or the newest revocation, or, for a rotation that was asked for, when
//! it was in the space chain at that time. Other devices may write, rotate or
//! revoke meanwhile: each step follows a pull.
//!
//! A run ends only if no head moved after the pull it planned from. A record is
//! sealed again only from the version the verified feed knows, so a newer one is
//! never overwritten. A key is retired only when this device holds
//! it and no current record is under it but ones that were given and do not
//! open. What cannot be done is in [`Rotated`] and stays saved until
//! [`Rotating::close`].

mod plan;
mod write;

pub(super) use write::all_heads;

use std::collections::BTreeMap;

use dbflux_sync_protocol::{KeyId, KeyPurpose, RecordId, SpaceId};
use dbflux_sync_verify::SpaceChain;
use serde::{Deserialize, Serialize};

use self::{
    plan::{Plan, Seen, Step, plan},
    write::{Writer, Wrote},
};
use super::{
    FlowError, Host, Member, pull,
    wrap::{held_keys, wrap_missing},
};
use crate::{
    copy::CopyStore,
    error::{ApiError, Refusal, ServerFault},
    replica::Replica,
    session::Session,
};

/// How often in a row a write is built again after the server refused it, how
/// many keys one run introduces at most for one space and purpose, and how
/// often it plans again because a head moved while it was ending.
const ROUNDS: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Space(SpaceId),
    /// Every space the account has now.
    Account,
}

/// Records of the spaces that are due.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Progress {
    /// Under the new records key.
    pub done: u64,
    /// Still under an old one.
    pub left: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordAt {
    pub space_id: SpaceId,
    pub record_id: RecordId,
}

/// Why an old key was not retired.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Kept {
    /// This device does not hold it, or not the record-ids key that opening its
    /// records takes.
    NotHeld,
    /// Records are still under it, which the server did not give.
    Records,
    /// The server says that records are under it: those that do not open, or
    /// ones it did not show.
    InUse { records_left: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeptKey {
    pub space_id: SpaceId,
    pub key_id: KeyId,
    pub why: Kept,
}

/// What a run could not do. All empty: every due key was replaced.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rotated {
    /// Records that this device cannot open. They were not sealed again, and
    /// stay unusable once their key is retired. Also the current ones under a
    /// key that is retired already.
    pub unopened: Vec<RecordAt>,
    /// Records whose current envelope the server did not give as the feed has
    /// it.
    pub withheld: Vec<RecordAt>,
    /// Old keys that are not retired.
    pub kept: Vec<KeptKey>,
}

/// The saved state of a rotation: which keys are old.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RotationRecord {
    /// In every space, a key whose writer knew the identity chain only below
    /// this seq is old. 0: no such rotation.
    identity_seq: u64,
    /// Spaces asked for, each with the head of its chain at that time: a key
    /// introduced by then is old.
    spaces: BTreeMap<SpaceId, u64>,
    /// What the last run that ended could not do.
    left: Option<Rotated>,
}

impl RotationRecord {
    /// Every space is due for keys that are newer than `identity_seq`.
    pub(crate) fn account(&mut self, identity_seq: u64) {
        self.identity_seq = self.identity_seq.max(identity_seq);
        self.left = None;
    }

    pub(crate) fn space(&mut self, space_id: SpaceId, space_seq: u64) {
        let held = self.spaces.entry(space_id).or_default();
        *held = (*held).max(space_seq);
        self.left = None;
    }

    /// Whether this rotation is still to replace the records key `key_id` of a
    /// space, with what is known of revocations up to `revoked_at`.
    pub(crate) fn replaces(
        &self,
        space_id: SpaceId,
        chain: &SpaceChain,
        key_id: KeyId,
        revoked_at: u64,
    ) -> bool {
        let since = self.spaces.get(&space_id).copied();
        let floor = self.identity_seq.max(revoked_at);

        (self.identity_seq != 0 || since.is_some())
            && !plan::fresh(chain, key_id, KeyPurpose::Records, floor, since)
    }

    fn asks_the_same(&self, other: &Self) -> bool {
        self.identity_seq == other.identity_seq && self.spaces == other.spaces
    }
}

/// A rotation that is due or under way.
pub struct Rotating {
    host: Host,
    member: Member,
    /// The saved state with what the last run could not do, as this value saw
    /// it. `None` if it saw none.
    ended: Option<RotationRecord>,
}

/// Saves that the keys of `scope` are to be replaced, over what was due before.
pub fn start<S: CopyStore>(
    host: Host,
    scope: Scope,
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<Rotating, FlowError> {
    let member = host.saved()?.staying()?;
    Host::require_own(member, replica, session)?;
    pull(replica, session)?;
    let spaces: Vec<SpaceId> = match scope {
        Scope::Space(space_id) => vec![space_id],
        Scope::Account => replica.space_ids().collect(),
    };
    let mut heads = Vec::new();
    for space_id in spaces {
        let (chain, _) = replica.space(&space_id).ok_or(FlowError::NotMember)?;
        heads.push((space_id, chain.head().seq));
    }
    host.update_member(member, |saved| {
        let record = saved.rotation.get_or_insert_default();
        for (space_id, space_seq) in heads {
            record.space(space_id, space_seq);
        }
        Ok(())
    })?;

    Ok(Rotating {
        host,
        member,
        ended: None,
    })
}

/// The rotation that is saved, if there is one. Call it at start, and after a
/// change of the words was closed.
pub fn resumed(host: Host) -> Result<Option<Rotating>, FlowError> {
    let saved = host.saved()?;
    if saved.member.is_none() {
        return Ok(None);
    }
    let member = saved.staying()?;

    Ok(saved.rotation.map(|record| Rotating {
        host,
        member,
        ended: record.left.is_some().then_some(record),
    }))
}

impl Rotating {
    /// What the last run that ended could not do, if one did.
    pub fn left(&self) -> Option<&Rotated> {
        self.ended.as_ref()?.left.as_ref()
    }

    /// Goes on until nothing is left that can be done, as its last pull read
    /// it. `on_progress` is told after each pull. After an error, run it again:
    /// [`ApiError::Wait`] says when. A push that does not arrive is followed by
    /// smaller ones, unless it was small.
    pub fn run<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        mut on_progress: impl FnMut(Progress),
    ) -> Result<Rotated, FlowError> {
        let member = self.member;
        self.host.saved_for(member)?;
        Host::require_own(member, replica, session)?;
        let keys = self.host.member_keys(member)?;
        let mut seen = Seen::default();
        let mut wrote: Option<Wrote> = None;
        let mut refused = 0;
        let mut moved = 0;

        loop {
            pull(replica, session)?;
            // A write the server took and does not show would be made for ever.
            if wrote.take().is_some_and(|wrote| !wrote.shows(replica)) {
                return Err(ApiError::Server(ServerFault::Unexpected).into());
            }
            let Some(record) = self.host.saved_for(member)?.rotation else {
                return Ok(Rotated::default());
            };
            let held = held_keys(replica, session, member.device_id, &keys)?;
            let Plan {
                step,
                progress,
                left,
            } = plan(replica, &record, &held, &seen)?;
            on_progress(progress);
            let Some(step) = step else {
                // All that a space with no place for a new key still takes is
                // done.
                if !seen.full.is_empty() {
                    return Err(ApiError::Refused(Refusal::SpaceFull).into());
                }
                let planned = all_heads(replica);
                wrap_missing(&self.host, replica, session)?;
                // The plan is of what was read before the last wraps.
                if all_heads(replica) != planned {
                    moved += 1;
                    if moved > ROUNDS {
                        return Err(FlowError::StillChanging);
                    }
                } else if self.finish(&record, &left)? {
                    return Ok(left);
                }
                continue;
            };
            let introducing = match step {
                Step::Introduce(space_id, _) => Some(space_id),
                _ => None,
            };
            let writer = Writer {
                member,
                keys: &keys,
                held: &held,
                revoking: self
                    .host
                    .saved_for(member)?
                    .revocation
                    .map(|held| held.target),
            };
            match writer.take(step, replica, session, &mut seen) {
                Ok(written) => {
                    wrote = written;
                    refused = 0;
                }
                Err(FlowError::Api(ApiError::Refused(Refusal::SpaceFull)))
                    if introducing.is_some() =>
                {
                    seen.full.extend(introducing);
                }
                // The next round sees what another device did.
                Err(FlowError::Api(
                    error @ (ApiError::PullFirst { .. }
                    | ApiError::Refused(Refusal::Rejected | Refusal::RecoveryKeysMissing(_))),
                )) => {
                    refused += 1;
                    if refused > ROUNDS {
                        return Err(error.into());
                    }
                }
                // A revocation says why, and the pull verifies it.
                Err(FlowError::Api(error @ ApiError::Refused(Refusal::NotAllowed))) => {
                    pull(replica, session)?;
                    return Err(error.into());
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Ends the rotation, or keeps it with what it could not do. `false` if
    /// more became due meanwhile.
    fn finish(&mut self, done: &RotationRecord, left: &Rotated) -> Result<bool, FlowError> {
        let mut same = true;
        let ended = RotationRecord {
            left: Some(left.clone()),
            ..done.clone()
        };
        self.host.update_member(self.member, |saved| {
            match &mut saved.rotation {
                Some(held) if !held.asks_the_same(done) => same = false,
                Some(_) if *left == Rotated::default() => saved.rotation = None,
                Some(held) => *held = ended.clone(),
                None => {}
            }
            Ok(())
        })?;
        self.ended = Some(ended);

        Ok(same)
    }

    /// Forgets what a run could not do, as this value saw it: the old keys
    /// stay. A rotation that no run ended is not forgotten, nor what a later run
    /// saved. `false` if a rotation is still saved.
    pub fn close(self) -> Result<bool, FlowError> {
        let mut stays = false;
        self.host.update_member(self.member, |saved| {
            saved
                .rotation
                .take_if(|held| Some(&*held) == self.ended.as_ref());
            stays = saved.rotation.is_some();
            Ok(())
        })?;

        Ok(!stays)
    }
}

opaque_debug!(Rotating);
