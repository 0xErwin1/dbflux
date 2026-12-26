//! The 24 words are replaced, which takes the present ones (README "Changing
//! the phrase").
//!
//! [`start`] takes the present words. It gives [`ShowWords`] for the new ones,
//! then [`CheckWords`](super::words::CheckWords), then [`Changing`], which signs
//! the change and sends it with the wraps of every key to the new words. A key
//! this device cannot open would be lost to the new words: [`LoseKeys`] tells
//! the person first, and only the person gives it up.
//!
//! The words are kept in memory only. What is saved is the signed entry, before
//! it is sent: a server can store it later than it says. Which words are in
//! force is read in the verified identity chain and nowhere else, so
//! [`Changing::both_must_be_kept`] holds until the chain settles it, also after
//! a restart, when [`resumed`] gives the change again. The table of cuts is in
//! [`flow`](super).
//!
//! Keys are to be rotated once words that the person said may have been seen
//! were replaced: by the change itself, whose entry is then in the chain, also
//! if later words took its place, or by another one. An outcome that asks for a
//! rotation is saved as one by the save of [`Changing::close`] that forgets the
//! change: see [`rotate`](super::rotate). So it is for a change that was closed
//! before its outcome and is found so by a later [`start`], and, with nothing
//! signed yet, by a [`Changing::run`] that gives [`FlowError::WordsChanged`].
//!
//! Another entry at the place of the saved one means that it can never be
//! stored. While the words are in memory it is signed again after that entry;
//! otherwise the present words stay, as [`Words::Old`] says.
//!
//! A change that is closed before its outcome can still be stored. Its entry is
//! kept until the chain is past its place, and meanwhile
//! [`Changing::earlier_words_may_work`] holds for the changes that follow.
//!
//! One value of a change lives at a time in a process, so that none says that
//! the old words stay while another one signs again.

use dbflux_sync_crypto::{DeviceKeys, RecoveryKeys, RecoveryPhrase, WrapRecipient};
use dbflux_sync_protocol::{
    Hash, IdentityEntry, IdentityOp, PublicKey, Signer, UnacceptedIdentityEntry, UnacceptedOp,
};
use dbflux_sync_verify::IdentityChain;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
    FlowError, Host, LostKey, Member, Running,
    build::{Wrapper, author, now_ms},
    create::check_recovery_wraps,
    keys::Wraps,
    pull,
    words::{NewWords, ShowWords},
    wrap::{Held, held_keys},
};
use crate::{
    client::{IdentityAppend, SpaceWraps},
    copy::CopyStore,
    error::{ApiError, Refusal, ServerFault, SpaceKeys},
    replica::{Pulled, Replica},
    session::Session,
};

/// How often the entry is sent when another device wrote in between.
const ROUNDS: usize = 3;

/// What the change was asked for with, apart from the words.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    present_sign: PublicKey,
    present_kem: PublicKey,
    old_may_be_seen: bool,
    /// Keys the person decided to give up.
    given_up: Vec<LostKey>,
}

impl Plan {
    fn gives_up(&self, key: &LostKey) -> bool {
        self.given_up
            .iter()
            .any(|given| given.space_id == key.space_id && given.key_id == key.key_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChangeRecord {
    plan: Plan,
    /// The signed `set_recovery`, kept before it is sent.
    entry: IdentityEntry,
}

impl ChangeRecord {
    /// Whether the chain can still take the entry, now or later.
    pub(crate) fn may_be_stored(&self, identity: &IdentityChain) -> bool {
        identity.head().seq < self.entry.seq
    }
}

/// Whether the words that `entry` sets are the ones in force.
fn sets_words_in_force(entry: &IdentityEntry, identity: &IdentityChain) -> bool {
    matches!(&entry.op, IdentityOp::SetRecovery {
        recovery_sign_public,
        recovery_kem_public,
        ..
    } if identity.has_recovery_keys(recovery_sign_public, recovery_kem_public))
}

/// Whether the chain holds this entry itself, in force or not.
pub(super) fn in_chain(entry: &IdentityEntry, identity: &IdentityChain) -> bool {
    entry.hash_input(&identity.account_id()).is_ok_and(|input| {
        identity.hash_at(entry.seq) == Some(Hash::new(Sha256::digest(input).into()))
    })
}

/// A change with what it signed, if it did.
type Signed<'a> = (&'a Plan, Option<&'a IdentityEntry>);

/// The seq of the identity chain that a key must know, to be safe from the words
/// that the person said may have been seen. `None` while they are in force.
fn rotation_floor(changes: &[Signed<'_>], identity: &IdentityChain) -> Option<u64> {
    changes
        .iter()
        .filter(|(plan, _)| plan.old_may_be_seen)
        .filter(|(plan, _)| !identity.has_recovery_keys(&plan.present_sign, &plan.present_kem))
        .map(|(plan, _)| {
            // What took their place is the one of these, signed while they were
            // in force, that the chain holds. Else it was at the head at latest.
            changes
                .iter()
                .filter(|(other, _)| other.present_sign == plan.present_sign)
                .find_map(|(_, entry)| entry.filter(|entry| in_chain(entry, identity)))
                .map_or(identity.head().seq, |entry| entry.seq)
        })
        .max()
}

fn signed(records: &[ChangeRecord]) -> impl Iterator<Item = Signed<'_>> {
    records
        .iter()
        .map(|record| (&record.plan, Some(&record.entry)))
}

struct Phrases {
    present: RecoveryKeys,
    new: RecoveryPhrase,
}

/// Where a change starts with the present words.
#[derive(Debug)]
pub enum Start {
    Ready(ShowWords<Changing>),
    /// The person is told before anything is made with the new words.
    KeysNotHeld(LoseKeys),
    /// A change of this process is at work: go on with that value.
    Running,
}

/// What [`resumed`] finds.
#[derive(Debug)]
pub enum Pending {
    /// No change is saved.
    Nothing,
    /// A change of this process is at work: go on with that value.
    Running,
    Change(Box<Changing>),
}

/// This device cannot open every key. Dropping this changes nothing.
pub struct LoseKeys {
    changing: Changing,
}

impl LoseKeys {
    pub fn keys(&self) -> &[LostKey] {
        &self.changing.told
    }

    /// The person decided: what is under these keys may be lost to recovery.
    pub fn give_up(mut self) -> ShowWords<Changing> {
        self.changing.give_up();

        ShowWords::new(self.changing)
    }
}

/// Takes the present words and pulls. Nothing of the account changes. While an
/// approval or another change is saved, it does not start. Stopped changes that
/// the pulled chain is past are forgotten.
pub fn start<S: CopyStore>(
    host: Host,
    present_words: &str,
    old_may_be_seen: bool,
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<Start, FlowError> {
    let member = host.saved()?.staying()?;
    let Some(running) = Running::claim_change(member.device_id) else {
        return Ok(Start::Running);
    };
    Host::require_own(member, replica, session)?;
    // Read after the claim: the value that held it may have just gone on.
    let saved = host.saved()?;
    if saved.change.is_some() {
        return Err(FlowError::ChangePending);
    }
    if saved.approval.is_some() {
        return Err(FlowError::ApprovalPending);
    }
    let present = RecoveryPhrase::parse(present_words)?.recovery_keys()?;
    let keys = host.member_keys(member)?;
    pull(replica, session)?;
    let identity = replica.identity().ok_or(FlowError::NotMember)?;
    let plan = Plan {
        present_sign: present.sign_public(),
        present_kem: present.kem_public(),
        old_may_be_seen,
        given_up: Vec::new(),
    };
    if !identity.has_recovery_keys(&plan.present_sign, &plan.present_kem) {
        return Err(FlowError::WordsRefused);
    }
    let mut earlier = saved.stopped;
    let listed = earlier.len();
    earlier.retain(|change| change.may_be_stored(identity));
    if earlier.len() < listed {
        host.update_member(member, |saved| {
            let changes: Vec<_> = signed(&saved.stopped).collect();
            if let Some(seq) = rotation_floor(&changes, identity) {
                saved.rotation.get_or_insert_default().account(seq);
            }
            saved
                .stopped
                .retain(|change| change.may_be_stored(identity));
            Ok(())
        })?;
    }
    let told = held_keys(replica, session, member.device_id, &keys)?.lost;
    let changing = Changing {
        host,
        member,
        plan,
        phrases: Some(Phrases {
            present,
            new: RecoveryPhrase::generate()?,
        }),
        entry: None,
        stored: None,
        told,
        settled: None,
        rotation: None,
        may_work: !earlier.is_empty(),
        earlier,
        _running: running,
    };

    Ok(if changing.told.is_empty() {
        Start::Ready(ShowWords::new(changing))
    } else {
        Start::KeysNotHeld(LoseKeys { changing })
    })
}

/// The change that is saved, if there is one. Call it at start, after
/// [`resume`](super::resume) gave the member.
pub fn resumed(host: Host) -> Result<Pending, FlowError> {
    let saved = host.saved()?;
    if saved.member.is_none() {
        return Ok(Pending::Nothing);
    }
    let member = saved.staying()?;
    let Some(running) = Running::claim_change(member.device_id) else {
        return Ok(Pending::Running);
    };
    let saved = host.saved_for(member)?;
    let Some(record) = saved.change else {
        return Ok(Pending::Nothing);
    };

    Ok(Pending::Change(Box::new(Changing {
        host,
        member,
        plan: record.plan,
        phrases: None,
        entry: Some(record.entry.clone()),
        stored: Some(record.entry),
        told: Vec::new(),
        settled: None,
        rotation: None,
        may_work: !saved.stopped.is_empty(),
        earlier: saved.stopped,
        _running: running,
    })))
}

/// The words the verified chain has in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Words {
    /// Only the new words recover the account.
    New,
    /// The change was not made and cannot be any more: the new words are of no
    /// use.
    Old,
    /// Neither: another change was made. A person who did not make it can no
    /// longer recover the account.
    Neither,
    /// Only the new words of an earlier change, closed before its outcome,
    /// recover the account. They are not in memory: the person has them.
    Earlier,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Changed {
    pub words: Words,
    /// The keys of every space are to be rotated: words that the person said
    /// may have been seen are no longer in force.
    pub rotation_due: bool,
}

/// The new words were confirmed.
pub struct Changing {
    host: Host,
    member: Member,
    plan: Plan,
    /// `None` after a restart.
    phrases: Option<Phrases>,
    entry: Option<IdentityEntry>,
    /// The entry the store is known to hold.
    stored: Option<IdentityEntry>,
    /// The keys last reported and not given up.
    told: Vec<LostKey>,
    /// The head seq of the chain that gave the outcome.
    settled: Option<u64>,
    /// What [`rotation_floor`] gave with the outcome.
    rotation: Option<u64>,
    /// Changes closed before their outcome, as they were when this value was
    /// made.
    earlier: Vec<ChangeRecord>,
    /// Whether one of them may still be stored, or is in force.
    may_work: bool,
    _running: Running,
}

impl NewWords for Changing {
    fn phrase(&self) -> Option<&RecoveryPhrase> {
        self.phrases.as_ref().map(|phrases| &phrases.new)
    }
}

impl Changing {
    /// Signs the change, sends it and reads in the chain which words are in
    /// force. After an error, run it again: what was signed is sent again.
    pub fn run<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<Changed, FlowError> {
        let member = self.member;
        let saved = self.host.saved_for(member)?;
        Host::require_own(member, replica, session)?;
        if saved.approval.is_some() {
            return Err(FlowError::ApprovalPending);
        }
        let mut refused = ApiError::Server(ServerFault::Unexpected);

        for round in 0..=ROUNDS {
            let revoked = matches!(replica.pull(session)?, Pulled::Revoked(_));
            let identity = replica.identity().ok_or(FlowError::NotMember)?;
            self.may_work = self.earlier.iter().any(|change| {
                change.may_be_stored(identity) || sets_words_in_force(&change.entry, identity)
            });
            let mut changes: Vec<_> = signed(&self.earlier).collect();
            changes.push((&self.plan, self.entry.as_ref()));
            let floor = rotation_floor(&changes, identity);
            let words = match self.in_force(identity, revoked) {
                // Nothing was signed, so nothing is left to close.
                Err(FlowError::WordsChanged) => {
                    if let Some(seq) = floor {
                        self.host.update_member(member, |saved| {
                            saved.rotation.get_or_insert_default().account(seq);
                            Ok(())
                        })?;
                    }
                    return Err(FlowError::WordsChanged);
                }
                words => words?,
            };
            if let Some(words) = words {
                self.rotation = floor;
                self.settled = Some(identity.head().seq);
                self.phrases = None;
                return Ok(Changed {
                    words,
                    rotation_due: floor.is_some(),
                });
            }
            if revoked {
                return Err(FlowError::Revoked);
            }
            if round == ROUNDS {
                break;
            }
            match self.send(member, replica, session) {
                Ok(()) => {}
                // A revocation says why, and the pull verifies it.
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

        Err(refused.into())
    }

    /// `None` while the chain settles nothing: the signed entry may still be
    /// stored, or another one can be signed.
    fn in_force(
        &self,
        identity: &IdentityChain,
        revoked: bool,
    ) -> Result<Option<Words>, FlowError> {
        let present = identity.has_recovery_keys(&self.plan.present_sign, &self.plan.present_kem);
        let earlier = self
            .earlier
            .iter()
            .any(|change| sets_words_in_force(&change.entry, identity));
        let Some(entry) = &self.entry else {
            return match (present, earlier) {
                (true, _) => Ok(None),
                (false, true) => Ok(Some(Words::Earlier)),
                (false, false) => Err(FlowError::WordsChanged),
            };
        };
        let dead = identity.head().seq >= entry.seq && (revoked || self.phrases.is_none());

        Ok(if sets_words_in_force(entry, identity) {
            Some(Words::New)
        } else if earlier {
            Some(Words::Earlier)
        } else if !present {
            Some(Words::Neither)
        } else if dead {
            Some(Words::Old)
        } else {
            None
        })
    }

    #[cfg(test)]
    pub(crate) fn holds_phrase(&self) -> bool {
        self.phrases.is_some()
    }

    /// Whether the person must keep the old words and the new ones.
    pub fn both_must_be_kept(&self) -> bool {
        self.entry.is_some() && self.settled.is_none()
    }

    /// Whether the new words of an earlier change, closed before its outcome,
    /// may work too, or are the ones that do.
    pub fn earlier_words_may_work(&self) -> bool {
        self.may_work
    }

    /// Gives up the keys of the last [`FlowError::KeysNotHeld`].
    pub fn give_up(&mut self) {
        self.plan.given_up.append(&mut self.told);
    }

    /// Forgets the change: after its outcome was shown, or because the person
    /// gives up. Before an outcome, a signed entry may still be stored, so both
    /// sets of words are to be kept, and the entry stays listed as stopped.
    ///
    /// An outcome that asks for a rotation is saved as one in the same save:
    /// [`rotate::resumed`](super::rotate::resumed) gives it.
    pub fn close(self) -> Result<(), FlowError> {
        if self.entry.is_none() && self.rotation.is_none() {
            return Ok(());
        }

        self.host.update_member(self.member, |saved| {
            let own = saved.change.take_if(|held| {
                Some(&held.entry) == self.entry.as_ref()
                    || Some(&held.entry) == self.stored.as_ref()
            });
            match self.settled {
                // The outcome judged what the chain is past.
                Some(head) => saved.stopped.retain(|change| change.entry.seq > head),
                None => saved.stopped.extend(own),
            }
            if let Some(seq) = self.rotation {
                saved.rotation.get_or_insert_default().account(seq);
            }
            Ok(())
        })
    }

    /// One request: the entry with the wraps of every key to the new words.
    fn send<S: CopyStore>(
        &mut self,
        member: Member,
        replica: &Replica<S>,
        session: &mut Session,
    ) -> Result<(), FlowError> {
        let keys = self.host.member_keys(member)?;
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let held = held_keys(replica, session, member.device_id, &keys)?;
        self.told = held
            .lost
            .iter()
            .filter(|key| !self.plan.gives_up(key))
            .copied()
            .collect();
        if !self.told.is_empty() {
            return Err(FlowError::KeysNotHeld(self.told.clone()));
        }

        let entry = match &self.entry {
            Some(entry) if identity.head().seq < entry.seq => entry.clone(),
            _ => self.sign(identity, member, &keys)?,
        };
        // What no chain accepts is not sent.
        let mut next = identity.clone();
        next.extend(&entry)?;
        let wraps = self.wraps_to_new(replica, &next, &held, member, &keys)?;
        let key_wraps: Vec<_> = wraps
            .iter()
            .map(|(space_id, key_wraps)| SpaceWraps {
                space_id: *space_id,
                key_wraps,
            })
            .collect();
        let abandoned_keys = by_space(&held.lost);
        self.keep(entry.clone())?;

        session.append_identity(&IdentityAppend {
            entry: &entry,
            key_wraps: &key_wraps,
            abandoned_keys: &abandoned_keys,
        })?;

        Ok(())
    }

    /// The `set_recovery` after the head, authorized by the present words,
    /// accepted by the new ones and signed by this device.
    fn sign(
        &self,
        identity: &IdentityChain,
        member: Member,
        keys: &DeviceKeys,
    ) -> Result<IdentityEntry, FlowError> {
        let phrases = self.phrases.as_ref().ok_or(FlowError::NeedsPhrase)?;
        let new = phrases.new.recovery_keys()?;
        let account_id = member.account_id;
        let head = identity.head();
        let authorization = phrases
            .present
            .authorize_replacement(&account_id, head, &new)?;
        let unaccepted = UnacceptedIdentityEntry {
            seq: head.seq.saturating_add(1),
            prev: head.hash,
            signer: Signer::Device {
                device_id: member.device_id,
            },
            created_at_ms: now_ms(),
            op: UnacceptedOp::SetRecovery {
                recovery_sign_public: new.sign_public(),
                recovery_kem_public: new.kem_public(),
                recovery_authorization: authorization,
            },
        };
        let acceptance = new.sign(&unaccepted.acceptance_input(&account_id)?);
        let unsigned = unaccepted.with_acceptance(acceptance);
        let signature = keys.sign(&unsigned.signature_input(&account_id)?);

        Ok(unsigned.with_signature(signature))
    }

    /// Every key this device holds, to the recovery key of `next`. While the
    /// new words are in memory, each wrap is opened with them.
    fn wraps_to_new<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        next: &IdentityChain,
        held: &Held,
        member: Member,
        keys: &DeviceKeys,
    ) -> Result<Wraps, FlowError> {
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let writer = Wrapper {
            keys,
            sender: author(identity, member.device_id),
        };
        let recipient = WrapRecipient::Recovery {
            account_id: member.account_id,
            kem_public: next.recovery_kem_public(),
        };
        let mut lists = Wraps::new();

        for (space_id, opened) in &held.opened {
            let Some((space, _)) = replica.space(space_id) else {
                continue;
            };
            let wraps = writer.wrap_all(space, opened, recipient)?;
            if let Some(phrases) = &self.phrases {
                check_recovery_wraps(wraps.iter(), space, next, &phrases.new.recovery_keys()?)?;
            }
            lists.insert(*space_id, wraps);
        }

        Ok(lists)
    }

    /// Saves the entry before it is sent, over nothing but this change.
    fn keep(&mut self, entry: IdentityEntry) -> Result<(), FlowError> {
        let record = ChangeRecord {
            plan: self.plan.clone(),
            entry: entry.clone(),
        };
        let mut own = false;
        let mut found = None;
        let kept = self.host.update_member(self.member, |saved| {
            found = saved.change.as_ref().map(|held| held.entry.clone());
            match &found {
                None if self.stored.is_none() => {}
                // Its own, also when the save that wrote it said that it failed.
                Some(_) if [&self.stored, &self.entry].contains(&&found) => {}
                Some(held) if *held == record.entry => {}
                None => return Err(FlowError::InProgress),
                Some(_) => return Err(FlowError::ChangePending),
            }
            own = true;
            saved.change = Some(record.clone());
            Ok(())
        });
        // A save that failed may have written, or have left what was there.
        if own {
            self.stored = found;
            self.entry = Some(entry.clone());
        }
        kept?;
        self.stored = Some(entry);

        Ok(())
    }
}

pub(super) fn by_space(keys: &[LostKey]) -> Vec<SpaceKeys> {
    let mut spaces: Vec<SpaceKeys> = Vec::new();

    for key in keys {
        match spaces
            .iter_mut()
            .find(|space| space.space_id == key.space_id)
        {
            Some(space) => space.key_ids.push(key.key_id),
            None => spaces.push(SpaceKeys {
                space_id: key.space_id,
                key_ids: vec![key.key_id],
            }),
        }
    }

    spaces
}

opaque_debug!(LoseKeys, Changing);
