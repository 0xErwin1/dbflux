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
//! Another entry at the place of the saved one means that it can never be
//! stored. While the words are in memory it is signed again after that entry;
//! otherwise the present words stay, as [`Words::Old`] says.

use dbflux_sync_crypto::{DeviceKeys, RecoveryKeys, RecoveryPhrase, WrapRecipient};
use dbflux_sync_protocol::{
    IdentityEntry, IdentityOp, PublicKey, Signer, UnacceptedIdentityEntry, UnacceptedOp,
};
use dbflux_sync_verify::IdentityChain;
use serde::{Deserialize, Serialize};

use super::{
    FlowError, Host, LostKey, Member,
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
/// approval or another change is saved, it does not start.
pub fn start<S: CopyStore>(
    host: Host,
    present_words: &str,
    old_may_be_seen: bool,
    replica: &mut Replica<S>,
    session: &mut Session,
) -> Result<Start, FlowError> {
    let saved = host.saved()?;
    let member = saved.member.ok_or(FlowError::NotMember)?;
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
    let told = held_keys(replica, session, member.device_id, &keys)?.lost;
    let changing = Changing {
        host,
        plan,
        phrases: Some(Phrases {
            present,
            new: RecoveryPhrase::generate()?,
        }),
        entry: None,
        stored: None,
        told,
        settled: false,
    };

    Ok(if changing.told.is_empty() {
        Start::Ready(ShowWords::new(changing))
    } else {
        Start::KeysNotHeld(LoseKeys { changing })
    })
}

/// The change that is saved, if there is one. Call it at start, after
/// [`resume`](super::resume) gave the member.
pub fn resumed(host: Host) -> Result<Option<Changing>, FlowError> {
    let Some(record) = host.saved()?.change else {
        return Ok(None);
    };

    Ok(Some(Changing {
        host,
        plan: record.plan,
        phrases: None,
        entry: Some(record.entry.clone()),
        stored: Some(record.entry),
        told: Vec::new(),
        settled: false,
    }))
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Changed {
    pub words: Words,
    /// The keys of every space are to be rotated: the old words may have been
    /// seen.
    pub rotation_due: bool,
}

/// The new words were confirmed.
pub struct Changing {
    host: Host,
    plan: Plan,
    /// `None` after a restart.
    phrases: Option<Phrases>,
    entry: Option<IdentityEntry>,
    /// The entry the store is known to hold.
    stored: Option<IdentityEntry>,
    /// The keys last reported and not given up.
    told: Vec<LostKey>,
    settled: bool,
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
        let saved = self.host.saved()?;
        let member = saved.member.ok_or(FlowError::NotMember)?;
        if saved.approval.is_some() {
            return Err(FlowError::ApprovalPending);
        }
        let mut refused = ApiError::Server(ServerFault::Unexpected);

        for round in 0..=ROUNDS {
            let revoked = matches!(replica.pull(session)?, Pulled::Revoked(_));
            let identity = replica.identity().ok_or(FlowError::NotMember)?;
            if let Some(words) = self.in_force(identity, revoked)? {
                self.settled = true;
                self.phrases = None;
                return Ok(Changed {
                    words,
                    rotation_due: words == Words::New && self.plan.old_may_be_seen,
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
        let Some(entry) = &self.entry else {
            return match present {
                true => Ok(None),
                false => Err(FlowError::WordsChanged),
            };
        };
        let new = matches!(&entry.op, IdentityOp::SetRecovery {
            recovery_sign_public,
            recovery_kem_public,
            ..
        } if identity.has_recovery_keys(recovery_sign_public, recovery_kem_public));
        let dead = identity.head().seq >= entry.seq && (revoked || self.phrases.is_none());

        Ok(if new {
            Some(Words::New)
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
        self.entry.is_some() && !self.settled
    }

    /// Gives up the keys of the last [`FlowError::KeysNotHeld`].
    pub fn give_up(&mut self) {
        self.plan.given_up.append(&mut self.told);
    }

    /// Forgets the change: after its outcome was shown, or because the person
    /// gives up. Before an outcome, a signed entry may still be stored, so both
    /// sets of words are to be kept.
    pub fn close(self) -> Result<(), FlowError> {
        let Some(entry) = &self.entry else {
            return Ok(());
        };

        self.host.update(|saved| {
            saved
                .change
                .take_if(|held| held.entry == *entry || Some(&held.entry) == self.stored.as_ref());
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
        let kept = self.host.update(|saved| {
            match saved.change.as_ref().map(|held| &held.entry) {
                None if self.stored.is_none() => {}
                Some(held) if self.stored.as_ref() == Some(held) || *held == record.entry => {}
                None => return Err(FlowError::InProgress),
                Some(_) => return Err(FlowError::ChangePending),
            }
            own = true;
            saved.change = Some(record.clone());
            Ok(())
        });
        // A save that failed may have written.
        if own {
            self.entry = Some(entry.clone());
        }
        kept?;
        self.stored = Some(entry);

        Ok(())
    }
}

fn by_space(keys: &[LostKey]) -> Vec<SpaceKeys> {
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
