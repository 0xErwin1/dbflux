//! A new account: the invite is checked, the words are shown once and asked
//! back, and only then are the keys and the account made.
//!
//! [`start`] gives [`ShowWords`], then [`CheckWords`], then [`Creating`], which
//! is run until it gives the member.

use dbflux_sync_crypto::{
    AuditKey, DeviceKeys, RecordIdsKey, RecordsKey, RecoveryKeys, RecoveryPhrase, SpaceKey,
    WrapRecipient,
};
use dbflux_sync_protocol::{
    AccountId, DeviceEntry, DeviceId, Hash, Head, IdentityEntry, KeyPurpose, KeyWrap, PublicKey,
    Signer, SpaceEntry, SpaceId, SpaceOp, UnacceptedIdentityEntry, UnacceptedOp,
};
use dbflux_sync_verify::{IdentityChain, SpaceChain};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    Enrolling, FlowError, Host, Member, Running,
    build::{Wrapper, author, now_ms, space_entry},
    keys::Opener,
    pull,
};
use crate::{
    client::{ChallengeFor, NewAccount},
    copy::CopyStore,
    error::{ApiError, Refusal},
    replica::{Anchor, Replica},
    session::Session,
};

/// How many words are asked back, of 24.
const ASKED: usize = 3;
const WORDS: usize = 24;

/// Everything the account is made of. Every request of the flow is built from
/// it, so a repeat sends the same bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CreateRecord {
    account_id: AccountId,
    device_id: DeviceId,
    device: DeviceEntry,
    genesis: IdentityEntry,
    space_id: SpaceId,
    /// `create`, the records key and the record-ids key: sent with the account.
    space_entries: Vec<SpaceEntry>,
    recovery_wraps: Vec<KeyWrap>,
    device_wraps: Vec<KeyWrap>,
    audit_entry: SpaceEntry,
    audit_wraps: Vec<KeyWrap>,
    /// Whether the account was ever asked for.
    pub(crate) sent: bool,
}

impl CreateRecord {
    pub(crate) fn member(&self) -> Member {
        Member {
            account_id: self.account_id,
            device_id: self.device_id,
        }
    }
}

/// Asks the server whether it would create the account, and only then makes the
/// words. The check does not use up the invite.
pub fn start(host: Host, email: &str, invite: &str) -> Result<ShowWords, FlowError> {
    host.require_free()?;
    host.client.check_invite(invite, email)?;

    let mut creating = Creating {
        host,
        phrase: Some(RecoveryPhrase::generate()?),
        record: None,
        running: None,
        invite: None,
    };
    creating.set_invite(email, invite);

    Ok(ShowWords { creating })
}

/// The 24 words are on screen. Nothing of the account exists.
pub struct ShowWords {
    creating: Creating,
}

impl ShowWords {
    /// The words, to show and for nothing else.
    pub fn words(&self) -> Result<Zeroizing<String>, FlowError> {
        self.creating
            .phrase
            .as_ref()
            .map(RecoveryPhrase::words)
            .ok_or(FlowError::NeedsPhrase)
    }

    /// The person wrote them down: they are not shown again.
    pub fn written(self) -> CheckWords {
        CheckWords {
            positions: random_positions(),
            creating: self.creating,
        }
    }
}

/// Some words are asked back.
pub struct CheckWords {
    creating: Creating,
    positions: [usize; ASKED],
}

/// The words that are not the ones at their positions.
#[derive(Debug)]
pub struct WrongWords {
    /// Positions, counted from 1.
    pub wrong: Vec<usize>,
    pub check: CheckWords,
}

impl CheckWords {
    /// Counted from 1, in order.
    pub fn positions(&self) -> [usize; ASKED] {
        self.positions
    }

    /// The words at [`CheckWords::positions`], in that order.
    pub fn answer(self, words: [&str; ASKED]) -> Result<Creating, Box<WrongWords>> {
        let phrase = self.creating.phrase.as_ref().map(RecoveryPhrase::words);
        let wrong: Vec<usize> = self
            .positions
            .iter()
            .zip(words)
            .filter(|(position, word)| {
                let expected = phrase.as_ref().and_then(|phrase| {
                    phrase
                        .split_ascii_whitespace()
                        .nth(position.saturating_sub(1))
                });

                !expected.is_some_and(|expected| word.trim().eq_ignore_ascii_case(expected))
            })
            .map(|(position, _)| *position)
            .collect();

        if wrong.is_empty() {
            Ok(self.creating)
        } else {
            Err(Box::new(WrongWords { wrong, check: self }))
        }
    }
}

/// Three different positions of the 24, in order.
fn random_positions() -> [usize; ASKED] {
    let random = Uuid::new_v4().into_bytes();
    let mut left: Vec<usize> = (1..=WORDS).collect();
    let mut chosen = [0; ASKED];

    for (slot, byte) in chosen.iter_mut().zip(random) {
        let index = usize::from(byte) % left.len();
        *slot = left.swap_remove(index);
    }
    chosen.sort_unstable();

    chosen
}

/// The words were confirmed: the account is made, step by step.
pub struct Creating {
    host: Host,
    /// Until the account exists. `None` after a restart.
    phrase: Option<RecoveryPhrase>,
    record: Option<CreateRecord>,
    /// Held while `record` is saved.
    running: Option<Running>,
    invite: Option<(String, Zeroizing<String>)>,
}

impl Creating {
    pub(crate) fn resumed(host: Host, record: CreateRecord, running: Running) -> Self {
        Self {
            host,
            phrase: None,
            record: Some(record),
            running: Some(running),
            invite: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn holds_phrase(&self) -> bool {
        self.phrase.is_some()
    }

    /// Another email or invite, after one was refused or after a restart.
    pub fn set_invite(&mut self, email: &str, invite: &str) {
        self.invite = Some((email.to_owned(), Zeroizing::new(invite.to_owned())));
    }

    /// Makes what is left to make, and pulls the account into `copy`. After an
    /// error, run it again: what was sent is sent again as it was.
    pub fn run<S: CopyStore + Clone>(
        &mut self,
        copy: &S,
    ) -> Result<(Member, Replica<S>), FlowError> {
        let record = self.record_to_run(copy)?;
        let member = record.member();
        let keys = self
            .host
            .keys_of(&self.host.key_of(member), &record.device)?;
        let mut session = self.host.device_session(member, keys);

        if record.sent && account_exists(&mut session)? {
            self.confirm_email(record.account_id)?;
        } else {
            self.send_account(record.clone())?;
        }
        self.phrase = None;

        let anchor = Anchor::created(record.genesis.clone());
        let mut replica = Replica::open(
            record.account_id,
            record.device.clone(),
            Some(anchor),
            copy.clone(),
        )?;
        self.publish(&record, &mut session, &mut replica)?;
        pull(&mut replica, &mut session)?;
        self.host.finish(member)?;

        Ok((member, replica))
    }

    /// The saved record, or a new one when none is saved. One whose keys never
    /// reached the keyring is dropped first.
    fn record_to_run(&mut self, copy: &impl CopyStore) -> Result<CreateRecord, FlowError> {
        if let Some(record) = &self.record {
            if record.sent || !self.host.keys_are_gone(record.member())? {
                return Ok(record.clone());
            }
            self.drop_record(record.member(), copy)?;
        }

        self.begin(copy)
    }

    fn drop_record(&mut self, member: Member, copy: &impl CopyStore) -> Result<(), FlowError> {
        self.host.forget(&self.host.key_of(member), copy)?;
        self.record = None;
        self.running = None;

        Ok(())
    }

    /// Makes the keys and the messages, and stores them before anything is
    /// sent.
    fn begin(&mut self, copy: &impl CopyStore) -> Result<CreateRecord, FlowError> {
        // Only a creation that was resumed has no words left here: the keys it
        // saved are gone, and nothing of it can be made again.
        let phrase = self.phrase.as_ref().ok_or(FlowError::KeysGone)?;
        let (record, keys) = build_account(&phrase.recovery_keys()?)?;
        let running = Running::claim(record.device_id).ok_or(FlowError::InProgress)?;
        self.host
            .begin(Enrolling::Creating(Box::new(record.clone())))?;
        self.record = Some(record.clone());
        self.running = Some(running);

        let member = record.member();
        if let Err(error) = self.host.keep_keys(&self.host.key_of(member), &keys) {
            // If this fails too, the record stays and keeps naming the keys.
            self.drop_record(member, copy)?;
            return Err(error);
        }

        Ok(record)
    }

    fn send_account(&mut self, mut record: CreateRecord) -> Result<(), FlowError> {
        let (email, invite) = self.invite.as_ref().ok_or(FlowError::NeedsInvite)?;

        record.sent = true;
        self.host
            .advance(Enrolling::Creating(Box::new(record.clone())))?;
        self.record = Some(record.clone());

        self.host.client.create_account(&NewAccount {
            invite,
            email,
            account_id: record.account_id,
            genesis: &record.genesis,
            space_id: record.space_id,
            space_entries: &record.space_entries,
            key_wraps: &record.recovery_wraps,
        })?;

        Ok(())
    }

    /// An account that was made already keeps the email it was asked for with.
    fn confirm_email(&self, account_id: AccountId) -> Result<(), FlowError> {
        let Some((email, _)) = &self.invite else {
            return Ok(());
        };
        let challenged = self.host.client.challenge(&ChallengeFor::Email(email))?;

        if challenged.account_id != account_id {
            return Err(FlowError::OtherEmail);
        }

        Ok(())
    }

    /// Sends what the account has not got yet: the wraps to this device and the
    /// audit key.
    fn publish<S: CopyStore>(
        &self,
        record: &CreateRecord,
        session: &mut Session,
        replica: &mut Replica<S>,
    ) -> Result<(), FlowError> {
        let sent = session
            .put_key_wraps(record.space_id, &record.device_wraps)
            .and_then(|()| {
                session.append_space_entry(
                    record.space_id,
                    &record.audit_entry,
                    &record.audit_wraps,
                )
            });

        match sent {
            Ok(()) => Ok(()),
            // A revocation says why, and the pull verifies it.
            Err(refused @ ApiError::Refused(Refusal::NotAllowed)) => {
                pull(replica, session)?;
                Err(refused.into())
            }
            Err(ApiError::PullFirst { .. }) => {
                pull(replica, session)?;
                self.introduce_audit_again(record, session, replica)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Another device wrote to the space: unless it left an audit key there, a
    /// new one is introduced after what it wrote.
    fn introduce_audit_again<S: CopyStore>(
        &self,
        record: &CreateRecord,
        session: &mut Session,
        replica: &Replica<S>,
    ) -> Result<(), FlowError> {
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let (space, _) = replica
            .space(&record.space_id)
            .ok_or(FlowError::NotMember)?;
        let held = space
            .unretired_keys()
            .iter()
            .any(|(_, purpose)| purpose.id() == KeyPurpose::Audit.id());
        if held {
            return Ok(());
        }

        let keys = self
            .host
            .keys_of(&self.host.key_of(record.member()), &record.device)?;
        let writer = Wrapper {
            keys: &keys,
            sender: author(identity, record.device_id),
        };
        let (entry, wraps) = audit_key(
            &writer,
            &mut space.clone(),
            identity,
            &record.device,
            identity.recovery_kem_public(),
        )?;

        Ok(session.append_space_entry(record.space_id, &entry, &wraps)?)
    }

    /// Drops the keys and the saved state. `true` if the account may exist all
    /// the same: then only the words open it.
    pub fn abandon(mut self, copy: &impl CopyStore) -> Result<bool, FlowError> {
        let Some(record) = &self.record else {
            return Ok(false);
        };
        let (member, sent) = (record.member(), record.sent);
        self.drop_record(member, copy)?;

        Ok(sent)
    }
}

/// An account this device's keys log in to was created.
fn account_exists(session: &mut Session) -> Result<bool, FlowError> {
    match session.sign_in() {
        Ok(()) => Ok(true),
        Err(ApiError::LoginFailed) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// The genesis, the first space with its three keys, and their wraps to
/// recovery and to this device.
fn build_account(recovery: &RecoveryKeys) -> Result<(CreateRecord, DeviceKeys), FlowError> {
    let keys = DeviceKeys::generate()?;
    let account_id = AccountId::new(Uuid::new_v4());
    let device_id = DeviceId::new(Uuid::new_v4());
    let space_id = SpaceId::new(Uuid::new_v4());
    let device = keys.entry(device_id);
    let genesis = genesis(&account_id, device_id, &keys, recovery)?;
    let identity = IdentityChain::genesis(account_id, &genesis)?;
    let writer = Wrapper {
        keys: &keys,
        sender: author(&identity, device_id),
    };

    let empty = Head {
        seq: 0,
        hash: Hash::ZERO,
    };
    let create = space_entry(
        &keys,
        &space_id,
        writer.sender.clone(),
        empty,
        SpaceOp::Create {},
    )?;
    let mut chain = SpaceChain::open(space_id, std::slice::from_ref(&create), &identity)?;
    let mut space_entries = vec![create];

    let first = [
        SpaceKey::Records(RecordsKey::generate()?),
        SpaceKey::RecordIds(RecordIdsKey::generate()?),
    ];
    for key in &first {
        space_entries.push(introduce(&writer, &mut chain, &identity, key)?);
    }
    let (recovery_wraps, device_wraps) =
        wrap_first_keys(&writer, &chain, &first, account_id, &device, recovery)?;

    let (audit_entry, audit_wraps) = audit_key(
        &writer,
        &mut chain,
        &identity,
        &device,
        recovery.kem_public(),
    )?;

    let to_check = recovery_wraps.iter().chain(audit_wraps.first());
    check_recovery_wraps(to_check, &chain, &identity, recovery)?;

    let record = CreateRecord {
        account_id,
        device_id,
        device,
        genesis,
        space_id,
        space_entries,
        recovery_wraps,
        device_wraps,
        audit_entry,
        audit_wraps,
        sent: false,
    };

    Ok((record, keys))
}

/// A new audit key as the next entry of `chain`, and its wraps to recovery and
/// to `device`, in that order.
fn audit_key(
    writer: &Wrapper<'_>,
    chain: &mut SpaceChain,
    identity: &IdentityChain,
    device: &DeviceEntry,
    recovery_kem: PublicKey,
) -> Result<(SpaceEntry, Vec<KeyWrap>), FlowError> {
    let audit = SpaceKey::Audit(AuditKey::generate()?);
    let entry = introduce(writer, chain, identity, &audit)?;
    let account_id = identity.account_id();
    let to_recovery = WrapRecipient::Recovery {
        account_id,
        kem_public: recovery_kem,
    };
    let to_device = WrapRecipient::Device { account_id, device };
    let wraps = vec![
        writer.wrap(chain, &audit, to_recovery)?,
        writer.wrap(chain, &audit, to_device)?,
    ];

    Ok((entry, wraps))
}

fn wrap_first_keys(
    writer: &Wrapper<'_>,
    chain: &SpaceChain,
    keys: &[SpaceKey],
    account_id: AccountId,
    device: &DeviceEntry,
    recovery: &RecoveryKeys,
) -> Result<(Vec<KeyWrap>, Vec<KeyWrap>), FlowError> {
    let mut to_recovery = Vec::new();
    let mut to_device = Vec::new();

    for key in keys {
        let recipient = WrapRecipient::Recovery {
            account_id,
            kem_public: recovery.kem_public(),
        };
        to_recovery.push(writer.wrap(chain, key, recipient)?);
        let recipient = WrapRecipient::Device { account_id, device };
        to_device.push(writer.wrap(chain, key, recipient)?);
    }

    Ok((to_recovery, to_device))
}

fn genesis(
    account_id: &AccountId,
    device_id: DeviceId,
    keys: &DeviceKeys,
    recovery: &RecoveryKeys,
) -> Result<IdentityEntry, FlowError> {
    let unaccepted = UnacceptedIdentityEntry {
        seq: 1,
        prev: Hash::ZERO,
        signer: Signer::Device { device_id },
        created_at_ms: now_ms(),
        op: UnacceptedOp::Genesis {
            first_device: keys.entry(device_id),
            recovery_sign_public: recovery.sign_public(),
            recovery_kem_public: recovery.kem_public(),
        },
    };
    let acceptance = recovery.sign(&unaccepted.acceptance_input(account_id)?);
    let unsigned = unaccepted.with_acceptance(acceptance);
    let signature = keys.sign(&unsigned.signature_input(account_id)?);

    Ok(unsigned.with_signature(signature))
}

/// The next entry of `chain`, which introduces `key`, applied to it.
fn introduce(
    writer: &Wrapper<'_>,
    chain: &mut SpaceChain,
    identity: &IdentityChain,
    key: &SpaceKey,
) -> Result<SpaceEntry, FlowError> {
    let space_id = chain.space_id();
    let op = SpaceOp::IntroduceKey {
        key_id: key.key_id(),
        purpose: key.purpose(),
        commitment: key.commitment(&space_id)?,
    };
    let entry = space_entry(
        writer.keys,
        &space_id,
        writer.sender.clone(),
        chain.head(),
        op,
    )?;
    chain.extend(std::slice::from_ref(&entry), identity)?;

    Ok(entry)
}

/// Every wrap to recovery opens with the words, to the key its entry committed
/// to. Only now, while the words are in memory, can this be known.
pub(super) fn check_recovery_wraps<'a>(
    wraps: impl Iterator<Item = &'a KeyWrap>,
    chain: &SpaceChain,
    identity: &IdentityChain,
    recovery: &RecoveryKeys,
) -> Result<(), FlowError> {
    for wrap in wraps {
        Opener::Recovery(recovery)
            .open(wrap, chain, identity)
            .map_err(|_| dbflux_sync_crypto::Error::CommitmentMismatch)?;
    }

    Ok(())
}

opaque_debug!(ShowWords, CheckWords, Creating);
