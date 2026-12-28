//! A device added with the 24 words, for when no other one is left.
//!
//! The words are stored nowhere. They are needed until the space keys are
//! wrapped to this device and those wraps are on the server: only the words open
//! the wraps to recovery. A flow cut before that asks for them again.

use std::collections::BTreeSet;

use dbflux_sync_crypto::{DeviceKeys, RecoveryKeys, RecoveryPhrase, WrapRecipient};
use dbflux_sync_protocol::{AccountId, DeviceEntry, DeviceId, IdentityEntry, PublicKey, Signer};
use dbflux_sync_verify::IdentityChain;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    Enrolling, FlowError, Host, LostKey, Member, Notice, Running,
    build::{Wrapper, add_device, author, identity_entry},
    keys::{Opener, open_keys},
    pull,
};
use crate::{
    client::{ChallengeFor, IdentityAppend},
    copy::CopyStore,
    error::{ApiError, Refusal, ServerFault},
    replica::{Anchor, AnchorError, PullError, Replica},
    session::{Session, SignerKeys},
};

/// What a device that has only the words cannot notice (open question 1 of the
/// protocol). A screen says so.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Undetected {
    /// The server can show an older, shorter identity chain that ends before a
    /// revocation, if the words did not change since.
    ShorterIdentityHistory,
    /// The server can leave out a whole space.
    MissingSpaces,
}

const UNDETECTED: &[Undetected] = &[
    Undetected::ShorterIdentityHistory,
    Undetected::MissingSpaces,
];

/// A chain takes 1 000 entries and then one revocation per device.
const MAX_IDENTITY_ENTRIES: usize = 2_000;
const ROUNDS: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecoverRecord {
    member: Member,
    device: DeviceEntry,
    recovery_sign: PublicKey,
    recovery_kem: PublicKey,
    /// The `add_device` entry, kept before it is sent.
    pub(crate) entry: Option<IdentityEntry>,
    wraps_stored: bool,
    unopened: Vec<LostKey>,
}

impl RecoverRecord {
    pub(crate) fn member(&self) -> Member {
        self.member
    }
}

/// The end of a recovery.
pub struct Recovered<S> {
    pub member: Member,
    pub replica: Replica<S>,
    /// Keys that recovery could not open: what is under them stays closed to
    /// this device until another one wraps them.
    pub unopened: Vec<LostKey>,
    pub undetected: &'static [Undetected],
}

impl<S> std::fmt::Debug for Recovered<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Recovered")
            .field("member", &self.member)
            .field("unopened", &self.unopened)
            .finish_non_exhaustive()
    }
}

/// Signs in with the words and checks that they open the account. Nothing is
/// added yet.
pub fn start(host: Host, email: &str, words: &str) -> Result<Recovering, FlowError> {
    host.require_free()?;
    let phrase = RecoveryPhrase::parse(words)?;
    let account_id = host
        .client
        .challenge(&ChallengeFor::Email(email))?
        .account_id;
    let keys = phrase.recovery_keys()?;
    let (sign, kem) = (keys.sign_public(), keys.kem_public());
    let mut session = recovery_session(&host, account_id, keys);
    let identity = match read_identity(&mut session, account_id) {
        Err(FlowError::Api(ApiError::LoginFailed)) => return Err(FlowError::WordsRefused),
        identity => identity?,
    };

    if !identity.has_recovery_keys(&sign, &kem) {
        return Err(FlowError::WordsRefused);
    }

    Ok(Recovering {
        host,
        account_id,
        phrase: Some(phrase),
        record: None,
        running: None,
    })
}

pub struct Recovering {
    host: Host,
    account_id: AccountId,
    phrase: Option<RecoveryPhrase>,
    record: Option<RecoverRecord>,
    /// Held while `record` is saved.
    running: Option<Running>,
}

impl Recovering {
    pub(crate) fn resumed(host: Host, record: RecoverRecord, running: Running) -> Self {
        Self {
            host,
            account_id: record.member.account_id,
            phrase: None,
            record: Some(record),
            running: Some(running),
        }
    }

    /// Whether this device may be in the account although the recovery did not
    /// end: it is revoked from another one then.
    pub fn may_be_added(&self) -> bool {
        self.record
            .as_ref()
            .is_some_and(|record| record.entry.is_some())
    }

    #[cfg(test)]
    pub(crate) fn holds_phrase(&self) -> bool {
        self.phrase.is_some()
    }

    /// Whether [`Recovering::run`] will ask for the words.
    pub fn needs_phrase(&self) -> bool {
        self.phrase.is_none()
            && !self
                .record
                .as_ref()
                .is_some_and(|record| record.wraps_stored)
    }

    /// The words again, after a restart. They must be the ones it started with,
    /// or it gives [`FlowError::OtherWords`].
    pub fn give_phrase(&mut self, words: &str) -> Result<(), FlowError> {
        let phrase = RecoveryPhrase::parse(words)?;

        if let Some(record) = &self.record {
            let keys = phrase.recovery_keys()?;
            if keys.sign_public() != record.recovery_sign
                || keys.kem_public() != record.recovery_kem
            {
                return Err(FlowError::OtherWords);
            }
        }
        self.phrase = Some(phrase);

        Ok(())
    }

    /// Adds this device, wraps the keys to it and makes the first pull. After an
    /// error of the network or the keyring, run it again.
    pub fn run<S: CopyStore + Clone>(&mut self, copy: &S) -> Result<Recovered<S>, FlowError> {
        let mut record = self.record_to_run(copy)?;
        let member = record.member;
        let keys = self
            .host
            .keys_of(&self.host.key_of(member), &record.device)?;

        if !record.wraps_stored {
            self.add(&mut record, &keys)?;
        }

        let anchor = Anchor::recovered_public(record.recovery_sign, record.recovery_kem);
        let mut replica = Replica::open(
            member.account_id,
            record.device.clone(),
            Some(anchor),
            copy.clone(),
        )?;
        let device_keys = self
            .host
            .keys_of(&self.host.key_of(member), &record.device)?;
        let mut session = self.host.device_session(member, device_keys);
        match pull(&mut replica, &mut session) {
            Err(FlowError::Pull(PullError::Anchor(AnchorError::Phrase))) => {
                return Err(FlowError::WordsChanged);
            }
            pulled => pulled?,
        }

        if !record.wraps_stored {
            record.unopened =
                self.pass_until_settled(&record, &mut replica, &mut session, &keys)?;
            record.wraps_stored = true;
            self.save(&record)?;
            self.phrase = None;
        }
        let notice = (!record.unopened.is_empty()).then(|| Notice::KeysNotOpened {
            account_id: member.account_id,
            keys: record.unopened.clone(),
        });
        self.host.finish(member, notice)?;

        Ok(Recovered {
            member,
            replica,
            unopened: record.unopened,
            undetected: UNDETECTED,
        })
    }

    /// Drops the keys and the saved state. Gives the device that may have been
    /// added, to revoke.
    pub fn abandon(mut self, copy: &impl CopyStore) -> Result<Option<DeviceId>, FlowError> {
        let Some(record) = &self.record else {
            return Ok(None);
        };
        let (member, added) = (record.member, record.entry.is_some());
        let added = added.then_some(member.device_id);
        let notice = added.map(|device_id| Notice::RecoveryAbandoned {
            account_id: member.account_id,
            device_id,
        });
        self.drop_record(member, copy, notice)?;

        Ok(added)
    }

    /// The saved record, or a new one when none is saved. One whose keys never
    /// reached the keyring is dropped first.
    fn record_to_run(&mut self, copy: &impl CopyStore) -> Result<RecoverRecord, FlowError> {
        if let Some(record) = &self.record {
            if record.entry.is_some() || !self.host.keys_are_gone(record.member)? {
                return Ok(record.clone());
            }
            self.drop_record(record.member, copy, None)?;
        }

        self.begin(copy)
    }

    fn drop_record(
        &mut self,
        member: Member,
        copy: &impl CopyStore,
        notice: Option<Notice>,
    ) -> Result<(), FlowError> {
        self.host.forget(&self.host.key_of(member), copy, notice)?;
        self.record = None;
        self.running = None;

        Ok(())
    }

    fn save(&mut self, record: &RecoverRecord) -> Result<(), FlowError> {
        self.host
            .advance(Enrolling::Recovering(Box::new(record.clone())))?;
        self.record = Some(record.clone());

        Ok(())
    }

    /// Makes the keys of this device and stores them before anything is sent.
    fn begin(&mut self, copy: &impl CopyStore) -> Result<RecoverRecord, FlowError> {
        let phrase = self.phrase.as_ref().ok_or(FlowError::NeedsPhrase)?;
        let recovery = phrase.recovery_keys()?;
        let keys = DeviceKeys::generate()?;
        let device_id = DeviceId::new(Uuid::new_v4());
        let record = RecoverRecord {
            member: Member {
                account_id: self.account_id,
                device_id,
            },
            device: keys.entry(device_id),
            recovery_sign: recovery.sign_public(),
            recovery_kem: recovery.kem_public(),
            entry: None,
            wraps_stored: false,
            unopened: Vec::new(),
        };
        let running = Running::claim(device_id).ok_or(FlowError::InProgress)?;
        self.host
            .begin(Enrolling::Recovering(Box::new(record.clone())))?;
        self.record = Some(record.clone());
        self.running = Some(running);

        if let Err(error) = self.host.keep_keys(&self.host.key_of(record.member), &keys) {
            // If this fails too, the record stays and keeps naming the keys.
            self.drop_record(record.member, copy, None)?;
            return Err(error);
        }

        Ok(record)
    }

    fn recovery(&self) -> Result<RecoveryKeys, FlowError> {
        let phrase = self.phrase.as_ref().ok_or(FlowError::NeedsPhrase)?;

        Ok(phrase.recovery_keys()?)
    }

    /// Appends `add_device`, signed by recovery, unless the chain already has
    /// this device.
    fn add(&mut self, record: &mut RecoverRecord, keys: &DeviceKeys) -> Result<(), FlowError> {
        let recovery = self.recovery()?;
        let mut session = recovery_session(&self.host, self.account_id, self.recovery()?);
        let device_id = record.member.device_id;

        for round in 0..=ROUNDS {
            let identity = match read_identity(&mut session, self.account_id) {
                // They opened this account when the flow began.
                Err(FlowError::Api(ApiError::LoginFailed)) => return Err(FlowError::WordsChanged),
                identity => identity?,
            };

            match identity.device_entry(&device_id) {
                Some(held) if *held == record.device => return Ok(()),
                Some(_) => return Err(FlowError::DeviceRefused),
                None if round == ROUNDS => break,
                None => {}
            }
            if !identity.has_recovery_keys(&record.recovery_sign, &record.recovery_kem) {
                return Err(FlowError::WordsChanged);
            }

            let entry = self.addition(record, &identity, &recovery, keys)?;
            match session.append_identity(&IdentityAppend {
                entry: &entry,
                key_wraps: &[],
                abandoned_keys: &[],
            }) {
                Ok(()) | Err(ApiError::PullFirst { .. }) => {}
                Err(ApiError::LoginFailed) => return Err(FlowError::WordsChanged),
                Err(error) => return Err(error.into()),
            }
        }

        Err(ApiError::Server(ServerFault::Unexpected).into())
    }

    /// The kept entry if it still follows the head, and otherwise a new one.
    fn addition(
        &mut self,
        record: &mut RecoverRecord,
        identity: &IdentityChain,
        recovery: &RecoveryKeys,
        keys: &DeviceKeys,
    ) -> Result<IdentityEntry, FlowError> {
        let head = identity.head();
        let kept = record
            .entry
            .clone()
            .filter(|entry| entry.seq == head.seq + 1 && entry.prev == head.hash);
        if let Some(entry) = kept {
            return Ok(entry);
        }

        let device = keys.entry(record.member.device_id);
        let entry = identity_entry(
            &self.account_id,
            head,
            Signer::Recovery,
            add_device(&device),
            |input| recovery.sign(input),
        )?;
        record.entry = Some(entry.clone());
        self.save(record)?;

        Ok(entry)
    }

    /// [`Recovering::pass_keys`], again when a key was retired meanwhile.
    fn pass_until_settled<S: CopyStore>(
        &self,
        record: &RecoverRecord,
        replica: &mut Replica<S>,
        session: &mut Session,
        keys: &DeviceKeys,
    ) -> Result<Vec<LostKey>, FlowError> {
        for _ in 1..ROUNDS {
            match self.pass_keys(record, replica, session, keys) {
                Err(FlowError::Api(ApiError::Refused(Refusal::Rejected))) => {
                    pull(replica, session)?;
                }
                passed => return passed,
            }
        }

        self.pass_keys(record, replica, session, keys)
    }

    /// Opens every wrap to recovery and wraps what opens to this device.
    fn pass_keys<S: CopyStore>(
        &self,
        record: &RecoverRecord,
        replica: &Replica<S>,
        session: &mut Session,
        keys: &DeviceKeys,
    ) -> Result<Vec<LostKey>, FlowError> {
        let recovery = self.recovery()?;
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        if !identity.has_recovery_keys(&record.recovery_sign, &record.recovery_kem) {
            return Err(FlowError::WordsChanged);
        }
        let mut reader = recovery_session(&self.host, self.account_id, self.recovery()?);
        let writer = Wrapper {
            keys,
            sender: author(identity, record.member.device_id),
        };
        let mut lost = Vec::new();

        for space_id in replica.space_ids() {
            let Some((space, _)) = replica.space(&space_id) else {
                continue;
            };
            let held = match reader.key_wraps(space_id) {
                Err(ApiError::LoginFailed) => return Err(FlowError::WordsChanged),
                held => held?,
            };
            let opener = Opener::Recovery(&recovery);
            let (opened, unopened) = open_keys(&held, space, identity, &opener, &BTreeSet::new());
            lost.extend(unopened);

            let mut wraps = Vec::new();
            for key in &opened {
                let recipient = WrapRecipient::Device {
                    account_id: self.account_id,
                    device: &record.device,
                };
                wraps.push(writer.wrap(space, key, recipient)?);
            }
            if !wraps.is_empty() {
                session.put_key_wraps(space_id, &wraps)?;
            }
        }

        Ok(lost)
    }
}

fn recovery_session(host: &Host, account_id: AccountId, keys: RecoveryKeys) -> Session {
    Session::new(host.client.clone(), account_id, SignerKeys::Recovery(keys))
}

/// The whole identity chain, verified from its first entry.
fn read_identity(session: &mut Session, account_id: AccountId) -> Result<IdentityChain, FlowError> {
    let mut chain: Option<IdentityChain> = None;
    let mut read = 0;

    while read < MAX_IDENTITY_ENTRIES {
        let page = session.identity_entries(read as u64)?;
        if page.is_empty() {
            break;
        }
        for entry in &page {
            match &mut chain {
                Some(chain) => chain.extend(entry)?,
                None => chain = Some(IdentityChain::genesis(account_id, entry)?),
            }
        }
        read += page.len();
    }

    chain.ok_or_else(|| ApiError::Server(ServerFault::Unexpected).into())
}

opaque_debug!(Recovering);
