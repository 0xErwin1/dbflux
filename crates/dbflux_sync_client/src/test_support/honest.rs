//! An account as an honest server holds it, and the client side of one device.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
};

use dbflux_sync_crypto::{DeviceKeys, RecoveryKeys, RecoveryPhrase};
use dbflux_sync_protocol::{
    AccountId, Author, Challenge, Ciphertext, CommitPush, DeviceEntry, DeviceId, EnrollmentReply,
    Hash, Head, IdentityEntry, IdentityOp, KeyCommitment, KeyId, KeyPurpose, Login, Nonce,
    RecordEnvelope, RecordId, RecordRef, Signature, Signer, SpaceCutoff, SpaceEntry, SpaceHeads,
    SpaceId, SpaceOp, Suite, UnacceptedIdentityEntry, UnacceptedOp, UnsignedCommit,
    UnsignedIdentityEntry, UnsignedRecordEnvelope, UnsignedSpaceEntry,
};
use dbflux_sync_verify::{Feed, IdentityChain, LoginSigner, SpaceChain, verify_login};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{Enrolling, MemoryStore, Reply, Request, TestServer, events};
use crate::{Anchor, Client, Replica, Session, SignerKeys};

pub(crate) const RECORDS_KEY: u8 = 0x51;
pub(crate) const IDS_KEY: u8 = 0x52;

fn id(byte: u8) -> Uuid {
    Uuid::from_bytes([byte; 16])
}

pub(crate) fn record_id(number: u32) -> RecordId {
    RecordId::new(Uuid::from_u128(0x9000_0000 + u128::from(number)))
}

#[derive(Clone)]
pub(crate) struct ServerSpace {
    pub(crate) chain: SpaceChain,
    pub(crate) feed: Feed,
    pub(crate) entries: Vec<SpaceEntry>,
    pub(crate) log: Vec<CommitPush>,
    pub(crate) envelopes: BTreeMap<RecordId, RecordEnvelope>,
    pub(crate) records_key: u8,
}

/// What the server stores of one account. Cloned to restore or to fork.
#[derive(Clone)]
pub(crate) struct State {
    pub(crate) account_id: AccountId,
    /// The device that made the account.
    owner: u8,
    pub(crate) identity: IdentityChain,
    pub(crate) entries: Vec<IdentityEntry>,
    pub(crate) spaces: BTreeMap<SpaceId, ServerSpace>,
    /// Signing keys of the devices and of recovery, as text: the double writes
    /// for them.
    keys: BTreeMap<u8, String>,
    recovery: String,
    pub(super) sessions: HashMap<String, LoginSigner>,
    issued: u64,
    /// Challenges given out and not used yet.
    challenges: BTreeSet<[u8; 32]>,
    /// Devices whose writes are refused for now.
    pub(crate) held: BTreeSet<DeviceId>,
    /// Recovery sessions that appended their one entry.
    spent: BTreeSet<String>,
    pub(crate) enrolling: Enrolling,
    pub(crate) limits: Limits,
}

/// What a server refuses a push for. `None`: no such limit.
#[derive(Clone, Default)]
pub(crate) struct Limits {
    /// Commits of a space, past which only deletions and rewrites are taken,
    /// into a reserve of a fifth more.
    pub(crate) space_commits: Option<usize>,
    /// Commits the server takes in this day.
    pub(crate) daily_commits: Option<u64>,
    pushed: u64,
    /// The quota of the day takes no more wraps to devices.
    pub(crate) wraps_spent: bool,
    /// A larger body does not arrive in time.
    pub(crate) slow_above: Option<usize>,
}

pub(crate) fn device_id(device: u8) -> DeviceId {
    DeviceId::new(id(device))
}

impl State {
    fn new(owner: u8) -> Self {
        let account_id = AccountId::new(id(0xaa));
        let recovery = RecoveryPhrase::generate().unwrap();
        let recovery_keys = recovery.recovery_keys().unwrap();
        let laptop = DeviceKeys::generate().unwrap();
        let entry = UnacceptedIdentityEntry {
            seq: 1,
            prev: Hash::ZERO,
            signer: Signer::Device {
                device_id: device_id(owner),
            },
            created_at_ms: 0,
            op: UnacceptedOp::Genesis {
                first_device: laptop.entry(device_id(owner)),
                recovery_sign_public: recovery_keys.sign_public(),
                recovery_kem_public: recovery_keys.kem_public(),
            },
        };
        let acceptance = recovery_keys.sign(&entry.acceptance_input(&account_id).unwrap());
        let unsigned = entry.with_acceptance(acceptance);
        let signature = laptop.sign(&unsigned.signature_input(&account_id).unwrap());
        let genesis = unsigned.with_signature(signature);

        Self {
            account_id,
            owner,
            identity: IdentityChain::genesis(account_id, &genesis).unwrap(),
            entries: vec![genesis],
            spaces: BTreeMap::new(),
            keys: BTreeMap::from([(owner, laptop.export().to_string())]),
            recovery: recovery.words().to_string(),
            sessions: HashMap::new(),
            issued: 0,
            challenges: BTreeSet::new(),
            held: BTreeSet::new(),
            spent: BTreeSet::new(),
            enrolling: Enrolling::default(),
            limits: Limits::default(),
        }
    }

    pub(crate) fn keys(&self, device: u8) -> DeviceKeys {
        DeviceKeys::import(&self.keys[&device]).unwrap()
    }

    pub(crate) fn recovery_keys(&self) -> RecoveryKeys {
        RecoveryPhrase::parse(&self.recovery)
            .unwrap()
            .recovery_keys()
            .unwrap()
    }

    pub(crate) fn device_entry(&self, device: u8) -> DeviceEntry {
        self.keys(device).entry(device_id(device))
    }

    /// The next identity entry signed by `signer`, not applied.
    pub(crate) fn identity_entry(&self, signer: u8, op: IdentityOp) -> IdentityEntry {
        let head = self.identity.head();
        let unsigned = UnsignedIdentityEntry {
            seq: head.seq + 1,
            prev: head.hash,
            signer: Signer::Device {
                device_id: device_id(signer),
            },
            created_at_ms: 0,
            op,
        };
        let signature = self
            .keys(signer)
            .sign(&unsigned.signature_input(&self.account_id).unwrap());

        unsigned.with_signature(signature)
    }

    fn append_identity(&mut self, signer: u8, op: IdentityOp) {
        let entry = self.identity_entry(signer, op);
        self.apply_identity(entry);
    }

    pub(crate) fn apply_identity(&mut self, entry: IdentityEntry) {
        match &entry.op {
            IdentityOp::RevokeDevice { device_id, .. } => {
                let revoked = LoginSigner::ActiveDevice(*device_id);
                self.sessions.retain(|_, signer| *signer != revoked);
                self.held.remove(device_id);
                self.delete_wraps_of(*device_id);
            }
            IdentityOp::SetRecovery { .. } => self
                .sessions
                .retain(|_, signer| !matches!(signer, LoginSigner::Recovery(_))),
            _ => {}
        }
        self.identity.extend(&entry).unwrap();
        self.entries.push(entry);
    }

    /// An entry that adds a new device, signed by a device or by recovery, not
    /// applied.
    pub(crate) fn addition(&mut self, signer: Option<u8>, device: u8) -> IdentityEntry {
        let keys = DeviceKeys::generate().unwrap();
        self.keys.insert(device, keys.export().to_string());
        let op = IdentityOp::AddDevice {
            device: self.device_entry(device),
        };

        match signer {
            Some(signer) => self.identity_entry(signer, op),
            None => self.recovery_entry(op),
        }
    }

    fn recovery_entry(&self, op: IdentityOp) -> IdentityEntry {
        let head = self.identity.head();
        let unsigned = UnsignedIdentityEntry {
            seq: head.seq + 1,
            prev: head.hash,
            signer: Signer::Recovery,
            created_at_ms: 0,
            op,
        };
        let signature = self
            .recovery_keys()
            .sign(&unsigned.signature_input(&self.account_id).unwrap());

        unsigned.with_signature(signature)
    }

    pub(crate) fn add_device(&mut self, device: u8) {
        let keys = DeviceKeys::generate().unwrap();
        self.keys.insert(device, keys.export().to_string());
        let device = self.device_entry(device);
        self.append_identity(self.owner, IdentityOp::AddDevice { device });
    }

    /// Adds a device as the holder of the recovery phrase does.
    pub(crate) fn add_device_by_recovery(&mut self, device: u8) {
        let entry = self.addition(None, device);
        self.apply_identity(entry);
    }

    /// The laptop sets a new recovery phrase.
    pub(crate) fn change_phrase(&mut self) {
        let phrase = RecoveryPhrase::generate().unwrap();
        let keys = phrase.recovery_keys().unwrap();
        let head = self.identity.head();
        let authorization = self
            .recovery_keys()
            .authorize_replacement(&self.account_id, head, &keys)
            .unwrap();
        let entry = UnacceptedIdentityEntry {
            seq: head.seq + 1,
            prev: head.hash,
            signer: Signer::Device {
                device_id: device_id(1),
            },
            created_at_ms: 0,
            op: UnacceptedOp::SetRecovery {
                recovery_sign_public: keys.sign_public(),
                recovery_kem_public: keys.kem_public(),
                recovery_authorization: authorization,
            },
        };
        let acceptance = keys.sign(&entry.acceptance_input(&self.account_id).unwrap());
        let unsigned = entry.with_acceptance(acceptance);
        let signature = self
            .keys(1)
            .sign(&unsigned.signature_input(&self.account_id).unwrap());
        self.recovery = phrase.words().to_string();
        self.apply_identity(unsigned.with_signature(signature));
    }

    /// An account the server makes up under the same id, with a device of the
    /// real one in it, by its true public keys.
    pub(crate) fn invented_with(device: DeviceEntry) -> Self {
        let mut invented = Self::new(9);
        invented.append_identity(9, IdentityOp::AddDevice { device });
        invented.create_space(0x11);
        invented
    }

    pub(crate) fn cutoffs(&self) -> Vec<SpaceCutoff> {
        self.spaces
            .iter()
            .map(|(space_id, space)| {
                let (chain, feed) = (space.chain.head(), space.feed.head());
                SpaceCutoff {
                    space_id: *space_id,
                    last_space_seq: chain.seq,
                    last_space_head: chain.hash,
                    last_feed_seq: feed.seq,
                    last_feed_head: feed.hash,
                }
            })
            .collect()
    }

    /// Revokes a device of an invented account, with a wipe order.
    pub(crate) fn revoke_wiping(&mut self, device: DeviceId, cutoffs: Vec<SpaceCutoff>) {
        let op = IdentityOp::RevokeDevice {
            device_id: device,
            wipe: true,
            cutoffs,
        };
        self.append_identity(self.owner, op);
    }

    pub(crate) fn revoke(&mut self, device: u8, cutoffs: Vec<SpaceCutoff>) {
        let op = IdentityOp::RevokeDevice {
            device_id: device_id(device),
            wipe: false,
            cutoffs,
        };
        self.append_identity(self.owner, op);
    }

    fn author(&self, writer: u8) -> Author {
        let head = self.identity.head();
        Author {
            account_id: self.account_id,
            device_id: device_id(writer),
            identity_seq: head.seq,
            identity_head: head.hash,
        }
    }

    pub(crate) fn space_entry(
        &self,
        space_id: SpaceId,
        at: Head,
        writer: u8,
        op: SpaceOp,
    ) -> SpaceEntry {
        let unsigned = UnsignedSpaceEntry {
            seq: at.seq + 1,
            prev: at.hash,
            author: self.author(writer),
            created_at_ms: 0,
            op,
        };
        let signature = self
            .keys(writer)
            .sign(&unsigned.signature_input(&space_id).unwrap());

        unsigned.with_signature(signature)
    }

    pub(crate) fn create_space(&mut self, byte: u8) -> SpaceId {
        let space_id = SpaceId::new(id(byte));
        let create = self.space_entry(
            space_id,
            Head {
                seq: 0,
                hash: Hash::ZERO,
            },
            self.owner,
            SpaceOp::Create {},
        );
        let chain =
            SpaceChain::open(space_id, std::slice::from_ref(&create), &self.identity).unwrap();
        let space = ServerSpace {
            feed: Feed::new(&chain),
            chain,
            entries: vec![create],
            log: Vec::new(),
            envelopes: BTreeMap::new(),
            records_key: RECORDS_KEY,
        };
        self.spaces.insert(space_id, space);
        self.introduce(space_id, RECORDS_KEY, KeyPurpose::Records);
        self.introduce(space_id, IDS_KEY, KeyPurpose::RecordIds);
        space_id
    }

    pub(crate) fn introduce(&mut self, space_id: SpaceId, key: u8, purpose: KeyPurpose) {
        let op = SpaceOp::IntroduceKey {
            key_id: KeyId::new(id(key)),
            purpose,
            commitment: KeyCommitment::new([key; 32]),
        };
        let head = self.spaces[&space_id].chain.head();
        let entry = self.space_entry(space_id, head, self.owner, op);
        let space = self.spaces.get_mut(&space_id).unwrap();
        space
            .chain
            .extend(std::slice::from_ref(&entry), &self.identity)
            .unwrap();
        space.entries.push(entry);
        if purpose == KeyPurpose::Records {
            space.records_key = key;
        }
    }

    pub(crate) fn envelope(
        &self,
        space_id: SpaceId,
        writer: u8,
        record: u32,
        version: u64,
    ) -> RecordEnvelope {
        let unsigned = UnsignedRecordEnvelope {
            suite: Suite::V1,
            record_id: record_id(record),
            version,
            key_id: KeyId::new(id(self.spaces[&space_id].records_key)),
            deleted: false,
            account_id: self.account_id,
            device_id: device_id(writer),
            nonce: Nonce::new([7; 24]),
            ciphertext: Ciphertext::new(vec![version as u8; 16 + 256]),
        };
        let signature = self
            .keys(writer)
            .sign(&unsigned.signature_input(&space_id).unwrap());

        unsigned.with_signature(signature)
    }

    /// The next push of `writer`, not applied and not checked.
    pub(crate) fn next_push(&self, space_id: SpaceId, writer: u8, record: u32) -> CommitPush {
        let space = &self.spaces[&space_id];
        let version = space
            .feed
            .record(&record_id(record))
            .map_or(1, |known| known.version + 1);
        let envelope = self.envelope(space_id, writer, record, version);
        let reference = RecordRef {
            record_id: envelope.record_id,
            version,
            envelope_hash: Hash::new(
                Sha256::digest(envelope.hash_input(&space_id).unwrap()).into(),
            ),
        };
        let (feed, chain) = (space.feed.head(), space.chain.head());
        let unsigned = UnsignedCommit {
            seq: feed.seq + 1,
            prev: feed.hash,
            author: self.author(writer),
            space_seq: chain.seq,
            space_head: chain.hash,
            created_at_ms: 0,
            records: vec![reference],
        };
        let signature: Signature = self
            .keys(writer)
            .sign(&unsigned.signature_input(&space_id).unwrap());

        CommitPush {
            commit: unsigned.with_signature(signature),
            records: vec![envelope],
        }
    }

    /// Applies the next commit of `writer` to `record` as a reader would, which
    /// lets a test store what a server must refuse to a device without keys.
    pub(crate) fn commit(&mut self, space_id: SpaceId, writer: u8, record: u32) {
        let push = self.next_push(space_id, writer, record);
        let space = self.spaces.get_mut(&space_id).unwrap();
        space
            .feed
            .apply(
                std::slice::from_ref(&push.commit),
                &space.chain,
                &self.identity,
            )
            .unwrap();
        for envelope in &push.records {
            space.envelopes.insert(envelope.record_id, envelope.clone());
        }
        space.log.push(push);
    }

    fn challenge(&mut self, request: &Request) -> Reply {
        let account_id = self.challenged_account(&request.json());
        self.issued += 1;
        let mut challenge = [0; 32];
        challenge[..8].copy_from_slice(&self.issued.to_be_bytes());
        self.challenges.insert(challenge);

        Reply::json(json!({
            "account_id": account_id,
            "challenge": Challenge::new(challenge),
        }))
    }

    /// The first attempt uses a challenge up, valid or not.
    fn login(&mut self, request: &Request, origin: &dbflux_sync_protocol::Origin) -> Reply {
        let login: Login = serde_json::from_slice(&request.body).unwrap();
        let known = self.challenges.remove(login.challenge.as_bytes());
        let Some(signer) = verify_login(&login, origin, &self.identity)
            .ok()
            .filter(|_| known)
        else {
            return Reply::error(401, "login_failed");
        };
        self.issued += 1;
        let token = format!("secret-token-{}", self.issued);
        self.sessions.insert(token.clone(), signer);
        Reply::json(json!({"token": token, "expires_at_ms": 1}))
    }

    /// The sessions of `other`, so that going back ends none.
    pub(crate) fn keep_sessions_of(&mut self, other: Self) {
        self.sessions = other.sessions;
        self.challenges = other.challenges;
        self.issued = other.issued;
    }

    /// Ends every session, as an hour passing would.
    pub(crate) fn expire_sessions(&mut self) {
        self.sessions.clear();
    }

    fn answer(&mut self, request: &Request, origin: &dbflux_sync_protocol::Origin) -> Reply {
        match (request.method.as_str(), request.segments().as_slice()) {
            ("POST", ["v1", "challenges"]) => self.challenge(request),
            ("POST", ["v1", "sessions"]) => self.login(request, origin),
            _ => self
                .answer_open(request)
                .unwrap_or_else(|| self.answer_session(request)),
        }
    }

    fn answer_session(&mut self, request: &Request) -> Reply {
        let token = request.bearer.clone().unwrap_or_default();
        let signer = self
            .sessions
            .get(&token)
            .and_then(|signer| signer.now(&self.identity));
        let Some(signer) = signer else {
            return Reply::error(401, "session_required");
        };

        match (request.method.as_str(), request.segments().as_slice()) {
            ("GET", ["v1", "identity"]) => page("entries", &self.entries, request.after()),
            _ if matches!(signer, LoginSigner::RevokedDevice(_)) => {
                Reply::error(403, "not_allowed")
            }
            ("POST", ["v1", "identity"]) => self.append(request, signer, token),
            (_, ["v1", "enrollments", ..]) => self.answer_enrollment(request, signer),
            ("GET", ["v1", "heads"]) => self.heads(),
            ("GET", ["v1", "spaces", space, "entries"]) => match self.space(space) {
                Some(space) => page("entries", &space.entries, request.after()),
                None => Reply::error(404, "not_found"),
            },
            ("GET", ["v1", "spaces", space, "key-wraps"]) => {
                self.wraps_for(space, &request.query, signer)
            }
            (method, ["v1", "spaces", space, rest @ ..]) => {
                let LoginSigner::ActiveDevice(device) = signer else {
                    return Reply::error(403, "not_allowed");
                };
                let Some(space_id) = self.space_id(space) else {
                    return Reply::error(404, "not_found");
                };
                self.answer_records(request, method, space_id, rest, device)
            }
            _ => Reply::error(404, "not_found"),
        }
    }

    /// The routes of a space that only an active device may use.
    fn answer_records(
        &mut self,
        request: &Request,
        method: &str,
        space_id: SpaceId,
        rest: &[&str],
        device: DeviceId,
    ) -> Reply {
        let space = &self.spaces[&space_id];

        match (method, rest) {
            ("GET", ["commits"]) => {
                let commits: Vec<_> = space.log.iter().map(|push| push.commit.clone()).collect();
                page("commits", &commits, request.after())
            }
            ("POST", ["envelopes", "read"]) => {
                let ids: Vec<RecordId> =
                    serde_json::from_value(request.json()["record_ids"].clone()).unwrap();
                if ids.len() > 256 {
                    return Reply::error(422, "rejected");
                }
                envelope_answer(space, &ids)
            }
            ("POST", ["commits"]) if self.held.contains(&device) => {
                Reply::error(429, "too_many_requests").header("Retry-After", "30")
            }
            ("POST", ["commits"]) if request.body.len() > ENVELOPE_BYTES => {
                Reply::error(413, "body_too_large")
            }
            ("POST", ["commits"]) => self.push(request, space_id, device),
            ("POST", ["entries"]) if self.held.contains(&device) => {
                Reply::error(429, "too_many_requests").header("Retry-After", "30")
            }
            ("POST", ["entries"]) => self.append_space(request, space_id, device),
            ("POST", ["key-wraps"]) => self.put_wraps(request, space_id, device),
            _ => Reply::error(404, "not_found"),
        }
    }

    fn push(&mut self, request: &Request, space_id: SpaceId, device: DeviceId) -> Reply {
        let push: CommitPush = serde_json::from_slice(&request.body).unwrap();
        if push.commit.author.device_id != device {
            return Reply::error(403, "not_allowed");
        }
        if let Some(refused) = self.over_limits(request, space_id, &push) {
            return refused;
        }
        let space = self.spaces.get_mut(&space_id).unwrap();

        match space.feed.apply_push(&push, &space.chain, &self.identity) {
            Ok(()) => {
                self.limits.pushed += 1;
                for envelope in &push.records {
                    space.envelopes.insert(envelope.record_id, envelope.clone());
                }
                space.log.push(push);
                Reply::new(204, "")
            }
            Err(dbflux_sync_verify::Error::NotNext { .. }) => {
                moved("head_moved", space.feed.head())
            }
            Err(dbflux_sync_verify::Error::SpaceSeqNotHead { .. }) => {
                moved("space_head_moved", space.chain.head())
            }
            Err(_) => Reply::error(422, "rejected"),
        }
    }

    /// The API's "A full space", "A quota of writes" and the time of a body. A
    /// commit that is stored already is not refused.
    fn over_limits(
        &self,
        request: &Request,
        space_id: SpaceId,
        push: &CommitPush,
    ) -> Option<Reply> {
        let space = &self.spaces[&space_id];
        if space.log.iter().any(|held| held.commit == push.commit) {
            return None;
        }
        if self
            .limits
            .slow_above
            .is_some_and(|size| request.body.len() > size)
        {
            return Some(Reply::error(408, "request_timeout"));
        }
        if self
            .limits
            .daily_commits
            .is_some_and(|most| self.limits.pushed >= most)
        {
            return Some(Reply::error(429, "too_many_requests").header("Retry-After", "3000"));
        }
        let most = self.limits.space_commits?;
        let spares = push.records.iter().all(|envelope| {
            space
                .envelopes
                .get(&envelope.record_id)
                .is_some_and(|held| {
                    envelope.ciphertext.as_bytes().len() <= held.ciphertext.as_bytes().len()
                        && if envelope.key_id == held.key_id {
                            envelope.deleted && !held.deleted
                        } else {
                            envelope.deleted == held.deleted
                        }
                })
        });
        let room = if spares { most + most / 5 } else { most };

        (space.log.len() >= room).then(|| Reply::error(422, "space_full"))
    }

    /// `POST /v1/identity`: at most 32 active devices unless recovery adds one,
    /// which it does once per session. A revocation is never refused for room.
    fn append(&mut self, request: &Request, signer: LoginSigner, token: String) -> Reply {
        let entry: IdentityEntry = serde_json::from_value(request.json()["entry"].clone()).unwrap();
        if self.entries.contains(&entry) {
            return Reply::new(204, "");
        }
        let adds = matches!(entry.op, IdentityOp::AddDevice { .. });
        let by_recovery = matches!(signer, LoginSigner::Recovery(_));
        let own = match signer {
            LoginSigner::ActiveDevice(device_id) => entry.signer == Signer::Device { device_id },
            LoginSigner::Recovery(_) => entry.signer == Signer::Recovery && adds,
            LoginSigner::RevokedDevice(_) => false,
        };

        if !own || (by_recovery && self.spent.contains(&token)) {
            return Reply::error(403, "not_allowed");
        }
        if adds && !by_recovery && self.identity.active_devices().count() >= 32 {
            return Reply::error(422, "account_full");
        }
        // "A full identity chain". The one `set_recovery` past 900 for a device
        // that recovery added is not modelled.
        let room = if by_recovery { 1000 } else { 900 };
        if !matches!(entry.op, IdentityOp::RevokeDevice { .. }) && self.entries.len() >= room {
            return Reply::error(422, "account_full");
        }
        let device = match signer {
            LoginSigner::ActiveDevice(device) | LoginSigner::RevokedDevice(device) => device,
            LoginSigner::Recovery(_) => DeviceId::new(Uuid::nil()),
        };
        let spaces: Vec<_> = self
            .spaces
            .values()
            .map(|space| (&space.chain, &space.feed))
            .collect();
        let checked = self.identity.check_server_entry(&entry, &spaces);
        let target = match entry.op {
            IdentityOp::RevokeDevice { device_id, .. } => Some(device_id),
            _ => None,
        };
        if let (Some(target), Err(dbflux_sync_verify::Error::WritesAboveCutoff { .. })) =
            (target, &checked)
        {
            if self.recovery_wraps(&request.json(), &entry, device).is_ok() {
                self.held.insert(target);
            }
            return Reply::error(422, "rejected");
        }
        let wraps = match self.recovery_wraps(&request.json(), &entry, device) {
            Ok(wraps) => wraps,
            Err(refused) => {
                if refused.status == 422 && checked.is_ok() {
                    self.held.extend(target);
                }
                return refused;
            }
        };

        match checked {
            Ok(()) => {
                if by_recovery {
                    self.spent.insert(token);
                }
                self.apply_identity(entry);
                for (space_id, wraps) in wraps {
                    self.store_wraps(space_id, wraps);
                }
                Reply::new(204, "")
            }
            Err(dbflux_sync_verify::Error::NotNext { .. }) => {
                moved("head_moved", self.identity.head())
            }
            Err(_) => Reply::error(422, "rejected"),
        }
    }

    fn space_id(&self, text: &str) -> Option<SpaceId> {
        let space_id = SpaceId::new(Uuid::parse_str(text).ok()?);
        self.spaces.contains_key(&space_id).then_some(space_id)
    }

    fn space(&self, text: &str) -> Option<&ServerSpace> {
        self.space_id(text).map(|space_id| &self.spaces[&space_id])
    }

    fn heads(&self) -> Reply {
        let spaces: Vec<Value> = self
            .spaces
            .iter()
            .map(|(space_id, space)| {
                json!({
                    "space_id": space_id,
                    "space_head": space.chain.head(),
                    "feed_head": space.feed.head(),
                })
            })
            .collect();

        Reply::json(json!({"identity_head": self.identity.head(), "spaces": spaces}))
    }
}

/// What a push may take, and an envelope answer.
const ENVELOPE_BYTES: usize = 16 * 1024 * 1024;

/// The envelopes asked for, in that order, as many as one answer holds and at
/// least one.
fn envelope_answer(space: &ServerSpace, ids: &[RecordId]) -> Reply {
    let mut size = 0;
    let mut records = Vec::new();

    for envelope in ids.iter().filter_map(|id| space.envelopes.get(id)) {
        size += serde_json::to_vec(envelope).unwrap().len() + 1;
        if size > ENVELOPE_BYTES && !records.is_empty() {
            break;
        }
        records.push(envelope);
    }

    Reply::json(json!({ "records": records }))
}

fn moved(code: &str, head: Head) -> Reply {
    Reply::new(
        409,
        serde_json::to_vec(&json!({"error": code, "head": head})).unwrap(),
    )
}

fn page<T: serde::Serialize>(name: &str, list: &[T], after: u64) -> Reply {
    let start = (after as usize).min(list.len());
    let items: Vec<_> = list[start..].iter().take(100).collect();

    Reply::json(json!({ name: items }))
}

type Tamper = Box<dyn FnMut(&mut State, &Request, Reply) -> Reply + Send>;
type Instead = Box<dyn FnMut(&Request) -> Option<Reply> + Send>;
type Before = Arc<dyn Fn(&Request) + Send + Sync>;

/// The double: honest state behind HTTP, and a hook that makes it lie.
#[derive(Clone)]
pub(crate) struct Honest {
    pub(crate) state: Arc<Mutex<State>>,
    tamper: Arc<Mutex<Option<Tamper>>>,
    cut: Arc<Mutex<Option<Cut>>>,
    pub(super) instead: Arc<Mutex<Option<Instead>>>,
    pub(super) before: Arc<Mutex<Option<Before>>>,
    pub(super) events: Arc<Mutex<events::Events>>,
}

/// The connection lost at one request: after `left` more of them, and either
/// after or before the server did what it asked.
pub(crate) struct Cut {
    left: usize,
    done: bool,
}

pub struct World {
    pub(crate) server: TestServer,
    pub(crate) honest: Honest,
    pub(crate) space: SpaceId,
    pub(crate) store: MemoryStore,
    /// One client for the whole test: building one is slow.
    pub(crate) client: Client,
}

impl World {
    /// An account with a laptop (device 1), a phone (device 2) and one space.
    pub(crate) fn new() -> Self {
        let mut state = State::new(1);
        state.add_device(2);
        let space = state.create_space(0x11);

        Self::serving(state, space)
    }

    /// A server with no account yet: the flows create it.
    pub fn empty() -> Self {
        let mut state = State::new(1);
        state.enrolling.unborn = true;

        Self::serving(state, SpaceId::new(id(0)))
    }

    fn serving(state: State, space: SpaceId) -> Self {
        let honest = Honest {
            state: Arc::new(Mutex::new(state)),
            tamper: Arc::default(),
            cut: Arc::default(),
            instead: Arc::default(),
            before: Arc::default(),
            events: Arc::default(),
        };
        let double = honest.clone();
        let origin = Arc::new(std::sync::OnceLock::new());
        let bound = Arc::clone(&origin);
        let server = TestServer::start(move |request| {
            if request.path == events::PATH {
                return double.answer_events(request);
            }
            // No lock is held while it runs, so it may make requests of its own.
            let before = double.before.lock().unwrap().clone();
            if let Some(before) = before {
                before(request);
            }
            let mut state = double.state.lock().unwrap();
            let mut cut = double.cut.lock().unwrap();
            if cut.as_ref().is_some_and(|cut| cut.left == 0) {
                if cut.take().is_some_and(|cut| cut.done) {
                    state.answer(request, bound.get().unwrap());
                }
                return Reply::dropped();
            }
            if let Some(cut) = cut.as_mut() {
                cut.left -= 1;
            }
            if let Some(instead) = double.instead.lock().unwrap().as_mut()
                && let Some(reply) = instead(request)
            {
                return reply;
            }
            let reply = state.answer(request, bound.get().unwrap());
            match double.tamper.lock().unwrap().as_mut() {
                Some(tamper) => tamper(&mut state, request, reply),
                None => reply,
            }
        });
        origin.set(server.origin.clone()).unwrap();
        let client = Client::new(server.origin.clone()).unwrap();

        Self {
            client,
            server,
            honest,
            space,
            store: MemoryStore::default(),
        }
    }

    pub(crate) fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.honest.state.lock().unwrap()
    }

    pub(crate) fn tamper(
        &self,
        tamper: impl FnMut(&mut State, &Request, Reply) -> Reply + Send + 'static,
    ) {
        *self.honest.tamper.lock().unwrap() = Some(Box::new(tamper));
    }

    /// Loses the connection at the request after the next `left`, once.
    pub fn cut_after(&self, left: usize, done: bool) {
        *self.honest.cut.lock().unwrap() = Some(Cut { left, done });
    }

    /// Whether the cut was not reached.
    pub fn cut_pending(&self) -> bool {
        self.honest.cut.lock().unwrap().take().is_some()
    }

    pub fn honest_again(&self) {
        *self.honest.tamper.lock().unwrap() = None;
        *self.honest.instead.lock().unwrap() = None;
        *self.honest.before.lock().unwrap() = None;
    }

    pub(crate) fn commit(&self, writer: u8, record: u32) {
        let space = self.space;
        self.state().commit(space, writer, record);
    }

    pub(crate) fn session(&self, device: u8) -> Session {
        let state = self.state();
        let signer = SignerKeys::Device {
            device_id: device_id(device),
            keys: state.keys(device),
        };
        let client = Client::new(self.server.origin.clone()).unwrap();

        Session::new(client, state.account_id, signer)
    }

    pub(crate) fn open(&self, device: u8) -> Result<Replica<MemoryStore>, crate::OpenError> {
        let (account_id, entry) = {
            let state = self.state();
            (state.account_id, state.device_entry(device))
        };

        Replica::open(
            account_id,
            entry,
            Some(self.anchor(device)),
            self.store.clone(),
        )
    }

    /// The anchor a device would hold: the laptop made the account, the others
    /// were approved by it.
    pub(crate) fn anchor(&self, device: u8) -> Anchor {
        if device == 1 {
            Anchor::created(self.state().entries[0].clone())
        } else {
            Anchor::joined(self.reply())
        }
    }

    /// The enrollment reply at the server's current heads.
    pub(crate) fn reply(&self) -> EnrollmentReply {
        let state = self.state();
        let spaces = state
            .spaces
            .iter()
            .map(|(space_id, space)| SpaceHeads {
                space_id: *space_id,
                space_head: space.chain.head(),
                feed_head: space.feed.head(),
            })
            .collect();

        EnrollmentReply {
            account_id: state.account_id,
            identity_head: state.identity.head(),
            spaces,
        }
    }

    /// The laptop's replica and session.
    pub(crate) fn laptop(&self) -> (Replica<MemoryStore>, Session) {
        (self.open(1).unwrap(), self.session(1))
    }
}
