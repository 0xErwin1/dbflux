//! Scenario builder: deterministic keys and real signatures, so a test reads as
//! a story of who signed what.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use dbflux_sync_protocol::{
    AccountId, Author, Ciphertext, Commit, CommitPush, DeviceEntry, DeviceId, DeviceRole, Hash,
    Head, IdentityEntry, IdentityOp, KeyCommitment, KeyId, KeyPurpose, KeyRecipient, KeyWrap,
    Nonce, PublicKey, RecordEnvelope, RecordId, RecordRef, Signature, Signer, SpaceCutoff,
    SpaceEntry, SpaceId, SpaceOp, Suite, UnacceptedIdentityEntry, UnacceptedOp, UnsignedCommit,
    UnsignedIdentityEntry, UnsignedKeyWrap, UnsignedRecordEnvelope, UnsignedSpaceEntry, WrappedKey,
    recovery_authorization_input,
};
use ed25519_dalek::{Signer as _, SigningKey};
use uuid::Uuid;

use crate::{Feed, IdentityChain, SpaceChain, crypto};

pub(crate) fn uuid(byte: u8) -> Uuid {
    Uuid::from_bytes([byte; 16])
}

pub(crate) fn key(seed: u8) -> SigningKey {
    SigningKey::from_bytes(&[seed; 32])
}

pub(crate) fn public(key: &SigningKey) -> PublicKey {
    PublicKey::new(key.verifying_key().to_bytes())
}

pub(crate) fn sign(key: &SigningKey, input: &[u8]) -> Signature {
    Signature::new(key.sign(input).to_bytes())
}

/// A test-only device: its id and signing key derive from one byte.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Dev(pub(crate) u8);

impl Dev {
    pub(crate) fn id(self) -> DeviceId {
        DeviceId::new(uuid(self.0))
    }

    pub(crate) fn signing_key(self) -> SigningKey {
        key(self.0)
    }

    pub(crate) fn entry(self) -> DeviceEntry {
        DeviceEntry {
            device_id: self.id(),
            sign_public: public(&self.signing_key()),
            kem_public: kem_bytes(self.0),
            role: DeviceRole::Full,
        }
    }
}

pub(crate) const LAPTOP: Dev = Dev(1);
pub(crate) const PHONE: Dev = Dev(2);
pub(crate) const TABLET: Dev = Dev(3);

pub(crate) const RECOVERY_SEED: u8 = 90;

/// The KEM half of the phrase that `seed` stands for. Nothing is sealed to it.
pub(crate) fn recovery_kem(seed: u8) -> PublicKey {
    kem_bytes(seed ^ 0x80)
}

/// `byte` repeated, as an X25519 key in its canonical encoding.
fn kem_bytes(byte: u8) -> PublicKey {
    let mut bytes = [byte; 32];
    bytes[31] &= 0x7f;

    PublicKey::new(bytes)
}

pub(crate) fn account() -> AccountId {
    AccountId::new(uuid(0xaa))
}

/// Who signs an identity entry, and with which key.
pub(crate) enum By {
    Device(Dev),
    Recovery(u8),
    /// Names a device but signs with another key, as a server would have to.
    Forged(Dev),
}

impl By {
    fn signer(&self) -> Signer {
        match self {
            By::Device(dev) | By::Forged(dev) => Signer::Device {
                device_id: dev.id(),
            },
            By::Recovery(_) => Signer::Recovery,
        }
    }

    fn key(&self) -> SigningKey {
        match self {
            By::Device(dev) => dev.signing_key(),
            By::Recovery(seed) => key(*seed),
            By::Forged(_) => key(0xee),
        }
    }
}

/// What an entry does. An operation that names a recovery key is only complete
/// once that key has signed the entry it ends up in.
pub(crate) enum Change {
    /// Taken as it is, acceptance included.
    Op(IdentityOp),
    Accepted {
        op: UnacceptedOp,
        by_seed: u8,
    },
    /// A `set_recovery` authorized by the phrase of `from_seed` and accepted by
    /// that of `by_seed`, both for the place the entry ends up in.
    Replacement {
        from_seed: u8,
        recovery_sign_public: PublicKey,
        recovery_kem_public: PublicKey,
        by_seed: u8,
    },
}

impl From<IdentityOp> for Change {
    fn from(op: IdentityOp) -> Self {
        Change::Op(op)
    }
}

pub(crate) fn signed_entry(
    account_id: AccountId,
    seq: u64,
    prev: Hash,
    by: By,
    change: impl Into<Change>,
) -> IdentityEntry {
    let signer = by.signer();
    let change = match change.into() {
        Change::Replacement {
            from_seed,
            recovery_sign_public,
            recovery_kem_public,
            by_seed,
        } => {
            let input = recovery_authorization_input(
                &account_id,
                seq,
                &prev,
                &recovery_sign_public,
                &recovery_kem_public,
            )
            .unwrap();

            Change::Accepted {
                op: UnacceptedOp::SetRecovery {
                    recovery_sign_public,
                    recovery_kem_public,
                    recovery_authorization: sign(&key(from_seed), &input),
                },
                by_seed,
            }
        }
        change => change,
    };
    let unsigned = match change {
        Change::Op(op) => UnsignedIdentityEntry {
            seq,
            prev,
            signer,
            created_at_ms: 0,
            op,
        },
        Change::Accepted { op, by_seed } => {
            let unaccepted = UnacceptedIdentityEntry {
                seq,
                prev,
                signer,
                created_at_ms: 0,
                op,
            };
            let input = unaccepted.acceptance_input(&account_id).unwrap();

            unaccepted.with_acceptance(sign(&key(by_seed), &input))
        }
        Change::Replacement { .. } => unreachable!("turned into an accepted change above"),
    };
    let input = unsigned.signature_input(&account_id).unwrap();

    unsigned.with_signature(sign(&by.key(), &input))
}

pub(crate) fn genesis_entry(account_id: AccountId, first: Dev) -> IdentityEntry {
    let change = Change::Accepted {
        op: UnacceptedOp::Genesis {
            first_device: first.entry(),
            recovery_sign_public: public(&key(RECOVERY_SEED)),
            recovery_kem_public: recovery_kem(RECOVERY_SEED),
        },
        by_seed: RECOVERY_SEED,
    };

    signed_entry(account_id, 1, Hash::ZERO, By::Device(first), change)
}

/// The next entry of `chain`, signed but not applied.
pub(crate) fn next_entry(
    chain: &IdentityChain,
    by: By,
    change: impl Into<Change>,
) -> IdentityEntry {
    let head = chain.head();

    signed_entry(chain.account_id(), head.seq + 1, head.hash, by, change)
}

pub(crate) fn append(
    chain: &mut IdentityChain,
    by: By,
    change: impl Into<Change>,
) -> IdentityEntry {
    let entry = next_entry(chain, by, change);
    chain.extend(&entry).unwrap();
    entry
}

/// The account's chain with the laptop as its first device.
pub(crate) fn laptop_chain() -> IdentityChain {
    IdentityChain::genesis(account(), &genesis_entry(account(), LAPTOP)).unwrap()
}

/// Laptop and phone, both active (head seq 2).
pub(crate) fn two_device_chain() -> IdentityChain {
    let mut chain = laptop_chain();
    append(&mut chain, By::Device(LAPTOP), add(PHONE));
    chain
}

pub(crate) fn add(dev: Dev) -> IdentityOp {
    IdentityOp::AddDevice {
        device: dev.entry(),
    }
}

pub(crate) fn revoke(dev: Dev, wipe: bool, cutoffs: Vec<SpaceCutoff>) -> IdentityOp {
    IdentityOp::RevokeDevice {
        device_id: dev.id(),
        wipe,
        cutoffs,
    }
}

/// Replaces the first phrase with that of `seed`.
pub(crate) fn set_recovery(seed: u8) -> Change {
    replace_recovery(RECOVERY_SEED, seed)
}

pub(crate) fn replace_recovery(from_seed: u8, seed: u8) -> Change {
    Change::Replacement {
        from_seed,
        recovery_sign_public: public(&key(seed)),
        recovery_kem_public: recovery_kem(seed),
        by_seed: seed,
    }
}

pub(crate) const RECORDS_KEY: u8 = 0x51;
pub(crate) const IDS_KEY: u8 = 0x52;
pub(crate) const NEW_KEY: u8 = 0x53;

pub(crate) fn space_id() -> SpaceId {
    SpaceId::new(uuid(0x11))
}

pub(crate) fn key_id(byte: u8) -> KeyId {
    KeyId::new(uuid(byte))
}

pub(crate) fn record_id(byte: u8) -> RecordId {
    RecordId::new(uuid(byte))
}

pub(crate) fn introduce(key: u8, purpose: KeyPurpose) -> SpaceOp {
    SpaceOp::IntroduceKey {
        key_id: key_id(key),
        purpose,
        commitment: commitment(key),
    }
}

/// The verifier does not look inside a commitment, so any bytes serve.
pub(crate) fn commitment(key: u8) -> KeyCommitment {
    KeyCommitment::new([key; 32])
}

pub(crate) fn retire(key: u8) -> SpaceOp {
    SpaceOp::RetireKey {
        key_id: key_id(key),
    }
}

/// `writer` writing from the newest identity entry of `identity`.
pub(crate) fn author(identity: &IdentityChain, writer: Dev) -> Author {
    claiming(identity, writer, identity.head().seq)
}

/// `writer` claiming it only knew the chain up to `identity_seq`.
pub(crate) fn claiming(identity: &IdentityChain, writer: Dev, identity_seq: u64) -> Author {
    Author {
        account_id: identity.account_id(),
        device_id: writer.id(),
        identity_seq,
        identity_head: identity.hash_at(identity_seq).unwrap_or(Hash::new([7; 32])),
    }
}

pub(crate) fn space_entry(at: Head, author: Author, signer: Dev, op: SpaceOp) -> SpaceEntry {
    let unsigned = UnsignedSpaceEntry {
        seq: at.seq + 1,
        prev: at.hash,
        author,
        created_at_ms: 0,
        op,
    };
    let input = unsigned.signature_input(&space_id()).unwrap();

    unsigned.with_signature(sign(&signer.signing_key(), &input))
}

pub(crate) fn head_after(entry: &SpaceEntry) -> Head {
    Head {
        seq: entry.seq,
        hash: crypto::sha256(&entry.hash_input(&space_id()).unwrap()),
    }
}

/// `create`, the records key and the record-ids key, written by `creator`.
pub(crate) fn new_space_entries(identity: &IdentityChain, creator: Dev) -> Vec<SpaceEntry> {
    let mut at = Head {
        seq: 0,
        hash: Hash::ZERO,
    };

    [
        SpaceOp::Create {},
        introduce(RECORDS_KEY, KeyPurpose::Records),
        introduce(IDS_KEY, KeyPurpose::RecordIds),
    ]
    .into_iter()
    .map(|op| {
        let entry = space_entry(at, author(identity, creator), creator, op);
        at = head_after(&entry);
        entry
    })
    .collect()
}

/// Version `version` of record `record`, sealed under `sealed_under`.
pub(crate) fn envelope(writer: Dev, record: u8, version: u64, sealed_under: u8) -> RecordEnvelope {
    let unsigned = UnsignedRecordEnvelope {
        suite: Suite::V1,
        record_id: record_id(record),
        version,
        key_id: key_id(sealed_under),
        deleted: false,
        account_id: account(),
        device_id: writer.id(),
        nonce: Nonce::new([record; 24]),
        ciphertext: Ciphertext::new(vec![record; 16 + 256]),
    };
    let input = unsigned.signature_input(&space_id()).unwrap();

    unsigned.with_signature(sign(&writer.signing_key(), &input))
}

pub(crate) fn reference(envelope: &RecordEnvelope) -> RecordRef {
    RecordRef {
        record_id: envelope.record_id,
        version: envelope.version,
        envelope_hash: crypto::sha256(&envelope.hash_input(&space_id()).unwrap()),
    }
}

/// A commit on top of `at`, signed by `signer`.
pub(crate) fn push(
    at: Head,
    author: Author,
    signer: Dev,
    space_at: Head,
    records: Vec<RecordEnvelope>,
) -> CommitPush {
    let unsigned = UnsignedCommit {
        seq: at.seq + 1,
        prev: at.hash,
        author,
        space_seq: space_at.seq,
        space_head: space_at.hash,
        created_at_ms: 0,
        records: records.iter().map(reference).collect(),
    };
    let input = unsigned.signature_input(&space_id()).unwrap();

    CommitPush {
        commit: unsigned.with_signature(sign(&signer.signing_key(), &input)),
        records,
    }
}

pub(crate) fn commits(pushes: &[CommitPush]) -> Vec<Commit> {
    pushes.iter().map(|push| push.commit.clone()).collect()
}

pub(crate) fn head_of(push: &CommitPush) -> Head {
    Head {
        seq: push.commit.seq,
        hash: crypto::sha256(&push.commit.hash_input(&space_id()).unwrap()),
    }
}

pub(crate) fn key_wrap(
    sender: Author,
    signer: Dev,
    recipient: KeyRecipient,
    wrapped_key: u8,
    purpose: KeyPurpose,
    space_at: Head,
) -> KeyWrap {
    let unsigned = UnsignedKeyWrap {
        suite: Suite::V1,
        key_id: key_id(wrapped_key),
        purpose,
        recipient,
        sender,
        space_seq: space_at.seq,
        space_head: space_at.hash,
        wrapped: WrappedKey::new(vec![1; 48]),
    };
    let input = unsigned.signature_input(&space_id()).unwrap();

    unsigned.with_signature(sign(&signer.signing_key(), &input))
}

/// One client's view: laptop and phone, and a space the laptop created.
#[derive(Debug, Clone)]
pub(crate) struct World {
    pub(crate) identity: IdentityChain,
    pub(crate) space: SpaceChain,
    pub(crate) feed: Feed,
    pub(crate) entries: Vec<SpaceEntry>,
    pub(crate) log: Vec<CommitPush>,
    /// The newest records key introduced through `space_op`.
    pub(crate) records_key: u8,
}

impl World {
    pub(crate) fn new() -> Self {
        let identity = two_device_chain();
        let entries = new_space_entries(&identity, LAPTOP);
        let space = SpaceChain::open(space_id(), &entries, &identity).unwrap();

        Self {
            identity,
            feed: Feed::new(&space),
            space,
            entries,
            log: Vec::new(),
            records_key: RECORDS_KEY,
        }
    }

    pub(crate) fn author(&self, writer: Dev) -> Author {
        author(&self.identity, writer)
    }

    /// The commits of the log, as a client reads them.
    pub(crate) fn commits(&self) -> Vec<Commit> {
        commits(&self.log)
    }

    /// The next commit on the applied head, not applied.
    pub(crate) fn next(&self, writer: Dev, records: Vec<RecordEnvelope>) -> CommitPush {
        push(
            self.feed.head(),
            self.author(writer),
            writer,
            self.space.head(),
            records,
        )
    }

    pub(crate) fn commit(&mut self, writer: Dev, record: u8, version: u64) {
        let commit = self.next(
            writer,
            vec![envelope(writer, record, version, self.records_key)],
        );
        self.apply(commit);
    }

    pub(crate) fn apply(&mut self, commit: CommitPush) {
        self.feed
            .apply_push(&commit, &self.space, &self.identity)
            .unwrap();
        self.log.push(commit);
    }

    pub(crate) fn next_space(&self, writer: Dev, op: SpaceOp) -> SpaceEntry {
        space_entry(self.space.head(), self.author(writer), writer, op)
    }

    pub(crate) fn space_op(&mut self, writer: Dev, op: SpaceOp) {
        if let SpaceOp::IntroduceKey {
            key_id,
            purpose: KeyPurpose::Records,
            ..
        } = op
        {
            self.records_key = key_id.as_uuid().as_bytes()[0];
        }

        let entry = self.next_space(writer, op);
        self.space
            .extend(std::slice::from_ref(&entry), &self.identity)
            .unwrap();
        self.entries.push(entry);
    }

    /// The laptop introduces a new records key, as after a revocation.
    pub(crate) fn rotate(&mut self) {
        self.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    }

    /// A cutoff at the current heads.
    pub(crate) fn cutoff(&self) -> SpaceCutoff {
        cutoff(self.space.head(), self.feed.head())
    }

    /// The laptop revokes the phone, cutting off at the current heads.
    pub(crate) fn revoke_phone(&mut self) {
        let cutoffs = vec![self.cutoff()];
        self.revoke_phone_with(cutoffs);
    }

    pub(crate) fn revoke_phone_with(&mut self, cutoffs: Vec<SpaceCutoff>) {
        append(
            &mut self.identity,
            By::Device(LAPTOP),
            revoke(PHONE, false, cutoffs),
        );
    }
}

pub(crate) fn cutoff(space_at: Head, feed_at: Head) -> SpaceCutoff {
    SpaceCutoff {
        space_id: space_id(),
        last_space_seq: space_at.seq,
        last_space_head: space_at.hash,
        last_feed_seq: feed_at.seq,
        last_feed_head: feed_at.hash,
    }
}

/// The one space of a [`World`], as a server holds it.
pub(crate) fn held(world: &World) -> [(&SpaceChain, &Feed); 1] {
    [(&world.space, &world.feed)]
}

/// A new space with the id `space_id`, created by the first device of
/// `identity`.
pub(crate) fn empty_space(
    space_id: SpaceId,
    identity: &IdentityChain,
    creator: Dev,
) -> (SpaceChain, Feed) {
    let unsigned = UnsignedSpaceEntry {
        seq: 1,
        prev: Hash::ZERO,
        author: author(identity, creator),
        created_at_ms: 0,
        op: SpaceOp::Create {},
    };
    let input = unsigned.signature_input(&space_id).unwrap();
    let entry = unsigned.with_signature(sign(&creator.signing_key(), &input));
    let space = SpaceChain::open(space_id, &[entry], identity).unwrap();
    let feed = Feed::new(&space);

    (space, feed)
}

/// The account of someone else, and a space of theirs under [`space_id`].
pub(crate) fn foreign_space() -> (AccountId, SpaceChain, Feed) {
    let other = AccountId::new(uuid(0xbb));
    let theirs = IdentityChain::genesis(other, &genesis_entry(other, TABLET)).unwrap();
    let (space, feed) = empty_space(space_id(), &theirs, TABLET);

    (other, space, feed)
}
