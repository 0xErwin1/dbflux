//! The single error type of this crate. Every variant names the violated rule
//! and the `seq` involved.

use dbflux_sync_protocol::{AccountId, DeviceId, KeyId, RecordId, SpaceId};

/// The kind of message a rule was applied to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Subject {
    IdentityEntry,
    SpaceEntry,
    Commit,
    Record,
    KeyWrap,
}

impl std::fmt::Display for Subject {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Subject::IdentityEntry => "identity entry",
            Subject::SpaceEntry => "space entry",
            Subject::Commit => "commit",
            Subject::Record => "record",
            Subject::KeyWrap => "key wrap",
        })
    }
}

/// A rejected message.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("{subject} at seq {seq} is malformed: {source}")]
    Malformed {
        subject: Subject,
        seq: u64,
        source: dbflux_sync_protocol::Error,
    },

    #[error("{subject} does not extend the head: expected seq {expected}, found {found}")]
    NotNext {
        subject: Subject,
        expected: u64,
        found: u64,
    },

    #[error("{subject} at seq {seq} does not link to the hash of the one before it")]
    PrevMismatch { subject: Subject, seq: u64 },

    #[error("{subject} at seq {seq} has an invalid signature")]
    BadSignature { subject: Subject, seq: u64 },

    #[error("identity entry at seq {seq}: the recovery key it names did not accept it")]
    BadRecoveryAcceptance { seq: u64 },

    /// `field` is the key of the entry that is of small order.
    #[error("identity entry at seq {seq}: its {field} is a key of small order")]
    SmallOrderKey { seq: u64, field: &'static str },

    #[error("identity entry at seq {seq}: the recovery key in force did not authorize the new one")]
    BadRecoveryAuthorization { seq: u64 },

    #[error("identity entry at seq {seq}: its {field} is not a key in its canonical encoding")]
    NonCanonicalKey { seq: u64, field: &'static str },

    #[error("the login is malformed: {source}")]
    MalformedLogin { source: dbflux_sync_protocol::Error },

    #[error("the login is signed by device {device_id}, which the chain never added")]
    UnknownLoginDevice { device_id: DeviceId },

    #[error("the login has an invalid signature")]
    BadLoginSignature,

    #[error(
        "identity entry at seq {seq} has no cutoff for space {space_id}, which the revoked device wrote to"
    )]
    RevocationLeavesOutSpace { seq: u64, space_id: SpaceId },

    /// `cutoff_seq` names a space entry or a commit the server does not have, or
    /// has with another hash.
    #[error(
        "identity entry at seq {seq} has a cutoff at {subject} seq {cutoff_seq} of space {space_id} that does not match"
    )]
    CutoffNotHeld {
        seq: u64,
        space_id: SpaceId,
        subject: Subject,
        cutoff_seq: u64,
    },

    #[error(
        "identity entry at seq {seq}: the revoked device wrote {subject} {written_seq} of space {space_id}, above its cutoff"
    )]
    WritesAboveCutoff {
        seq: u64,
        space_id: SpaceId,
        subject: Subject,
        written_seq: u64,
    },

    #[error("the enrollment reply is malformed: {source}")]
    MalformedReply { source: dbflux_sync_protocol::Error },

    #[error("the chain does not add device {device_id} with the generated keys by the named head")]
    JoinDeviceMismatch { device_id: DeviceId },

    #[error("device {device_id} was revoked before it joined")]
    JoinDeviceRevoked { device_id: DeviceId },

    #[error("the enrollment reply names space {space_id}, whose chains were not given")]
    JoinSpaceMissing { space_id: SpaceId },

    /// The chain shown is behind the reply.
    #[error("the {subject} chain ends at seq {head}, before the named head at seq {named}")]
    JoinHeadNotReached {
        subject: Subject,
        named: u64,
        head: u64,
    },

    #[error("the {subject} chain has another hash at seq {seq} than the reply names")]
    JoinHeadMismatch { subject: Subject, seq: u64 },

    #[error("identity entry at seq {seq} is signed by device {device_id}, which is not active")]
    SignerNotActive { seq: u64, device_id: DeviceId },

    #[error("identity entry at seq {seq} adds device {device_id}, whose id was already used")]
    DeviceIdReused { seq: u64, device_id: DeviceId },

    #[error("identity entry at seq {seq} revokes device {device_id}, which is not active")]
    RevokedDeviceNotActive { seq: u64, device_id: DeviceId },

    #[error("{subject} at seq {seq} is from account {account_id}, not a member of the space")]
    ForeignAccount {
        subject: Subject,
        seq: u64,
        account_id: AccountId,
    },

    #[error("{subject} at seq {seq} names identity seq {identity_seq}, beyond the verified chain")]
    UnknownIdentitySeq {
        subject: Subject,
        seq: u64,
        identity_seq: u64,
    },

    #[error("{subject} at seq {seq} has another identity head at identity seq {identity_seq}")]
    IdentityHeadMismatch {
        subject: Subject,
        seq: u64,
        identity_seq: u64,
    },

    #[error("{subject} at seq {seq}: device {device_id} was not active at its identity seq")]
    AuthorDeviceNotActive {
        subject: Subject,
        seq: u64,
        device_id: DeviceId,
    },

    #[error("{subject} at seq {seq} names a lower identity seq than the one before it")]
    IdentitySeqWentBack { subject: Subject, seq: u64 },

    #[error("commit at seq {seq} names a lower space seq than the one before it")]
    SpaceSeqWentBack { seq: u64 },

    /// Only a server refuses this: a reader accepts older positions.
    #[error("commit at seq {seq} names space seq {space_seq}, but the space head is at {head}")]
    SpaceSeqNotHead { seq: u64, space_seq: u64, head: u64 },

    #[error("{subject} at seq {seq} names space seq {space_seq}, beyond the verified chain")]
    UnknownSpaceSeq {
        subject: Subject,
        seq: u64,
        space_seq: u64,
    },

    #[error("{subject} at seq {seq} has another space head at space seq {space_seq}")]
    SpaceHeadMismatch {
        subject: Subject,
        seq: u64,
        space_seq: u64,
    },

    /// `last_seq` is `None` when the revocation has no cutoff for the space.
    #[error(
        "{subject} at seq {seq} is by revoked device {device_id}, above its cutoff {last_seq:?}"
    )]
    RevokedWriter {
        subject: Subject,
        seq: u64,
        device_id: DeviceId,
        last_seq: Option<u64>,
    },

    #[error("{subject} at seq {seq} does not have the hash a revocation cutoff names")]
    CutoffHashMismatch { subject: Subject, seq: u64 },

    #[error("the {subject} chain ends at seq {head}, below the cutoff at seq {seq}")]
    CutoffNotReached {
        subject: Subject,
        seq: u64,
        head: u64,
    },

    #[error("space entry at seq {seq} introduces key {key_id} a second time")]
    KeyIdReused { seq: u64, key_id: KeyId },

    #[error("space entry at seq {seq} introduces a second record-ids key {key_id}")]
    SecondRecordIdsKey { seq: u64, key_id: KeyId },

    #[error("space entry at seq {seq} retires the record-ids key {key_id}")]
    RecordIdsKeyRetired { seq: u64, key_id: KeyId },

    #[error("space entry at seq {seq} retires key {key_id}, which was never introduced")]
    RetiredKeyUnknown { seq: u64, key_id: KeyId },

    #[error("space entry at seq {seq} retires key {key_id}, which is already retired")]
    KeyAlreadyRetired { seq: u64, key_id: KeyId },

    #[error("commit at seq {seq}: the space had no record-ids key at space seq {space_seq}")]
    RecordIdsKeyMissing { seq: u64, space_seq: u64 },

    #[error("record {record_id} at seq {seq} is not the envelope its ref hashes")]
    EnvelopeHashMismatch { seq: u64, record_id: RecordId },

    #[error("record {record_id} at seq {seq} has version {found}, expected {expected}")]
    VersionNotNext {
        seq: u64,
        record_id: RecordId,
        expected: u64,
        found: u64,
    },

    #[error(
        "record {record_id} at seq {seq} is sealed with key {key_id}, not a usable records key"
    )]
    RecordKeyNotUsable {
        seq: u64,
        record_id: RecordId,
        key_id: KeyId,
    },

    #[error("record {record_id} was not written by the account and device of commit {seq}")]
    RecordWriterMismatch { seq: u64, record_id: RecordId },

    /// Only a server refuses this: the revoked device holds the key.
    #[error(
        "commit at seq {seq} uses key {key_id}, introduced before the revocation at identity seq {revocation_seq}"
    )]
    KeyPredatesRevocation {
        seq: u64,
        key_id: KeyId,
        revocation_seq: u64,
    },

    #[error("no applied commit wrote record {record_id}")]
    UnknownRecord { record_id: RecordId },

    /// `seq` is that of the commit that wrote the known version. A lower `found`
    /// is a superseded envelope.
    #[error(
        "record {record_id}: envelope has version {found}, commit {seq} wrote version {expected}"
    )]
    WrongRecordVersion {
        seq: u64,
        record_id: RecordId,
        expected: u64,
        found: u64,
    },

    #[error("the identity chain of account {found} is not that of account {expected}")]
    OtherAccount {
        expected: AccountId,
        found: AccountId,
    },

    #[error("the identity chain does not contain the head at seq {seq} already relied on")]
    StaleIdentityChain { seq: u64 },

    #[error("the space chain of space {found} is not that of space {expected}")]
    OtherSpace { expected: SpaceId, found: SpaceId },

    #[error("the space chain does not contain the head at seq {seq} already relied on")]
    StaleSpaceChain { seq: u64 },

    #[error("key wrap at space seq {seq} is not addressed to this reader")]
    WrapNotForReader { seq: u64 },

    #[error("key wrap at space seq {seq}: key {key_id} was not introduced by then")]
    WrapKeyNotIntroduced { seq: u64, key_id: KeyId },

    #[error("key wrap at space seq {seq}: key {key_id} has another purpose")]
    WrapPurposeMismatch { seq: u64, key_id: KeyId },

    #[error("key wrap at space seq {seq}: key {key_id} is retired")]
    WrapKeyRetired { seq: u64, key_id: KeyId },

    #[error("key wrap at space seq {seq}: sender device {device_id} has been revoked")]
    WrapSenderRevoked { seq: u64, device_id: DeviceId },
}
