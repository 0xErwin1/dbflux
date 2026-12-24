//! The single error type of this crate. Every variant names the violated rule.

use uuid::Uuid;

/// A violated rule of the sync protocol.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("unknown suite id {0}")]
    UnknownSuite(u8),

    #[error("unknown device role {0}")]
    UnknownDeviceRole(u8),

    #[error("unknown key purpose {0}")]
    UnknownKeyPurpose(u8),

    #[error("invalid collection name {name:?}: it must match [a-z][a-z0-9_]{{0,63}}")]
    InvalidCollectionName { name: String },

    #[error("a local id must be 1 to {limit} bytes, got {len}")]
    InvalidLocalId { len: usize, limit: usize },

    #[error("{what} must be {expected} bytes, got {actual}")]
    WrongLength {
        what: &'static str,
        expected: usize,
        actual: usize,
    },

    #[error("invalid base64: {0}")]
    InvalidBase64(#[from] base64::DecodeError),

    #[error("invalid uuid {value:?}: it must be a lowercase hyphenated uuid")]
    InvalidUuid { value: String },

    #[error("a length of {len} does not fit the u32 length prefix")]
    LengthOverflow { len: usize },

    #[error("sequence number must be at least 1")]
    SequenceZero,

    #[error("the first entry must have a prev of 32 zero bytes")]
    FirstPrevNotZero,

    #[error("prev must not be 32 zero bytes after the first entry")]
    PrevZeroAfterFirst,

    #[error("a head with seq 0 is the empty feed, so its hash must be 32 zero bytes")]
    EmptyFeedHeadHashNotZero,

    #[error("{field} {value} is not below 2^53")]
    IntegerOutOfRange { field: &'static str, value: u64 },

    #[error("{field} {value} is not strictly between -2^53 and 2^53")]
    TimestampOutOfRange { field: &'static str, value: i64 },

    #[error("identity_seq must be at least 1")]
    IdentitySeqZero,

    #[error("{field} must be at least 1")]
    SpaceSeqZero { field: &'static str },

    #[error("a wrapped key must not be empty")]
    WrappedKeyEmpty,

    #[error("a commit must carry at least one record")]
    EmptyCommit,

    #[error("a commit carries {count} records, the limit is {limit}")]
    TooManyRecords { count: usize, limit: usize },

    #[error("record {record_id} appears twice in one commit")]
    DuplicateRecordRef { record_id: Uuid },

    #[error("a record version must be at least 1")]
    VersionZero,

    #[error("ciphertext of {len} bytes exceeds the limit of {limit}")]
    CiphertextTooLarge { len: usize, limit: usize },

    #[error("ciphertext of {len} bytes is not a 16-byte tag plus a non-zero multiple of 256 bytes")]
    CiphertextBadLength { len: usize },

    #[error("wrapped key of {len} bytes exceeds the limit of {limit}")]
    WrappedKeyTooLarge { len: usize, limit: usize },

    #[error("push carries {envelopes} record envelopes for {refs} record refs")]
    PushRecordCountMismatch { envelopes: usize, refs: usize },

    #[error("push has no record envelope for ref {record_id}")]
    PushMissingEnvelope { record_id: Uuid },

    #[error("record {record_id} has version {envelope} but its ref says {reference}")]
    PushVersionMismatch {
        record_id: Uuid,
        envelope: u64,
        reference: u64,
    },

    #[error(
        "record {record_id} was written by account {envelope} but the commit's account is {commit}"
    )]
    PushAccountMismatch {
        record_id: Uuid,
        envelope: Uuid,
        commit: Uuid,
    },

    #[error(
        "record {record_id} was written by device {envelope} but the commit's device is {commit}"
    )]
    PushDeviceMismatch {
        record_id: Uuid,
        envelope: Uuid,
        commit: Uuid,
    },

    #[error("a genesis entry is only allowed at seq 1, found at seq {seq}")]
    GenesisNotFirst { seq: u64 },

    #[error("the entry at seq 1 must be a genesis entry")]
    FirstEntryNotGenesis,

    #[error("a genesis entry must be signed by the device it introduces")]
    GenesisSignerMismatch,

    #[error("the first entry of a space must be a create entry")]
    FirstSpaceEntryNotCreate,

    #[error("a create entry is only allowed at seq 1, found at seq {seq}")]
    SpaceCreateNotFirst { seq: u64 },

    #[error("a revocation carries {count} space cutoffs, the limit is {limit}")]
    TooManyCutoffs { count: usize, limit: usize },

    #[error("space {space_id} appears twice in one revocation")]
    DuplicateSpaceCutoff { space_id: Uuid },

    #[error("the recovery signer is not allowed for {op}")]
    RecoverySignerNotAllowed { op: &'static str },

    #[error("an origin of {len} bytes exceeds the limit of {limit}")]
    OriginTooLong { len: usize, limit: usize },

    /// The rejected text is not carried: it can hold user info.
    #[error("invalid origin: {reason}")]
    InvalidOrigin { reason: &'static str },

    /// No enrollment code error carries any part of the code.
    #[error("an enrollment code holds only Crockford base32 characters, hyphens and spaces")]
    EnrollmentCodeCharacter,

    #[error("an enrollment code has 26 characters, got {len}")]
    EnrollmentCodeLength { len: usize },

    #[error("the last two bits of an enrollment code must be zero")]
    EnrollmentCodeTrailingBits,

    #[error("enrollment ciphertext of {len} bytes holds nothing besides the 16-byte tag")]
    EnrollmentCiphertextTooShort { len: usize },

    /// No device name error carries the name: only the sealed request may.
    #[error("a device name must be 1 to {limit} bytes, got {len}")]
    DeviceNameLength { len: usize, limit: usize },

    #[error("a device name cannot hold control, line separator or invisible format characters")]
    DeviceNameCharacter,

    #[error("a device name cannot start or end with a space")]
    DeviceNameOuterSpace,

    #[error("a device system must be linux, macos, windows or other")]
    UnknownDeviceSystem,

    #[error("{field} must have a seq of at least 1")]
    HeadSeqZero { field: &'static str },

    #[error("an enrollment reply names {count} spaces, the limit is {limit}")]
    TooManySpaces { count: usize, limit: usize },

    #[error("space {space_id} appears twice in one enrollment reply")]
    DuplicateSpaceHeads { space_id: Uuid },
}
