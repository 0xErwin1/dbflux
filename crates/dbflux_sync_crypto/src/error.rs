//! The single error type of this crate. No variant carries a secret, a
//! plaintext, a word of a phrase or a code.

/// A violated rule.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("the operating system gave no randomness")]
    Randomness,

    /// Only about public fields of a message: the rules of what is inside a
    /// sealed message have their own variants, which carry nothing.
    #[error(transparent)]
    Protocol(#[from] dbflux_sync_protocol::Error),

    #[error("a key derivation failed")]
    Derivation,

    #[error("unknown version of exported device keys")]
    DeviceKeysVersion,

    #[error("exported device keys do not have their format or length")]
    DeviceKeysFormat,

    #[error("the public keys of exported device keys do not match the private ones")]
    DeviceKeysMismatch,

    #[error("a recovery phrase has 24 words, got {count}")]
    PhraseWordCount { count: usize },

    /// Positions count from 1.
    #[error("words of the recovery phrase are not in the list, at positions {positions:?}")]
    PhraseUnknownWords { positions: Vec<usize> },

    #[error("the checksum of the recovery phrase does not match")]
    PhraseChecksum,

    /// Every failed opening, whatever made it fail.
    #[error("decryption failed")]
    Decryption,

    #[error("sealing failed")]
    Encryption,

    #[error("the record is sealed under another key")]
    KeyIdMismatch,

    #[error("a sealed record of {len} bytes exceeds the limit of {limit}")]
    RecordTooLarge { len: usize, limit: usize },

    #[error("a tombstone must have an empty body")]
    TombstoneWithBody,

    #[error("the plaintext of the record does not follow its layout or padding")]
    PlaintextLayout,

    #[error("the header of the record is not valid")]
    RecordHeader,

    #[error("the record id is not the one of its header")]
    RecordIdMismatch,

    /// The key a wrap carried is not the one its space chain committed to.
    /// It was not given out.
    #[error("the key does not match the commitment of its space chain entry")]
    CommitmentMismatch,

    #[error("a wrapped key of suite 1 is 80 bytes")]
    WrappedKeyLength,

    #[error("the key wrap is addressed to another recipient")]
    WrongRecipient,

    #[error("the public key of the recipient cannot be used")]
    RecipientKey,

    #[error("the enrollment message belongs to another code")]
    RequestIdMismatch,

    #[error("the content of the enrollment message is not valid")]
    EnrollmentMessage,
}
