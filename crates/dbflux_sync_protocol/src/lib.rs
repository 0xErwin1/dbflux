#![forbid(unsafe_code)]

//! Wire contract of DBFlux sync: message types, shape validation, the JSON wire
//! form and the canonical byte strings that are signed, authenticated or hashed.
//!
//! The normative specification is [`README.md`](https://github.com/0xErwin1/dbflux/blob/main/crates/dbflux_sync_protocol/README.md)
//! in this crate's directory. This crate performs no cryptography, no hashing,
//! no randomness and no I/O: it produces the bytes another crate signs or hashes.
//!
//! ```
//! use dbflux_sync_protocol::{encoding::{labels, Writer}, SpaceId};
//!
//! # fn main() -> Result<(), dbflux_sync_protocol::Error> {
//! let mut writer = Writer::new(labels::RECORD_AAD)?;
//! writer.uuid(SpaceId::new(uuid::Uuid::nil()).as_uuid());
//! assert!(writer.finish().starts_with(&[0, 0, 0, 25]));
//! # Ok(())
//! # }
//! ```

#[macro_use]
mod wire;

#[macro_use]
mod numeric;
mod validate;

pub mod author;
pub mod bytes;
pub mod derivation;
pub mod encoding;
pub mod enrollment;
pub mod error;
pub mod feed;
pub mod identity;
pub mod ids;
pub mod key_wrap;
pub mod limits;
pub mod login;
pub mod record;
pub mod space;
pub mod suite;

#[cfg(test)]
mod test_support;

pub use author::Author;
pub use bytes::{
    Challenge, Ciphertext, Hash, KeyCommitment, Nonce, PublicKey, Signature, WrappedKey,
};
pub use enrollment::{
    DeviceName, DeviceSystem, EnrollmentCode, EnrollmentKind, EnrollmentReply, EnrollmentRequest,
    SealedEnrollment, SpaceHeads,
};
pub use error::Error;
pub use feed::{Commit, CommitPush, Head, RecordRef, UnsignedCommit};
pub use identity::{
    DeviceEntry, DeviceRole, IdentityEntry, IdentityOp, Signer, SpaceCutoff,
    UnacceptedIdentityEntry, UnacceptedOp, UnsignedIdentityEntry, recovery_authorization_input,
};
pub use ids::{AccountId, CollectionName, DeviceId, KeyId, LocalId, RecordId, RequestId, SpaceId};
pub use key_wrap::{KeyRecipient, KeyWrap, UnsealedKeyWrap, UnsignedKeyWrap};
pub use login::{Login, Origin, UnsignedLogin};
pub use record::{RecordEnvelope, RecordHeader, UnsignedRecordEnvelope};
pub use space::{KeyPurpose, SpaceEntry, SpaceOp, UnsignedSpaceEntry};
pub use suite::Suite;
