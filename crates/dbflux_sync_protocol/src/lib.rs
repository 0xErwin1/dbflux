#![forbid(unsafe_code)]

//! Wire contract of DBFlux sync: message types, shape validation, the JSON wire
//! form and the canonical byte strings that are signed, authenticated or hashed.
//!
//! The normative specification is [`README.md`](https://github.com/0xErwin1/dbflux/blob/main/crates/dbflux_sync_protocol/README.md)
//! in this crate's directory. This crate performs no cryptography, no hashing,
//! no randomness and no I/O: it produces the bytes another crate signs or hashes.
//!
//! ```
//! use dbflux_sync_protocol::{encoding::{labels, Writer}, AccountId};
//!
//! # fn main() -> Result<(), dbflux_sync_protocol::Error> {
//! let mut writer = Writer::new(labels::RECORD_AAD)?;
//! writer.uuid(AccountId::new(uuid::Uuid::nil()).as_uuid());
//! assert!(writer.finish().starts_with(&[0, 0, 0, 25]));
//! # Ok(())
//! # }
//! ```

#[macro_use]
mod wire;

#[macro_use]
mod numeric;
mod validate;

pub mod bytes;
pub mod encoding;
pub mod error;
pub mod feed;
pub mod identity;
pub mod ids;
pub mod key_wrap;
pub mod limits;
pub mod record;
pub mod suite;

#[cfg(test)]
mod test_support;

pub use bytes::{Ciphertext, Hash, Nonce, PublicKey, Signature, WrappedKey};
pub use error::Error;
pub use feed::{Commit, CommitPush, Head, RecordRef, UnsignedCommit};
pub use identity::{
    DeviceEntry, DeviceRole, IdentityEntry, IdentityOp, KeyPurpose, Signer, UnsignedIdentityEntry,
};
pub use ids::{AccountId, CollectionName, DeviceId, KeyId, RecordId};
pub use key_wrap::{KeyRecipient, KeyWrap, UnsignedKeyWrap};
pub use record::{RecordEnvelope, UnsignedRecordEnvelope};
pub use suite::Suite;
