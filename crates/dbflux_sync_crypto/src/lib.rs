#![forbid(unsafe_code)]

//! Encryption and keys of DBFlux sync: device keys, the recovery phrase, space
//! keys, records, key wraps and enrollment messages.
//!
//! The README of `dbflux_sync_protocol` is normative. This crate applies its
//! cryptography through the RustCrypto crates and `hpke`; it has no network,
//! storage or keyring. It does not verify chains, feeds or signatures: that is
//! `dbflux_sync_verify`, and what arrives from a server passes it first.
//!
//! # Secrets in memory
//!
//! Private keys, space keys, derived keys, phrases and codes are wiped when
//! dropped, and so are the plaintext buffers of records and enrollment
//! messages. Wiping does not cover everything: the parsed header of a record,
//! an enrollment request and a reply are ordinary values, JSON parsing can
//! leave scratch copies of them, and the compiler and the primitives can leave
//! copies on the stack or in registers.

mod aead;
mod check_code;
mod device;
mod enrollment;
pub mod error;
mod kdf;
mod keypairs;
mod layout;
mod phrase;
mod random;
mod record;
mod recovery;
mod space_key;
mod wiped;
mod wrap;

#[cfg(test)]
mod tests;

pub use check_code::CheckCode;
pub use device::DeviceKeys;
pub use enrollment::{EnrollmentKeys, generate_enrollment_code};
pub use error::Error;
pub use phrase::RecoveryPhrase;
pub use record::{OpenedRecord, RecordCipher, RecordDraft};
pub use recovery::RecoveryKeys;
pub use space_key::{AuditKey, RecordIdsKey, RecordsKey, SpaceKey};
pub use wrap::{WrapRecipient, WrapTo};
