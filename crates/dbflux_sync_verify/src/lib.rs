#![forbid(unsafe_code)]

//! Verification of the multi-message rules of DBFlux sync, shared by the client
//! and the server.
//!
//! The README of `dbflux_sync_protocol` is normative; this crate only applies it.
//! It verifies hashes, signatures, the identity chain of an account, the chain
//! and record feed of a space, record envelopes, key wraps, logins and
//! enrollment replies, and decides whether a server accepts a push or an identity
//! entry. It does not encrypt, open records, derive record ids, wrap or unwrap
//! keys, talk to the network or store anything.
//!
//! Its states are built only from signed messages. A client that keeps the ones
//! it accepted verifies them again, from the first one, to get its states back.

mod crypto;
pub mod error;
pub mod feed;
pub mod identity;
pub mod join;
pub mod key_wrap;
pub mod login;
mod revocation;
pub mod space;

#[cfg(test)]
mod test_support;

pub use error::{Error, Subject};
pub use feed::{AppliedCommit, Feed, RecordState};
pub use identity::{IdentityChain, Revocation};
pub use join::verify_join;
pub use key_wrap::{Reader, verify_key_wrap};
pub use login::{LoginSigner, verify_login, verify_login_signature};
pub use space::SpaceChain;
