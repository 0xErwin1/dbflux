#![forbid(unsafe_code)]

//! The client of DBFlux sync: it talks to a sync server and keeps a copy of
//! what the server showed that it has verified itself. Nothing the server says
//! is trusted.
//!
//! The README of `dbflux_sync_protocol` is normative. Every call blocks, so an
//! application runs them off its UI thread. Where the copy is kept is up to the
//! application, through [`CopyStore`], and so are [`FlowStore`] and the
//! [`Keyring`]. The flows that make a device part of an account, and those that
//! change it, are in [`flow`]. The records that devices keep the same are read
//! and written through [`records`].

mod client;
mod copy;
mod error;
pub mod flow;
mod keyring;
pub mod records;
mod replica;
mod session;

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use client::{
    ChallengeFor, Challenged, Client, Device, Heads, IdentityAppend, NewAccount, SpaceWraps,
};
pub use copy::{Broken, Chain, CopyStore, Marks, Messages, SpaceMessages, StoreError};
pub use error::{ApiError, Moved, NetworkFault, Refusal, ServerFault, SpaceKeys};
pub use flow::{
    FlowError, FlowStore, Host, KeyFault, LostKey, Member, Notice, Remedy, Saved, StoredName,
};
pub use keyring::{KeyRef, Keyring, KeyringError};
pub use replica::{
    Anchor, AnchorError, Bound, Envelopes, OpenError, PullError, Pulled, Replica, Unusable,
};
pub use session::{Listener, Listening, Session, SignerKeys};
