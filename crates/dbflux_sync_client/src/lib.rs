#![forbid(unsafe_code)]

//! The client of DBFlux sync: it talks to a sync server and keeps a copy of
//! what the server showed that it has verified itself. Nothing the server says
//! is trusted.
//!
//! The README of `dbflux_sync_protocol` is normative. Every call blocks, so an
//! application runs them off its UI thread. Where the copy is kept is up to the
//! application, through [`CopyStore`].

mod client;
mod copy;
mod error;
mod replica;
mod session;

#[cfg(test)]
mod test_support;

pub use client::{
    ChallengeFor, Challenged, Client, Device, Heads, IdentityAppend, NewAccount, SpaceWraps,
};
pub use copy::{Broken, Chain, CopyStore, Marks, Messages, SpaceMessages, StoreError};
pub use error::{ApiError, Moved, NetworkFault, Refusal, ServerFault, SpaceKeys};
pub use replica::{
    Anchor, AnchorError, Bound, Envelopes, OpenError, PullError, Pulled, Replica, Unusable,
};
pub use session::{Session, SignerKeys};
