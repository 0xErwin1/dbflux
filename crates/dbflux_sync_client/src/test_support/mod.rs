//! A server double over real HTTP on a loopback port, memory stores and the
//! devices of an account. With the `test-support` feature the tests of other
//! crates use it.

// Much of it is only for the tests of this crate.
#![cfg_attr(not(test), allow(dead_code, unused_imports))]
#![allow(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic
)]

mod enrolling;
mod events;
mod honest;
mod http;
mod keyring;
mod machines;
mod store;
mod unopenable;

pub(crate) use enrolling::{Enrolling, INVITE};
pub use events::PULL;
pub use honest::World;
pub(crate) use honest::{ServerSpace, State, device_id, record_id};
pub(crate) use http::TestServer;
pub use http::{Reply, Request};
pub(crate) use keyring::{Fault, MemoryFlows, MemoryKeyring};
pub(crate) use machines::{EMAIL, answered, asked, comparing, confirmed, create, requesting};
pub use machines::{Machine, account, join};
pub use store::MemoryStore;
