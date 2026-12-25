//! A server double over real HTTP on a loopback port, and a memory store.

#![allow(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::expect_used,
    clippy::indexing_slicing
)]

mod enrolling;
mod honest;
mod http;
mod keyring;
mod store;

pub(crate) use enrolling::{Enrolling, INVITE};
pub(crate) use honest::{ServerSpace, State, World, device_id, record_id};
pub(crate) use http::{Reply, Request, TestServer};
pub(crate) use keyring::{Fault, MemoryFlows, MemoryKeyring};
pub(crate) use store::MemoryStore;
