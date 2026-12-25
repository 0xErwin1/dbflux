//! A server double over real HTTP on a loopback port, and a memory store.

#![allow(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::expect_used,
    clippy::indexing_slicing
)]

mod honest;
mod http;
mod store;

pub(crate) use honest::{State, World, device_id, record_id};
pub(crate) use http::{Reply, Request, TestServer};
pub(crate) use store::MemoryStore;
