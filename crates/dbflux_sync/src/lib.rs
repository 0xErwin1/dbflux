#![forbid(unsafe_code)]

//! The part of the sync engine that decides, as pure functions: no disk, no
//! network, no clock and no interface code. The engine that runs it reads the
//! feed with `dbflux_sync_client` and the local items with
//! `dbflux_storage::change_tracking`, and writes what comes out of [`plan`].

mod body;
mod choice;
mod plan;
mod push;
mod stores;

pub use body::{Body, FORMAT, NotUnderstood, PREFERENCES, PREFERENCES_ID};
pub use choice::{KindPreference, KindStep, Preferences, kind_steps};
pub use plan::{AccountChoice, FirstSyncCounts, Incoming, Local, Notice, Plan, plan};
pub use push::{PushOrder, push_order};
pub use stores::SyncStore;
