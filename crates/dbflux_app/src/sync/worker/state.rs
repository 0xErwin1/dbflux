//! What the worker tells the interface. No value here holds a secret.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::SystemTime,
};

use dbflux_storage::SyncCollection;
use dbflux_sync_client::{KeyringError, flow::leave::RevokedBy};

/// How sync is now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncState {
    pub status: Status,
    /// When the last round ended well, in this run of the application.
    pub last_sync: Option<SystemTime>,
    /// The flows that were cut and wait: for the person, or for a later try.
    pub unfinished: Vec<FlowKind>,
    /// The space takes nothing but deletions.
    pub space_full: bool,
}

impl Default for SyncState {
    fn default() -> Self {
        Self {
            status: Status::Starting,
            last_sync: None,
            unfinished: Vec::new(),
            space_full: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    /// No account on this device.
    Off,
    Starting,
    /// Another process syncs this database.
    OtherProcess,
    Syncing,
    UpToDate,
    /// The server does not answer. It is tried again.
    Offline,
    /// The server answers with an error. It is tried again.
    /// With the HTTP status, if the answer had one that says it.
    ServerError(Option<u16>),
    /// Nothing runs until the person asks.
    Stopped(StoppedReason),
    /// This device was revoked and left the account.
    Revoked(Revocation),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoppedReason {
    Keyring(KeyringError),
    KeysGone,
    /// What the server showed does not pass the checks.
    BadData,
    /// What is synced was written by a newer build, or was not understood.
    NewerChoice,
    /// The database of this device could not be read or written.
    Storage,
    OtherChannel,
    Refused,
    /// The worker itself failed and is gone.
    Crashed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowKind {
    Creating,
    Joining,
    Recovering,
    ChangingWords,
    Approval,
    Revocation,
    Rotation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Revocation {
    pub by: Option<RevokedBy>,
    /// What the revocation ordered to delete, and was. Empty if the copies
    /// stayed.
    pub deleted: BTreeMap<SyncCollection, usize>,
}

/// What the worker tells as it happens.
#[derive(Debug, Clone)]
pub enum SyncEvent {
    State(SyncState),
    /// Items of these kinds changed here: caches read them again.
    ItemsChanged(BTreeSet<SyncCollection>),
    /// What the person has to be told once about a round.
    Notices(Vec<dbflux_sync::Notice>),
    /// Local changes that stay on this device for now.
    Held(Vec<dbflux_sync::Held>),
    /// What a flow saved for the person, see
    /// [`Saved::notices`](dbflux_sync_client::Saved::notices).
    AccountNotices(Vec<dbflux_sync_client::Notice>),
}
