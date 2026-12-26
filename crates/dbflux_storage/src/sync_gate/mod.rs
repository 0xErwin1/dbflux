//! Whether synced items may change right now.
//!
//! The sync engine sets the state; the repositories of saved queries and of
//! snippets ask it in the transaction of each write, and only for a kind that
//! the database tracks there.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rusqlite::Connection;

use crate::change_tracking::{self, SyncCollection};
use crate::error::StorageError;

#[cfg(test)]
mod tests;

/// Why synced items cannot be changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateReason {
    /// Nothing has said yet how sync is.
    NotStarted,
    /// The server is not reachable.
    Offline,
    /// Sync is stopped.
    Stopped,
    /// The server set the account to read-only.
    ReadOnlyAccount,
    /// Sync runs in another process on this database.
    OtherProcess,
}

/// What the sync engine says about changing synced items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateState {
    Open,
    Closed {
        reason: GateReason,
        /// Kinds that are edited all the same: one that is being deleted from
        /// the server is edited as one that is off.
        open_kinds: Vec<SyncCollection>,
    },
}

impl GateState {
    /// Why a tracked item of `collection` cannot be changed, `None` when it can.
    pub fn closes(&self, collection: SyncCollection) -> Option<GateReason> {
        match self {
            Self::Closed { reason, open_kinds } if !open_kinds.contains(&collection) => {
                Some(*reason)
            }
            _ => None,
        }
    }
}

type Watcher = Arc<dyn Fn() + Send + Sync>;

struct Inner {
    state: GateState,
    watchers: Vec<Watcher>,
}

/// The gate of one [`crate::StorageRuntime`]; its clones are the same gate.
#[derive(Clone)]
pub struct SyncGate(Arc<Mutex<Inner>>);

impl SyncGate {
    /// Closed as [`GateReason::NotStarted`].
    pub(crate) fn new() -> Self {
        Self::in_state(GateState::Closed {
            reason: GateReason::NotStarted,
            open_kinds: Vec::new(),
        })
    }

    /// An open gate for a repository that does not come from a runtime.
    pub(crate) fn ungated() -> Self {
        Self::in_state(GateState::Open)
    }

    fn in_state(state: GateState) -> Self {
        Self(Arc::new(Mutex::new(Inner {
            state,
            watchers: Vec::new(),
        })))
    }

    pub fn state(&self) -> GateState {
        self.lock().state.clone()
    }

    pub fn set(&self, state: GateState) {
        let watchers = {
            let mut inner = self.lock();
            if inner.state == state {
                return;
            }
            inner.state = state;
            inner.watchers.clone()
        };

        // Called without the lock, so that a watcher can read the state.
        for watcher in watchers {
            watcher();
        }
    }

    /// Calls `watcher` after each change of the state, on the thread that made
    /// it, for as long as the gate lives.
    pub fn watch(&self, watcher: impl Fn() + Send + Sync + 'static) {
        self.lock().watchers.push(Arc::new(watcher));
    }

    /// Refuses a write of an item of `collection` that the gate closes and
    /// `conn` tracks. `conn` has to be in the transaction of the write.
    pub(crate) fn check(
        &self,
        conn: &Connection,
        collection: SyncCollection,
    ) -> Result<(), StorageError> {
        match self.state().closes(collection) {
            Some(reason) if change_tracking::tracks(conn, collection)? => {
                Err(StorageError::SyncGateClosed { reason })
            }
            _ => Ok(()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // The state is replaced whole, so a poisoned lock holds a good one.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
