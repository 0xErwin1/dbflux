//! Whether synced items may change right now.
//!
//! The sync engine sets the state; the repositories of saved queries, of
//! snippets and of SSH tunnels ask it in the transaction of each write, and
//! only for a kind that the database tracks there.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, PoisonError};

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

/// The gates that repositories opened by the path of a database ask.
static BY_PATH: LazyLock<Mutex<HashMap<PathBuf, SyncGate>>> = LazyLock::new(Mutex::default);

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

    /// Makes this the gate of what is opened by `path`.
    pub(crate) fn answer_for(&self, path: &Path) {
        BY_PATH
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(path.to_path_buf(), self.clone());
    }

    /// The gate given for `path`. Without one it is closed as
    /// [`GateReason::NotStarted`].
    pub(crate) fn for_path(path: &Path) -> Self {
        BY_PATH
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(path)
            .cloned()
            .unwrap_or_else(Self::new)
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
