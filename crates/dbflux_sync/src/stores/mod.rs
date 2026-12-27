//! The stores of the client in the database of DBFlux.
//!
//! The application takes the lock with `StorageRuntime::try_sync_lock`, opens
//! a [`SyncStore`] from it for the `Host` and one for each replica, and keeps
//! them for as long as it runs sync: each store keeps the lock held.
//!
//! No error of a store quotes what is stored.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use dbflux_storage::{SyncLock, SyncState, error::StorageError};
use dbflux_sync_client::{CopyStore, FlowStore, Marks, Messages, Saved, StoreError};
use dbflux_sync_protocol::SpaceId;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use uuid::Uuid;

const IDENTITY: &str = "identity";
const ENTRIES: &str = "entries";
const COMMITS: &str = "commits";

/// Where the copy and the saved state of the flows are kept. One account: the
/// client refuses a copy of another one when it verifies it, and starts no flow
/// while one is saved.
///
/// A write can wait 5 s for another writer of the database, so it is used off
/// the interface thread. A database with two hard links is not supported: each
/// name would have its own lock and its own write-ahead log.
///
/// A clone is the same store.
#[derive(Clone)]
pub struct SyncStore(Arc<Mutex<SyncState>>);

impl SyncStore {
    pub fn open(lock: &SyncLock) -> Result<Self, StoreError> {
        Ok(Self(Arc::new(Mutex::new(lock.state().map_err(failed)?))))
    }

    fn state(&self) -> MutexGuard<'_, SyncState> {
        // A panic leaves no transaction open: dropping it rolls it back.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl CopyStore for SyncStore {
    fn load(&self) -> Result<Messages, StoreError> {
        let mut messages = Messages::default();
        self.state()
            .read_messages(|list, place, body| add(&mut messages, list, place, body))
            .map_err(failed)??;

        Ok(messages)
    }

    fn append(&self, base: &Marks, added: &Messages) -> Result<(), StoreError> {
        let mut lengths = BTreeMap::from([(IDENTITY.to_owned(), base.identity)]);
        for (space_id, (entries, commits)) in &base.spaces {
            lengths.insert(list(ENTRIES, space_id), *entries);
            lengths.insert(list(COMMITS, space_id), *commits);
        }

        let mut lists = BTreeMap::from([(IDENTITY.to_owned(), texts(&added.identity)?)]);
        for (space_id, space) in &added.spaces {
            lists.insert(list(ENTRIES, space_id), texts(&space.entries)?);
            lists.insert(list(COMMITS, space_id), texts(&space.commits)?);
        }

        let stored = self
            .state()
            .append_messages(&lengths, &lists)
            .map_err(failed)?;

        if stored {
            Ok(())
        } else {
            Err(StoreError::Changed)
        }
    }

    fn clear(&self) -> Result<(), StoreError> {
        self.state().clear_messages().map_err(failed)
    }
}

impl FlowStore for SyncStore {
    fn load(&self) -> Result<Saved, StoreError> {
        let text = self.state().flow_state().map_err(failed)?;

        read_saved(text.as_deref())
    }

    fn save(&self, base: &Saved, saved: &Saved) -> Result<(), StoreError> {
        self.state()
            .replace_flow_state(|stored| {
                if read_saved(stored)? != *base {
                    return Err(StoreError::Changed);
                }

                (*saved != Saved::default())
                    .then(|| text(saved))
                    .transpose()
            })
            .map_err(failed)?
    }
}

fn failed(error: StorageError) -> StoreError {
    match error {
        // `Data` is what the state of sync gives for a value that is not text.
        StorageError::SyncStateNewerFormat { .. } | StorageError::Data(_) => {
            StoreError::Unreadable(error.to_string())
        }
        _ => StoreError::Failed(error.to_string()),
    }
}

fn unreadable(what: &str) -> StoreError {
    StoreError::Unreadable(what.to_owned())
}

fn list(kind: &str, space_id: &SpaceId) -> String {
    format!("{kind}/{space_id}")
}

fn text(value: &impl Serialize) -> Result<String, StoreError> {
    // The message of serde may quote the value.
    serde_json::to_string(value)
        .map_err(|_| StoreError::Failed("a value could not be written".to_owned()))
}

fn texts(messages: &[impl Serialize]) -> Result<Vec<String>, StoreError> {
    messages.iter().map(text).collect()
}

fn parse<T: DeserializeOwned>(body: &str, what: impl FnOnce() -> String) -> Result<T, StoreError> {
    serde_json::from_str(body).map_err(|_| unreadable(&what()))
}

fn add(messages: &mut Messages, list: &str, place: u64, body: &str) -> Result<(), StoreError> {
    if list == IDENTITY {
        let entry = parse(body, || format!("identity entry {place}"))?;
        messages.identity.push(entry);
        return Ok(());
    }

    let unknown = || unreadable("a list of the copy");
    let (kind, id) = list.split_once('/').ok_or_else(unknown)?;
    let space_id = SpaceId::new(id.parse::<Uuid>().map_err(|_| unknown())?);
    let space = messages.spaces.entry(space_id).or_default();

    match kind {
        ENTRIES => space.entries.push(parse(body, || {
            format!("space entry {place} of space {space_id}")
        })?),
        COMMITS => space.commits.push(parse(body, || {
            format!("commit {place} of space {space_id}")
        })?),
        _ => return Err(unknown()),
    }

    Ok(())
}

/// Refuses a state that this build would not write back whole: a newer build
/// may have added what some of its types here pass over in silence.
fn read_saved(text: Option<&str>) -> Result<Saved, StoreError> {
    let Some(text) = text else {
        return Ok(Saved::default());
    };
    let unknown = || unreadable("the saved state of sync");

    let stored: Value = serde_json::from_str(text).map_err(|_| unknown())?;
    let saved = Saved::deserialize(&stored).map_err(|_| unknown())?;
    let written = serde_json::to_value(&saved).map_err(|_| unknown())?;

    if !holds_all(&written, &stored) {
        return Err(unknown());
    }

    Ok(saved)
}

/// Whether everything in `stored` is in `written`, which may name more.
fn holds_all(written: &Value, stored: &Value) -> bool {
    match (written, stored) {
        (Value::Object(written), Value::Object(stored)) => stored
            .iter()
            .all(|(name, value)| written.get(name).is_some_and(|kept| holds_all(kept, value))),
        (Value::Array(written), Value::Array(stored)) => {
            written.len() == stored.len()
                && written
                    .iter()
                    .zip(stored)
                    .all(|(written, stored)| holds_all(written, stored))
        }
        _ => written == stored,
    }
}

#[cfg(test)]
mod tests;
