//! Which kinds are synced, for the account and on this device.

use dbflux_storage::{EnabledCollection, PreferencesState, SyncCollection};
use serde::{Deserialize, Serialize};

use crate::body::{Body, FORMAT, NotUnderstood, PREFERENCES};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KindPreference {
    pub on: bool,
    /// Grows each time the kind is turned off with deletion or turned on again.
    /// From 0 to 2^53 - 1.
    pub generation: i64,
}

/// The body of the `preferences` record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Preferences {
    pub saved_sql_query: KindPreference,
    pub snippet: KindPreference,
}

impl Default for Preferences {
    fn default() -> Self {
        let kind = KindPreference {
            on: true,
            generation: 0,
        };

        Self {
            saved_sql_query: kind,
            snippet: kind,
        }
    }
}

impl Preferences {
    /// The choice last synced, as `ChangeTracking::preferences` gives it.
    pub fn from_saved(state: &PreferencesState) -> Result<Self, NotUnderstood> {
        match Body::decode(PREFERENCES, FORMAT, state.body.as_bytes())? {
            Body::Preferences(preferences) => Ok(preferences),
            Body::Item(_) => Err(NotUnderstood::Invalid),
        }
    }

    pub(crate) fn has_valid_counters(&self) -> bool {
        SyncCollection::ALL
            .into_iter()
            .all(|kind| (0..=MAX_COUNTER).contains(&self.of(kind).generation))
    }

    pub fn of(&self, collection: SyncCollection) -> KindPreference {
        match collection {
            SyncCollection::SavedSqlQuery => self.saved_sql_query,
            SyncCollection::Snippet => self.snippet,
        }
    }
}

/// The largest counter the protocol keeps exactly.
const MAX_COUNTER: i64 = (1 << 53) - 1;

/// What a kind needs for this device to follow the account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KindStep {
    /// `ChangeTracking::disable`: the copies stay, and what was known about the
    /// feed goes. For a kind the account turned off, and for one with a newer
    /// counter, whose tombstones must never be applied here.
    TurnOff,
    /// Show the preview; when the person accepts, enable with `generation`
    /// unless the kind is on already.
    FirstSync { generation: i64 },
}

/// The steps of the kinds whose state here differs from `account`, `None` when
/// the account has no preferences record.
///
/// A kind with a newer counter is turned off first; asked again with it off,
/// this gives its `FirstSync`, so nothing of it is planned or pushed until the
/// person accepts. An older counter than the one here gives no step.
pub fn kind_steps(
    account: Option<&Preferences>,
    enabled: &[EnabledCollection],
) -> Vec<(SyncCollection, KindStep)> {
    let account = account.copied().unwrap_or_default();

    SyncCollection::ALL
        .into_iter()
        .filter_map(|collection| {
            let theirs = account.of(collection);
            let here = enabled.iter().find(|kind| kind.collection == collection);
            let generation = theirs.generation;

            let step = match here {
                None => theirs.on.then_some(KindStep::FirstSync { generation }),
                Some(here) if generation < here.generation => None,
                Some(here) if !theirs.on || generation > here.generation => Some(KindStep::TurnOff),
                Some(here) => (!here.first_sync_done).then_some(KindStep::FirstSync { generation }),
            };

            step.map(|step| (collection, step))
        })
        .collect()
}

/// The kinds this device is deleting from the server: on here with an older
/// counter than the saved choice, which has them off. A device that follows a
/// choice turns a kind off in the write that saves it, so no other is in this
/// state.
pub(crate) fn being_deleted(
    enabled: &[EnabledCollection],
    saved: Option<&Preferences>,
) -> Vec<SyncCollection> {
    let Some(saved) = saved else {
        return Vec::new();
    };

    enabled
        .iter()
        .filter(|here| {
            let chosen = saved.of(here.collection);
            !chosen.on && chosen.generation > here.generation
        })
        .map(|here| here.collection)
        .collect()
}

#[cfg(test)]
mod tests;
