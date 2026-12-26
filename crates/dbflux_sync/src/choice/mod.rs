//! Which kinds are synced, for the account and on this device.

use dbflux_storage::{EnabledCollection, SyncCollection};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KindPreference {
    pub on: bool,
    /// Grows each time the kind is turned off with deletion or turned on again.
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
    pub fn of(&self, collection: SyncCollection) -> KindPreference {
        match collection {
            SyncCollection::SavedSqlQuery => self.saved_sql_query,
            SyncCollection::Snippet => self.snippet,
        }
    }
}

/// What a kind needs for this device to follow the account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KindStep {
    /// `ChangeTracking::disable`: the copies stay.
    TurnOff,
    /// `ChangeTracking::forget`: the copies stay, no tombstone read before is
    /// applied, and a first sync follows.
    Forget { generation: i64 },
    /// Show the preview; when the person accepts, enable with `generation`
    /// unless the kind is on already.
    FirstSync { generation: i64 },
}

/// The steps of the kinds whose state here differs from `account`, `None` when
/// the account has no preferences record.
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
                Some(_) if !theirs.on => Some(KindStep::TurnOff),
                Some(here) if generation > here.generation => Some(KindStep::Forget { generation }),
                Some(here) => (generation == here.generation && !here.first_sync_done)
                    .then_some(KindStep::FirstSync { generation }),
            };

            step.map(|step| (collection, step))
        })
        .collect()
}

#[cfg(test)]
mod tests;
