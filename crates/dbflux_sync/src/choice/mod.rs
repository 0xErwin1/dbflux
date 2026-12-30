//! Which kinds are synced, for the account and on this device.

use std::collections::BTreeMap;

use dbflux_storage::{ChangeTracking, EnabledCollection, PreferencesState, SyncCollection};
use serde::{Deserialize, Serialize};

use crate::body::{Body, FORMAT, NotUnderstood, PREFERENCES, PREFERENCES_ID};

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

impl KindPreference {
    pub(crate) fn has_valid_counter(&self) -> bool {
        (0..=MAX_COUNTER).contains(&self.generation)
    }
}

impl Preferences {
    /// The choice last synced, as `ChangeTracking::preferences` gives it.
    pub fn from_saved(state: &PreferencesState) -> Result<Self, NotUnderstood> {
        match Body::decode_record(PREFERENCES, PREFERENCES_ID, FORMAT, state.body.as_bytes())? {
            Body::Preferences(preferences) => Ok(preferences),
            _ => Err(NotUnderstood::Invalid),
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

/// The choice of every kind, from the record it lives in.
///
/// The kinds of the first format share `preferences/sync`; a kind added later
/// has its own record `preferences/sync:<kind>` and starts off. This is the
/// one place the engine asks for the choice of a kind.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Choices {
    legacy: Option<Preferences>,
    own: BTreeMap<String, KindPreference>,
}

impl Choices {
    pub(crate) fn from_legacy(preferences: Option<Preferences>) -> Self {
        Self {
            legacy: preferences,
            own: BTreeMap::new(),
        }
    }

    pub(crate) fn legacy(&self) -> Preferences {
        self.legacy.unwrap_or_default()
    }

    pub(crate) fn legacy_saved(&self) -> Option<Preferences> {
        self.legacy
    }

    /// Whether both say the same choice, whether or not a record saved it.
    pub(crate) fn same_choice(&self, other: &Self) -> bool {
        self.legacy() == other.legacy() && self.own == other.own
    }

    pub(crate) fn set_legacy(&mut self, preferences: Preferences) {
        self.legacy = Some(preferences);
    }

    pub(crate) fn of(&self, collection: SyncCollection) -> KindPreference {
        self.of_kind(collection.name())
    }

    pub(crate) fn of_kind(&self, kind: &str) -> KindPreference {
        if kind == SyncCollection::SavedSqlQuery.name() {
            return self.legacy().saved_sql_query;
        }
        if kind == SyncCollection::Snippet.name() {
            return self.legacy().snippet;
        }
        self.own.get(kind).copied().unwrap_or(KindPreference {
            on: false,
            generation: 0,
        })
    }

    pub(crate) fn set_kind(&mut self, kind: &str, choice: KindPreference) {
        if kind == SyncCollection::SavedSqlQuery.name() {
            let mut legacy = self.legacy();
            legacy.saved_sql_query = choice;
            self.legacy = Some(legacy);
        } else if kind == SyncCollection::Snippet.name() {
            let mut legacy = self.legacy();
            legacy.snippet = choice;
            self.legacy = Some(legacy);
        } else {
            self.own.insert(kind.to_string(), choice);
        }
    }

    pub(crate) fn set_own(&mut self, kind: &str, choice: KindPreference) {
        self.own.insert(kind.to_string(), choice);
    }
}

/// The largest counter the protocol keeps exactly.
const MAX_COUNTER: i64 = (1 << 53) - 1;

/// Whether a kind keeps its choice in the shared record `preferences/sync`.
pub(crate) fn is_shared(kind: &str) -> bool {
    kind == SyncCollection::SavedSqlQuery.name() || kind == SyncCollection::Snippet.name()
}

/// The local id of the record the choice of `kind` lives in.
pub(crate) fn record_id_for_kind(kind: &str) -> String {
    if is_shared(kind) {
        PREFERENCES_ID.to_string()
    } else {
        format!("{PREFERENCES_ID}:{kind}")
    }
}

/// The kind whose choice a record holds, `None` for the shared record.
pub(crate) fn kind_of_record_id(record_id: &str) -> Option<&str> {
    record_id
        .strip_prefix(PREFERENCES_ID)?
        .strip_prefix(':')
        .filter(|kind| !kind.is_empty())
}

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

pub(crate) fn step_for(theirs: KindPreference, here: Option<(i64, bool)>) -> Option<KindStep> {
    let generation = theirs.generation;

    match here {
        None => theirs.on.then_some(KindStep::FirstSync { generation }),
        Some((here, _)) if generation < here => None,
        Some((here, _)) if !theirs.on || generation > here => Some(KindStep::TurnOff),
        Some((_, done)) => (!done).then_some(KindStep::FirstSync { generation }),
    }
}

pub(crate) fn kind_steps_of(
    choices: &Choices,
    kinds: &[&'static str],
    here: impl Fn(&str) -> Option<(i64, bool)>,
) -> Vec<(&'static str, KindStep)> {
    kinds
        .iter()
        .filter_map(|&kind| step_for(choices.of_kind(kind), here(kind)).map(|step| (kind, step)))
        .collect()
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
    let choices = Choices::from_legacy(account.copied());
    let kinds: Vec<&'static str> = SyncCollection::ALL
        .iter()
        .filter(|collection| is_shared(collection.name()))
        .map(|collection| collection.name())
        .collect();

    kind_steps_of(&choices, &kinds, |name| {
        enabled
            .iter()
            .find(|kind| kind.collection.name() == name)
            .map(|kind| (kind.generation, kind.first_sync_done))
    })
    .into_iter()
    .filter_map(|(name, step)| {
        SyncCollection::ALL
            .into_iter()
            .find(|collection| collection.name() == name)
            .map(|collection| (collection, step))
    })
    .collect()
}

/// The kinds this device is deleting from the server: on here with an older
/// counter than the saved choice, which has them off. A device that follows a
/// choice turns a kind off in the write that saves it, so no other is in this
/// state.
pub(crate) fn being_deleted(enabled: &[EnabledCollection], saved: &Choices) -> Vec<SyncCollection> {
    enabled
        .iter()
        .filter(|here| {
            let chosen = saved.of(here.collection);
            !chosen.on && chosen.generation > here.generation
        })
        .map(|here| here.collection)
        .collect()
}

/// Whether a kind with `here` at `generation` is being deleted by this device,
/// by name, for a kind that exists only in a test.
#[cfg(test)]
pub(crate) fn deleting_kind(saved: &Choices, kind: &str, generation: i64) -> bool {
    let chosen = saved.of_kind(kind);
    !chosen.on && chosen.generation > generation
}

/// The kinds this build knows: the collections, and in tests those of a kind
/// that does not exist yet.
pub(crate) fn known_kinds(extra: &[&'static str]) -> Vec<&'static str> {
    SyncCollection::ALL
        .iter()
        .map(|collection| collection.name())
        .chain(extra.iter().copied())
        .collect()
}

/// The choice records saved here, as the engine reads them for the kinds it
/// knows.
pub(crate) fn saved_choices(
    tracking: &ChangeTracking,
    kinds: &[&'static str],
) -> Result<Choices, dbflux_storage::error::StorageError> {
    let legacy = tracking
        .preferences()?
        .and_then(|state| Preferences::from_saved(&state).ok());
    let mut choices = Choices::from_legacy(legacy);

    for &kind in kinds.iter().filter(|kind| !is_shared(kind)) {
        let record_id = record_id_for_kind(kind);
        let Some(state) = tracking.preference(&record_id)? else {
            continue;
        };
        if let Ok(Body::KindChoice {
            kind: found,
            choice,
        }) = Body::decode_record(PREFERENCES, &record_id, FORMAT, state.body.as_bytes())
            && found == kind
        {
            choices.set_own(kind, choice);
        }
    }

    Ok(choices)
}

#[cfg(test)]
mod tests;
