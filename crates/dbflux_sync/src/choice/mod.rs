//! Which kinds are synced, for the account and on this device.

use std::collections::BTreeMap;

use dbflux_storage::{
    ChangeTracking, EnabledCollection, PreferenceRecord, PreferencesState, SyncCollection,
};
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
    const OFF: Self = Self {
        on: false,
        generation: 0,
    };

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
        SyncCollection::FIRST
            .into_iter()
            .all(|kind| (0..=MAX_COUNTER).contains(&self.of(kind).generation))
    }

    /// Off for a kind whose choice is in a record of its own.
    pub fn of(&self, collection: SyncCollection) -> KindPreference {
        match collection {
            SyncCollection::SavedSqlQuery => self.saved_sql_query,
            SyncCollection::Snippet => self.snippet,
            SyncCollection::SshTunnel => KindPreference::OFF,
        }
    }
}

/// One choice record: its id, its kinds, what a missing one means.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ChoiceRecord {
    Shared,
    Own(&'static str),
}

impl ChoiceRecord {
    pub(crate) fn for_kind(kind: &'static str) -> Self {
        if is_shared(kind) {
            Self::Shared
        } else {
            Self::Own(kind)
        }
    }

    /// The record a local id names, if this build knows its kind.
    pub(crate) fn of_local_id(id: &str, kinds: &[&'static str]) -> Option<Self> {
        if id == PREFERENCES_ID {
            return Some(Self::Shared);
        }
        let kind = kind_of_record_id(id)?;
        kinds
            .iter()
            .copied()
            .find(|known| *known == kind)
            .map(Self::Own)
    }

    pub(crate) fn id(self) -> String {
        match self {
            Self::Shared => PREFERENCES_ID.to_string(),
            Self::Own(kind) => format!("{PREFERENCES_ID}:{kind}"),
        }
    }

    pub(crate) fn is_shared(self) -> bool {
        matches!(self, Self::Shared)
    }

    /// What this record missing means for its kinds.
    pub(crate) fn missing(self) -> Body {
        match self {
            Self::Shared => Body::Preferences(Preferences::default()),
            Self::Own(_) => Body::KindChoice(KindPreference::OFF),
        }
    }

    pub(crate) fn body(self, choices: &Choices) -> Body {
        match self {
            Self::Shared => Body::Preferences(choices.legacy()),
            Self::Own(kind) => Body::KindChoice(choices.of_kind(kind)),
        }
    }

    pub(crate) fn decode(self, format: u32, bytes: &[u8]) -> Result<Body, NotUnderstood> {
        let body = Body::decode_record(PREFERENCES, &self.id(), format, bytes)?;
        match (self, &body) {
            (Self::Shared, Body::Preferences(_)) | (Self::Own(_), Body::KindChoice(_)) => Ok(body),
            _ => Err(NotUnderstood::Invalid),
        }
    }
}

/// The choice records this build knows, the shared one first.
pub(crate) fn choice_records(kinds: &[&'static str]) -> Vec<ChoiceRecord> {
    let mut records = vec![ChoiceRecord::Shared];
    records.extend(
        kinds
            .iter()
            .copied()
            .filter(|kind| !is_shared(kind))
            .map(ChoiceRecord::Own),
    );
    records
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
    pub(crate) fn legacy(&self) -> Preferences {
        self.legacy.unwrap_or_default()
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
        self.own.get(kind).copied().unwrap_or(KindPreference::OFF)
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

    pub(crate) fn apply(&mut self, record: ChoiceRecord, body: &Body) {
        match (record, body) {
            (ChoiceRecord::Shared, Body::Preferences(preferences)) => self.set_legacy(*preferences),
            (ChoiceRecord::Own(kind), Body::KindChoice(choice)) => self.set_own(kind, *choice),
            _ => {}
        }
    }
}

/// The largest counter the protocol keeps exactly.
const MAX_COUNTER: i64 = (1 << 53) - 1;

/// Whether a kind keeps its choice in the shared record `preferences/sync`.
pub(crate) fn is_shared(kind: &str) -> bool {
    SyncCollection::FIRST
        .iter()
        .any(|collection| collection.name() == kind)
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
    let mut choices = Choices::default();
    if let Some(account) = account {
        choices.set_legacy(*account);
    }
    let kinds = SyncCollection::FIRST.map(SyncCollection::name);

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

/// The steps of the kinds whose choice the record `record_id` holds, now that
/// it says `body`.
pub(crate) fn steps_of_record(
    record_id: &str,
    body: &Body,
    enabled: &[EnabledCollection],
) -> Vec<(SyncCollection, KindStep)> {
    SyncCollection::ALL
        .into_iter()
        .filter_map(|collection| {
            let record = ChoiceRecord::for_kind(collection.name());
            if record.id() != record_id {
                return None;
            }
            let mut choices = Choices::default();
            choices.apply(record, body);
            let here = enabled
                .iter()
                .find(|kind| kind.collection == collection)
                .map(|kind| (kind.generation, kind.first_sync_done));

            step_for(choices.of(collection), here).map(|step| (collection, step))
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

/// The kinds the application offers. SSH tunnels are not one yet, as they have
/// no screen: a choice of the account that has them on is left alone, like one
/// of a kind this build does not know, and nothing of them goes up or down.
///
/// The build that offers them raises the tracking `FORMAT` too: this one would
/// open a database with them on and send them without following their choice.
pub const OFFERED: [SyncCollection; 2] = SyncCollection::FIRST;

/// The kinds whose choice this build follows: the ones it offers, and in tests
/// those of a kind that is not offered or does not exist yet.
pub(crate) fn known_kinds(extra: &[&'static str]) -> Vec<&'static str> {
    OFFERED
        .iter()
        .map(|collection| collection.name())
        .chain(extra.iter().copied())
        .collect()
}

/// The saved states of the choice records this build knows.
pub(crate) fn saved_records(
    tracking: &ChangeTracking,
    kinds: &[&'static str],
) -> Result<Vec<PreferenceRecord>, dbflux_storage::error::StorageError> {
    let mut records = Vec::new();
    for record in choice_records(kinds) {
        let record_id = record.id();
        if let Some(state) = tracking.preference(&record_id)? {
            records.push(PreferenceRecord { record_id, state });
        }
    }
    Ok(records)
}

/// The choice records saved here, as the engine reads them for the kinds it
/// knows.
pub(crate) fn saved_choices(
    tracking: &ChangeTracking,
    kinds: &[&'static str],
) -> Result<Choices, dbflux_storage::error::StorageError> {
    let mut choices = Choices::default();
    for record in saved_records(tracking, kinds)? {
        let Some(source) = ChoiceRecord::of_local_id(&record.record_id, kinds) else {
            continue;
        };
        if let Ok(body) = source.decode(FORMAT, record.state.body.as_bytes()) {
            choices.apply(source, &body);
        }
    }
    Ok(choices)
}

#[cfg(test)]
mod tests;
