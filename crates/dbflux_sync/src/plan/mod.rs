//! What one read of the feed does to the local items.

mod items;
mod names;
mod prefixes;
mod read;

pub(crate) use names::equal_names;

use std::fmt;

use dbflux_storage::{
    EnabledCollection, PreferenceRecord, PreferencesState, RemoteBatch, Snapshot, SyncCollection,
};
use dbflux_sync_client::records::{Record, Unread, Why};

use crate::{
    body::{Body, NotUnderstood},
    choice::{
        KindPreference, KindStep, Preferences, kind_steps, known_kinds, record_id_for_kind,
        step_for,
    },
};

/// One piece of the feed, planned and applied on its own.
///
/// A deletion may come from a kind that another device turned off, and the
/// preferences record that says so may be in a later piece. So the caller reads
/// a piece, then asks for the preferences record with `Records::again`, saves
/// what it asks for with `ChangeTracking::choose`, and only then plans the piece.
///
/// Plan and apply one batch at a time, each on a snapshot taken after the one
/// before was applied.
#[derive(Clone, Copy)]
pub struct Incoming<'a> {
    pub space_id: &'a str,
    pub records: &'a [Record],
    pub unread: &'a [Unread],
    pub position: u64,
    /// Whether the preferences record of the account, if it has one, was read
    /// after this piece and understood. While it was not, every incoming
    /// deletion goes to `RemoteBatch::unread` and nothing else is done for it.
    pub choice_understood: bool,
}

/// What is here.
#[derive(Clone, Copy)]
pub struct Local<'a> {
    pub snapshot: &'a Snapshot,
    /// The kinds to plan for: `ChangeTracking::enabled`, and for a preview also
    /// the kinds about to be enabled, with the counter of the account and their
    /// items in `snapshot`, both from `ChangeTracking::snapshot` with them as
    /// its preview.
    pub enabled: &'a [EnabledCollection],
    /// `ChangeTracking::preferences`.
    pub preferences: Option<&'a PreferencesState>,
    /// The saved states of the choice records of kinds that live in a record of
    /// their own.
    pub preference_records: &'a [PreferenceRecord],
    pub device_name: &'a str,
}

/// What a choice record of a kind that lives in a record of its own asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnAccountChoice {
    pub record_id: String,
    pub kind: String,
    pub record: PreferencesState,
    pub preference: KindPreference,
    pub step: Option<KindStep>,
}

/// What the preferences record that was read asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountChoice {
    /// To save with the steps, `ChangeTracking::choose`.
    pub record: PreferencesState,
    pub preferences: Preferences,
    /// None for a version that brought the choice last synced. A kind turned off
    /// for a newer counter gets its `FirstSync` from `kind_steps` once it is
    /// off, so `preferences` has to be kept.
    pub steps: Vec<(SyncCollection, KindStep)>,
}

/// What the person has to be told. Its names and prefixes are content.
#[derive(Clone, PartialEq, Eq)]
pub enum Notice {
    Unread {
        record_id: String,
        why: Why,
    },
    NotUnderstood {
        record_id: String,
        why: NotUnderstood,
    },
    /// Changed on both sides: the local content is now `copy_id`.
    Conflict {
        collection: SyncCollection,
        id: String,
        copy_id: String,
        copy_name: String,
    },
    /// Deleted elsewhere, and it stays here.
    KeptOverDeletion {
        collection: SyncCollection,
        id: String,
        name: String,
    },
    /// Deleted here and changed elsewhere, so it is back.
    Restored {
        collection: SyncCollection,
        id: String,
        name: String,
    },
    PrefixRenamed {
        id: String,
        from: String,
        to: String,
    },
    BuiltInRenamed {
        id: String,
        from: String,
        to: String,
    },
}

impl fmt::Debug for Notice {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (kind, id) = match self {
            Self::Unread { record_id, .. } => ("Unread", record_id),
            Self::NotUnderstood { record_id, .. } => ("NotUnderstood", record_id),
            Self::Conflict { id, .. } => ("Conflict", id),
            Self::KeptOverDeletion { id, .. } => ("KeptOverDeletion", id),
            Self::Restored { id, .. } => ("Restored", id),
            Self::PrefixRenamed { id, .. } => ("PrefixRenamed", id),
            Self::BuiltInRenamed { id, .. } => ("BuiltInRenamed", id),
        };

        write!(formatter, "{kind}({id})")
    }
}

/// The preview of a first sync, of one kind.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FirstSyncCounts {
    pub added_here: usize,
    pub added_to_account: usize,
    pub equal: usize,
    pub conflicts: usize,
}

pub struct Plan {
    pub batch: RemoteBatch,
    pub account: Option<AccountChoice>,
    /// The newer choice records of the kinds that live in a record of their own.
    pub own_accounts: Vec<OwnAccountChoice>,
    pub notices: Vec<Notice>,
    /// One entry for each kind of `Local::enabled` whose first sync is not
    /// finished.
    pub first_sync: Vec<(SyncCollection, FirstSyncCounts)>,
}

impl fmt::Debug for Plan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Plan")
            .field("operations", &self.batch.operations.len())
            .field("notices", &self.notices)
            .finish_non_exhaustive()
    }
}

/// Plans what `incoming` does here. `new_id` gives the id of each conflict
/// copy, and must give unused ones.
///
/// The batch of the result is for `ChangeTracking::apply` against the state
/// `local` was read from; storage refuses it if a record changed since, and the
/// caller then reads and plans again. It ends no first sync: the caller does,
/// with `RemoteBatch::first_sync_done`, once it has read up to the head.
///
/// # What each incoming version of an item becomes
///
/// `S` is the digest of the content last synced, `L` of the item here and `I`
/// of the incoming content. A version that is not newer than the one here does
/// nothing. A deletion has no content, so `I = S` for a deletion means that the
/// version last synced is a deletion too.
///
/// | Here                         | `I = S` | `I = L`, `I != S` | other content      | deletion          |
/// |------------------------------|---------|-------------------|--------------------|-------------------|
/// | nothing, never synced        | -       | -                 | `Put`              | nothing           |
/// | nothing, synced delete mark  | -       | -                 | `Put`              | `Raise`           |
/// | item, clean                  | `Raise` | `Put`             | `Put`              | `Delete`          |
/// | item, edited                 | `Raise` | `Put`             | `Put` + `Add` copy | `Raise`, kept     |
/// | item, pending but unedited   | `Raise` | `Put`             | `Put`              | `Delete`          |
/// | item deleted, not yet up     | `Raise` | -                 | `Put`, restored    | `Delete`          |
/// | item at version 0            | -       | `Put`             | `Put` + `Add` copy | `Raise`, goes up  |
///
/// A `Raise` leaves a pending change pending. A pending item is unedited when it
/// holds `S` again, or when it is a snippet that holds `S` once the `-N` of a
/// prefix renamed by sync is taken off; a rename from `p` to `p-2` that a person
/// made and that did not go up reads the same, and loses too. Without
/// an `S`, a snippet that differs from the incoming one only by such a `-N`, on
/// either side, takes the incoming one with no copy if another snippet holds
/// the shorter prefix once the batch is applied. While the choice
/// of kinds is not understood the deletion column does not apply: see
/// `Incoming::choice_understood`.
///
/// On top of the table: during a first sync an incoming record that is new here
/// takes over an equal item at version 0; prefixes are unique in each language
/// once the whole batch is applied; and the records of a kind that the incoming
/// choice turns off are left alone.
pub fn plan(
    incoming: &Incoming<'_>,
    local: &Local<'_>,
    new_id: impl FnMut() -> String,
) -> Result<Plan, serde_json::Error> {
    let kinds = known_kinds(&[]);
    plan_with_kinds(incoming, local, &kinds, new_id)
}

pub(crate) fn plan_with_kinds(
    incoming: &Incoming<'_>,
    local: &Local<'_>,
    kinds: &[&'static str],
    new_id: impl FnMut() -> String,
) -> Result<Plan, serde_json::Error> {
    let read = read::read(incoming, local.snapshot, kinds)?;
    let (account, own_accounts) = account_choice(&read, local)?;
    let left_alone = |collection: SyncCollection| {
        account
            .as_ref()
            .is_some_and(|account| account.steps.contains(&(collection, KindStep::TurnOff)))
            || own_accounts.iter().any(|account| {
                account.step == Some(KindStep::TurnOff) && account.kind == collection.name()
            })
    };
    let kinds: Vec<EnabledCollection> = local
        .enabled
        .iter()
        .copied()
        .filter(|kind| !left_alone(kind.collection))
        .collect();

    let mut planner = items::Planner::new(local, &kinds, new_id);
    planner.items(&read.items)?;
    prefixes::resolve(&mut planner);
    let planned = planner.finish(&read.items);

    let mut notices = read.notices;
    notices.extend(planned.notices);

    Ok(Plan {
        batch: RemoteBatch {
            space_id: incoming.space_id.to_string(),
            feed_position: signed(incoming.position),
            operations: planned.operations,
            resolved: planned.resolved,
            unread: read.unread,
            settled: read.settled,
            first_sync_done: Vec::new(),
        },
        account,
        own_accounts,
        notices,
        first_sync: planned.first_sync,
    })
}

fn account_choice(
    read: &read::Read,
    local: &Local<'_>,
) -> Result<(Option<AccountChoice>, Vec<OwnAccountChoice>), serde_json::Error> {
    let account = match read.preferences {
        Some((version, preferences, digest)) => {
            let stored = local.preferences;
            if stored.is_some_and(|stored| version <= stored.version) {
                None
            } else {
                let steps = if stored.is_some_and(|stored| stored.digest == digest) {
                    Vec::new()
                } else {
                    kind_steps(Some(&preferences), local.enabled)
                };
                Some(AccountChoice {
                    record: PreferencesState {
                        version,
                        digest,
                        body: serde_json::to_string(&preferences)?,
                    },
                    preferences,
                    steps,
                })
            }
        }
        None => None,
    };

    let mut own_accounts = Vec::new();
    for (kind, (version, preference, digest)) in &read.own_preferences {
        let record_id = record_id_for_kind(kind);
        let stored = local
            .preference_records
            .iter()
            .find(|record| record.record_id == record_id)
            .map(|record| &record.state);
        if stored.is_some_and(|stored| *version <= stored.version) {
            continue;
        }
        let here = local
            .enabled
            .iter()
            .find(|enabled| enabled.collection.name() == kind)
            .map(|enabled| (enabled.generation, enabled.first_sync_done));
        let step = if stored.is_some_and(|stored| stored.digest == *digest) {
            None
        } else {
            step_for(*preference, here)
        };
        let body = Body::KindChoice {
            kind: kind.clone(),
            choice: *preference,
        };
        let record = PreferencesState {
            version: *version,
            digest: *digest,
            body: String::from_utf8_lossy(&body.encode()?).into_owned(),
        };
        own_accounts.push(OwnAccountChoice {
            record_id,
            kind: kind.clone(),
            record,
            preference: *preference,
            step,
        });
    }

    Ok((account, own_accounts))
}

/// The protocol keeps versions and positions below 2^53.
fn signed(number: u64) -> i64 {
    i64::try_from(number).unwrap_or(i64::MAX)
}

#[cfg(test)]
pub(crate) mod tests;
