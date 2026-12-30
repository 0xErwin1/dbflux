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
    choice::{KindStep, kind_steps, known_kinds},
};
use dbflux_storage::KindDirections;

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
    /// The saved state of each choice record this build knows.
    pub preferences: &'a [PreferenceRecord],
    /// The choices of each kind on this desktop. A kind whose download is off
    /// keeps what this device never shared from being added, and a first sync
    /// of it counts nothing of it as arriving.
    pub directions: &'a [(SyncCollection, KindDirections)],
    pub device_name: &'a str,
}

/// What a choice record that was read asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountChoice {
    /// To save with the steps, `ChangeTracking::choose_records`.
    pub record_id: String,
    pub record: PreferencesState,
    /// None for a version that brought the choice last synced. A kind turned off
    /// for a newer counter gets its `FirstSync` from `kind_steps` once it is
    /// off, so the record has to be kept.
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
    pub accounts: Vec<AccountChoice>,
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
/// choice turns off are left alone, as is what this device never shared of a
/// kind whose download it keeps off.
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
    let mut read = read::read(incoming, local.snapshot, kinds)?;
    keep_out_what_does_not_arrive(&mut read, local);
    let accounts = account_choices(&read, local)?;
    let left_alone = |collection: SyncCollection| {
        accounts
            .iter()
            .any(|account| account.steps.contains(&(collection, KindStep::TurnOff)))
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
        accounts,
        notices,
        first_sync: planned.first_sync,
    })
}

/// The download of a kind is off on this desktop: what it never shared is
/// neither added nor asked for again, and the first sync of the kind, which
/// turning the download on waits for, brings it. An item that is already
/// shared arrives as any other.
fn keep_out_what_does_not_arrive(read: &mut read::Read, local: &Local<'_>) {
    if !local
        .directions
        .iter()
        .any(|(_, directions)| !directions.download)
    {
        return;
    }

    let known = items::synced_states(local.snapshot);
    read.items.retain(|(collection, id), _| {
        local
            .directions
            .iter()
            .find(|(kind, _)| *kind == *collection)
            .is_none_or(|(_, directions)| directions.download)
            || known.contains_key(&(*collection, id.as_str()))
    });
}

fn account_choices(
    read: &read::Read,
    local: &Local<'_>,
) -> Result<Vec<AccountChoice>, serde_json::Error> {
    let mut accounts = Vec::new();
    for (record_id, choice) in &read.choices {
        let stored = local
            .preferences
            .iter()
            .find(|record| record.record_id == *record_id)
            .map(|record| &record.state);
        if stored.is_some_and(|stored| choice.version <= stored.version) {
            continue;
        }
        let steps = if stored.is_some_and(|stored| stored.digest == choice.digest) {
            Vec::new()
        } else if let Body::Preferences(preferences) = &choice.body {
            kind_steps(Some(preferences), local.enabled)
        } else {
            // The steps of a later kind wait for a real one (T6).
            Vec::new()
        };
        accounts.push(AccountChoice {
            record_id: record_id.clone(),
            record: PreferencesState {
                version: choice.version,
                digest: choice.digest,
                body: String::from_utf8_lossy(&choice.body.encode()?).into_owned(),
            },
            steps,
        });
    }

    Ok(accounts)
}

/// The protocol keeps versions and positions below 2^53.
fn signed(number: u64) -> i64 {
    i64::try_from(number).unwrap_or(i64::MAX)
}

#[cfg(test)]
pub(crate) mod tests;
