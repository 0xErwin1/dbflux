//! One round of the sync loop.
//!
//! # A round
//!
//! 1. The account's choice of kinds is asked by its record id.
//! 2. Every saved commit is asked whether it was stored.
//! 3. A newer choice is followed: kinds it turned off are turned off here. A
//!    round turns no kind on; those that wait for a first sync are told.
//! 4. A kind this device is deleting from the server has its records deleted,
//!    and is turned off here after the last one. Nothing else is done for it.
//!    While a record was not read that may be one of it and may be read later,
//!    it stays being deleted.
//! 5. What was unread is asked again, then the feed is read from the saved
//!    position, or from 0 while a first sync is not finished. Each piece is
//!    planned on a new snapshot and applied with its position. What this
//!    device never shared of a kind whose download it keeps off is planned
//!    for nobody and not asked for again.
//! 6. Local changes go up, those of records the feed has first, but not what
//!    was created here of a kind whose upload it keeps off, which stays.
//! 7. A first sync ends once the head was read, nothing is left to push and the
//!    feed holds nothing newer but commits of this round.
//!
//! What moved in the feed meanwhile goes back to 5, a few times: a conflict, a
//! newer choice, and during a first sync any commit of another device.
//!
//! # What is saved before what
//!
//! A round can be cut anywhere, so each save leaves a state that the next
//! round goes on from:
//!
//! - A newer choice and the kinds it turns off are one save, and it is saved
//!   before a piece that deletes is planned. The choice is asked again after
//!   the piece was read, so it is never older than the deletions.
//! - A piece is saved with its position, so no record is skipped.
//! - A commit is saved before it is sent, so that it is recognised and not
//!   sent again. It is settled, or dropped, only when the verified feed says
//!   which; while it says neither, its changes may be built again, for the same
//!   place in the feed, which only one commit takes.
//! - The choice a commit carried is saved before the commit is settled, so
//!   that it is not then followed as another device's.
//! - A commit is settled before a batch with a rename is applied, as a rename
//!   ends what its changes are known by. Until then the items it renames are
//!   kept back and everything else goes up, as any stored commit takes the
//!   place of the open ones. A round that stored nothing ends there.
//! - A deletion of an item that never went up is dropped only when no commit
//!   can still store the item; while one can, it goes up as a tombstone. A full
//!   space may refuse that one: it is then kept and not sent again, as nothing
//!   of it is in the account and any commit that is stored ends the wait.
//! - The first sync of a kind ends after its push is stored.
//! - A tombstone is not saved before it is sent: one that was stored is found
//!   as a deleted record, and its version is then saved.
//!
//! # What a cut leaves of a decision of the person
//!
//! | Cut after                        | This device                               | Others                |
//! |----------------------------------|-------------------------------------------|-----------------------|
//! | the choice is saved, not sent    | nothing turned on or off                  | nothing               |
//! | the choice is stored, no answer  | the next round finds it and follows it    | follow it             |
//! | off or on is saved here          | done                                      | follow it             |
//! | off with deletion is saved here  | deleting; rounds go on with it            | turn it off, keep it  |
//! | some tombstones are stored       | deleting; asked again they read deleted   | take none of them     |
//! | the last one, not yet turned off | deleting; the next round turns it off     | take none of them     |
//! | `Off` ends a deletion here       | off; what is left stays on the server     | nothing               |
//! | the backup of a first sync       | nothing turned on; the file is left       | nothing               |
//! | the choice is written again      | the same                                  | nothing               |
//! | the kinds are enabled            | on, waiting for their first sync          | nothing until a round |
//! | a preview                        | nothing                                   | nothing               |
//!
//! With every kind off there are no tables to save a choice in. Asked again,
//! it is found in the account's choice and not sent twice.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use dbflux_storage::{
    ChangeTracking, EnabledCollection, KindDirections, PendingChange, SyncCollection,
    error::StorageError,
};
use dbflux_sync_client::{CopyStore, FlowError, Host, Replica, Session, records::Records};
use dbflux_sync_protocol::{CollectionName, DeviceId, LocalId, RecordHeader, RecordId, SpaceId};

use crate::body::{FORMAT, PREFERENCES};
use crate::choice::{
    ChoiceRecord, Choices, being_deleted, choice_records, known_kinds, saved_choices,
};
use crate::plan::Notice;

mod choice;
mod decide;
mod delete;
mod finish;
mod names;
mod pull;
mod push;
mod saved;

pub use decide::{
    Choice, ChoiceError, Difference, KindPreview, KindState, NotSet, Preview, kind_states,
};
use names::{SeenName, find_records};
use pull::{Pulled, Renames};
use push::Pushed;

/// How often a round goes back to the feed because it moved.
const PASSES: usize = 3;
#[cfg(test)]
mod tests;

/// The sync loop of one space. It owns no replica, session or database
/// connection: every round borrows them.
pub struct Engine {
    records: Records,
    space_id: SpaceId,
    device_name: String,
    #[cfg(test)]
    extra_choice_kinds: Vec<&'static str>,
    /// Deletions of items that never went up which a full space refused.
    refused_deletions: Vec<PendingChange>,
    /// What the name records said when they were last read, by record id.
    names: BTreeMap<RecordId, SeenName>,
    /// The record of the name of each device, as the last call found them.
    name_ids: BTreeMap<DeviceId, RecordId>,
}

/// What a round did, and what the person has to be told.
#[derive(Debug, Default)]
pub struct Round {
    pub notices: Vec<Notice>,
    /// Local changes that stay on this device for now.
    pub held: Vec<Held>,
    /// The kinds whose items changed here.
    pub changed: BTreeSet<SyncCollection>,
    /// The kinds the account has on that wait for their first sync.
    pub waiting: Vec<SyncCollection>,
    /// The account's choice of kinds was not read or not understood, so
    /// nothing went up. One that another device rewrote each time it was read
    /// is not told so: it is only [`Round::left`].
    pub choice_unreadable: bool,
    /// It was not used because the server did not give it, which says nothing
    /// about what it holds. [`Round::choice_unreadable`] is true too.
    pub choice_withheld: bool,
    /// The space takes nothing but deletions.
    pub space_full: bool,
    /// Records that may still be on the server after a deletion was ended
    /// here, see [`Choice::Off`].
    pub left_on_server: usize,
    /// Another round has work to do, also when the choice was being written
    /// each time it was read. What is held as [`HeldWhy::Unread`] is not
    /// counted: any later round tries it again, and it can last.
    pub left: bool,
}

/// A local change that does not go up. Its name is content.
#[derive(Clone, PartialEq, Eq)]
pub struct Held {
    pub collection: SyncCollection,
    pub id: String,
    /// `None` for a deletion.
    pub name: Option<String>,
    pub why: HeldWhy,
}

impl fmt::Debug for Held {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:?}({})", self.why, self.id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeldWhy {
    /// Over the limit of a record.
    TooLarge,
    /// No other device would understand it: today a snippet whose prefix
    /// begins with a control character.
    NotUnderstood,
    /// An id the protocol does not take.
    InvalidId,
    /// The account's version has a newer format, which is not written over.
    /// It comes with DBFlux being updated, so it holds no first sync open.
    NewerFormat,
    /// The account's version was not read, so it is not written over. Or the
    /// choice of the kind was not, so nothing of it goes up.
    Unread,
    /// The upload of the kind is off on this desktop, so what was created
    /// here stays here until the person turns it on.
    UploadOff,
}

#[derive(Debug, thiserror::Error)]
pub enum RoundError {
    /// See [`FlowError::remedy`].
    #[error(transparent)]
    Flow(#[from] FlowError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("a record could not be encoded")]
    Encode(#[from] serde_json::Error),
}

/// A round that an error ended. What `done` holds is saved.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct Stopped {
    #[source]
    pub error: RoundError,
    pub done: Box<Round>,
}

impl Engine {
    pub fn of(
        host: Host,
        space_id: SpaceId,
        device_name: impl Into<String>,
    ) -> Result<Self, FlowError> {
        Ok(Self {
            records: Records::of(host, space_id)?,
            space_id,
            device_name: device_name.into(),
            #[cfg(test)]
            extra_choice_kinds: Vec::new(),
            refused_deletions: Vec::new(),
            names: BTreeMap::new(),
            name_ids: BTreeMap::new(),
        })
    }

    /// A kind that exists only in a test, with its choice in a record of its
    /// own.
    #[cfg(test)]
    pub(crate) fn with_choice_kind(mut self, kind: &'static str) -> Self {
        self.extra_choice_kinds.push(kind);
        self
    }

    /// The name that the conflict copies made from now on carry.
    pub fn set_device_name(&mut self, name: impl Into<String>) {
        self.device_name = name.into();
    }

    pub fn round<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        tracking: &ChangeTracking,
    ) -> Result<Round, Stopped> {
        self.round_with_ids(replica, session, tracking, &mut || {
            uuid::Uuid::new_v4().to_string()
        })
    }

    fn round_with_ids<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        tracking: &ChangeTracking,
        new_id: &mut dyn FnMut() -> String,
    ) -> Result<Round, Stopped> {
        let mut run = self.start(replica, session, tracking, new_id);
        let ran = run.run();
        if ran.is_err()
            && let Err(error) = run.tell_choice()
        {
            log::warn!("a stopped sync round cannot tell which kinds wait: {error}");
        }
        let mut round = run.done();

        match ran {
            Ok(()) => Ok(round),
            Err(error) => {
                round.left = true;
                Err(Stopped {
                    error,
                    done: Box::new(round),
                })
            }
        }
    }
}

impl Engine {
    /// One call over what it borrows: a round, or a decision of the person.
    fn start<'a, S: CopyStore>(
        &'a mut self,
        replica: &'a mut Replica<S>,
        session: &'a mut Session,
        tracking: &'a ChangeTracking,
        new_id: &'a mut dyn FnMut() -> String,
    ) -> Run<'a, S> {
        #[cfg(test)]
        let choice_kinds = known_kinds(&self.extra_choice_kinds);
        #[cfg(not(test))]
        let choice_kinds = known_kinds(&[]);

        Run {
            records: &mut self.records,
            replica,
            session,
            tracking,
            space_id: self.space_id,
            device_name: &self.device_name,
            refused_deletions: &mut self.refused_deletions,
            deletions_refused: false,
            held_deletions: Vec::new(),
            held_changes: Vec::new(),
            new_id,
            choice_kinds,
            choice_ids: BTreeMap::new(),
            choice_versions: BTreeMap::new(),
            name_records: BTreeSet::new(),
            name_ids: &mut self.name_ids,
            choice_understood: false,
            choice_rewritten: false,
            choice_withheld: false,
            not_understood: BTreeMap::new(),
            account: Choices::default(),
            directions: Vec::new(),
            feed_read: FeedRead::default(),
            ask: BTreeSet::new(),
            unread: BTreeMap::new(),
            round: Round::default(),
        }
    }
}

/// One call, with what it has learned so far.
struct Run<'a, S> {
    records: &'a mut Records,
    replica: &'a mut Replica<S>,
    session: &'a mut Session,
    tracking: &'a ChangeTracking,
    space_id: SpaceId,
    device_name: &'a str,
    refused_deletions: &'a mut Vec<PendingChange>,
    /// A full space refused the tombstones of a kind being deleted.
    deletions_refused: bool,
    new_id: &'a mut dyn FnMut() -> String,
    /// The kinds this engine knows, a test kind included.
    choice_kinds: Vec<&'static str>,
    /// The record id of each choice record this engine knows.
    choice_ids: BTreeMap<ChoiceRecord, RecordId>,
    /// The version of each choice record when it was last asked.
    choice_versions: BTreeMap<ChoiceRecord, u64>,
    /// Of the names of the devices. They are not records of a kind: nothing
    /// here tells of them, lists them as unread or counts them.
    name_records: BTreeSet<RecordId>,
    /// The same by device, kept by the engine.
    name_ids: &'a mut BTreeMap<DeviceId, RecordId>,
    /// Whether the last answer about the account's choice could be used.
    choice_understood: bool,
    /// It was being written each time it was last read.
    choice_rewritten: bool,
    /// The server did not give it when it was last asked.
    choice_withheld: bool,
    /// The kinds whose own choice record could not be used when it was last
    /// asked, which holds back only them.
    not_understood: BTreeMap<&'static str, WhyHeld>,
    /// The account's choice of every kind, as this device last read it.
    account: Choices,
    /// The choices of each kind on this desktop, read once a call: they are
    /// changed only between calls.
    directions: Vec<(SyncCollection, KindDirections)>,
    feed_read: FeedRead,
    /// Records in conflict that the feed does not bring again.
    ask: BTreeSet<RecordId>,
    /// The notices about records that were not used, by record id, so that one
    /// that is read after all is told no more.
    unread: BTreeMap<String, Notice>,
    /// The change each entry of `round.held` was decided on, in their order.
    held_changes: Vec<PendingChange>,
    /// Records of a kind being deleted that could not be deleted.
    held_deletions: Vec<Held>,
    round: Round,
}

/// Why the choice record of one kind could not be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WhyHeld {
    /// It was being written each time it was read.
    Rewritten,
    /// Not given by the server, damaged or of a newer format.
    Unreadable,
}

/// What the last read of the feed covered.
#[derive(Default)]
struct FeedRead {
    /// The kinds whose first sync it reads the whole feed for, each with its
    /// generation.
    from_start: Vec<(SyncCollection, i64)>,
    /// The head of the feed it saw.
    head: u64,
    /// Where this round stored its own commits.
    own: BTreeSet<u64>,
}

impl<S: CopyStore> Run<'_, S> {
    /// What the call did and what it has to tell.
    fn done(mut self) -> Round {
        // One that was being written is read by the next call: nothing to tell.
        if self.choice_rewritten
            && let Some(record_id) = self.choice_ids.get(&ChoiceRecord::Shared)
        {
            self.unread.remove(&record_id.to_string());
        }
        let mut round = self.round;
        round.space_full |= self.deletions_refused;
        round.held.extend(self.held_deletions);
        round.notices.extend(self.unread.into_values());
        round
    }

    /// Pulls, and keeps the record id the account's choice is asked by. Every
    /// call begins with it.
    fn find_choice(&mut self) -> Result<(), RoundError> {
        // Refuses items that are tracked for another space, which would go up
        // into this one. It writes nothing.
        self.tracking
            .choose(&self.space_id.to_string(), &[], None)?;
        // The choices of this desktop cost no request and change only between
        // calls, so each call reads them once, here.
        self.directions = self.tracking.directions()?;

        self.find_record_ids()
    }

    fn find_record_ids(&mut self) -> Result<(), RoundError> {
        let (shared_id, names) = find_records(self.records, self.replica, self.session)?;
        self.name_records = names.values().copied().collect();
        *self.name_ids = names;

        let mut choice_ids = BTreeMap::new();
        choice_ids.insert(ChoiceRecord::Shared, shared_id);
        for record in choice_records(&self.choice_kinds) {
            if record.is_shared() {
                continue;
            }
            let id = self.records.record_id(
                self.replica,
                self.session,
                &header(PREFERENCES, &record.id())?,
            )?;
            choice_ids.insert(record, id);
        }
        self.choice_ids = choice_ids;

        Ok(())
    }

    /// Finds the names again once a pull has brought a device that they were
    /// not found for. Without one it asks the server nothing.
    fn find_new_names(&mut self) -> Result<(), RoundError> {
        let brought = self.replica.identity().is_some_and(|identity| {
            identity
                .active_devices()
                .any(|device| !self.name_ids.contains_key(&device.device_id))
        });
        if brought {
            self.find_record_ids()?;
        }

        Ok(())
    }

    fn in_feed(&self, record_id: RecordId) -> bool {
        self.replica
            .space(&self.space_id)
            .is_some_and(|(_, feed)| feed.record(&record_id).is_some())
    }

    fn choice_record_ids(&self) -> Vec<RecordId> {
        self.choice_ids.values().copied().collect()
    }

    fn is_choice_record(&self, record_id: RecordId) -> bool {
        self.choice_ids.values().any(|id| *id == record_id)
    }

    /// The kinds that are on here and not being deleted.
    fn syncing(&self) -> Result<Vec<EnabledCollection>, RoundError> {
        let deleting = self.deleting()?;
        let mut enabled = self.tracking.enabled()?;
        enabled.retain(|kind| !deleting.contains(&kind.collection));

        Ok(enabled)
    }

    fn deleting(&self) -> Result<Vec<SyncCollection>, RoundError> {
        let saved = saved_choices(self.tracking, &self.choice_kinds)?;

        Ok(being_deleted(&self.tracking.enabled()?, &saved))
    }

    fn run(&mut self) -> Result<(), RoundError> {
        self.find_choice()?;
        self.ask_choice()?;
        self.delete_from_server()?;

        let mut complete = false;
        for _ in 0..PASSES {
            let (renamed, head_read) = match self.pull()? {
                Pulled::Head => (Renames::new(), true),
                Pulled::Short => break,
                Pulled::Held(renamed) => (renamed, false),
            };
            let stored = self.feed_read.own.len();
            let pushed = self.push(&renamed)?;
            if pushed != Pushed::Done {
                continue;
            }
            if head_read {
                if self.end_first_syncs()? {
                    complete = true;
                    break;
                }
            } else if self.feed_read.own.len() == stored && !self.tracking.sent()?.is_empty() {
                // The rename still waits, and reading again changes nothing.
                break;
            }
        }

        self.finish(complete)
    }

    /// Whether this desktop keeps what is created here of `collection` from
    /// going up.
    pub(super) fn upload_off(&self, collection: SyncCollection) -> bool {
        self.directions
            .iter()
            .find(|(kind, _)| *kind == collection)
            .is_some_and(|(_, directions)| !directions.upload)
    }

    /// Whether neither box of `collection` is on: the kind is not synced
    /// here, so nothing of it is offered, told as waiting or turned on by a
    /// first sync.
    pub(super) fn both_off(&self, collection: SyncCollection) -> bool {
        self.directions
            .iter()
            .find(|(kind, _)| *kind == collection)
            .is_some_and(|(_, directions)| !directions.upload && !directions.download)
    }

    /// The head of the feed in the replica.
    fn head(&self) -> u64 {
        self.replica
            .space(&self.space_id)
            .map_or(0, |(_, feed)| feed.head().seq)
    }
}

/// Tries once more without the keys: another device's rotation may be halfway.
fn again_for_keys<T>(mut call: impl FnMut() -> Result<T, FlowError>) -> Result<T, FlowError> {
    match call() {
        Err(FlowError::KeysNotHeld(_)) => call(),
        other => other,
    }
}

/// The header this build writes the record of an item or of the choice under.
fn header(collection: &str, id: &str) -> Result<RecordHeader, FlowError> {
    Ok(RecordHeader {
        collection: CollectionName::new(collection)?,
        local_id: LocalId::new(id)?,
        format: FORMAT,
    })
}
