//! What the person decides: the preview of a first sync, accepting it, and
//! turning kinds on and off.

use std::{
    fmt,
    path::{Path, PathBuf},
};

use dbflux_storage::{
    ChangeTracking, KindDirections, SyncCollection, change_tracking::QueryRename,
    error::StorageError,
};
use dbflux_sync_client::{CopyStore, Replica, Session};
use dbflux_sync_protocol::SpaceId;

use super::{Engine, Held, Round, RoundError, WhyHeld, delete::left_to_delete};
use crate::body::NotUnderstood;
use crate::choice::{ChoiceRecord, OFFERED, being_deleted, known_kinds, saved_choices};
use crate::plan::{FirstSyncCounts, Notice};

mod accept;
mod preview;
mod set;

/// What the person asks for a kind, for every device of the account.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Choice {
    On,
    /// Every device keeps its copy and stops syncing it.
    ///
    /// For a kind that this device is deleting from the server, it ends the
    /// deletion here and sends nothing: the account has it off already, and
    /// [`Round::left_on_server`] says how much may be left there. If another
    /// device turned it on again meanwhile, that stays, and a later round
    /// tells that the kind waits.
    Off,
    /// As [`Choice::Off`], and what the server holds of it is deleted.
    OffAndDelete,
}

/// A kind on this device.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KindState {
    /// Not synced here. [`super::Round::waiting`] tells whether the account has
    /// it on.
    Off,
    /// Turned on, and its first sync is not finished.
    FirstSync,
    On,
    /// The account has it off, and this device still has `left` records to
    /// delete from the server: those of the kind it knows, and those it could
    /// not read, which may be of it. Rounds go on with it.
    Deleting {
        left: usize,
    },
}

/// What a first sync of the kinds that wait would do. A promise of kind and not
/// of number: accepting plans everything again, but for the renames of queries,
/// which are those listed here.
#[derive(Debug, Default)]
pub struct Preview {
    /// One entry for each kind that waits. Accepting takes these, so a caller
    /// that wants only some removes the others.
    pub kinds: Vec<KindPreview>,
    pub differences: Vec<Difference>,
    /// What of this device would stay here: items and conflict copies that
    /// this build cannot send, and items whose record in the account it cannot
    /// use.
    pub stays_here: Vec<Held>,
    /// Records of the account that cannot be read. Their kind is not known.
    pub unreadable: Vec<Notice>,
    /// Of the account it was made for, which [`Engine::accept`] requires.
    space_id: Option<SpaceId>,
    /// The queries of this device that accepting renames, each a row of
    /// [`Preview::differences`] too.
    renames: Vec<QueryRename>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KindPreview {
    pub collection: SyncCollection,
    pub counts: FirstSyncCounts,
    /// The counter of the account's choice this was made with.
    generation: i64,
}

/// What a first sync would not simply add. Its names and prefixes are content.
#[derive(Clone, PartialEq, Eq)]
pub enum Difference {
    /// One record changed on both sides, or two queries with one name: both are
    /// kept.
    Both {
        collection: SyncCollection,
        here: String,
        account: String,
        /// What the one of this device will be called.
        here_becomes: String,
    },
    /// Two snippets with one prefix: `renamed` gets `to`, and `kept` is the one
    /// that has `from` afterwards.
    Prefix {
        kept: Option<String>,
        renamed: String,
        /// Whether `renamed` is the copy of this device, and not the snippet of
        /// the account.
        renamed_here: bool,
        from: String,
        to: String,
    },
    /// A built-in snippet gives way, only on this device.
    BuiltIn { from: String, to: String },
}

impl fmt::Debug for Difference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Both { .. } => "Both",
            Self::Prefix { .. } => "Prefix",
            Self::BuiltIn { .. } => "BuiltIn",
        })
    }
}

/// A change of the choice that an error ended. What `done` holds is saved.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct NotSet {
    #[source]
    pub error: ChoiceError,
    pub done: Round,
}

/// Why a decision of the person was not carried out. None of it holds content.
#[derive(Debug, thiserror::Error)]
pub enum ChoiceError {
    /// See [`RoundError`] and the remedy of its flow error.
    #[error(transparent)]
    Round(#[from] RoundError),
    #[error("the account's choice of what is synced cannot be read")]
    Unreadable,
    /// It is never written over: DBFlux has to be updated.
    #[error("the account's choice of what is synced was written by a newer DBFlux")]
    Newer,
    /// Also when it wrote the choice each time it was read.
    #[error("another device changed what is synced")]
    ChangedElsewhere,
    #[error("the account no longer has {} on", .0.name())]
    NoLongerOn(SyncCollection),
    /// Only a device that syncs a kind knows what to delete of it.
    #[error("{} is not synced on this device, so it cannot be deleted from here", .0.name())]
    NotSyncedHere(SyncCollection),
    #[error("this preview is of another account")]
    PreviewOfAnotherSpace,
    #[error("{} was turned on and off too many times to be changed again", .0.name())]
    CounterAtLimit(SyncCollection),
    /// Run a round first.
    #[error("this device has not caught up with the account yet")]
    NotCaughtUp,
    /// Nothing was turned on.
    #[error("the backup failed, so nothing was turned on")]
    Backup(#[source] StorageError),
    /// The backup was made and nothing was turned on.
    #[error("nothing was turned on, and the backup is left")]
    NotTurnedOn {
        backup: PathBuf,
        #[source]
        source: Box<StorageError>,
    },
}

impl From<StorageError> for ChoiceError {
    fn from(error: StorageError) -> Self {
        Self::Round(error.into())
    }
}

impl From<dbflux_sync_client::FlowError> for ChoiceError {
    fn from(error: dbflux_sync_client::FlowError) -> Self {
        Self::Round(error.into())
    }
}

impl From<serde_json::Error> for ChoiceError {
    fn from(error: serde_json::Error) -> Self {
        Self::Round(error.into())
    }
}

impl Engine {
    /// What accepting the first sync of the kinds that wait would do. It turns
    /// nothing on, changes no item and sends nothing.
    pub fn preview<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        tracking: &ChangeTracking,
    ) -> Result<Preview, ChoiceError> {
        let mut ids = 0_u32;
        let mut new_id = move || {
            ids += 1;
            format!("preview-{ids}")
        };
        self.start(replica, session, tracking, &mut new_id)
            .preview()
    }

    /// Saves a backup of the database of `tracking` to `backup`, which must not
    /// exist, then turns on the kinds of `preview`. Rounds do the rest. Gives the kinds it
    /// turned on: none if they were on already.
    ///
    /// On an error nothing is turned on. A choice that another device made is
    /// followed first all the same, so a kind it turned off may be off by then.
    pub fn accept<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        tracking: &ChangeTracking,
        preview: &Preview,
        backup: &Path,
    ) -> Result<Vec<SyncCollection>, ChoiceError> {
        let mut new_id = fresh_id;
        self.start(replica, session, tracking, &mut new_id)
            .accept(preview, backup)
    }

    /// Turns a kind on or off for the account.
    ///
    /// Before a deletion it applies what arrived, so that nothing of the kind
    /// is left unknown. What it gives is what that did here, as a round would:
    /// the notices and the kinds whose items changed.
    pub fn set_kind<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        tracking: &ChangeTracking,
        collection: SyncCollection,
        choice: Choice,
    ) -> Result<Round, Box<NotSet>> {
        let mut new_id = fresh_id;
        let mut run = self.start(replica, session, tracking, &mut new_id);
        let ran = run.set(collection, choice);
        let done = run.done();

        match ran {
            Ok(()) => Ok(done),
            Err(error) => Err(Box::new(NotSet { error, done })),
        }
    }

    /// Turns the choice of a kind that exists only in a test.
    #[cfg(test)]
    pub(crate) fn set_kind_named<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        tracking: &ChangeTracking,
        kind: &'static str,
        choice: Choice,
    ) -> Result<Round, Box<NotSet>> {
        let mut new_id = fresh_id;
        let mut run = self.start(replica, session, tracking, &mut new_id);
        let ran = run.set_kind_named(kind, None, choice);
        let done = run.done();

        match ran {
            Ok(()) => Ok(done),
            Err(error) => Err(Box::new(NotSet { error, done })),
        }
    }

    /// Each kind on this device, without asking the server.
    pub fn kinds(
        &self,
        tracking: &ChangeTracking,
    ) -> Result<Vec<(SyncCollection, KindState)>, RoundError> {
        kind_states(tracking)
    }

    /// The choices of each kind on this desktop: whether it uploads and
    /// whether it downloads, both on until the person chooses. The choice is
    /// of this desktop and not of the account, and is made before the first
    /// sync of a kind, so that nothing goes up or down before it. It is
    /// readable while tracking is off.
    pub fn directions(
        &self,
        tracking: &ChangeTracking,
    ) -> Result<Vec<(SyncCollection, KindDirections)>, RoundError> {
        Ok(tracking
            .directions()?
            .into_iter()
            .filter(|(kind, _)| OFFERED.contains(kind))
            .collect())
    }

    /// Saves the two choices of one kind for this desktop, in one write with
    /// what they mean here: turning both off stops the kind on this desktop,
    /// keeping its items, and turning one on again makes the kind wait for
    /// the review of its first sync, as [`Preview`] and [`Engine::accept`]
    /// give it. Nothing is written to the account. While the kind is being
    /// deleted from the server the choices are saved without stopping the
    /// kind, so that the deletion finishes: it turns the kind off here once
    /// it is done, and the choices hold from then on.
    pub fn set_directions(
        &self,
        tracking: &ChangeTracking,
        collection: SyncCollection,
        directions: KindDirections,
    ) -> Result<(), RoundError> {
        let enabled = tracking.enabled()?;
        let saved = saved_choices(tracking, &known_kinds(&[]))?;
        let deleting = being_deleted(&enabled, &saved).contains(&collection);

        if deleting {
            tracking.set_direction_without_stopping(collection, directions)?;
        } else {
            tracking.set_direction(collection, directions)?;
        }

        Ok(())
    }
}

/// [`Engine::kinds`], which needs no account: the change tracking says it all.
pub fn kind_states(
    tracking: &ChangeTracking,
) -> Result<Vec<(SyncCollection, KindState)>, RoundError> {
    let enabled = tracking.enabled()?;
    let saved = saved_choices(tracking, &known_kinds(&[]))?;
    let deleting = being_deleted(&enabled, &saved);

    OFFERED
        .into_iter()
        .map(|collection| {
            let here = enabled.iter().find(|kind| kind.collection == collection);
            let state = match here {
                None => KindState::Off,
                Some(_) if deleting.contains(&collection) => KindState::Deleting {
                    left: left_to_delete(tracking, collection)?,
                },
                Some(kind) if !kind.first_sync_done => KindState::FirstSync,
                Some(_) => KindState::On,
            };
            Ok((collection, state))
        })
        .collect()
}

/// Of the conflict copies of a call that applies a piece.
fn fresh_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

impl<S: CopyStore> super::Run<'_, S> {
    /// Why the choice of the account could not be used.
    fn why_not_understood(&self) -> ChoiceError {
        if self.choice_rewritten {
            return ChoiceError::ChangedElsewhere;
        }
        self.why_unreadable(ChoiceRecord::Shared)
    }

    /// Why the own choice record of a kind could not be used, `None` if it was.
    fn why_held(&self, record: ChoiceRecord) -> Option<ChoiceError> {
        let ChoiceRecord::Own(kind) = record else {
            return None;
        };

        self.not_understood.get(kind).map(|why| match why {
            WhyHeld::Rewritten => ChoiceError::ChangedElsewhere,
            WhyHeld::Unreadable => self.why_unreadable(record),
        })
    }

    fn why_unreadable(&self, record: ChoiceRecord) -> ChoiceError {
        // Items of the account may have a newer format too.
        let told = self
            .choice_ids
            .get(&record)
            .and_then(|record_id| self.unread.get(&record_id.to_string()));

        if let Some(Notice::NotUnderstood {
            why: NotUnderstood::NewerFormat,
            ..
        }) = told
        {
            ChoiceError::Newer
        } else {
            ChoiceError::Unreadable
        }
    }
}
