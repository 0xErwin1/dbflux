//! One round of the sync loop.
//!
//! # A round
//!
//! 1. The account's choice of kinds is asked by its record id.
//! 2. Every saved commit is asked whether it was stored.
//! 3. A newer choice is followed: kinds it turned off are turned off here. A
//!    round turns no kind on; those that wait for a first sync are told.
//! 4. What was unread is asked again, then the feed is read from the saved
//!    position, or from 0 while a first sync is not finished. Each piece is
//!    planned on a new snapshot and applied with its position.
//! 5. Local changes go up, those of records the feed has first.
//! 6. A first sync ends once the head was read and nothing is left to push.
//!
//! A feed that moved goes back to 4, a few times.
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
//!   ends what its changes are known by; and a deletion of an item that never
//!   went up is dropped only when no commit can still store it.
//! - The first sync of a kind ends after its push is stored.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use dbflux_storage::{ChangeTracking, RemoteBatch, SyncCollection, error::StorageError};
use dbflux_sync_client::{CopyStore, FlowError, Host, Replica, Session, records::Records};
use dbflux_sync_protocol::{CollectionName, LocalId, RecordHeader, RecordId, SpaceId};

use crate::body::{FORMAT, PREFERENCES, PREFERENCES_ID};
use crate::choice::{KindStep, Preferences, kind_steps};
use crate::plan::Notice;

mod choice;
mod pull;
mod push;
mod saved;

use pull::Pulled;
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
    /// The account's choice of kinds could not be read, so nothing went up.
    pub choice_unreadable: bool,
    /// The space takes nothing but deletions.
    pub space_full: bool,
    /// Another round has work to do.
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
    /// The account's version has a newer format, which is not written over.
    NewerFormat,
    /// The account's version was not read, so it is not written over.
    Unread,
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
        })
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
        let mut run = Run {
            records: &mut self.records,
            replica,
            session,
            tracking,
            space_id: self.space_id,
            device_name: &self.device_name,
            new_id,
            choice_id: None,
            choice_understood: false,
            account: None,
            unread: BTreeMap::new(),
            round: Round::default(),
        };
        let ran = run.run();
        let unread = std::mem::take(&mut run.unread);
        let mut round = run.round;
        round.notices.extend(unread.into_values());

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

/// One round, with what it has learned so far.
struct Run<'a, S> {
    records: &'a mut Records,
    replica: &'a mut Replica<S>,
    session: &'a mut Session,
    tracking: &'a ChangeTracking,
    space_id: SpaceId,
    device_name: &'a str,
    new_id: &'a mut dyn FnMut() -> String,
    /// Of the preferences record.
    choice_id: Option<RecordId>,
    /// Whether the last answer about the account's choice could be used.
    choice_understood: bool,
    /// The account's choice, `None` while it has none.
    account: Option<Preferences>,
    /// The notices about records that were not used, by record id, so that one
    /// that is read after all is told no more.
    unread: BTreeMap<String, Notice>,
    round: Round,
}

impl<S: CopyStore> Run<'_, S> {
    fn run(&mut self) -> Result<(), RoundError> {
        let header = header(PREFERENCES, PREFERENCES_ID)?;
        self.choice_id = Some(
            self.records
                .record_id(self.replica, self.session, &header)?,
        );
        self.ask_choice()?;

        let mut complete = false;
        for _ in 0..PASSES {
            let held = match self.pull()? {
                Pulled::Head => None,
                Pulled::Short => break,
                Pulled::Held(open) => Some(open),
            };
            let pushed = self.push(held.as_ref())?;
            if held.is_none() && pushed == Pushed::Done {
                complete = true;
                break;
            }
        }

        if complete {
            self.end_first_syncs()?;
        }
        self.finish(complete)
    }

    fn end_first_syncs(&mut self) -> Result<(), RoundError> {
        if !self.choice_understood {
            return Ok(());
        }
        let pending = self.tracking.snapshot(&[])?.pending;
        let ready: Vec<(SyncCollection, i64)> = self
            .tracking
            .enabled()?
            .into_iter()
            .filter(|kind| !kind.first_sync_done)
            .filter(|kind| {
                pending
                    .iter()
                    .filter(|change| change.collection == kind.collection)
                    // What can never go up does not hold it open.
                    .all(|change| {
                        self.round.held.iter().any(|held| {
                            matches!(held.why, HeldWhy::TooLarge | HeldWhy::NotUnderstood)
                                && held.collection == change.collection
                                && held.id == change.record_id
                        })
                    })
            })
            .map(|kind| (kind.collection, kind.generation))
            .collect();

        if !ready.is_empty() {
            self.tracking.apply(&RemoteBatch {
                space_id: self.space_id.to_string(),
                first_sync_done: ready,
                ..RemoteBatch::default()
            })?;
        }

        Ok(())
    }

    fn finish(&mut self, complete: bool) -> Result<(), RoundError> {
        self.settle()?;
        let enabled = self.tracking.enabled()?;
        let pending = self.tracking.snapshot(&[])?.pending;
        let held = |id: &str, collection| {
            self.round
                .held
                .iter()
                .any(|held| held.id == id && held.collection == collection)
        };
        self.round.left = !complete
            || !self.tracking.sent()?.is_empty()
            || pending
                .iter()
                .any(|change| !held(&change.record_id, change.collection));
        self.round.choice_unreadable = !self.choice_understood;

        if self.choice_understood {
            self.round.waiting = kind_steps(self.account.as_ref(), &enabled)
                .into_iter()
                .filter(|(collection, step)| {
                    matches!(step, KindStep::FirstSync { .. })
                        && !enabled.iter().any(|kind| kind.collection == *collection)
                })
                .map(|(collection, _)| collection)
                .collect();
        }

        Ok(())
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
