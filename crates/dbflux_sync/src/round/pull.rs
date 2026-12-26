//! H4: what arrives.

use std::collections::HashSet;

use dbflux_storage::{RemoteBatch, RemoteOp, SyncCollection, error::StorageError};
use dbflux_sync_client::{
    CopyStore,
    records::{Record, Unread},
};
use dbflux_sync_protocol::RecordId;
use uuid::Uuid;

use super::{RoundError, Run, saved::Key};
use crate::body::PREFERENCES;
use crate::plan::{Incoming, Local, Notice, plan};

/// Unread records asked for together: all of them are held in memory.
const UNREAD_AT_ONCE: usize = 256;
/// Pieces past those the feed had when the round started to read it, so that
/// devices that keep writing do not keep a round running.
const SPARE_PIECES: u64 = 8;
/// How often a piece is planned while what is here keeps changing.
const PLANS: usize = 3;

/// How far a round got with the feed.
pub(super) enum Pulled {
    Head,
    /// Something is left for the next round.
    Short,
    /// A rename waits for the open commits, which carry these records.
    Held(HashSet<Key>),
}

/// What became of one piece.
enum Piece {
    Applied,
    Changing,
    Held(HashSet<Key>),
}

impl Piece {
    /// What ends the pull, if this piece does.
    fn stops(self) -> Option<Pulled> {
        match self {
            Self::Applied => None,
            Self::Changing => Some(Pulled::Short),
            Self::Held(open) => Some(Pulled::Held(open)),
        }
    }
}

impl<S: CopyStore> Run<'_, S> {
    pub(super) fn pull(&mut self) -> Result<Pulled, RoundError> {
        if let Some(stopped) = self.pull_unread()? {
            return Ok(stopped);
        }
        let enabled = self.tracking.enabled()?;
        if enabled.is_empty() {
            return Ok(Pulled::Head);
        }

        // A first sync sees the whole feed. The saved position never goes back,
        // so what the other kinds have seen is planned again to no effect.
        let mut after = if enabled.iter().any(|kind| !kind.first_sync_done) {
            0
        } else {
            self.position()?
        };
        let head = self
            .replica
            .space(&self.space_id)
            .map_or(0, |(_, feed)| feed.head().seq);

        // Each piece reaches further than the one before.
        for _ in 0..head.saturating_add(SPARE_PIECES) {
            let read = self.records.read(self.replica, self.session, after)?;
            let piece = self.piece(&read.records, &read.unread, read.position)?;
            if let Some(stopped) = piece.stops() {
                return Ok(stopped);
            }
            if !read.more {
                return Ok(Pulled::Head);
            }
            after = read.position;
        }

        Ok(Pulled::Short)
    }

    fn pull_unread(&mut self) -> Result<Option<Pulled>, RoundError> {
        let mut after: Option<String> = None;

        while !self.tracking.enabled()?.is_empty() {
            let ids = self.tracking.unread(after.as_deref(), UNREAD_AT_ONCE)?;
            let Some(last) = ids.last() else {
                break;
            };
            after = Some(last.clone());
            let ids: Vec<RecordId> = ids
                .iter()
                .filter_map(|id| Uuid::parse_str(id).ok())
                .map(RecordId::new)
                .collect();
            let (records, unread) = self.records.again(self.replica, self.session, &ids)?;
            let position = self.position()?;
            if let Some(stopped) = self.piece(&records, &unread, position)?.stops() {
                return Ok(Some(stopped));
            }
        }

        Ok(None)
    }

    fn position(&self) -> Result<u64, RoundError> {
        Ok(u64::try_from(self.tracking.feed_position()?).unwrap_or(0))
    }

    /// Plans and applies what was just read.
    fn piece(
        &mut self,
        records: &[Record],
        unread: &[Unread],
        position: u64,
    ) -> Result<Piece, RoundError> {
        // Asked after the piece was read, so that the choice is not older than
        // it: a kind may have been turned off with deletion meanwhile.
        let deletes = records.iter().any(|record| record.body.is_none());
        let brings_choice = records
            .iter()
            .any(|record| record.header.collection.as_str() == PREFERENCES)
            || unread
                .iter()
                .any(|unread| Some(unread.record_id) == self.choice_id);
        if deletes || brings_choice {
            self.ask_choice()?;
        }

        let mut refused = 0;
        loop {
            self.settle()?;
            let enabled = self.tracking.enabled()?;
            if enabled.is_empty() {
                return Ok(Piece::Applied);
            }
            let snapshot = self.tracking.snapshot(&[])?;
            let preferences = self.tracking.preferences()?;
            let space_id = self.space_id.to_string();
            let planned = plan(
                &Incoming {
                    space_id: &space_id,
                    records,
                    unread,
                    position,
                    choice_understood: self.choice_understood,
                },
                &Local {
                    snapshot: &snapshot,
                    enabled: &enabled,
                    preferences: preferences.as_ref(),
                    device_name: self.device_name,
                },
                &mut *self.new_id,
            )?;

            let renames = planned
                .batch
                .operations
                .iter()
                .any(|operation| matches!(operation, RemoteOp::Rename { .. }));
            if renames && let Some(open) = self.open_records()? {
                return Ok(Piece::Held(open));
            }

            match self.tracking.apply(&planned.batch) {
                Ok(()) => {
                    self.applied(&planned.batch, planned.notices);
                    return Ok(Piece::Applied);
                }
                Err(error) if changed_meanwhile(&error) => {
                    refused += 1;
                    if refused == PLANS {
                        return Ok(Piece::Changing);
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn applied(&mut self, batch: &RemoteBatch, notices: Vec<Notice>) {
        for record_id in &batch.settled {
            self.unread.remove(record_id);
        }
        for notice in notices {
            match &notice {
                Notice::Unread { record_id, .. } | Notice::NotUnderstood { record_id, .. } => {
                    self.unread.insert(record_id.clone(), notice);
                }
                _ => self.round.notices.push(notice),
            }
        }
        let changed = batch
            .operations
            .iter()
            .filter_map(|operation| match operation {
                RemoteOp::Put { content, .. } | RemoteOp::Add { content, .. } => {
                    Some(content.collection())
                }
                RemoteOp::Delete { collection, .. } | RemoteOp::Rename { collection, .. } => {
                    Some(*collection)
                }
                RemoteOp::RenameBuiltIn { .. } => Some(SyncCollection::Snippet),
                RemoteOp::Raise { .. } => None,
            });
        self.round.changed.extend(changed);
    }
}

/// Whether storage refused a batch because what it was planned on has changed.
fn changed_meanwhile(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::UnsyncedChange { .. }
            | StorageError::SnippetPrefixTaken { .. }
            | StorageError::StaleChange { .. }
            | StorageError::StaleRemoteVersion { .. }
            | StorageError::TrackingGenerationMismatch { .. }
    )
}
