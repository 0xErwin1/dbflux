//! H4: what arrives.

use std::collections::HashSet;

use dbflux_storage::{RemoteBatch, RemoteOp, SyncCollection, error::StorageError};
use dbflux_sync_client::{
    CopyStore,
    records::{Record, Unread},
};
use dbflux_sync_protocol::RecordId;
use uuid::Uuid;

use super::{RoundError, Run};
use crate::body::PREFERENCES;
use crate::plan::{Incoming, Local, Notice, plan};

/// Unread records asked for together: all of them are held in memory.
const UNREAD_AT_ONCE: usize = 256;
/// Pieces past those the feed had when the round started to read it, so that
/// devices that keep writing do not keep a round running.
const SPARE_PIECES: u64 = 8;
/// How often a piece is planned while what is here keeps changing.
const PLANS: usize = 3;

/// A local item, by collection and id.
pub(super) type Key = (SyncCollection, String);

/// How far a round got with the feed.
pub(super) enum Pulled {
    Head,
    /// Something is left for the next round.
    Short,
    /// A rename waits for the open commits. These items are to be renamed.
    Held(HashSet<Key>),
}

/// What became of one piece.
enum Piece {
    Applied,
    Changing,
    /// Not applied: what it would rename.
    Held(HashSet<Key>),
}

impl<S: CopyStore> Run<'_, S> {
    pub(super) fn pull(&mut self) -> Result<Pulled, RoundError> {
        let enabled = self.tracking.enabled()?;
        self.feed_read.from_start = enabled
            .iter()
            .filter(|kind| !kind.first_sync_done)
            .map(|kind| (kind.collection, kind.generation))
            .collect();
        self.feed_read.head = self.head();

        let mut renamed = HashSet::new();
        let mut held = false;
        if !self.pull_again(&mut renamed, &mut held)? {
            return Ok(Pulled::Short);
        }
        if enabled.is_empty() {
            return Ok(Pulled::Head);
        }

        // A first sync sees the whole feed. The saved position never goes back,
        // so what the other kinds have seen is planned again to no effect.
        let mut after = if self.feed_read.from_start.is_empty() {
            self.position()?
        } else {
            0
        };
        // Each piece reaches further than the one before.
        let pieces = self
            .head()
            .saturating_sub(after)
            .saturating_add(SPARE_PIECES);
        // A held piece keeps the position, so what follows it is only planned,
        // for what it would rename.
        let mut apply = true;

        for _ in 0..pieces {
            let read = self.records.read(self.replica, self.session, after)?;
            self.feed_read.head = self.head();
            match self.piece(&read.records, &read.unread, read.position, apply)? {
                Piece::Applied => {}
                Piece::Changing => return Ok(Pulled::Short),
                Piece::Held(more) => {
                    renamed.extend(more);
                    held = true;
                    apply = false;
                }
            }
            if !read.more {
                return Ok(if held {
                    Pulled::Held(renamed)
                } else {
                    Pulled::Head
                });
            }
            after = read.position;
        }

        Ok(Pulled::Short)
    }

    /// Asks for the records the feed does not bring again: those in conflict
    /// and those unread. `false` if a piece is left for the next round.
    fn pull_again(
        &mut self,
        renamed: &mut HashSet<Key>,
        held: &mut bool,
    ) -> Result<bool, RoundError> {
        let conflicts: Vec<RecordId> = std::mem::take(&mut self.ask).into_iter().collect();
        for ids in conflicts.chunks(UNREAD_AT_ONCE) {
            if !self.ask_for(ids, renamed, held)? {
                return Ok(false);
            }
        }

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
            if !self.ask_for(&ids, renamed, held)? {
                return Ok(false);
            }
        }

        Ok(true)
    }

    fn ask_for(
        &mut self,
        ids: &[RecordId],
        renamed: &mut HashSet<Key>,
        held: &mut bool,
    ) -> Result<bool, RoundError> {
        let (records, unread) = self.records.again(self.replica, self.session, ids)?;
        let position = self.position()?;

        Ok(match self.piece(&records, &unread, position, true)? {
            Piece::Applied => true,
            Piece::Changing => false,
            Piece::Held(more) => {
                renamed.extend(more);
                *held = true;
                true
            }
        })
    }

    pub(super) fn position(&self) -> Result<u64, RoundError> {
        Ok(u64::try_from(self.tracking.feed_position()?).unwrap_or(0))
    }

    /// Plans and applies what was just read.
    fn piece(
        &mut self,
        records: &[Record],
        unread: &[Unread],
        position: u64,
        apply: bool,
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

            let renamed: HashSet<Key> = planned
                .batch
                .operations
                .iter()
                .filter_map(|operation| match operation {
                    RemoteOp::Rename {
                        collection, from, ..
                    } => Some((*collection, from.clone())),
                    _ => None,
                })
                .collect();
            if !apply || (!renamed.is_empty() && !self.tracking.sent()?.is_empty()) {
                return Ok(Piece::Held(renamed));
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
            | StorageError::StaleRemoteVersion { .. }
    )
}
