//! H4: what arrives.

use std::collections::{HashMap, HashSet};

use dbflux_storage::{RemoteBatch, RemoteOp, Snapshot, SyncCollection, error::StorageError};
use dbflux_sync_client::{
    CopyStore,
    records::{Record, Unread},
};
use dbflux_sync_protocol::RecordId;
use uuid::Uuid;

use super::{RoundError, Run, again_for_keys, delete::known};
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

/// The id of the account that each of these local items is to take.
pub(super) type Renames = HashMap<Key, String>;

/// How far a round got with the feed.
pub(super) enum Pulled {
    Head,
    /// Something is left for the next round.
    Short,
    /// A rename waits for the open commits.
    Held(Renames),
}

/// What became of one piece.
enum Piece {
    Applied,
    Changing,
    /// Not applied. What it renames is added to the renames that wait.
    Held,
}

impl<S: CopyStore> Run<'_, S> {
    pub(super) fn pull(&mut self) -> Result<Pulled, RoundError> {
        let enabled = self.syncing()?;
        self.feed_read.from_start = enabled
            .iter()
            .filter(|kind| !kind.first_sync_done)
            .map(|kind| (kind.collection, kind.generation))
            .collect();
        self.feed_read.head = self.head();

        let mut renamed = Renames::new();
        if !self.pull_again(&mut renamed)? {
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
            let read = again_for_keys(|| self.records.read(self.replica, self.session, after))?;
            self.feed_read.head = self.head();
            match self.piece(
                &read.records,
                &read.unread,
                read.position,
                apply,
                &mut renamed,
            )? {
                Piece::Applied => {}
                Piece::Changing => return Ok(Pulled::Short),
                Piece::Held => apply = false,
            }
            if !read.more {
                return Ok(if renamed.is_empty() {
                    Pulled::Head
                } else {
                    Pulled::Held(renamed)
                });
            }
            after = read.position;
        }

        Ok(Pulled::Short)
    }

    /// Asks for the records the feed does not bring again: those in conflict
    /// and those unread. `false` if a piece is left for the next round.
    fn pull_again(&mut self, renamed: &mut Renames) -> Result<bool, RoundError> {
        let conflicts: Vec<RecordId> = std::mem::take(&mut self.ask).into_iter().collect();
        for ids in conflicts.chunks(UNREAD_AT_ONCE) {
            if !self.ask_for(ids, renamed)? {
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
            if !self.ask_for(&ids, renamed)? {
                return Ok(false);
            }
        }

        Ok(true)
    }

    fn ask_for(&mut self, ids: &[RecordId], renamed: &mut Renames) -> Result<bool, RoundError> {
        let (records, unread) =
            again_for_keys(|| self.records.again(self.replica, self.session, ids))?;
        let position = self.position()?;
        let piece = self.piece(&records, &unread, position, true, renamed)?;

        Ok(!matches!(piece, Piece::Changing))
    }

    pub(super) fn position(&self) -> Result<u64, RoundError> {
        Ok(u64::try_from(self.tracking.feed_position()?).unwrap_or(0))
    }

    /// Plans and applies what was just read. Without `apply`, or if it renames
    /// while a commit is open, only its renames are taken into `renamed`.
    fn piece(
        &mut self,
        records: &[Record],
        unread: &[Unread],
        position: u64,
        mut apply: bool,
        renamed: &mut Renames,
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
        if deletes || brings_choice || self.choice_moved() {
            self.ask_choice()?;
        }

        self.find_new_names()?;
        let (names, unread): (Vec<Unread>, Vec<Unread>) = unread
            .iter()
            .cloned()
            .partition(|one| self.name_records.contains(&one.record_id));

        let mut refused = 0;
        loop {
            self.settle()?;
            let enabled = self.syncing()?;
            if enabled.is_empty() {
                return Ok(Piece::Applied);
            }
            let mut snapshot = self.tracking.snapshot(&[])?;
            if !apply {
                as_renamed(&mut snapshot, renamed);
            }
            let preferences = self.tracking.preferences()?;
            let space_id = self.space_id.to_string();
            let mut planned = plan(
                &Incoming {
                    space_id: &space_id,
                    records,
                    unread: &unread,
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
                .filter_map(|operation| match operation {
                    RemoteOp::Rename {
                        collection,
                        from,
                        to,
                    } => Some(((*collection, from.clone()), to.clone())),
                    _ => None,
                });
            if !apply {
                renamed.extend(renames);
                return Ok(Piece::Held);
            }
            if renames.count() > 0 && !self.tracking.sent()?.is_empty() {
                // Planned again, without offering what waits already.
                apply = false;
                continue;
            }

            // The choice is asked by its id, so it is not listed as unread,
            // where it would pass for a record of a kind.
            if let Some(choice_id) = self.choice_id.map(|id| id.to_string()) {
                planned.batch.unread.retain(|id| *id != choice_id);
            }
            // One may be listed from before its device was known here.
            let settled = names.iter().map(|one| one.record_id.to_string());
            planned.batch.settled.extend(settled);
            self.keep_unread_of_deletions(records, &mut planned.batch)?;
            self.keep_not_understood(records, &planned.notices);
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

    /// The plan tells these by record id, and what stays here is by local id.
    fn keep_not_understood(&mut self, records: &[Record], notices: &[Notice]) {
        for notice in notices {
            let Notice::NotUnderstood { record_id, .. } = notice else {
                continue;
            };
            let found = records
                .iter()
                .find(|record| record.record_id.to_string() == *record_id);
            self.not_understood.extend(found.map(|record| {
                let header = &record.header;
                let collection = header.collection.as_str().to_string();
                (collection, header.local_id.as_str().to_string())
            }));
        }
    }

    /// A record of a kind being deleted that was unread, and that this device
    /// keeps no state of, stays unread once it is read: only that says that
    /// the account still holds it.
    fn keep_unread_of_deletions(
        &self,
        records: &[Record],
        batch: &mut RemoteBatch,
    ) -> Result<(), RoundError> {
        let deleting = self.deleting()?;
        if deleting.is_empty() {
            return Ok(());
        }
        let mut known_ids = HashSet::new();
        for kind in &deleting {
            let ids = known(self.tracking, *kind)?.into_keys();
            known_ids.extend(ids.map(|id| (kind.name(), id)));
        }
        let held: HashSet<String> = records
            .iter()
            .filter(|record| record.body.is_some())
            .filter(|record| {
                let collection = record.header.collection.as_str();
                let local_id = record.header.local_id.as_str().to_string();
                deleting.iter().any(|kind| {
                    kind.name() == collection
                        && !known_ids.contains(&(kind.name(), local_id.clone()))
                })
            })
            .map(|record| record.record_id.to_string())
            .collect();
        batch.settled.retain(|record_id| !held.contains(record_id));

        Ok(())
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

/// The items as they are once the renames that wait are done, so that nothing
/// planned from them takes an item or an id of the account a second time: a
/// renamed one passes for synced at a version no record of the feed is newer
/// than.
fn as_renamed(snapshot: &mut Snapshot, renamed: &Renames) {
    for item in &mut snapshot.items {
        let key = (item.record.content.collection(), item.record.id.clone());
        if let Some(to) = renamed.get(&key) {
            item.record.id.clone_from(to);
            item.version = i64::MAX;
        }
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
