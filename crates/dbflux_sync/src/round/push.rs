//! H5: local changes go up.

use std::collections::{HashMap, HashSet};

use dbflux_storage::{
    Digest, PendingChange, RecordContent, SentChange, Snapshot, SyncCollection, error::StorageError,
};
use dbflux_sync_client::{
    ApiError, CopyStore, FlowError, Refusal,
    records::{Change, NotSent, Outgoing, Why},
};
use dbflux_sync_protocol::{LocalId, RecordId};

use super::{
    Held, HeldWhy, RoundError, Run, again_for_keys, header, pull::Renames, saved::SavedCommit,
};
use crate::body::{Body, FORMAT, NotUnderstood};
use crate::plan::Notice;
use crate::push::push_order;

/// Changes given to the client at once: what one commit holds at most, so that
/// no more bodies are in memory.
const WINDOW: usize = 256;
/// Saved commits that the feed does not settle, past which the oldest is
/// forgotten, so that a full space does not grow them without end. One that is
/// stored after all arrives with the feed like any other version.
pub(super) const OPEN_COMMITS: usize = 64;

/// Whether the queries of a first sync that the account has no record of go
/// up. Without one, all of them do.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FirstSyncQueries {
    GoUp,
    /// A piece of the feed waits for an open commit: they are kept back, as
    /// what it renames is.
    WaitForCommit,
    /// A record of the account was not read and may be later: they are held.
    WaitForRecords,
}

#[derive(PartialEq, Eq)]
pub(super) enum Pushed {
    Done,
    /// The feed moved: read it and push again.
    Again,
}

#[derive(PartialEq, Eq)]
enum Part {
    All,
    Again,
    /// The space takes no more of these.
    Full,
}

enum Sent {
    Stored,
    Moved,
    Full,
}

/// What a snapshot holds of the items, to build their records from.
type Items<'a> = HashMap<(SyncCollection, &'a str), &'a RecordContent>;

impl<S: CopyStore> Run<'_, S> {
    /// Pushes the pending changes, but not those of the items in `kept_back`.
    pub(super) fn push(
        &mut self,
        kept_back: &Renames,
        first_sync: FirstSyncQueries,
    ) -> Result<Pushed, RoundError> {
        self.round.held.clear();
        self.held_changes.clear();
        self.round.space_full = false;
        if !self.choice_understood || self.tracking.enabled()?.is_empty() {
            return Ok(Pushed::Done);
        }

        let snapshot = self.tracking.snapshot(&[])?;
        let changes = self.with_something_to_send(&snapshot, kept_back)?;
        let items: Items<'_> = snapshot
            .items
            .iter()
            .map(|item| {
                let record = &item.record;
                (
                    (record.content.collection(), record.id.as_str()),
                    &record.content,
                )
            })
            .collect();
        let mut changes = self.hold_the_unsendable(changes, &items)?;
        if first_sync != FirstSyncQueries::GoUp && self.queries_in_first_sync() {
            changes.retain(|change| {
                let waits = change.collection == SyncCollection::SavedSqlQuery
                    && change.synced_version == 0
                    && !change.deleted;
                if waits && first_sync == FirstSyncQueries::WaitForRecords {
                    self.hold(change, &items, HeldWhy::Unread);
                }
                !waits
            });
        }
        let unread = self.unread_ids()?;
        let order = push_order(&changes);

        match self.part(order.first, &items, &unread)? {
            Part::Again => return Ok(Pushed::Again),
            Part::Full => return Ok(Pushed::Done),
            Part::All => {}
        }

        Ok(match self.part(order.then, &items, &unread)? {
            Part::Again => Pushed::Again,
            Part::All | Part::Full => Pushed::Done,
        })
    }

    /// The pending changes that have something to send. A deletion of what
    /// never went up is dropped once no commit can still store it: none is
    /// open, or the protocol does not take its id.
    fn with_something_to_send(
        &mut self,
        snapshot: &Snapshot,
        kept_back: &Renames,
    ) -> Result<Vec<PendingChange>, RoundError> {
        let open = !self.tracking.sent()?.is_empty();
        if !open {
            self.refused_deletions.clear();
        }
        let deleting = self.deleting()?;
        let mut changes = Vec::new();

        for change in &snapshot.pending {
            if deleting.contains(&change.collection) {
                continue;
            }
            if kept_back.contains_key(&(change.collection, change.record_id.clone())) {
                continue;
            }
            let never_sent = is_of_what_never_went_up(change)
                && (!open || LocalId::new(change.record_id.as_str()).is_err());
            if !never_sent {
                if !self.refused_deletions.contains(change) {
                    changes.push(change.clone());
                }
                continue;
            }
            match self.tracking.mark_synced(change, 0, None) {
                Ok(()) | Err(StorageError::StaleChange { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }

        Ok(changes)
    }

    /// Keeps back what the protocol does not take and what this build writes
    /// and would not read, so that no device gets a record it cannot use.
    fn hold_the_unsendable(
        &mut self,
        changes: Vec<PendingChange>,
        items: &Items<'_>,
    ) -> Result<Vec<PendingChange>, RoundError> {
        let mut sendable = Vec::with_capacity(changes.len());

        for pending in changes {
            if LocalId::new(pending.record_id.as_str()).is_err() {
                self.hold(&pending, items, HeldWhy::InvalidId);
                continue;
            }
            let body = change(&pending, items)?.0.body;
            if body.is_none_or(|body| would_be_read(pending.collection, &body)) {
                sendable.push(pending);
            } else {
                self.hold(&pending, items, HeldWhy::NotUnderstood);
            }
        }

        Ok(sendable)
    }

    fn unread_ids(&self) -> Result<HashSet<String>, RoundError> {
        let mut ids = HashSet::new();
        let mut after: Option<String> = None;

        loop {
            let piece = self.tracking.unread(after.as_deref(), WINDOW)?;
            let Some(last) = piece.last() else {
                return Ok(ids);
            };
            after = Some(last.clone());
            ids.extend(piece);
        }
    }

    /// Sends `queue` in as many commits as it takes.
    fn part(
        &mut self,
        mut queue: Vec<PendingChange>,
        items: &Items<'_>,
        unread: &HashSet<String>,
    ) -> Result<Part, RoundError> {
        let mut moved = false;

        while !queue.is_empty() {
            let window = queue.len().min(WINDOW);
            let mut changes = Vec::with_capacity(window);
            let mut digests = Vec::with_capacity(window);
            for pending in queue.iter().take(window) {
                let (change, digest) = change(pending, items)?;
                changes.push(change);
                digests.push(digest);
            }

            let prepared =
                again_for_keys(|| self.records.prepare(self.replica, self.session, &changes))?;
            // It pulled, so a commit of an earlier round may have landed.
            self.settle()?;
            // Nothing of a kind goes up once the account turned it off.
            if self.choice_moved() {
                self.ask_choice()?;
                return Ok(Part::Again);
            }
            // What arrived may be equal to what a first sync is about to add.
            if !self.feed_read.from_start.is_empty() && self.feed_grew() {
                return Ok(Part::Again);
            }
            let mut done = HashSet::new();
            for (at, why) in prepared.refused {
                done.insert(at);
                let why = match why {
                    // One of an unread record stays; any other means that the
                    // feed has more to say.
                    NotSent::Conflict { record_id, .. } => match self.why_unread(record_id, unread)
                    {
                        Some(why) => why,
                        None => {
                            self.ask_if_not_brought(record_id)?;
                            moved = true;
                            continue;
                        }
                    },
                    NotSent::Unreadable(Why::WrittenMeanwhile) => {
                        moved = true;
                        continue;
                    }
                    NotSent::TooLarge => HeldWhy::TooLarge,
                    NotSent::NewerFormat => HeldWhy::NewerFormat,
                    NotSent::Unreadable(_) => HeldWhy::Unread,
                };
                if let Some(change) = queue.get(at) {
                    self.hold(change, items, why);
                }
            }

            let mut full = false;
            if let Some(commit) = prepared.commit {
                let carried = commit.changes().to_vec();
                match self.send(commit, &queue, &digests)? {
                    Sent::Stored => done.extend(carried),
                    Sent::Moved => return Ok(Part::Again),
                    Sent::Full => {
                        let refused: Vec<&PendingChange> =
                            carried.iter().filter_map(|&at| queue.get(at)).collect();
                        // The account lacks nothing for these: they are not
                        // told, and not sent again.
                        if refused.iter().all(|c| is_of_what_never_went_up(c)) {
                            self.refused_deletions.extend(refused.into_iter().cloned());
                            done.extend(carried);
                        } else {
                            self.round.space_full = true;
                            if refused.iter().all(|c| c.deleted) {
                                return Ok(Part::Full);
                            }
                            full = true;
                        }
                    }
                }
            }
            // A server that decides nothing does not keep the round here.
            if done.is_empty() && !full {
                return Ok(Part::Again);
            }

            let mut at = 0..;
            queue.retain(|_| at.next().is_some_and(|at| !done.contains(&at)));
            // Deletions are still taken, on their own.
            if self.round.space_full {
                queue.retain(|change| change.deleted);
            }
        }

        Ok(match (moved, self.round.space_full) {
            (true, _) => Part::Again,
            (false, true) => Part::Full,
            (false, false) => Part::All,
        })
    }

    /// Why a record in conflict is not used, if it is an unread one. One that
    /// was written while it was read is not: the feed has more to say.
    fn why_unread(&self, record_id: RecordId, unread: &HashSet<String>) -> Option<HeldWhy> {
        let record_id = record_id.to_string();
        if !unread.contains(&record_id) {
            return None;
        }

        Some(match self.unread.get(&record_id) {
            Some(Notice::Unread {
                why: Why::WrittenMeanwhile,
                ..
            }) => return None,
            Some(Notice::NotUnderstood {
                why: NotUnderstood::NewerFormat,
                ..
            }) => HeldWhy::NewerFormat,
            _ => HeldWhy::Unread,
        })
    }

    /// Keeps a record in conflict to be asked by its id, if the next pull does
    /// not reach the commit that wrote it.
    fn ask_if_not_brought(&mut self, record_id: RecordId) -> Result<(), RoundError> {
        let position = self.position()?;
        let passed = self
            .replica
            .space(&self.space_id)
            .and_then(|(_, feed)| feed.record(&record_id))
            .is_some_and(|state| state.commit_seq <= position);
        if passed {
            self.ask.insert(record_id);
        }

        Ok(())
    }

    fn hold(&mut self, change: &PendingChange, items: &Items<'_>, why: HeldWhy) {
        let name = items
            .get(&(change.collection, change.record_id.as_str()))
            .map(|content| match content {
                RecordContent::SavedSqlQuery(query) => query.name.clone(),
                RecordContent::Snippet(snippet) => snippet.name.clone(),
            });
        self.held_changes.push(change.clone());
        self.round.held.push(Held {
            collection: change.collection,
            id: change.record_id.clone(),
            name,
            why,
        });
    }

    /// Forgets the oldest open commit once there are too many.
    pub(super) fn make_room(&mut self) -> Result<(), RoundError> {
        let open = self.tracking.sent()?;
        if let Some(oldest) = open.first().filter(|_| open.len() >= OPEN_COMMITS) {
            self.tracking.drop_sent(oldest.id)?;
        }

        Ok(())
    }

    /// Saves a commit, sends it and settles it.
    fn send(
        &mut self,
        commit: Outgoing,
        queue: &[PendingChange],
        digests: &[Option<Digest>],
    ) -> Result<Sent, RoundError> {
        let sent: Vec<SentChange> = commit
            .changes()
            .iter()
            .zip(commit.pending().records())
            .filter_map(|(&at, carried)| {
                Some(SentChange {
                    change: queue.get(at)?.clone(),
                    version: i64::try_from(carried.version).unwrap_or(i64::MAX),
                    digest: *digests.get(at)?,
                })
            })
            .collect();
        let text = serde_json::to_string(&SavedCommit {
            pending: commit.pending().clone(),
            preferences: None,
        })?;

        self.make_room()?;
        let id = match self.tracking.save_sent(&text, &sent) {
            Ok(id) => id,
            Err(StorageError::StaleChange { .. }) => return Ok(Sent::Moved),
            Err(error) => return Err(error.into()),
        };

        // The commit was built on the head of the replica.
        let place = self.head() + 1;
        match self.records.send(commit, self.replica, self.session) {
            Ok(_) => {
                self.feed_read.own.insert(place);
                self.tracking.settle_sent(id)?;
                Ok(Sent::Stored)
            }
            // The commit stays saved: only the feed says that it was not stored.
            Err(FlowError::Api(ApiError::PullFirst { .. })) => Ok(Sent::Moved),
            Err(FlowError::Api(ApiError::Refused(Refusal::SpaceFull))) => Ok(Sent::Full),
            Err(error) => Err(error.into()),
        }
    }
}

/// Whether another device would understand this body of an item.
pub(super) fn would_be_read(collection: SyncCollection, body: &[u8]) -> bool {
    Body::decode(collection.name(), FORMAT, body).is_ok()
}

/// Whether `change` deletes an item the account never had.
pub(super) fn is_of_what_never_went_up(change: &PendingChange) -> bool {
    change.deleted && change.synced_version == 0
}

/// The record of a pending change, and the digest of what it puts there.
fn change(
    pending: &PendingChange,
    items: &Items<'_>,
) -> Result<(Change, Option<Digest>), RoundError> {
    let header = header(pending.collection.name(), &pending.record_id)?;
    let body = items
        .get(&(pending.collection, pending.record_id.as_str()))
        .filter(|_| !pending.deleted)
        .map(|content| Body::Item((*content).clone()));
    let digest = body.as_ref().map(Body::digest).transpose()?;
    let body = body.as_ref().map(Body::encode).transpose()?;
    let change = Change {
        header,
        body,
        base: u64::try_from(pending.synced_version).unwrap_or(0),
    };

    Ok((change, digest))
}
