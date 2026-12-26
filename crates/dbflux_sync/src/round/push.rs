//! H5: local changes go up.

use std::collections::{HashMap, HashSet};

use dbflux_storage::{
    Digest, PendingChange, RecordContent, SentChange, Snapshot, SyncCollection, error::StorageError,
};
use dbflux_sync_client::{
    ApiError, CopyStore, FlowError, Refusal,
    records::{Change, NotSent, Outgoing},
};

use super::{Held, HeldWhy, RoundError, Run, header, saved::Key, saved::SavedCommit};
use crate::body::{Body, FORMAT};
use crate::push::push_order;

/// Changes given to the client at once: what one commit holds at most, so that
/// no more bodies are in memory.
const WINDOW: usize = 256;
/// Saved commits that the feed does not settle, past which the oldest is
/// forgotten, so that a full space does not grow them without end. One that is
/// stored after all arrives with the feed like any other version.
const OPEN_COMMITS: usize = 8;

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
    /// Pushes the pending changes, or with `only` those of these records.
    pub(super) fn push(&mut self, only: Option<&HashSet<Key>>) -> Result<Pushed, RoundError> {
        self.round.held.clear();
        self.round.space_full = false;
        if !self.choice_understood || self.tracking.enabled()?.is_empty() {
            return Ok(Pushed::Done);
        }

        let snapshot = self.tracking.snapshot(&[])?;
        let changes = self.with_something_to_send(&snapshot, only)?;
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
        let changes = self.hold_the_not_understood(changes, &items)?;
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
    /// never went up is dropped once no commit can still store it.
    fn with_something_to_send(
        &mut self,
        snapshot: &Snapshot,
        only: Option<&HashSet<Key>>,
    ) -> Result<Vec<PendingChange>, RoundError> {
        let open = !self.tracking.sent()?.is_empty();
        let mut changes = Vec::new();

        for change in &snapshot.pending {
            let key = || {
                (
                    change.collection.name().to_string(),
                    change.record_id.clone(),
                )
            };
            if only.is_some_and(|only| !only.contains(&key())) {
                continue;
            }
            if !change.deleted || change.synced_version > 0 {
                changes.push(change.clone());
            } else if !open {
                match self.tracking.mark_synced(change, 0, None) {
                    Ok(()) | Err(StorageError::StaleChange { .. }) => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }

        Ok(changes)
    }

    /// Keeps back what this build writes and would not read, so that no device
    /// gets a record it cannot use.
    fn hold_the_not_understood(
        &mut self,
        changes: Vec<PendingChange>,
        items: &Items<'_>,
    ) -> Result<Vec<PendingChange>, RoundError> {
        let mut understood = Vec::with_capacity(changes.len());

        for pending in changes {
            let collection = pending.collection.name();
            let reads = match change(&pending, items)?.0.body {
                Some(body) => Body::decode(collection, FORMAT, &body).is_ok(),
                None => true,
            };
            if reads {
                understood.push(pending);
            } else {
                self.hold(&pending, items, HeldWhy::NotUnderstood);
            }
        }

        Ok(understood)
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

            let prepared = self.records.prepare(self.replica, self.session, &changes)?;
            // It pulled, so a commit of an earlier round may have landed.
            self.settle()?;
            let mut done = HashSet::new();
            for (at, why) in prepared.refused {
                done.insert(at);
                let why = match why {
                    NotSent::Conflict { .. } => {
                        // One of an unread record stays; any other means that
                        // the feed has more to say.
                        if !self.is_unread(changes.get(at), unread)? {
                            moved = true;
                            continue;
                        }
                        HeldWhy::Unread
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
                        self.round.space_full = true;
                        let deletes = |at: &usize| queue.get(*at).is_some_and(|c| c.deleted);
                        if carried.iter().all(deletes) {
                            return Ok(Part::Full);
                        }
                        full = true;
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

    fn is_unread(
        &mut self,
        change: Option<&Change>,
        unread: &HashSet<String>,
    ) -> Result<bool, RoundError> {
        let Some(change) = change.filter(|_| !unread.is_empty()) else {
            return Ok(false);
        };
        let record_id = self
            .records
            .record_id(self.replica, self.session, &change.header)?;

        Ok(unread.contains(&record_id.to_string()))
    }

    fn hold(&mut self, change: &PendingChange, items: &Items<'_>, why: HeldWhy) {
        let name = items
            .get(&(change.collection, change.record_id.as_str()))
            .map(|content| match content {
                RecordContent::SavedSqlQuery(query) => query.name.clone(),
                RecordContent::Snippet(snippet) => snippet.name.clone(),
            });
        self.round.held.push(Held {
            collection: change.collection,
            id: change.record_id.clone(),
            name,
            why,
        });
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

        let open = self.tracking.sent()?;
        if let Some(oldest) = open.first().filter(|_| open.len() >= OPEN_COMMITS) {
            self.tracking.drop_sent(oldest.id)?;
        }
        let id = match self.tracking.save_sent(&text, &sent) {
            Ok(id) => id,
            Err(StorageError::StaleChange { .. }) => return Ok(Sent::Moved),
            Err(error) => return Err(error.into()),
        };

        match self.records.send(commit, self.replica, self.session) {
            Ok(_) => {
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
