//! H11: the records of a kind the person turned off with deletion.

use std::collections::BTreeMap;

use dbflux_storage::{KindChoice, RemoteBatch, RemoteOp, SyncCollection};
use dbflux_sync_client::{
    ApiError, CopyStore, FlowError, Refusal,
    records::{Change, NotSent, Why},
};
use dbflux_sync_protocol::{LocalId, RecordHeader, RecordId};
use uuid::Uuid;

use super::{Held, HeldWhy, RoundError, Run, again_for_keys, header};
use crate::body::FORMAT;
use crate::plan::Notice;

/// Records asked for or deleted together, what one commit holds at most.
const AT_ONCE: usize = 256;
/// Commits in a row that delete nothing before the rest is left for later.
const STALLS: usize = 3;
/// Pieces past the head a look for what the account holds may read, as in a
/// pull: what another device writes past them was written once the kind was
/// off for the account.
const SPARE_PIECES: u64 = 8;

/// A record the account holds and is to delete.
#[derive(Clone, Copy)]
pub(super) struct Target {
    version: u64,
    format: u32,
    /// Whether this device keeps a state of it, which takes the tombstone.
    tracked: bool,
}

type Targets = BTreeMap<String, Target>;

impl<S: CopyStore> Run<'_, S> {
    /// Deletes what the account holds of the kinds this device is deleting and
    /// turns each off here after its last record. It asks the choice before
    /// each commit, and stops once another device turned the kind on again.
    pub(super) fn delete_from_server(&mut self) -> Result<(), RoundError> {
        if !self.choice_understood {
            return Ok(());
        }

        for kind in self.deleting()? {
            if self.is_held(kind) {
                continue;
            }
            // Its open commits are decided: the choice took a later place.
            self.settle()?;
            let (targets, unread_later) = self.targets(kind)?;
            if self.delete_records(kind, targets)? && !unread_later {
                let off = KindChoice::Disable { collection: kind };
                let space_id = self.space_id.to_string();
                self.tracking.choose(&space_id, &[off], None)?;
            }
        }

        Ok(())
    }

    /// Holds as unread every record the account holds of `kind` that this
    /// device keeps no state of, and every one it cannot read, so that the
    /// deletion deletes them or says that it could not. A record kept out by
    /// the download of its kind is settled without being read and leaves no
    /// trace, and only an unread entry tells the deletion that the account
    /// holds it; one that cannot be read may be one of the kind. Nothing is
    /// decoded and no item is changed.
    ///
    /// Called before the choice that starts the deletion takes its place in
    /// the feed, so that what the account holds then is what the person asked
    /// to delete.
    pub(super) fn hold_what_the_account_holds(
        &mut self,
        kind: SyncCollection,
    ) -> Result<(), RoundError> {
        let tracked = known(self.tracking, kind)?;
        let mut held: Vec<String> = Vec::new();
        let mut after = 0;
        let pieces = self.head().saturating_add(SPARE_PIECES);

        for _ in 0..pieces {
            let read = again_for_keys(|| self.records.read(self.replica, self.session, after))?;
            for record in &read.records {
                if record.body.is_some()
                    && record.header.collection.as_str() == kind.name()
                    && !tracked.contains_key(record.header.local_id.as_str())
                {
                    held.push(record.record_id.to_string());
                }
            }
            // The names and the choice are no records of a kind: nothing here
            // tells of them or lists them as unread.
            held.extend(
                read.unread
                    .iter()
                    .filter(|one| !self.name_records.contains(&one.record_id))
                    .filter(|one| !self.is_choice_record(one.record_id))
                    .map(|one| one.record_id.to_string()),
            );
            if !read.more {
                break;
            }
            after = read.position;
        }

        if held.is_empty() {
            return Ok(());
        }
        self.tracking.apply(&RemoteBatch {
            space_id: self.space_id.to_string(),
            unread: held,
            ..RemoteBatch::default()
        })?;

        Ok(())
    }

    /// What this device knows the account to hold of `kind`: what it has a
    /// version of that is not a deletion, and what it could not use and can
    /// open now. Also whether a record it could not use may be one more and may
    /// be read later.
    fn targets(&mut self, kind: SyncCollection) -> Result<(Targets, bool), RoundError> {
        let mut targets = known(self.tracking, kind)?;
        let mut unread_later = false;
        let mut after: Option<String> = None;
        let mut settled = Vec::new();

        loop {
            let ids = self.tracking.unread(after.as_deref(), AT_ONCE)?;
            let Some(last) = ids.last() else {
                self.forget_unread(settled)?;
                return Ok((targets, unread_later));
            };
            after = Some(last.clone());
            let (names, ids): (Vec<RecordId>, Vec<RecordId>) = ids
                .iter()
                .filter_map(|id| Uuid::parse_str(id).ok())
                .map(RecordId::new)
                // The choice and the names are not records of a kind.
                .filter(|id| !self.is_choice_record(*id))
                .partition(|id| self.name_records.contains(id));
            settled.extend(names.iter().map(RecordId::to_string));
            let (records, unread) =
                again_for_keys(|| self.records.again(self.replica, self.session, &ids))?;

            for one in unread {
                unread_later |= may_be_read_later(&one.why);
                let record_id = one.record_id.to_string();
                let notice = Notice::Unread {
                    record_id: record_id.clone(),
                    why: one.why,
                };
                self.unread.insert(record_id, notice);
            }
            for record in records {
                let header = record.header;
                if header.collection.as_str() == kind.name() && record.body.is_some() {
                    let target = Target {
                        version: record.version,
                        format: header.format,
                        tracked: false,
                    };
                    let known = targets
                        .entry(header.local_id.as_str().to_string())
                        .or_insert(target);
                    if known.tracked {
                        settled.push(record.record_id.to_string());
                    }
                }
            }
        }
    }

    /// `true` once nothing is left of `targets` that may be deleted later.
    /// What gives no usable answer leaves the list, so that it does not keep
    /// the others from being deleted.
    fn delete_records(
        &mut self,
        kind: SyncCollection,
        mut targets: Targets,
    ) -> Result<bool, RoundError> {
        let mut stalls = 0;
        let mut later = false;

        while !targets.is_empty() && stalls < STALLS {
            let ids: Vec<String> = targets.keys().take(AT_ONCE).cloned().collect();
            let changes = tombstones(kind, &ids, &targets)?;
            let prepared =
                again_for_keys(|| self.records.prepare(self.replica, self.session, &changes))?;
            if self.choice_moved() {
                self.ask_choice()?;
            }
            if !self.choice_understood || self.is_held(kind) || !self.deleting()?.contains(&kind) {
                self.held_deletions.retain(|held| held.collection != kind);
                return Ok(false);
            }

            let left = targets.len();
            let mut deleted = Vec::new();
            let mut moved = BTreeMap::new();
            for (at, why) in prepared.refused {
                let Some(id) = ids.get(at) else {
                    continue;
                };
                match why {
                    NotSent::Conflict { record_id, .. } => {
                        moved.insert(record_id, id.clone());
                    }
                    NotSent::Unreadable(why) => {
                        later |= may_be_read_later(&why);
                        self.leave(kind, id, &mut targets);
                    }
                    NotSent::NewerFormat | NotSent::TooLarge => {
                        later = true;
                        self.leave(kind, id, &mut targets);
                    }
                }
            }
            later |= self.ask_again(kind, moved, &mut targets, &mut deleted)?;

            if let Some(commit) = prepared.commit {
                let carried: Vec<(String, u64)> = commit
                    .changes()
                    .iter()
                    .zip(commit.pending().records())
                    .filter_map(|(&at, record)| Some((ids.get(at)?.clone(), record.version)))
                    .collect();
                match self.records.send(commit, self.replica, self.session) {
                    Ok(_) => deleted.extend(carried),
                    Err(FlowError::Api(ApiError::PullFirst { .. })) => {}
                    Err(FlowError::Api(ApiError::Refused(Refusal::SpaceFull))) => {
                        self.deletions_refused = true;
                        return Ok(false);
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            self.record_deleted(kind, &deleted, &mut targets)?;
            stalls = if targets.len() < left { 0 } else { stalls + 1 };
        }

        Ok(targets.is_empty() && !later)
    }

    /// The current version of records that have another one than expected: a
    /// tombstone of this device whose answer was lost, or a rotation. `true`
    /// if one that is not given may be given later.
    fn ask_again(
        &mut self,
        kind: SyncCollection,
        mut moved: BTreeMap<RecordId, String>,
        targets: &mut Targets,
        deleted: &mut Vec<(String, u64)>,
    ) -> Result<bool, RoundError> {
        if moved.is_empty() {
            return Ok(false);
        }
        let ids: Vec<RecordId> = moved.keys().copied().collect();
        let (records, unread) =
            again_for_keys(|| self.records.again(self.replica, self.session, &ids))?;

        for record in records {
            let Some(id) = moved.remove(&record.record_id) else {
                continue;
            };
            if record.body.is_none() {
                deleted.push((id, record.version));
            } else if let Some(target) = targets.get_mut(&id) {
                target.version = record.version;
                target.format = record.header.format;
            }
        }

        let mut later = false;
        let mut unanswered = Vec::new();
        for (record_id, id) in moved {
            later |= unread
                .iter()
                .find(|one| one.record_id == record_id)
                .is_none_or(|one| may_be_read_later(&one.why));
            // Without a state, its place among the unread ones is all that says
            // that the account holds it.
            if targets.get(&id).is_some_and(|target| target.tracked) {
                unanswered.push(record_id.to_string());
            }
            self.leave(kind, &id, targets);
        }
        self.forget_unread(unanswered)?;

        Ok(later)
    }

    /// Takes records off the unread ones that are not to be counted: names, and
    /// those this device also keeps a state of, which says enough to delete
    /// them.
    fn forget_unread(&mut self, record_ids: Vec<String>) -> Result<(), RoundError> {
        if record_ids.is_empty() {
            return Ok(());
        }
        self.tracking.apply(&RemoteBatch {
            space_id: self.space_id.to_string(),
            settled: record_ids,
            ..RemoteBatch::default()
        })?;

        Ok(())
    }

    /// Saves the versions of the tombstones that are stored, so that they are
    /// not sent again, and takes their records off the list.
    fn record_deleted(
        &mut self,
        kind: SyncCollection,
        deleted: &[(String, u64)],
        targets: &mut Targets,
    ) -> Result<(), RoundError> {
        let mut operations = Vec::new();
        for (id, version) in deleted {
            if targets.get(id).is_some_and(|target| target.tracked) {
                operations.push(RemoteOp::Raise {
                    collection: kind,
                    id: id.clone(),
                    version: i64::try_from(*version).unwrap_or(i64::MAX),
                    digest: None,
                });
            }
        }
        if !operations.is_empty() {
            self.tracking.apply(&RemoteBatch {
                space_id: self.space_id.to_string(),
                operations,
                ..RemoteBatch::default()
            })?;
        }
        for (id, _) in deleted {
            targets.remove(id);
        }

        Ok(())
    }

    /// Takes a record that cannot be deleted now off the list, and tells it.
    fn leave(&mut self, kind: SyncCollection, id: &str, targets: &mut Targets) {
        targets.remove(id);
        self.held_deletions.push(Held {
            collection: kind,
            id: id.to_string(),
            name: None,
            why: HeldWhy::Unread,
        });
    }
}

/// Whether another answer of the server may give a record that this one did
/// not. What does not open was signed like that and stays so. What breaks a
/// rule is not what was signed, which may pass.
fn may_be_read_later(why: &Why) -> bool {
    !matches!(why, Why::DoesNotOpen)
}

/// What a deletion of `kind` still has to delete, as far as this device can
/// tell without asking: the records it knows and those it could not read.
pub(super) fn left_to_delete(
    tracking: &dbflux_storage::ChangeTracking,
    kind: SyncCollection,
) -> Result<usize, RoundError> {
    let mut left = known(tracking, kind)?.len();
    let mut after: Option<String> = None;

    loop {
        let ids = tracking.unread(after.as_deref(), AT_ONCE)?;
        left += ids.len();
        let Some(last) = ids.last() else {
            return Ok(left);
        };
        after = Some(last.clone());
    }
}

/// The records of `kind` this device has a version of that is not a deletion,
/// pending ones too.
pub(super) fn known(
    tracking: &dbflux_storage::ChangeTracking,
    kind: SyncCollection,
) -> Result<Targets, RoundError> {
    let snapshot = tracking.snapshot(&[])?;
    let items = snapshot
        .items
        .iter()
        .filter(|item| item.record.content.collection() == kind && item.digest.is_some())
        .map(|item| (item.record.id.as_str(), item.version));
    let pending = snapshot
        .pending
        .iter()
        .filter(|change| change.collection == kind && change.digest.is_some())
        .map(|change| (change.record_id.as_str(), change.synced_version));

    Ok(items
        .chain(pending)
        .filter(|(id, version)| *version > 0 && LocalId::new(*id).is_ok())
        .map(|(id, version)| {
            let target = Target {
                version: u64::try_from(version).unwrap_or(0),
                format: FORMAT,
                tracked: true,
            };
            (id.to_string(), target)
        })
        .collect())
}

fn tombstones(
    kind: SyncCollection,
    ids: &[String],
    targets: &Targets,
) -> Result<Vec<Change>, RoundError> {
    let mut changes = Vec::with_capacity(ids.len());
    for id in ids {
        let Some(target) = targets.get(id) else {
            continue;
        };
        changes.push(Change {
            header: RecordHeader {
                format: target.format,
                ..header(kind.name(), id)?
            },
            body: None,
            base: target.version,
        });
    }

    Ok(changes)
}
