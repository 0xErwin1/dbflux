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

/// Records asked for or deleted together, what one commit holds at most.
const AT_ONCE: usize = 256;
/// Commits in a row that delete nothing before the rest is left for later.
const STALLS: usize = 3;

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
            // Its open commits are decided: the choice took a later place.
            self.settle()?;
            let targets = self.targets(kind)?;
            if self.delete_records(kind, targets)? {
                let off = KindChoice::Disable { collection: kind };
                let space_id = self.space_id.to_string();
                self.tracking.choose(&space_id, &[off], None)?;
            }
        }

        Ok(())
    }

    /// What this device knows the account to hold of `kind`: what it has a
    /// version of that is not a deletion, and what it could not use and can
    /// open now.
    fn targets(&mut self, kind: SyncCollection) -> Result<Targets, RoundError> {
        let mut targets = known(self.tracking, kind)?;
        let mut after: Option<String> = None;

        loop {
            let ids = self.tracking.unread(after.as_deref(), AT_ONCE)?;
            let Some(last) = ids.last() else {
                return Ok(targets);
            };
            after = Some(last.clone());
            let ids: Vec<RecordId> = ids
                .iter()
                .filter_map(|id| Uuid::parse_str(id).ok())
                .map(RecordId::new)
                .collect();
            let (records, _) =
                again_for_keys(|| self.records.again(self.replica, self.session, &ids))?;

            for record in records {
                let header = record.header;
                if header.collection.as_str() == kind.name() && record.body.is_some() {
                    let target = Target {
                        version: record.version,
                        format: header.format,
                        tracked: false,
                    };
                    targets
                        .entry(header.local_id.as_str().to_string())
                        .or_insert(target);
                }
            }
        }
    }

    /// `true` once none is left.
    fn delete_records(
        &mut self,
        kind: SyncCollection,
        mut targets: Targets,
    ) -> Result<bool, RoundError> {
        let mut stalls = 0;
        let mut unreadable = false;

        while !targets.is_empty() && stalls < STALLS {
            let ids: Vec<String> = targets.keys().take(AT_ONCE).cloned().collect();
            let changes = tombstones(kind, &ids, &targets)?;
            let prepared =
                again_for_keys(|| self.records.prepare(self.replica, self.session, &changes))?;
            if self.choice_moved() {
                self.ask_choice()?;
            }
            if !self.choice_understood || !self.deleting()?.contains(&kind) {
                self.held_deletions.retain(|held| held.collection != kind);
                return Ok(false);
            }

            let left = targets.len();
            let mut deleted = Vec::new();
            let mut moved = Vec::new();
            for (at, why) in prepared.refused {
                let Some(id) = ids.get(at) else {
                    continue;
                };
                match why {
                    NotSent::Conflict { record_id, .. } => moved.push((record_id, id.clone())),
                    NotSent::Unreadable(Why::WrittenMeanwhile) => {}
                    NotSent::NewerFormat | NotSent::Unreadable(_) | NotSent::TooLarge => {
                        unreadable = true;
                        targets.remove(id);
                        self.hold_record(kind, id);
                    }
                }
            }
            self.ask_again(moved, &mut targets, &mut deleted)?;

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

        Ok(targets.is_empty() && !unreadable)
    }

    /// The current version of records that have another one than expected: a
    /// tombstone of this device whose answer was lost, or a rotation.
    fn ask_again(
        &mut self,
        moved: Vec<(RecordId, String)>,
        targets: &mut Targets,
        deleted: &mut Vec<(String, u64)>,
    ) -> Result<(), RoundError> {
        if moved.is_empty() {
            return Ok(());
        }
        let moved: BTreeMap<RecordId, String> = moved.into_iter().collect();
        let ids: Vec<RecordId> = moved.keys().copied().collect();
        let (records, _) = again_for_keys(|| self.records.again(self.replica, self.session, &ids))?;

        for record in records {
            let Some(id) = moved.get(&record.record_id) else {
                continue;
            };
            if record.body.is_none() {
                deleted.push((id.clone(), record.version));
            } else if let Some(target) = targets.get_mut(id) {
                target.version = record.version;
                target.format = record.header.format;
            }
        }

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

    fn hold_record(&mut self, kind: SyncCollection, id: &str) {
        self.held_deletions.push(Held {
            collection: kind,
            id: id.to_string(),
            name: None,
            why: HeldWhy::Unread,
        });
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
