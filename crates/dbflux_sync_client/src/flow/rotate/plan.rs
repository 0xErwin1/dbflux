//! What the verified chains and feeds still ask of a rotation.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_sync_crypto::SpaceKey;
use dbflux_sync_protocol::{Head, KeyId, KeyPurpose, RecordId, SpaceId};
use dbflux_sync_verify::{Feed, SpaceChain};

use super::{
    super::{build::PushSize, wrap::Held},
    FlowError, Kept, KeptKey, Progress, ROUNDS, RecordAt, Rotated, RotationRecord,
};
use crate::{
    copy::CopyStore,
    replica::{IDS_PER_REQUEST, Replica},
};

/// Why a version of a record is not sealed again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Aside {
    Unopened,
    Withheld,
}

/// What one run learned that no chain says.
#[derive(Default)]
pub(super) struct Seen {
    /// By record, the version it holds for.
    aside: BTreeMap<RecordAt, (u64, Aside)>,
    /// How often the server gave a version that no pull showed.
    newer: BTreeMap<RecordAt, usize>,
    /// Keys the server did not retire.
    in_use: BTreeMap<(SpaceId, KeyId), InUse>,
    /// Keys introduced, by space and purpose.
    pub(super) introduced: BTreeMap<(SpaceId, u8), usize>,
    /// Spaces whose chain takes no new key.
    pub(super) full: BTreeSet<SpaceId>,
    /// How large a push may be.
    pub(super) size: PushSize,
}

/// The last refusal to retire a key.
#[derive(Clone, Copy)]
struct InUse {
    records_left: u64,
    /// The feed of the space then: once it moved, the key may be free.
    feed_head: Head,
    refusals: usize,
}

impl Seen {
    pub(super) fn refused_retiring(
        &mut self,
        key: (SpaceId, KeyId),
        records_left: u64,
        feed_head: Head,
    ) {
        let refusals = self.in_use.get(&key).map_or(0, |held| held.refusals) + 1;
        let held = InUse {
            records_left,
            feed_head,
            refusals,
        };
        self.in_use.insert(key, held);
    }

    /// The records the server says are under a key, while it is not to be asked
    /// again.
    fn in_use(&self, key: (SpaceId, KeyId), feed_head: Head) -> Option<u64> {
        self.in_use
            .get(&key)
            .filter(|held| held.refusals >= ROUNDS || held.feed_head == feed_head)
            .map(|held| held.records_left)
    }

    pub(super) fn set_aside(&mut self, record: RecordAt, version: u64, why: Aside) {
        self.aside.insert(record, (version, why));
    }

    /// The next pull normally shows a newer version. One that never does is
    /// withheld.
    pub(super) fn newer(&mut self, record: RecordAt, version: u64) {
        let times = self.newer.entry(record).or_default();
        *times += 1;
        if *times > ROUNDS {
            self.set_aside(record, version, Aside::Withheld);
        }
    }

    fn aside(&self, record: RecordAt, version: u64) -> Option<Aside> {
        self.aside
            .get(&record)
            .filter(|(held, _)| *held == version)
            .map(|(_, why)| *why)
    }
}

pub(super) enum Step {
    Introduce(SpaceId, KeyPurpose),
    /// Seals these records again under the key.
    Rewrite(SpaceId, KeyId, Vec<RecordId>),
    Retire(SpaceId, KeyId),
}

pub(super) struct Plan {
    pub(super) step: Option<Step>,
    pub(super) progress: Progress,
    /// What is left if there is no step.
    pub(super) left: Rotated,
}

pub(super) fn plan<S: CopyStore>(
    replica: &Replica<S>,
    record: &RotationRecord,
    held: &Held,
    seen: &Seen,
) -> Result<Plan, FlowError> {
    let identity = replica.identity().ok_or(FlowError::NotMember)?;
    let floor = record
        .identity_seq
        .max(identity.newest_revocation_seq().unwrap_or(0));
    let mut planned = Planned::default();

    for space_id in replica.space_ids() {
        let since = record.spaces.get(&space_id).copied();
        if record.identity_seq == 0 && since.is_none() {
            continue;
        }
        let Some((chain, feed)) = replica.space(&space_id) else {
            continue;
        };
        let space = Space {
            space_id,
            chain,
            feed,
            keys: held.opened.get(&space_id).map_or(&[], Vec::as_slice),
            floor,
            since,
        };
        space.plan(replica.record_ids(&space_id), seen, &mut planned);
    }

    Ok(planned.end(replica, seen))
}

#[derive(Default)]
struct Planned {
    step: Option<Step>,
    progress: Progress,
    unopened: BTreeSet<RecordAt>,
    withheld: BTreeSet<RecordAt>,
    kept: Vec<KeptKey>,
}

impl Planned {
    fn end<S: CopyStore>(mut self, replica: &Replica<S>, seen: &Seen) -> Plan {
        // Also those whose key the server retired since.
        for (record, (version, why)) in &seen.aside {
            let current = replica
                .space(&record.space_id)
                .and_then(|(_, feed)| feed.record(&record.record_id))
                .is_some_and(|state| state.version == *version);
            if !current {
                continue;
            }
            match why {
                Aside::Unopened => self.unopened.insert(*record),
                Aside::Withheld => self.withheld.insert(*record),
            };
        }

        Plan {
            step: self.step,
            progress: self.progress,
            left: Rotated {
                unopened: self.unopened.into_iter().collect(),
                withheld: self.withheld.into_iter().collect(),
                kept: self.kept,
            },
        }
    }
}

/// Whether the writer of the key knew the identity chain up to `floor`, and,
/// for a space asked for at head `since`, it was not there then.
pub(super) fn fresh(
    chain: &SpaceChain,
    key_id: KeyId,
    purpose: KeyPurpose,
    floor: u64,
    since: Option<u64>,
) -> bool {
    let knew_enough = chain
        .introducing_identity_seq(&key_id)
        .is_some_and(|seq| seq >= floor);
    let there_before = since.is_some_and(|since| chain.key_usable(&key_id, purpose, since));

    knew_enough && !there_before
}

/// One space that is due.
struct Space<'a> {
    space_id: SpaceId,
    chain: &'a SpaceChain,
    feed: &'a Feed,
    /// The keys of it this device holds.
    keys: &'a [SpaceKey],
    floor: u64,
    since: Option<u64>,
}

impl Space<'_> {
    fn holds(&self, key_id: KeyId) -> bool {
        self.keys.iter().any(|key| key.key_id() == key_id)
    }

    fn fresh(&self, key_id: KeyId, purpose: KeyPurpose) -> bool {
        fresh(self.chain, key_id, purpose, self.floor, self.since)
    }

    /// The key a commit of the current version of a record sealed it with.
    fn key_of(&self, record_id: &RecordId) -> Option<(u64, KeyId)> {
        let state = self.feed.record(record_id)?;
        let index = usize::try_from(state.commit_seq.checked_sub(1)?).ok()?;
        let commit = self.feed.applied().get(index)?;
        let key_id = self.chain.newest_records_key(commit.space_seq)?;

        Some((state.version, key_id))
    }

    fn plan(&self, records: impl Iterator<Item = RecordId>, seen: &Seen, planned: &mut Planned) {
        let mut by_key: BTreeMap<KeyId, Vec<(RecordId, u64)>> = BTreeMap::new();
        for record_id in records {
            if let Some((version, key_id)) = self.key_of(&record_id) {
                by_key.entry(key_id).or_default().push((record_id, version));
            }
        }

        let unretired = self.chain.unretired_keys();
        // Under a retired key no device is given a wrap to open it with.
        for (key_id, under) in &by_key {
            if !unretired.iter().any(|(held, _)| held == key_id) {
                planned
                    .unopened
                    .extend(under.iter().map(|&(record_id, _)| RecordAt {
                        space_id: self.space_id,
                        record_id,
                    }));
            }
        }

        for purpose in [KeyPurpose::Records, KeyPurpose::Audit] {
            let keys: Vec<KeyId> = unretired
                .iter()
                .filter(|(_, held)| *held == purpose)
                .map(|(key_id, _)| *key_id)
                .collect();
            // A space has a records key to write with; an audit key only if it
            // was given one.
            if purpose == KeyPurpose::Audit && keys.is_empty() {
                continue;
            }
            let newest = match purpose {
                KeyPurpose::Records => self.chain.newest_records_key(self.chain.head().seq),
                _ => keys.last().copied(),
            };
            let target =
                newest.filter(|key_id| self.holds(*key_id) && self.fresh(*key_id, purpose));

            match target {
                Some(target) => {
                    planned.progress.done +=
                        by_key.get(&target).map_or(0, |under| under.len() as u64);
                }
                // Before any other step, so that a space that is stuck later
                // does not leave the others writing under an old key.
                None if !seen.full.contains(&self.space_id)
                    && !matches!(planned.step, Some(Step::Introduce(..))) =>
                {
                    planned.step = Some(Step::Introduce(self.space_id, purpose));
                }
                None => {}
            }
            for old in keys.into_iter().filter(|key_id| Some(*key_id) != target) {
                let under = by_key.get(&old).map_or(&[][..], Vec::as_slice);
                planned.progress.left += under.len() as u64;
                self.old_key(old, target, under, seen, planned);
            }
        }
    }

    /// Seals again what is under an old key, then retires it, or keeps it.
    fn old_key(
        &self,
        old: KeyId,
        target: Option<KeyId>,
        under: &[(RecordId, u64)],
        seen: &Seen,
        planned: &mut Planned,
    ) {
        let has_ids = self
            .keys
            .iter()
            .any(|key| matches!(key, SpaceKey::RecordIds(_)));
        let readable = self.holds(old) && (under.is_empty() || has_ids);
        let mut pending = Vec::new();
        let mut withheld = false;

        for &(record_id, version) in under {
            let record = RecordAt {
                space_id: self.space_id,
                record_id,
            };
            if !self.holds(old) || !has_ids {
                planned.unopened.insert(record);
                continue;
            }
            match seen.aside(record, version) {
                None => pending.push(record_id),
                Some(Aside::Unopened) => {}
                Some(Aside::Withheld) => withheld = true,
            }
        }

        let in_use = seen.in_use((self.space_id, old), self.feed.head());
        let why = match in_use {
            _ if !readable => Kept::NotHeld,
            Some(records_left) => Kept::InUse { records_left },
            None => Kept::Records,
        };
        planned.kept.push(KeptKey {
            space_id: self.space_id,
            key_id: old,
            why,
        });

        let Some(target) = target else {
            return;
        };
        if !pending.is_empty() {
            pending.truncate(IDS_PER_REQUEST);
            planned
                .step
                .get_or_insert(Step::Rewrite(self.space_id, target, pending));
        } else if readable && !withheld && in_use.is_none() {
            planned.step.get_or_insert(Step::Retire(self.space_id, old));
        }
    }
}
