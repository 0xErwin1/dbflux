//! The table of [`super::plan`], one incoming item at a time, and the equal
//! items of a first sync.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use dbflux_storage::{
    Digest, EnabledCollection, PendingChange, RecordContent, RemoteOp, Snapshot, SyncCollection,
    TrackedItem,
};

use super::{FirstSyncCounts, Local, Notice, read::Version};
use crate::body::Body;
use crate::kind;

type Key = (SyncCollection, String);

/// What this device knows the feed to hold of a record.
#[derive(Clone, Copy)]
pub(super) struct Synced {
    /// 0 if never synced.
    version: i64,
    /// `None` at version 0 and for a deletion.
    digest: Option<Digest>,
}

/// An item with neither a version nor a pending change is one of a previewed
/// kind, which has no state.
pub(super) fn synced_states(snapshot: &Snapshot) -> HashMap<(SyncCollection, &str), Synced> {
    let items = snapshot
        .items
        .iter()
        .filter(|item| item.version > 0)
        .map(|item| {
            let key = (item.record.content.collection(), item.record.id.as_str());
            let (version, digest) = (item.version, item.digest);
            (key, Synced { version, digest })
        });
    let pending = snapshot.pending.iter().map(|change| {
        let key = (change.collection, change.record_id.as_str());
        let (version, digest) = (change.synced_version, change.digest);
        (key, Synced { version, digest })
    });

    let gone = snapshot.delete_marks.iter().map(|mark| {
        let key = (mark.collection, mark.record_id.as_str());
        let (version, digest) = (mark.version, mark.digest);
        (key, Synced { version, digest })
    });

    items.chain(pending).chain(gone).collect()
}

/// The records whose items are already on both sides: every item here, with
/// its pending changes and delete marks, whatever the boxes of its kind
/// say. One of them arrives even when the download is off, so that no copy
/// goes its own way in silence.
pub(super) fn known_here(snapshot: &Snapshot) -> HashSet<(SyncCollection, String)> {
    let items = snapshot
        .items
        .iter()
        .map(|item| (item.record.content.collection(), item.record.id.clone()));
    let pending = snapshot
        .pending
        .iter()
        .map(|change| (change.collection, change.record_id.clone()));
    let gone = snapshot
        .delete_marks
        .iter()
        .map(|mark| (mark.collection, mark.record_id.clone()));

    items.chain(pending).chain(gone).collect()
}

/// What two items with other ids are one by.
type Sameness = (SyncCollection, Vec<String>);

/// An item to store as the feed has it.
pub(super) struct Put {
    pub(super) id: String,
    pub(super) version: i64,
    pub(super) content: RecordContent,
    /// Of what the feed holds.
    pub(super) digest: Digest,
    pub(super) upload: bool,
    /// The id the item has now, if it is here.
    pub(super) held_by: Option<String>,
}

/// A conflict copy.
pub(super) struct Add {
    pub(super) id: String,
    pub(super) content: RecordContent,
    pub(super) source: String,
}

/// What a planner ends with.
pub(super) struct Planned {
    pub(super) operations: Vec<RemoteOp>,
    pub(super) resolved: Vec<PendingChange>,
    pub(super) notices: Vec<Notice>,
    pub(super) first_sync: Vec<(SyncCollection, FirstSyncCounts)>,
}

pub(super) struct Planner<'a, F> {
    pub(super) local: &'a Local<'a>,
    kinds: &'a [EnabledCollection],
    new_id: F,
    here: BTreeMap<(SyncCollection, &'a str), &'a TrackedItem>,
    pending: HashMap<(SyncCollection, &'a str), &'a PendingChange>,
    states: HashMap<(SyncCollection, &'a str), Synced>,
    /// The items a first sync can give an id of the account to, in the order of
    /// their ids.
    equal: HashMap<Sameness, VecDeque<&'a str>>,
    /// Local items that an incoming record has taken over.
    taken: HashSet<(SyncCollection, &'a str)>,
    /// The snippets that have each language and prefix.
    prefix_holders: HashMap<(String, String), HashSet<String>>,
    pub(super) puts: Vec<Put>,
    pub(super) adds: Vec<Add>,
    /// Every other operation.
    pub(super) operations: Vec<RemoteOp>,
    resolved: Vec<PendingChange>,
    pub(super) notices: Vec<Notice>,
    counts: BTreeMap<SyncCollection, FirstSyncCounts>,
}

impl<'a, F: FnMut() -> String> Planner<'a, F> {
    pub(super) fn new(local: &'a Local<'a>, kinds: &'a [EnabledCollection], new_id: F) -> Self {
        let here = local
            .snapshot
            .items
            .iter()
            .map(|item| {
                let record = &item.record;
                ((record.content.collection(), record.id.as_str()), item)
            })
            .collect();
        let pending = local
            .snapshot
            .pending
            .iter()
            .map(|change| ((change.collection, change.record_id.as_str()), change))
            .collect();
        let counts = kinds
            .iter()
            .filter(|kind| !kind.first_sync_done)
            .map(|kind| (kind.collection, FirstSyncCounts::default()))
            .collect();

        Self {
            local,
            kinds,
            new_id,
            here,
            pending,
            states: synced_states(local.snapshot),
            equal: HashMap::new(),
            taken: HashSet::new(),
            prefix_holders: HashMap::new(),
            puts: Vec::new(),
            adds: Vec::new(),
            operations: Vec::new(),
            resolved: Vec::new(),
            notices: Vec::new(),
            counts,
        }
    }

    pub(super) fn items(
        &mut self,
        incoming: &BTreeMap<Key, Version>,
    ) -> Result<(), serde_json::Error> {
        self.index_equal_items(incoming);
        self.index_prefixes(incoming);

        for (key, version) in incoming {
            if !self.kinds.iter().any(|kind| kind.collection == key.0) {
                continue;
            }
            let state = self.states.get(&(key.0, key.1.as_str())).copied();
            if state.is_some_and(|state| version.version <= state.version) {
                continue;
            }

            match &version.content {
                Some((content, digest))
                    if state.and_then(|state| state.digest) == Some(*digest) =>
                {
                    self.raise(key, version.version, Some(*digest));
                }
                Some((content, digest)) => {
                    self.content(key, state, version.version, content, *digest)?;
                }
                None => self.deletion(key, state, version.version)?,
            }
        }

        Ok(())
    }

    fn content(
        &mut self,
        key: &Key,
        state: Option<Synced>,
        version: i64,
        content: &RecordContent,
        digest: Digest,
    ) -> Result<(), serde_json::Error> {
        let (collection, id) = (key.0, key.1.as_str());
        let mut put = Put {
            id: id.to_string(),
            version,
            content: content.clone(),
            digest,
            upload: false,
            held_by: None,
        };
        let Some(here) = self.content_of(collection, id) else {
            self.new_here(&mut put);
            self.puts.push(put);
            return Ok(());
        };

        let here_digest = Body::Item(here.clone()).digest()?;
        let pending = self.resolve(collection, id);
        let synced = state.and_then(|state| state.digest);
        let clean = state.is_some() && !pending;

        if here_digest == digest {
            self.count(collection, |counts| counts.equal += 1);
        } else if !clean
            && !is_unedited(here, synced)?
            && !(synced.is_none() && self.sync_gave_the_number(id, here, content)?)
        {
            self.conflict(id, here);
        }
        put.held_by = Some(put.id.clone());
        self.puts.push(put);

        Ok(())
    }

    /// No item has the id of `put`: it is either new or equal to one that was
    /// never synced.
    fn new_here(&mut self, put: &mut Put) {
        let collection = put.content.collection();
        let was_deleted_here = self.resolve(collection, &put.id);

        if let Some(local_id) = self.equal_item(&put.content) {
            self.taken.insert((collection, local_id));
            self.resolve(collection, local_id);
            self.count(collection, |counts| counts.equal += 1);
            self.operations.push(RemoteOp::Rename {
                collection,
                from: local_id.to_string(),
                to: put.id.clone(),
            });
            put.held_by = Some(local_id.to_string());
            return;
        }

        self.count(collection, |counts| counts.added_here += 1);
        if was_deleted_here {
            self.notices.push(Notice::Restored {
                collection,
                id: put.id.clone(),
                name: kind::called(&put.content).to_string(),
            });
        }
    }

    /// Of the items never synced that have no record of their own in
    /// `incoming`, in the kinds whose first sync is not finished.
    fn index_equal_items(&mut self, incoming: &BTreeMap<Key, Version>) {
        let mut equal: HashMap<Sameness, VecDeque<&'a str>> = HashMap::new();
        for ((collection, id), item) in &self.here {
            if self.counts.contains_key(collection)
                && self.never_synced(*collection, id)
                && !incoming.contains_key(&(*collection, (*id).to_string()))
            {
                equal
                    .entry(sameness(&item.record.content))
                    .or_default()
                    .push_back(id);
            }
        }
        self.equal = equal;
    }

    /// Who holds each prefix of a language once the piece is applied: what
    /// arrives for a snippet takes the place of what is here, and one that
    /// is not newer than what is here does nothing.
    fn index_prefixes(&mut self, incoming: &BTreeMap<Key, Version>) {
        let mut after: HashMap<&str, &RecordContent> = self
            .here
            .iter()
            .filter(|((collection, _), _)| *collection == SyncCollection::Snippet)
            .map(|((_, id), item)| (*id, &item.record.content))
            .collect();
        for ((collection, id), version) in incoming {
            let state = self.states.get(&(*collection, id.as_str()));
            if let Some((content, _)) = &version.content
                && *collection == SyncCollection::Snippet
                && state.is_none_or(|state| version.version > state.version)
            {
                after.insert(id, content);
            }
        }

        for (id, content) in after {
            if let RecordContent::Snippet(snippet) = content {
                let slot = (snippet.language.clone(), snippet.prefix.clone());
                self.prefix_holders
                    .entry(slot)
                    .or_default()
                    .insert(id.to_string());
            }
        }
    }

    /// The first item by id that holds what `content` holds and is still free.
    fn equal_item(&mut self, content: &RecordContent) -> Option<&'a str> {
        self.equal.get_mut(&sameness(content))?.pop_front()
    }

    /// Of an item that is here.
    fn never_synced(&self, collection: SyncCollection, id: &str) -> bool {
        self.states
            .get(&(collection, id))
            .is_none_or(|state| state.version == 0)
    }

    fn content_of(&self, collection: SyncCollection, id: &str) -> Option<&'a RecordContent> {
        self.here
            .get(&(collection, id))
            .map(|item| &item.record.content)
    }

    /// With no version last synced to compare with, as after a kind was off:
    /// whether one of the two is the other with the `-N` that sync gives a
    /// prefix, which it gave if another snippet holds the shorter prefix.
    /// Without that the person wrote the number. A built-in one holds none for
    /// this: sync renames it and not the snippet.
    fn sync_gave_the_number(
        &self,
        id: &str,
        here: &RecordContent,
        incoming: &RecordContent,
    ) -> Result<bool, serde_json::Error> {
        let digest = |content: &RecordContent| Body::Item(content.clone()).digest();
        let shorter = if is_unedited(here, Some(digest(incoming)?))? {
            incoming
        } else if is_unedited(incoming, Some(digest(here)?))? {
            here
        } else {
            return Ok(false);
        };
        let RecordContent::Snippet(shorter) = shorter else {
            return Ok(false);
        };
        let slot = (shorter.language.clone(), shorter.prefix.clone());

        Ok(self
            .prefix_holders
            .get(&slot)
            .is_some_and(|holders| holders.iter().any(|holder| holder != id)))
    }

    /// The record takes the feed, and what is here becomes a new record.
    fn conflict(&mut self, id: &str, here: &RecordContent) {
        let collection = here.collection();
        let mut content = here.clone();
        // What a conflict does is of the kind of the item: the copy keeps the
        // local content and carries the name the kind gives it.
        let copy_name = kind::conflicting_name(&mut content, self.local.device_name);
        let copy_id = (self.new_id)();

        self.count(collection, |counts| counts.conflicts += 1);
        self.notices.push(Notice::Conflict {
            collection,
            id: id.to_string(),
            copy_id: copy_id.clone(),
            copy_name,
        });
        self.adds.push(Add {
            id: copy_id,
            content,
            source: id.to_string(),
        });
    }

    fn deletion(
        &mut self,
        key: &Key,
        state: Option<Synced>,
        version: i64,
    ) -> Result<(), serde_json::Error> {
        let (collection, id) = (key.0, key.1.as_str());
        let Some(state) = state else {
            return Ok(());
        };
        let synced = state.digest;
        // The version last synced is a deletion too: a rotation.
        if state.version > 0 && synced.is_none() {
            self.raise(key, version, None);
            return Ok(());
        }

        match self.content_of(collection, id) {
            None => {
                if self.resolve(collection, id) {
                    self.delete(key, version);
                }
            }
            Some(_) if state.version == 0 => self.raise(key, version, None),
            Some(here) => {
                let edited =
                    self.pending.contains_key(&(collection, id)) && !is_unedited(here, synced)?;

                if edited {
                    self.notices.push(Notice::KeptOverDeletion {
                        collection,
                        id: id.to_string(),
                        name: kind::called(here).to_string(),
                    });
                    self.raise(key, version, None);
                } else {
                    self.resolve(collection, id);
                    self.delete(key, version);
                }
            }
        }

        Ok(())
    }

    fn delete(&mut self, (collection, id): &Key, version: i64) {
        self.operations.push(RemoteOp::Delete {
            collection: *collection,
            id: id.clone(),
            version,
        });
    }

    fn raise(&mut self, (collection, id): &Key, version: i64, digest: Option<Digest>) {
        self.operations.push(RemoteOp::Raise {
            collection: *collection,
            id: id.clone(),
            version,
            digest,
        });
    }

    /// Marks the pending change of a record, if it has one, as merged into the
    /// batch.
    fn resolve(&mut self, collection: SyncCollection, id: &str) -> bool {
        let change = self.pending.get(&(collection, id));
        self.resolved.extend(change.map(|change| (*change).clone()));
        change.is_some()
    }

    fn count(&mut self, collection: SyncCollection, add: impl FnOnce(&mut FirstSyncCounts)) {
        if let Some(counts) = self.counts.get_mut(&collection) {
            add(counts);
        }
    }

    pub(super) fn finish(mut self, incoming: &BTreeMap<Key, Version>) -> Planned {
        let goes_up: Vec<SyncCollection> = self
            .here
            .keys()
            .filter(|(kind, id)| {
                self.never_synced(*kind, id) && !self.taken.contains(&(*kind, *id))
            })
            .filter(|(kind, id)| {
                incoming
                    .get(&(*kind, id.to_string()))
                    .is_none_or(|version| version.content.is_none())
            })
            .map(|(kind, _)| *kind)
            .collect();
        for collection in goes_up {
            self.count(collection, |counts| counts.added_to_account += 1);
        }

        let mut operations = self.operations;
        operations.extend(self.puts.into_iter().map(|put| RemoteOp::Put {
            id: put.id,
            version: put.version,
            content: put.content,
            digest: Some(put.digest),
            upload: put.upload,
        }));
        operations.extend(self.adds.into_iter().map(|add| RemoteOp::Add {
            id: add.id,
            content: add.content,
            local_values_of: Some(add.source),
        }));

        Planned {
            operations,
            resolved: self.resolved,
            notices: self.notices,
            first_sync: self.counts.into_iter().collect(),
        }
    }
}

fn sameness(content: &RecordContent) -> Sameness {
    (content.collection(), kind::equal_by(content))
}

/// Whether `here` is what was last synced, apart from a prefix that sync gave
/// it. Sync only adds one suffix to what the feed holds.
fn is_unedited(here: &RecordContent, synced: Option<Digest>) -> Result<bool, serde_json::Error> {
    let Some(synced) = synced else {
        return Ok(false);
    };
    if Body::Item(here.clone()).digest()? == synced {
        return Ok(true);
    }

    Ok(match without_suffix(here) {
        Some(content) => Body::Item(content).digest()? == synced,
        None => false,
    })
}

/// The snippet with the `-N` taken off its prefix, for an `N` that sync gives.
fn without_suffix(content: &RecordContent) -> Option<RecordContent> {
    let RecordContent::Snippet(snippet) = content else {
        return None;
    };
    let (prefix, suffix) = snippet.prefix.rsplit_once('-')?;
    let number: u64 = suffix.parse().ok()?;
    if number < 2 || number.to_string() != suffix {
        return None;
    }

    let mut snippet = snippet.clone();
    snippet.prefix = prefix.to_string();
    Some(RecordContent::Snippet(snippet))
}
