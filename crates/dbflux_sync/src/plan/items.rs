//! The table of [`super::plan`], one incoming item at a time, and the equal
//! items of a first sync.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use dbflux_storage::{
    Digest, EnabledCollection, PendingChange, RecordContent, RemoteOp, Snapshot, SyncCollection,
    TrackedItem,
};

use super::{FirstSyncCounts, Local, Notice, read::Version};
use crate::body::Body;

type Key = (SyncCollection, String);

/// What this device knows the feed to hold of a record.
#[derive(Clone, Copy)]
struct Synced {
    /// 0 if never synced.
    version: i64,
    /// `None` at version 0 and for a deletion.
    digest: Option<Digest>,
}

/// An item with neither a version nor a pending change is one of a previewed
/// kind, which has no state.
fn synced_states(snapshot: &Snapshot) -> HashMap<(SyncCollection, &str), Synced> {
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

/// What two items with other ids are one by.
type Sameness = (SyncCollection, [String; 4]);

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
    /// Local items that an incoming record has taken over, or that a first sync
    /// renames: neither is added to the account as it is.
    taken: HashSet<(SyncCollection, &'a str)>,
    /// The id of the query of the account that has each name, of those that are
    /// new here in a first sync.
    account_names: BTreeMap<String, String>,
    /// What those queries hold.
    account_queries: HashSet<Sameness>,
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
            account_names: BTreeMap::new(),
            account_queries: HashSet::new(),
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
        self.rename_equal_names(incoming);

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
        if let RecordContent::SavedSqlQuery(query) = content
            && self.counts.contains_key(&collection)
        {
            self.account_names
                .entry(query.name.clone())
                .or_insert_with(|| id.to_string());
            self.account_queries.insert(sameness(content));
        }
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
        } else if !clean && !is_unedited(here, synced)? {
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
                name: name_of(&put.content).to_string(),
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

    /// The queries of this device that were never synced and have the name of
    /// one of the account, with another id and another text: both stay, and the
    /// one here goes up under the name of a copy. Called once every record of
    /// the piece has taken the item that is equal to it.
    ///
    /// The rename is in the batch that brings the record of the account, so a
    /// cut leaves both done or neither.
    fn rename_equal_names(&mut self, incoming: &BTreeMap<Key, Version>) {
        let collection = SyncCollection::SavedSqlQuery;
        let renamed: Vec<(&'a str, &'a RecordContent, String)> = self
            .here
            .iter()
            .filter(|((kind, id), _)| {
                *kind == collection
                    && self.counts.contains_key(kind)
                    && self.never_synced(*kind, id)
                    && !self.taken.contains(&(*kind, *id))
                    && !incoming.contains_key(&(*kind, (*id).to_string()))
            })
            .filter_map(|((_, id), item)| {
                let content = &item.record.content;
                if self.account_queries.contains(&sameness(content)) {
                    return None;
                }
                let account_id = self.account_names.get(name_of(content))?;
                Some((*id, content, account_id.clone()))
            })
            .collect();

        for (id, here, account_id) in renamed {
            let content = self.copy_of(&account_id, id.to_string(), here);
            self.taken.insert((collection, id));
            self.resolve(collection, id);
            self.operations.push(RemoteOp::Put {
                id: id.to_string(),
                version: 0,
                content,
                digest: None,
                upload: true,
            });
        }
    }

    /// `here` under the name of a copy of this device, told as the conflict of
    /// the record `id` of the account.
    fn copy_of(&mut self, id: &str, copy_id: String, here: &RecordContent) -> RecordContent {
        let collection = here.collection();
        let mut content = here.clone();
        let name = match &mut content {
            RecordContent::SavedSqlQuery(query) => &mut query.name,
            RecordContent::Snippet(snippet) => &mut snippet.name,
        };
        *name = format!("{name} ({})", self.local.device_name);

        self.count(collection, |counts| counts.conflicts += 1);
        self.notices.push(Notice::Conflict {
            collection,
            id: id.to_string(),
            copy_id,
            copy_name: name.clone(),
        });

        content
    }

    /// The record takes the feed, and what is here becomes a new record.
    fn conflict(&mut self, id: &str, here: &RecordContent) {
        let copy_id = (self.new_id)();
        let content = self.copy_of(id, copy_id.clone(), here);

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
                        name: name_of(here).to_string(),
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

fn name_of(content: &RecordContent) -> &str {
    match content {
        RecordContent::SavedSqlQuery(query) => &query.name,
        RecordContent::Snippet(snippet) => &snippet.name,
    }
}

fn sameness(content: &RecordContent) -> Sameness {
    let fields = match content {
        RecordContent::SavedSqlQuery(query) => {
            [query.name.as_str(), &query.sql, "", ""].map(str::to_string)
        }
        RecordContent::Snippet(snippet) => [
            &snippet.name,
            &snippet.prefix,
            &snippet.language,
            &snippet.body,
        ]
        .map(Clone::clone),
    };

    (content.collection(), fields)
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
