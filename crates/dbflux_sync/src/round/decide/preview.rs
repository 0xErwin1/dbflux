//! H8: what a first sync would do.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_storage::{
    EnabledCollection, RecordContent, RemoteOp, Snapshot, SnippetDraft, SyncCollection,
};
use dbflux_sync_client::{
    CopyStore,
    records::{Change, NotSent, Record, Unread},
};
use dbflux_sync_protocol::{LocalId, RecordId, limits::MAX_CIPHERTEXT_BYTES};

use super::{ChoiceError, Difference, KindPreview, Preview};
use crate::body::{Body, FORMAT, PREFERENCES};
use crate::choice::Preferences;
use crate::plan::{Incoming, Local, Notice, Plan, plan};
use crate::round::{Held, HeldWhy, Run, again_for_keys, header, push::would_be_read};

/// A body this small fits a record whatever its header and padding take.
const SURELY_FITS: usize = MAX_CIPHERTEXT_BYTES - 4096;
/// Pieces past those the feed had when the read started, as in a pull.
const SPARE_PIECES: u64 = 8;

/// What a preview keeps of the feed: the live records of the kinds that are off
/// here, and what was not read.
#[derive(Default)]
struct Feed {
    records: BTreeMap<RecordId, Record>,
    unread: BTreeMap<RecordId, Unread>,
}

impl<S: CopyStore> Run<'_, S> {
    /// It writes nothing: it does not follow the choice it asks.
    pub(super) fn preview(&mut self) -> Result<Preview, ChoiceError> {
        self.find_choice()?;
        let enabled = self.tracking.enabled()?;
        let off: Vec<SyncCollection> = SyncCollection::ALL
            .into_iter()
            .filter(|kind| !enabled.iter().any(|on| on.collection == *kind))
            .collect();
        if off.is_empty() {
            return Ok(Preview::default());
        }
        let mut feed = self.whole_feed(&off)?;
        let account = self.peek_choice()?;
        let waiting: Vec<EnabledCollection> = off
            .into_iter()
            .filter(|kind| account.of(*kind).on)
            .map(|collection| EnabledCollection {
                collection,
                generation: account.of(collection).generation,
                first_sync_done: false,
            })
            .collect();
        feed.records.retain(|_, record| {
            waiting
                .iter()
                .any(|kind| record.header.collection.as_str() == kind.collection.name())
        });

        let kinds: Vec<SyncCollection> = waiting.iter().map(|kind| kind.collection).collect();
        let snapshot = self.tracking.snapshot(&kinds)?;
        let records: Vec<Record> = feed.records.into_values().collect();
        let unread: Vec<Unread> = feed.unread.into_values().collect();
        let space_id = self.space_id.to_string();
        let planned = plan(
            &Incoming {
                space_id: &space_id,
                records: &records,
                unread: &unread,
                position: 0,
                choice_understood: true,
            },
            &Local {
                snapshot: &snapshot,
                enabled: &waiting,
                preferences: None,
                device_name: self.device_name,
            },
            &mut *self.new_id,
        )?;

        let mut preview = preview_of(&planned, &snapshot, &records, &waiting);
        self.set_apart_what_stays(&planned, &snapshot, &records, &mut preview)?;

        Ok(preview)
    }

    /// Takes what no commit can hold out of what would be added to the
    /// account.
    fn set_apart_what_stays(
        &mut self,
        planned: &Plan,
        snapshot: &Snapshot,
        records: &[Record],
        preview: &mut Preview,
    ) -> Result<(), ChoiceError> {
        let in_account: BTreeSet<(&str, &str)> = records
            .iter()
            .map(|record| {
                let header = &record.header;
                (header.collection.as_str(), header.local_id.as_str())
            })
            .collect();
        // Items that take an id of the account.
        let taken: BTreeSet<(SyncCollection, &str)> = planned
            .batch
            .operations
            .iter()
            .filter_map(|operation| match operation {
                RemoteOp::Rename {
                    collection, from, ..
                } => Some((*collection, from.as_str())),
                _ => None,
            })
            .collect();

        for kind in &mut preview.kinds {
            for item in &snapshot.items {
                let content = &item.record.content;
                let id = item.record.id.as_str();
                let goes_up = content.collection() == kind.collection
                    && !in_account.contains(&(kind.collection.name(), id))
                    && !taken.contains(&(kind.collection, id));
                if !goes_up {
                    continue;
                }
                let Some(why) = self.why_it_stays(id, content)? else {
                    continue;
                };
                kind.counts.added_to_account = kind.counts.added_to_account.saturating_sub(1);
                preview.stays_here.push(Held {
                    collection: kind.collection,
                    id: id.to_string(),
                    name: Some(name(content)),
                    why,
                });
            }
        }

        Ok(())
    }

    /// Why this build could not send a new item, by the rules a round sends it
    /// by.
    fn why_it_stays(
        &mut self,
        id: &str,
        content: &RecordContent,
    ) -> Result<Option<HeldWhy>, ChoiceError> {
        if LocalId::new(id).is_err() {
            return Ok(Some(HeldWhy::InvalidId));
        }
        let body = Body::Item(content.clone()).encode()?;
        if !would_be_read(content.collection(), &body) {
            return Ok(Some(HeldWhy::NotUnderstood));
        }
        // Only the client knows what a sealed record takes, so it is asked for
        // one that could be over. Nothing is sent.
        if body.len() <= SURELY_FITS {
            return Ok(None);
        }
        let changes = [Change {
            header: header(content.collection().name(), id)?,
            body: Some(body),
            base: 0,
        }];
        let prepared =
            again_for_keys(|| self.records.prepare(self.replica, self.session, &changes))?;
        let too_large = prepared
            .refused
            .iter()
            .any(|(_, why)| *why == NotSent::TooLarge);

        Ok(too_large.then_some(HeldWhy::TooLarge))
    }

    fn whole_feed(&mut self, off: &[SyncCollection]) -> Result<Feed, ChoiceError> {
        let choice_id = self.choice_id;
        let mut feed = Feed::default();
        let mut after = 0;
        let pieces = self.head().saturating_add(SPARE_PIECES);

        for _ in 0..pieces {
            let read = again_for_keys(|| self.records.read(self.replica, self.session, after))?;
            for record in read.records {
                feed.unread.remove(&record.record_id);
                let wanted = record.body.is_some()
                    && off
                        .iter()
                        .any(|kind| record.header.collection.as_str() == kind.name());
                if wanted {
                    feed.records.insert(record.record_id, record);
                } else {
                    feed.records.remove(&record.record_id);
                }
            }
            for unread in read.unread {
                if Some(unread.record_id) != choice_id {
                    feed.unread.insert(unread.record_id, unread);
                }
            }
            if !read.more {
                return Ok(feed);
            }
            after = read.position;
        }

        Err(ChoiceError::NotCaughtUp)
    }

    /// The choice the account has now, without following it.
    fn peek_choice(&mut self) -> Result<Preferences, ChoiceError> {
        let Some(record_id) = self.choice_id else {
            return Err(ChoiceError::Unreadable);
        };
        let in_feed = self
            .replica
            .space(&self.space_id)
            .is_some_and(|(_, feed)| feed.record(&record_id).is_some());
        if !in_feed {
            return Ok(Preferences::default());
        }
        let (records, _) = self.choice_record(record_id)?;
        let Some(record) = records.first() else {
            return Err(ChoiceError::Unreadable);
        };
        if record.header.format > FORMAT {
            return Err(ChoiceError::Newer);
        }
        let body = record.body.as_ref().ok_or(ChoiceError::Unreadable)?;

        match Body::decode(PREFERENCES, record.header.format, body) {
            Ok(Body::Preferences(preferences)) => Ok(preferences),
            _ => Err(ChoiceError::Unreadable),
        }
    }
}

fn preview_of(
    planned: &Plan,
    snapshot: &Snapshot,
    records: &[Record],
    waiting: &[EnabledCollection],
) -> Preview {
    let kinds = planned
        .first_sync
        .iter()
        .filter_map(|&(collection, counts)| {
            let kind = waiting.iter().find(|kind| kind.collection == collection)?;
            Some(KindPreview {
                collection,
                counts,
                generation: kind.generation,
            })
        })
        .collect();
    let unreadable = planned
        .notices
        .iter()
        .filter(|notice| matches!(notice, Notice::Unread { .. } | Notice::NotUnderstood { .. }))
        .cloned()
        .collect();

    Preview {
        kinds,
        differences: differences(planned, snapshot, records),
        stays_here: Vec::new(),
        unreadable,
    }
}

fn differences(planned: &Plan, snapshot: &Snapshot, records: &[Record]) -> Vec<Difference> {
    let here: BTreeMap<(SyncCollection, &str), &RecordContent> = snapshot
        .items
        .iter()
        .map(|item| {
            let content = &item.record.content;
            ((content.collection(), item.record.id.as_str()), content)
        })
        .collect();
    let account: BTreeMap<(&str, &str), &Record> = records
        .iter()
        .map(|record| {
            let header = &record.header;
            let key = (header.collection.as_str(), header.local_id.as_str());
            (key, record)
        })
        .collect();
    let snippets = snippets_after(planned, snapshot);
    // The name of the snippet that has each prefix of a language.
    let holders: BTreeMap<(&str, &str), &str> = snippets
        .values()
        .map(|draft| {
            let slot = (draft.language.as_str(), draft.prefix.as_str());
            (slot, draft.name.as_str())
        })
        .collect();

    planned
        .notices
        .iter()
        .filter_map(|notice| match notice {
            Notice::Conflict { collection, id, .. } => {
                let mine = here.get(&(*collection, id.as_str()))?;
                let record = account.get(&(collection.name(), id.as_str()))?;
                let body = record.body.as_ref()?;
                let Ok(Body::Item(theirs)) =
                    Body::decode(collection.name(), record.header.format, body)
                else {
                    return None;
                };
                Some(Difference::Both {
                    collection: *collection,
                    here: name(mine),
                    account: name(&theirs),
                })
            }
            Notice::PrefixRenamed { id, from, to } => {
                let snippet = snippets.get(id.as_str())?;
                let slot = (snippet.language.as_str(), from.as_str());
                Some(Difference::Prefix {
                    kept: holders.get(&slot).map(|name| (*name).to_string()),
                    renamed: snippet.name.clone(),
                    from: from.clone(),
                    to: to.clone(),
                })
            }
            Notice::BuiltInRenamed { from, to, .. } => Some(Difference::BuiltIn {
                from: from.clone(),
                to: to.clone(),
            }),
            _ => None,
        })
        .collect()
}

/// The snippets of this device once the plan is applied, by id.
fn snippets_after<'a>(
    planned: &'a Plan,
    snapshot: &'a Snapshot,
) -> BTreeMap<&'a str, &'a SnippetDraft> {
    let mut after: BTreeMap<&str, &SnippetDraft> = snapshot
        .items
        .iter()
        .filter_map(|item| match &item.record.content {
            RecordContent::Snippet(snippet) => Some((item.record.id.as_str(), snippet)),
            RecordContent::SavedSqlQuery(_) => None,
        })
        .collect();

    for operation in &planned.batch.operations {
        match operation {
            RemoteOp::Rename {
                collection: SyncCollection::Snippet,
                from,
                to,
            } => {
                if let Some(snippet) = after.remove(from.as_str()) {
                    after.insert(to, snippet);
                }
            }
            RemoteOp::Put {
                id,
                content: RecordContent::Snippet(snippet),
                ..
            }
            | RemoteOp::Add {
                id,
                content: RecordContent::Snippet(snippet),
                ..
            } => {
                after.insert(id, snippet);
            }
            _ => {}
        }
    }

    after
}

fn name(content: &RecordContent) -> String {
    match content {
        RecordContent::SavedSqlQuery(query) => query.name.clone(),
        RecordContent::Snippet(snippet) => snippet.name.clone(),
    }
}
