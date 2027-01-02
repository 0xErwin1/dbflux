//! H8: what a first sync would do.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_storage::{
    EnabledCollection, RecordContent, RemoteOp, SavedQueryContent, Snapshot, SnippetDraft,
    SyncCollection,
};
use dbflux_sync_client::{
    CopyStore,
    records::{Change, NotSent, Record, Unread, Why},
};
use dbflux_sync_protocol::{LocalId, RecordId, limits::MAX_CIPHERTEXT_BYTES};

use super::{ChoiceError, Difference, KindPreview, Preview};
use crate::body::{Body, FORMAT, NotUnderstood};
use crate::choice::{ChoiceRecord, Choices, choice_records, saved_records};
use crate::kind;
use crate::plan::{Incoming, Local, Notice, Plan, equal_names, plan_with_kinds};
use crate::round::{Held, HeldWhy, Run, again_for_keys, header, push::would_be_read};

/// A body this small fits a record whatever its header and padding take.
const SURELY_FITS: usize = MAX_CIPHERTEXT_BYTES - 4096;
/// Items of this device, by kind and id.
type ItemKeys = BTreeSet<(SyncCollection, String)>;
/// Pieces past those the feed had when the read started, as in a pull.
const SPARE_PIECES: u64 = 8;

/// What a preview keeps of the feed: the records of the kinds that are off here,
/// deleted ones too, as a round plans with them, and what was not read.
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
            .filter(|kind| self.choice_kinds.contains(&kind.name()))
            .filter(|kind| !enabled.iter().any(|on| on.collection == *kind))
            .collect();
        if off.is_empty() {
            return Ok(Preview {
                space_id: Some(self.space_id),
                ..Preview::default()
            });
        }
        let mut feed = self.whole_feed(&off)?;
        let account = self.peek_choice()?;
        let waiting: Vec<EnabledCollection> = off
            .into_iter()
            .filter(|kind| account.of(*kind).on)
            // A kind whose both boxes are off is not synced here, so its first
            // sync is not offered.
            .filter(|kind| !self.both_off(*kind))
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
        let here_unread = self.items_of_unread_records(&snapshot, &records, &unread)?;
        let space_id = self.space_id.to_string();
        let preferences = saved_records(self.tracking, &self.choice_kinds)?;
        let choice_kinds = self.choice_kinds.clone();
        let directions = self.directions.clone();
        let planned = plan_with_kinds(
            &Incoming {
                space_id: &space_id,
                records: &records,
                unread: &unread,
                position: 0,
                choice_understood: true,
                not_understood: &[],
            },
            &Local {
                snapshot: &snapshot,
                enabled: &waiting,
                preferences: &preferences,
                directions: &directions,
                device_name: self.device_name,
            },
            &choice_kinds,
            &mut *self.new_id,
        )?;

        let mut preview = preview_of(&planned, &snapshot, &records, &waiting);
        preview.space_id = Some(self.space_id);
        self.set_apart_what_stays(&planned, &snapshot, &records, &here_unread, &mut preview)?;
        self.tell_equal_names(&snapshot, &records, &here_unread, &mut preview)?;

        Ok(preview)
    }

    /// Finds the queries that accepting renames, and adds each to the review
    /// as a conflict. One that stays here, or whose own record is there and
    /// cannot be read, is not one of them.
    fn tell_equal_names(
        &mut self,
        snapshot: &Snapshot,
        records: &[Record],
        here_unread: &ItemKeys,
        preview: &mut Preview,
    ) -> Result<(), ChoiceError> {
        let collection = SyncCollection::SavedSqlQuery;
        let Some(kind) = preview
            .kinds
            .iter_mut()
            .find(|kind| kind.collection == collection)
        else {
            return Ok(());
        };
        let in_account = by_local_id(records);
        let account = queries_of(&in_account);
        let here = snapshot
            .items
            .iter()
            .filter_map(|item| match &item.record.content {
                RecordContent::SavedSqlQuery(query) => Some((item.record.id.as_str(), query)),
                RecordContent::Snippet(_) | RecordContent::SshTunnel(_) => None,
            })
            .filter(|(id, _)| {
                !in_account.contains_key(&(collection.name(), *id))
                    && !here_unread.contains(&(collection, (*id).to_string()))
            });

        for renamed in equal_names(here, &account, self.device_name) {
            let stays = preview
                .stays_here
                .iter()
                .any(|held| held.collection == collection && held.id == renamed.id);
            if stays {
                continue;
            }
            kind.counts.conflicts += 1;
            kind.counts.added_to_account = kind.counts.added_to_account.saturating_sub(1);
            preview.differences.push(Difference::Both {
                collection,
                here: renamed.from.clone(),
                account: renamed.from.clone(),
                here_becomes: renamed.to.clone(),
            });
            preview.renames.push(renamed);
        }

        Ok(())
    }

    /// Tells apart what a round would hold: new items and what the plan
    /// writes to send, if no commit can hold it, and items whose record in the
    /// account cannot be used.
    fn set_apart_what_stays(
        &mut self,
        planned: &Plan,
        snapshot: &Snapshot,
        records: &[Record],
        here_unread: &ItemKeys,
        preview: &mut Preview,
    ) -> Result<(), ChoiceError> {
        // The records of the account by their local ids, deleted ones too: a
        // tombstone holds the id, and the item is then on both sides —
        // accepting raises it and sends it back up over the deletion,
        // whatever the upload box says, so it does not stay here.
        let in_account: BTreeMap<(&str, &str), &Record> = records
            .iter()
            .map(|record| {
                let header = &record.header;
                (
                    (header.collection.as_str(), header.local_id.as_str()),
                    record,
                )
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
                if content.collection() != kind.collection || taken.contains(&(kind.collection, id))
                {
                    continue;
                }
                let why = match in_account.get(&(kind.collection.name(), id)) {
                    // A tombstone holds the id: the item is on both sides, so
                    // accepting raises it and sends it back up whatever the
                    // upload box says — but only what can be sent goes, so
                    // its content is judged without that box's fallback. The
                    // account holds its id, so whether it can be sent is
                    // asked under one of a probe, as for what the plan
                    // writes to send.
                    Some(record) if record.body.is_none() => {
                        let probe = uuid::Uuid::new_v4().to_string();
                        self.why_it_stays(&probe, content)?
                    }
                    Some(record) => why_unusable(record),
                    None => match self.why_it_stays(id, content)? {
                        // The upload of the kind is off: what was created here
                        // stays because of that, and the review of turning
                        // the upload on tells what else would keep it.
                        None if self.upload_off(kind.collection) => Some(HeldWhy::UploadOff),
                        None | Some(HeldWhy::TooLarge)
                            if here_unread.contains(&(kind.collection, id.to_string())) =>
                        {
                            Some(HeldWhy::Unread)
                        }
                        why => why,
                    },
                };
                let Some(why) = why else {
                    continue;
                };
                kind.counts.added_to_account = kind.counts.added_to_account.saturating_sub(1);
                preview.stays_here.push(held(id, content, why));
            }
        }
        for operation in &planned.batch.operations {
            let (content, source, upload_off_keeps_it) = match operation {
                // A conflict copy is new here: the upload of the kind holds it.
                RemoteOp::Add {
                    content,
                    local_values_of: Some(source),
                    ..
                } => (content, source, true),
                // The plan changed what the feed holds, so the change goes
                // back up whatever the boxes say: the item is already on both
                // sides, and storage keeps the incoming version, which the
                // upload holds only at version zero.
                RemoteOp::Put {
                    id,
                    content,
                    upload: true,
                    ..
                } => (content, id, false),
                _ => continue,
            };
            // Asked under an id of its own, as the account may hold the other.
            let probe = uuid::Uuid::new_v4().to_string();
            let why = match self.why_it_stays(&probe, content)? {
                None if upload_off_keeps_it && self.upload_off(content.collection()) => {
                    Some(HeldWhy::UploadOff)
                }
                why => why,
            };
            if let Some(why) = why {
                preview.stays_here.push(held(source, content, why));
            }
        }

        Ok(())
    }

    /// The items of this device whose record the account holds and did not
    /// give.
    fn items_of_unread_records(
        &mut self,
        snapshot: &Snapshot,
        records: &[Record],
        unread: &[Unread],
    ) -> Result<ItemKeys, ChoiceError> {
        if unread.is_empty() {
            return Ok(ItemKeys::new());
        }
        let in_account = by_local_id(records);
        let mut keys = Vec::new();
        let mut changes = Vec::new();
        for item in &snapshot.items {
            let collection = item.record.content.collection();
            let id = item.record.id.as_str();
            if in_account.contains_key(&(collection.name(), id)) || LocalId::new(id).is_err() {
                continue;
            }
            keys.push((collection, id.to_string()));
            changes.push(Change {
                header: header(collection.name(), id)?,
                body: None,
                // No record has this version, so each one of the account is
                // refused with its record id and nothing is built. Asking for
                // the ids one by one would be a request for each.
                base: u64::MAX,
            });
        }
        let prepared =
            again_for_keys(|| self.records.prepare(self.replica, self.session, &changes))?;
        let unread: BTreeSet<RecordId> = unread.iter().map(|one| one.record_id).collect();

        Ok(prepared
            .refused
            .iter()
            .filter_map(|(at, why)| match why {
                NotSent::Conflict { record_id, .. } if unread.contains(record_id) => {
                    keys.get(*at).cloned()
                }
                _ => None,
            })
            .collect())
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
        let choice_ids = self.choice_record_ids();
        let mut feed = Feed::default();
        let mut after = 0;
        let pieces = self.head().saturating_add(SPARE_PIECES);

        for _ in 0..pieces {
            let read = again_for_keys(|| self.records.read(self.replica, self.session, after))?;
            self.find_new_names()?;
            for record in read.records {
                feed.unread.remove(&record.record_id);
                let wanted = off
                    .iter()
                    .any(|kind| record.header.collection.as_str() == kind.name());
                if wanted {
                    feed.records.insert(record.record_id, record);
                }
            }
            for unread in read.unread {
                // What an earlier piece read of it is not what it is now.
                feed.records.remove(&unread.record_id);
                let of_a_name = self.name_records.contains(&unread.record_id);
                if !choice_ids.contains(&unread.record_id) && !of_a_name {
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
    fn peek_choice(&mut self) -> Result<Choices, ChoiceError> {
        let mut choices = Choices::default();
        for record in choice_records(&self.choice_kinds) {
            let Some(&record_id) = self.choice_ids.get(&record) else {
                if record.is_shared() {
                    return Err(ChoiceError::Unreadable);
                }
                continue;
            };
            if !self.in_feed(record_id) {
                continue;
            }
            let (records, unread) = self.choice_record(record_id)?;
            match self.read_choice(record, &records, &unread) {
                Ok(body) => choices.apply(record, &body),
                Err(error) if record.is_shared() => return Err(error),
                Err(_) => {}
            }
        }
        Ok(choices)
    }

    fn read_choice(
        &self,
        kind: ChoiceRecord,
        records: &[Record],
        unread: &[Unread],
    ) -> Result<Body, ChoiceError> {
        let Some(record) = records.first() else {
            let rewritten = unread.iter().any(|one| one.why == Why::WrittenMeanwhile);
            return Err(if rewritten {
                ChoiceError::ChangedElsewhere
            } else {
                ChoiceError::Unreadable
            });
        };
        if record.header.format > FORMAT {
            return Err(ChoiceError::Newer);
        }
        let body = record.body.as_ref().ok_or(ChoiceError::Unreadable)?;
        kind.decode(record.header.format, body)
            .map_err(|_| ChoiceError::Unreadable)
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
        space_id: None,
        renames: Vec::new(),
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
    let account = by_local_id(records);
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
            Notice::Conflict {
                collection,
                id,
                copy_name,
                ..
            } => {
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
                    here: kind::called(mine).to_string(),
                    account: kind::called(&theirs).to_string(),
                    here_becomes: copy_name.clone(),
                })
            }
            Notice::PrefixRenamed { id, from, to } => {
                let snippet = snippets.get(id.as_str())?;
                let slot = (snippet.language.as_str(), from.as_str());
                Some(Difference::Prefix {
                    kept: holders.get(&slot).map(|name| (*name).to_string()),
                    renamed: snippet.name.clone(),
                    renamed_here: planned.batch.operations.iter().any(|operation| {
                        matches!(operation, RemoteOp::Add { id: added, .. } if added == id)
                    }),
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

/// The records that are not deleted.
fn by_local_id(records: &[Record]) -> BTreeMap<(&str, &str), &Record> {
    records
        .iter()
        .filter(|record| record.body.is_some())
        .map(|record| {
            let header = &record.header;
            let key = (header.collection.as_str(), header.local_id.as_str());
            (key, record)
        })
        .collect()
}

/// Why a round would not write over this record of the account, as it tells it.
fn why_unusable(record: &Record) -> Option<HeldWhy> {
    let body = record.body.as_ref()?;
    let collection = record.header.collection.as_str();

    match Body::decode(collection, record.header.format, body) {
        Ok(_) => None,
        Err(NotUnderstood::NewerFormat) => Some(HeldWhy::NewerFormat),
        Err(_) => Some(HeldWhy::Unread),
    }
}

fn held(id: &str, content: &RecordContent, why: HeldWhy) -> Held {
    Held {
        collection: content.collection(),
        id: id.to_string(),
        name: Some(kind::called(content).to_string()),
        why,
    }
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
            RecordContent::SavedSqlQuery(_) | RecordContent::SshTunnel(_) => None,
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

/// The saved queries the account holds, as far as they are understood.
fn queries_of(records: &BTreeMap<(&str, &str), &Record>) -> Vec<SavedQueryContent> {
    let query = SyncCollection::SavedSqlQuery.name();

    records
        .iter()
        .filter(|((collection, _), _)| *collection == query)
        .filter_map(|(_, record)| {
            let body = record.body.as_ref()?;
            match Body::decode(query, record.header.format, body) {
                Ok(Body::Item(RecordContent::SavedSqlQuery(content))) => Some(content),
                _ => None,
            }
        })
        .collect()
}
