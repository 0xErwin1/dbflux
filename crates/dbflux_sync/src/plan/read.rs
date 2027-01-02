//! The records of a read, decoded.

use std::collections::{BTreeMap, HashSet};

use dbflux_storage::{Digest, RecordContent, Snapshot, SyncCollection};
use dbflux_sync_client::records::Record;

use super::{Incoming, Local, Notice, items, signed};
use crate::{
    body::{Body, DEVICE_INFO, NotUnderstood, PREFERENCES, PREFERENCES_ID, check_header},
    choice::ChoiceRecord,
    kind,
};

/// The incoming version of an item.
pub(super) struct Version {
    pub(super) version: i64,
    /// `None` for a deletion.
    pub(super) content: Option<(RecordContent, Digest)>,
}

/// The incoming version of a choice record, by its local id.
pub(super) struct ReadChoice {
    pub(super) version: i64,
    pub(super) digest: Digest,
    pub(super) body: Body,
}

#[derive(Default)]
pub(super) struct Read {
    pub(super) items: BTreeMap<(SyncCollection, String), Version>,
    pub(super) choices: BTreeMap<String, ReadChoice>,
    pub(super) unread: Vec<String>,
    pub(super) settled: Vec<String>,
    pub(super) notices: Vec<Notice>,
}

pub(super) fn read(
    incoming: &Incoming<'_>,
    local: &Local<'_>,
    kinds: &[&'static str],
) -> Result<Read, serde_json::Error> {
    let mut read = Read::default();
    // What this device does not download, judged before a record is decoded:
    // one that is settled here is not read, not told and not asked for again,
    // whatever its format says.
    let kept_out = local
        .directions
        .iter()
        .any(|(_, directions)| !directions.download);
    let known = if kept_out {
        items::known_here(local.snapshot)
    } else {
        HashSet::new()
    };

    for unread in incoming.unread {
        let record_id = unread.record_id.to_string();
        read.unread.push(record_id.clone());
        read.notices.push(Notice::Unread {
            record_id,
            why: unread.why.clone(),
        });
    }

    let mut latest: BTreeMap<(&str, &str), &Record> = BTreeMap::new();
    for record in incoming.records {
        let key = (
            record.header.collection.as_str(),
            record.header.local_id.as_str(),
        );
        let kept = latest.entry(key).or_insert(record);
        if record.version > kept.version {
            *kept = record;
        }
    }

    let choice_understood = incoming.choice_understood
        && latest.iter().all(|(key, record)| {
            let (collection, id) = *key;
            collection != PREFERENCES
                || id != PREFERENCES_ID
                || decode(collection, id, record, local.snapshot, kinds).is_ok()
        });

    for ((collection, id), record) in latest {
        let record_id = record.record_id.to_string();
        // Not a kind of items: `Engine::device_names` reads it.
        if collection == DEVICE_INFO {
            read.settled.push(record_id);
            continue;
        }
        let own_choice =
            collection == PREFERENCES && crate::choice::kind_of_record_id(id).is_some();
        if own_choice && ChoiceRecord::of_local_id(id, kinds).is_none() {
            // A kind this build does not know: ignore its choice record
            // completely, so it costs no request and is never written.
            continue;
        }
        if kept_out && !arrives(collection, id, local, &known) {
            read.settled.push(record_id);
            continue;
        }
        match decode(collection, id, record, local.snapshot, kinds) {
            // A deletion may come from a kind turned off: it is asked for again.
            Ok(None) if !choice_understood || incoming.not_understood.contains(&collection) => {
                read.unread.push(record_id);
            }
            Ok(body) => {
                read.settled.push(record_id);
                keep(&mut read, id, signed(record.version), collection, body)?;
            }
            Err(why) if own_choice => {
                // It holds back only its own kind; queries and snippets go on.
                read.notices.push(Notice::NotUnderstood { record_id, why });
            }
            Err(why) => {
                read.unread.push(record_id.clone());
                read.notices.push(Notice::NotUnderstood { record_id, why });
            }
        }
    }

    Ok(read)
}

/// Whether an incoming record of `collection` and `id` arrives on this
/// desktop: the download of its kind is on, or the item is already on both
/// sides, which moves in both directions whatever the boxes say. What this
/// device never shared of a kind whose download it keeps off is not added
/// and not asked for again.
fn arrives(
    collection: &str,
    id: &str,
    local: &Local<'_>,
    known: &HashSet<(SyncCollection, String)>,
) -> bool {
    let Some(kind) = kind::of(collection) else {
        return true;
    };

    local
        .directions
        .iter()
        .find(|(of, _)| *of == kind)
        .is_none_or(|(_, directions)| directions.download)
        || known.contains(&(kind, id.to_string()))
}

/// `None` for the deletion of an item.
fn decode(
    collection: &str,
    id: &str,
    record: &Record,
    snapshot: &Snapshot,
    kinds: &[&'static str],
) -> Result<Option<Body>, NotUnderstood> {
    let format = record.header.format;
    // A deletion has no body to understand, whatever format it was written in.
    let deletes_an_item = record.body.is_none() && collection != PREFERENCES;
    match check_header(collection, format) {
        Err(NotUnderstood::NewerFormat) if deletes_an_item => {}
        checked => checked?,
    }

    let belongs = if collection == PREFERENCES {
        if id == PREFERENCES_ID {
            record.body.is_some()
        } else {
            ChoiceRecord::of_local_id(id, kinds).is_some() && record.body.is_some()
        }
    } else {
        // The kind of the record says what this device keeps out of the sync.
        !kind::kept_out(collection, id, snapshot)
    };
    if !belongs {
        return Err(NotUnderstood::Invalid);
    }

    record
        .body
        .as_ref()
        .map(|bytes| Body::decode_record(collection, id, format, bytes))
        .transpose()
}

fn keep(
    read: &mut Read,
    id: &str,
    version: i64,
    collection: &str,
    body: Option<Body>,
) -> Result<(), serde_json::Error> {
    let digest = body.as_ref().map(Body::digest).transpose()?;
    let content = match body {
        Some(body @ (Body::Preferences(_) | Body::KindChoice(_))) => {
            if let Some(digest) = digest {
                read.choices.insert(
                    id.to_string(),
                    ReadChoice {
                        version,
                        digest,
                        body,
                    },
                );
            }
            return Ok(());
        }
        Some(Body::Item(content)) => digest.map(|digest| (content, digest)),
        None => None,
    };

    if let Some(kind) = kind::of(collection) {
        read.items
            .insert((kind, id.to_string()), Version { version, content });
    }

    Ok(())
}
