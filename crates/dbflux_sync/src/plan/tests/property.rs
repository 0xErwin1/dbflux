//! Many small generated cases, each against a real database.

use std::collections::{BTreeSet, HashMap};

use super::*;
use crate::push::push_order;

/// A deterministic generator (xorshift).
struct Dice(u64);

impl Dice {
    fn below(&mut self, limit: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % limit as u64) as usize
    }

    fn one<'a>(&mut self, of: &[&'a str]) -> &'a str {
        of[self.below(of.len())]
    }

    fn content(&mut self, collection: SyncCollection) -> RecordContent {
        if collection == QUERY {
            query_content(self.one(&["n", "m"]), self.one(&["a", "b", "c"]))
        } else {
            snippet_content(
                "s",
                self.one(&["p", "q", "p-2"]),
                self.one(&["a", "b", "c"]),
            )
        }
    }
}

fn contents(device: &Device) -> BTreeMap<(SyncCollection, String), RecordContent> {
    SyncCollection::ALL
        .into_iter()
        .flat_map(|kind| device.tracking.rows(kind).expect("rows"))
        .map(|row| ((row.content.collection(), row.id), row.content))
        .collect()
}

/// What a content is, apart from what a copy or a prefix rename change.
fn essence(content: &RecordContent) -> (String, String) {
    let (name, rest) = match content {
        RecordContent::SavedSqlQuery(query) => (&query.name, &query.sql),
        RecordContent::Snippet(snippet) => (&snippet.name, &snippet.body),
    };
    (name.replace(" (laptop)", ""), rest.clone())
}

fn digest_of(content: &RecordContent) -> [u8; 32] {
    Body::Item(content.clone()).digest().expect("digest")
}

/// Empties a device, so that one database serves many cases.
fn reset(device: &Device) {
    for collection in SyncCollection::ALL {
        device.tracking.disable(collection).expect("disable");
    }
    device.sql("DELETE FROM st_saved_queries", &[]);
    device.sql("DELETE FROM snp_snippets", &[]);
}

/// Writes `content` as a local change, unless its prefix is taken.
fn write(device: &Device, id: &str, content: &RecordContent) {
    match content {
        RecordContent::SavedSqlQuery(query) => {
            if device.queries().contains_key(id) {
                device.sql(
                    "UPDATE st_saved_queries SET name = ?2, sql = ?3 WHERE id = ?1",
                    &[id, &query.name, &query.sql],
                );
            } else {
                device.query(id, &query.name, &query.sql);
            }
        }
        RecordContent::Snippet(snippet) => {
            let prefixes = device.prefixes();
            if prefixes
                .iter()
                .any(|(other, prefix)| other != id && *prefix == snippet.prefix)
            {
                return;
            }
            if prefixes.contains_key(id) {
                device.sql(
                    "UPDATE snp_snippets SET prefix = ?2, body = ?3 WHERE id = ?1",
                    &[id, &snippet.prefix, &snippet.body],
                );
            } else {
                device.snippet(id, &snippet.name, &snippet.prefix, &snippet.body);
            }
        }
    }
}

fn remove(device: &Device, collection: SyncCollection, id: &str) {
    if collection == QUERY {
        device.delete_query(id);
    } else {
        device.sql("DELETE FROM snp_snippets WHERE id = ?1", &[id]);
    }
}

/// A random history for one id, and what the feed then brings for it.
fn history(
    dice: &mut Dice,
    device: &Device,
    collection: SyncCollection,
    id: &str,
) -> Option<Record> {
    let base = dice.content(collection);
    let fits = |content: &RecordContent| match content {
        RecordContent::Snippet(snippet) => {
            !device.prefixes().values().any(|p| *p == snippet.prefix)
        }
        RecordContent::SavedSqlQuery(_) => true,
    };
    let state = dice.below(7);
    let synced = matches!(state, 1..=5) && fits(&base);
    if synced {
        device.synced(id, 2, base.clone());
    }
    match state {
        2 => write(device, id, &dice.content(collection)),
        3 => {
            write(device, id, &dice.content(collection));
            write(device, id, &base);
        }
        4 | 5 if synced => {
            remove(device, collection, id);
            if state == 5 {
                for change in device.snapshot().pending {
                    if change.record_id == id {
                        device.tracking.mark_synced(&change, 3, None).expect("gone");
                    }
                }
            }
        }
        6 => write(device, id, &base),
        _ => {}
    }

    let here = contents(device).remove(&(collection, id.to_string()));
    let version = 1 + dice.below(5) as u64;
    let content = match dice.below(6) {
        0 => return None,
        1 => return Some(tombstone(collection, id, version)),
        2 => base,
        3 => here.unwrap_or(base),
        _ => dice.content(collection),
    };

    Some(record(id, version, &Body::Item(content)))
}

fn check_case(seed: u64, dice: &mut Dice, device: &mut Device) {
    reset(device);
    device.enable();
    if dice.below(2) == 0 {
        device.finish_first_sync();
    }
    if dice.below(2) == 0 {
        device.built_in("bi", dice.one(&["p", "q", "p-2"]));
    }

    let mut records = Vec::new();
    for collection in SyncCollection::ALL {
        for number in 0..4 {
            let id = format!("{}{number}", &collection.name()[..2]);
            records.extend(history(dice, device, collection, &id));
        }
        for number in 0..dice.below(3) {
            let id = format!("r{number}-{}", &collection.name()[..2]);
            let body = Body::Item(dice.content(collection));
            records.push(record(&id, 1, &body));
        }
    }

    let before = contents(device);
    let pending: HashMap<_, _> = device
        .snapshot()
        .pending
        .into_iter()
        .map(|change| ((change.collection, change.record_id.clone()), change))
        .collect();
    let state =
        |key: &(SyncCollection, String)| device.tracking.state(key.0, &key.1).expect("state");
    let mut required = Vec::new();
    let mut touched = BTreeSet::new();
    for incoming in &records {
        let kind = SyncCollection::ALL
            .into_iter()
            .find(|kind| kind.name() == incoming.header.collection.as_str())
            .expect("kind");
        let key = (kind, incoming.header.local_id.as_str().to_string());
        let state = state(&key);
        if state.is_some_and(|state| incoming.version as i64 <= state.synced_version) {
            continue;
        }
        let synced = state.and_then(|state| state.digest);
        if let Some(body) = &incoming.body {
            let body = Body::decode(kind.name(), FORMAT, body).expect("decode");
            let Body::Item(content) = body else {
                panic!("an item")
            };
            if synced == Some(digest_of(&content)) {
                continue;
            }
            required.push(essence(&content));
        }
        touched.insert(key);
    }
    for (key, content) in &before {
        let unsynced = pending.contains_key(key)
            && state(key).and_then(|state| state.digest) != Some(digest_of(content));
        if unsynced || !touched.contains(key) {
            required.push(essence(content));
        }
    }

    let plan = device.plan_of(&records, &[], 7);
    device.tracking.apply(&plan.batch).unwrap_or_else(|error| {
        panic!("seed {seed}: {error}\n{:?}", plan.batch);
    });

    let after: Vec<_> = contents(device).values().map(essence).collect();
    for essence in &required {
        assert!(after.contains(essence), "seed {seed}: lost {essence:?}");
    }
    let prefixes = device.prefixes();
    let unique: BTreeSet<_> = prefixes.values().collect();
    assert_eq!(unique.len(), prefixes.len(), "seed {seed}: {prefixes:?}");

    let again = device.plan_of(&records, &[], 7);
    assert!(
        again.batch.operations.is_empty() && again.notices.is_empty(),
        "seed {seed}: {:?} after {:?}",
        again.batch.operations,
        plan.batch.operations,
    );
}

#[test]
fn every_plan_applies_loses_nothing_and_is_done_once() {
    let mut device = Device::off("laptop");

    for seed in 1..=300_u64 {
        check_case(
            seed,
            &mut Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15)),
            &mut device,
        );
    }
}

/// Version, body and commit.
type Held = (u64, Option<Vec<u8>>, u64);

/// The records of an account.
#[derive(Default)]
struct Feed {
    records: BTreeMap<(SyncCollection, String), Held>,
    head: u64,
}

struct Peer {
    device: Device,
    position: u64,
}

impl Peer {
    fn pull(&mut self, feed: &Feed) {
        let records: Vec<Record> = feed
            .records
            .iter()
            .filter(|(_, (_, _, seq))| *seq > self.position)
            .map(|((kind, id), (version, body, _))| {
                raw_record(kind.name(), id, FORMAT, *version, body.as_deref())
            })
            .collect();
        self.device.pull(&records);
        self.device.finish_first_sync();
        self.position = feed.head;
    }

    /// One commit for each part of the order.
    fn push(&self, feed: &mut Feed) {
        let order = push_order(&self.device.snapshot().pending);
        let items = contents(&self.device);

        for part in [order.first, order.then] {
            feed.head += 1;
            for change in part {
                let key = (change.collection, change.record_id.clone());
                let current = feed.records.get(&key).map_or(0, |record| record.0);
                if current as i64 != change.synced_version {
                    continue;
                }
                let body = (!change.deleted).then(|| Body::Item(items[&key].clone()));
                let bytes = body
                    .as_ref()
                    .map(|body| body.encode().expect("encode").to_vec());
                let digest = body.map(|body| body.digest().expect("digest"));
                feed.records.insert(key, (current + 1, bytes, feed.head));
                self.device
                    .tracking
                    .mark_synced(&change, current as i64 + 1, digest)
                    .expect("synced");
            }
        }
    }
}

fn converge(seed: u64, feed: &mut Feed, peers: &mut [Peer; 2]) {
    for _ in 0..6 {
        for peer in peers.iter_mut() {
            peer.pull(feed);
            peer.push(feed);
        }
    }
    for peer in peers.iter_mut() {
        peer.pull(feed);
        assert!(
            peer.device.snapshot().pending.is_empty(),
            "seed {seed}: still pending"
        );
    }

    let [first, second] = peers.each_ref().map(|peer| contents(&peer.device));
    assert_eq!(first, second, "seed {seed}");
}

#[test]
fn two_devices_that_apply_each_others_results_end_with_the_same_items() {
    let mut peers = [
        Peer {
            device: Device::off("laptop"),
            position: 0,
        },
        Peer {
            device: Device::off("desktop"),
            position: 0,
        },
    ];

    for seed in 1..=60_u64 {
        let dice = &mut Dice(seed.wrapping_mul(0x2545_F491_4F6C_DD1D));
        let mut feed = Feed::default();
        for (number, peer) in peers.iter_mut().enumerate() {
            reset(&peer.device);
            peer.position = 0;
            peer.device.enable();
            for item in 0..dice.below(6) {
                let collection = SyncCollection::ALL[dice.below(2)];
                let id = format!("{number}-{item}");
                write(&peer.device, &id, &dice.content(collection));
            }
        }
        converge(seed, &mut feed, &mut peers);

        for _ in 0..2 {
            for peer in &peers {
                let held: Vec<_> = contents(&peer.device).into_keys().collect();
                for (collection, id) in held {
                    match dice.below(5) {
                        0 => write(&peer.device, &id, &dice.content(collection)),
                        1 => remove(&peer.device, collection, &id),
                        _ => {}
                    }
                }
            }
            converge(seed, &mut feed, &mut peers);
        }
    }
}
