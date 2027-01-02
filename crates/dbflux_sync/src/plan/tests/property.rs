//! Many small generated cases, each against a real database.

use std::collections::{BTreeSet, HashMap};

use super::*;

impl Dice {
    fn content(&mut self, collection: SyncCollection) -> RecordContent {
        match collection {
            SyncCollection::SavedSqlQuery => {
                query_content(self.one(&["n", "m"]), self.one(&["a", "b", "c"]))
            }
            SyncCollection::Snippet => snippet_content(
                "s",
                self.one(&["p", "q", "p-2"]),
                self.one(&["a", "b", "c"]),
            ),
            SyncCollection::SshTunnel => {
                tunnel_content(self.one(&["n", "m"]), self.one(&["a", "b", "c"]))
            }
        }
    }
}

/// What a content is, apart from what a copy or a prefix rename change.
fn essence(content: &RecordContent) -> (SyncCollection, String, String) {
    let (collection, name, rest) = match content {
        RecordContent::SavedSqlQuery(query) => {
            (SyncCollection::SavedSqlQuery, &query.name, &query.sql)
        }
        RecordContent::Snippet(snippet) => (SyncCollection::Snippet, &snippet.name, &snippet.body),
        RecordContent::SshTunnel(tunnel) => (SyncCollection::SshTunnel, &tunnel.name, &tunnel.host),
    };
    (collection, name.replace(" (laptop)", ""), rest.clone())
}

fn digest_of(content: &RecordContent) -> [u8; 32] {
    Body::Item(content.clone()).digest().expect("digest")
}

/// A pending rename from `p` to `p-2` reads as one made by sync, and loses.
fn without_sync_suffix(content: &RecordContent) -> RecordContent {
    match content {
        RecordContent::Snippet(snippet) if snippet.prefix == "p-2" => {
            snippet_content(&snippet.name, "p", &snippet.body)
        }
        _ => content.clone(),
    }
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
        RecordContent::SshTunnel(tunnel) => {
            if contents(device).contains_key(&(SyncCollection::SshTunnel, id.to_string())) {
                device.sql(
                    "UPDATE cfg_ssh_tunnel_profiles SET name = ?2, host = ?3 WHERE id = ?1",
                    &[id, &tunnel.name, &tunnel.host],
                );
            } else {
                device.tunnel(id, &tunnel.name, &tunnel.host);
            }
        }
    }
}

fn remove(device: &Device, collection: SyncCollection, id: &str) {
    match collection {
        SyncCollection::SavedSqlQuery => device.delete_query(id),
        SyncCollection::Snippet => {
            device.sql("DELETE FROM snp_snippets WHERE id = ?1", &[id]);
        }
        SyncCollection::SshTunnel => {
            device.sql("DELETE FROM cfg_ssh_tunnel_profiles WHERE id = ?1", &[id]);
        }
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
        RecordContent::SavedSqlQuery(_) | RecordContent::SshTunnel(_) => true,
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
    device.enable_tunnels();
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
        let synced = state(key).and_then(|state| state.digest);
        let unsynced = pending.contains_key(key)
            && synced != Some(digest_of(content))
            && synced != Some(digest_of(&without_sync_suffix(content)));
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
