mod company;
mod cuts;
mod left;
mod others;
mod words;

use std::collections::{BTreeMap, BTreeSet};

use dbflux_sync_crypto::{RecordCipher, RecordDraft, SpaceKey};
use dbflux_sync_protocol::{
    CollectionName, CommitPush, DeviceId, Hash, Head, KeyId, KeyPurpose, LocalId, RecordEnvelope,
    RecordHeader, RecordId, RecordRef, SpaceId, SpaceOp, UnsignedCommit,
};
use dbflux_sync_verify::{Feed, SpaceChain};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::*;
use crate::{
    flow::{
        build::space_entry,
        rotate::{Progress, Rotated, Rotating, Scope, resumed, start},
    },
    test_support::ServerSpace,
};

/// A device that writes records, with the space keys its wraps hold.
pub(crate) struct Writer {
    pub(crate) device: DeviceId,
    keys: DeviceKeys,
    pub(crate) spaces: BTreeMap<SpaceId, Vec<SpaceKey>>,
}

/// What a record holds: header, deleted, body.
type Held = (RecordHeader, bool, Vec<u8>);

pub(crate) fn header(local: &str) -> RecordHeader {
    RecordHeader {
        collection: CollectionName::new("snippet").unwrap(),
        local_id: LocalId::new(local).unwrap(),
        format: 7,
    }
}

fn opened(state: &State, device: DeviceId, keys: &DeviceKeys) -> BTreeMap<SpaceId, Vec<SpaceKey>> {
    let opener = Opener::Device(device, keys);

    state
        .spaces
        .iter()
        .map(|(space_id, space)| {
            let wraps: Vec<_> = state
                .enrolling
                .wraps
                .get(space_id)
                .into_iter()
                .flatten()
                .filter(|wrap| {
                    matches!(wrap.recipient, KeyRecipient::Device { device_id, .. }
                        if device_id == device)
                })
                .cloned()
                .collect();
            let (held, _) = open_keys(
                &wraps,
                &space.chain,
                &state.identity,
                &opener,
                &BTreeSet::new(),
            );

            (*space_id, held)
        })
        .collect()
}

fn cipher(space_id: SpaceId, keys: &[SpaceKey], key_id: KeyId) -> Option<RecordCipher> {
    let records = keys.iter().find_map(|key| match key {
        SpaceKey::Records(records) if records.key_id() == key_id => Some(records),
        _ => None,
    })?;
    let ids = keys.iter().find_map(|key| match key {
        SpaceKey::RecordIds(ids) => Some(ids),
        _ => None,
    })?;

    Some(RecordCipher::new(space_id, records, ids).unwrap())
}

#[derive(Clone, Copy)]
pub(crate) enum Write<'a> {
    Body(&'a [u8]),
    Delete,
    /// A record that passes the feed and does not open.
    Junk,
}

impl Writer {
    pub(crate) fn of(world: &World, machine: &Machine) -> Self {
        let device = machine.member(world).device_id;
        let keys = machine.keys(world);

        Self::holding(&world.state(), device, keys)
    }

    /// The writer with the keys that `state` wraps to the device now.
    pub(crate) fn holding(state: &State, device: DeviceId, keys: DeviceKeys) -> Self {
        let spaces = opened(state, device, &keys);

        Self {
            device,
            keys,
            spaces,
        }
    }

    fn record_id(&self, space_id: SpaceId, local: &str) -> RecordId {
        let ids = self.spaces[&space_id]
            .iter()
            .find_map(|key| match key {
                SpaceKey::RecordIds(ids) => Some(ids),
                _ => None,
            })
            .unwrap();

        ids.record_id(&space_id, &header(local)).unwrap()
    }

    /// One commit under the newest records key, stored as the server stores it.
    pub(crate) fn push(&self, state: &mut State, space_id: SpaceId, records: &[(&str, Write<'_>)]) {
        let identity = state.identity.clone();
        let account_id = state.account_id;
        let sender = author(&identity, self.device);
        let space = state.spaces.get_mut(&space_id).unwrap();
        let chain = space.chain.head();
        let key_id = space.chain.newest_records_key(chain.seq).unwrap();
        let cipher = cipher(space_id, &self.spaces[&space_id], key_id).unwrap();

        let mut envelopes = Vec::new();
        let mut refs = Vec::new();
        for (local, write) in records {
            let header = header(local);
            let record_id = self.record_id(space_id, local);
            let version = space
                .feed
                .record(&record_id)
                .map_or(1, |known| known.version + 1);
            let body = match write {
                Write::Body(body) => *body,
                Write::Delete => &[],
                Write::Junk => b"junk",
            };
            let mut unsigned = cipher
                .seal(RecordDraft {
                    header: &header,
                    body,
                    version,
                    deleted: matches!(write, Write::Delete),
                    account_id,
                    device_id: self.device,
                })
                .unwrap();
            if matches!(write, Write::Junk) {
                let mut bytes = unsigned.ciphertext.as_bytes().to_vec();
                bytes[0] ^= 1;
                unsigned.ciphertext = dbflux_sync_protocol::Ciphertext::new(bytes);
            }
            let signature = self
                .keys
                .sign(&unsigned.signature_input(&space_id).unwrap());
            let envelope = unsigned.with_signature(signature);
            refs.push(RecordRef {
                record_id,
                version,
                envelope_hash: Hash::new(
                    Sha256::digest(envelope.hash_input(&space_id).unwrap()).into(),
                ),
            });
            envelopes.push(envelope);
        }

        let feed = space.feed.head();
        let unsigned = UnsignedCommit {
            seq: feed.seq + 1,
            prev: feed.hash,
            author: sender,
            space_seq: chain.seq,
            space_head: chain.hash,
            created_at_ms: 0,
            records: refs,
        };
        let signature = self
            .keys
            .sign(&unsigned.signature_input(&space_id).unwrap());
        let push = CommitPush {
            commit: unsigned.with_signature(signature),
            records: envelopes,
        };
        space
            .feed
            .apply_push(&push, &space.chain, &identity)
            .unwrap();
        for envelope in &push.records {
            space.envelopes.insert(envelope.record_id, envelope.clone());
        }
        space.log.push(push);
    }

    pub(crate) fn write(&self, world: &World, records: &[(&str, Write<'_>)]) {
        let space = world.space_of();
        self.push(&mut world.state(), space, records);
    }
}

impl World {
    pub(crate) fn space_of(&self) -> SpaceId {
        space_of(&self.state())
    }
}

/// An account with a live record, a deleted one and one of two versions.
pub(crate) fn filled() -> (World, Machine, String, Writer) {
    let (world, laptop, words) = account();
    let writer = Writer::of(&world, &laptop);
    writer.write(
        &world,
        &[
            ("one", Write::Body(b"first")),
            ("two", Write::Body(b"gone")),
            ("three", Write::Body(b"old")),
        ],
    );
    writer.write(
        &world,
        &[("two", Write::Delete), ("three", Write::Body(b"new"))],
    );

    (world, laptop, words, writer)
}

/// Every record as `machine` reads it with its own wraps, after a pull. `None`
/// for one that does not open.
pub(crate) fn read(world: &World, machine: &Machine) -> BTreeMap<RecordId, Option<Held>> {
    let mut replica = machine.pulled(world);
    let mut session = machine.session(world);
    let spaces = opened(
        &world.state(),
        machine.member(world).device_id,
        &machine.keys(world),
    );
    let mut all = BTreeMap::new();

    for (space_id, keys) in spaces {
        let ids: Vec<_> = world.state().spaces[&space_id]
            .envelopes
            .keys()
            .copied()
            .collect();
        let answer = replica.envelopes(&mut session, space_id, &ids).unwrap();
        assert_eq!(answer.unusable, Vec::new());
        for envelope in answer.accepted {
            let held = cipher(space_id, &keys, envelope.key_id)
                .and_then(|cipher| cipher.open(&envelope).ok())
                .map(|open| (open.header.clone(), envelope.deleted, open.body.to_vec()));
            all.insert(envelope.record_id, held);
        }
    }

    all
}

/// The records and audit keys of a space that are not retired.
pub(crate) fn rotated_keys(state: &State, space_id: SpaceId) -> Vec<(KeyId, KeyPurpose)> {
    state.spaces[&space_id]
        .chain
        .unretired_keys()
        .into_iter()
        .filter(|(_, purpose)| *purpose != KeyPurpose::RecordIds)
        .collect()
}

pub(crate) fn under_keys(state: &State, space_id: SpaceId) -> BTreeSet<KeyId> {
    state.spaces[&space_id]
        .envelopes
        .values()
        .map(|envelope| envelope.key_id)
        .collect()
}

pub(crate) fn begin(world: &World, machine: &Machine, scope: Scope) -> Result<Rotating, FlowError> {
    start(
        machine.host(world),
        scope,
        &mut machine.replica(world),
        &mut machine.session(world),
    )
}

pub(crate) fn run(
    world: &World,
    machine: &Machine,
    rotating: &mut Rotating,
) -> Result<Rotated, FlowError> {
    rotating.run(
        &mut machine.replica(world),
        &mut machine.session(world),
        |_| {},
    )
}

pub(crate) fn rotate(world: &World, machine: &Machine) -> Result<Rotated, FlowError> {
    run(world, machine, &mut begin(world, machine, Scope::Account)?)
}

pub(crate) fn pending(world: &World, machine: &Machine) -> Option<Rotating> {
    resumed(machine.host(world)).unwrap()
}

/// The space has one new records key and one new audit key, everything is under
/// the records key, and it reads as before.
pub(crate) fn assert_rotated(
    world: &World,
    machine: &Machine,
    before: &[(KeyId, KeyPurpose)],
    held: &BTreeMap<RecordId, Option<Held>>,
    context: &str,
) {
    let space = world.space_of();
    {
        let state = world.state();
        let keys = rotated_keys(&state, space);
        let purposes: Vec<_> = keys.iter().map(|(_, purpose)| purpose.id()).collect();
        assert_eq!(purposes.len(), 2, "{context}: {keys:?}");
        assert_ne!(purposes[0], purposes[1], "{context}");
        assert!(keys.iter().all(|key| !before.contains(key)), "{context}");
        let records = state.spaces[&space]
            .chain
            .newest_records_key(state.spaces[&space].chain.head().seq)
            .unwrap();
        assert_eq!(under_keys(&state, space), [records].into(), "{context}");
    }
    assert_eq!(&read(world, machine), held, "{context}");
}

/// A second space of the account with real keys, wrapped to the laptop and to
/// recovery, and one record in it.
pub(crate) fn second_space(world: &World, laptop: &Machine, words: &str) -> SpaceId {
    let space_id = SpaceId::new(Uuid::new_v4());
    let keys = laptop.keys(world);
    let device = laptop.member(world).device_id;
    let mut state = world.state();
    let identity = state.identity.clone();
    let sender = author(&identity, device);
    let start = Head {
        seq: 0,
        hash: Hash::ZERO,
    };
    let create = space_entry(&keys, &space_id, sender.clone(), start, SpaceOp::Create {}).unwrap();
    let mut chain = SpaceChain::open(space_id, std::slice::from_ref(&create), &identity).unwrap();
    let mut entries = vec![create];
    let space_keys = [
        SpaceKey::Records(dbflux_sync_crypto::RecordsKey::generate().unwrap()),
        SpaceKey::RecordIds(dbflux_sync_crypto::RecordIdsKey::generate().unwrap()),
    ];
    for key in &space_keys {
        let op = SpaceOp::IntroduceKey {
            key_id: key.key_id(),
            purpose: key.purpose(),
            commitment: key.commitment(&space_id).unwrap(),
        };
        let entry = space_entry(&keys, &space_id, sender.clone(), chain.head(), op).unwrap();
        chain
            .extend(std::slice::from_ref(&entry), &identity)
            .unwrap();
        entries.push(entry);
    }
    let writer = Wrapper {
        keys: &keys,
        sender,
    };
    let own = keys.entry(device);
    let account_id = identity.account_id();
    let mut wraps = Vec::new();
    for to in [
        dbflux_sync_crypto::WrapRecipient::Device {
            account_id,
            device: &own,
        },
        dbflux_sync_crypto::WrapRecipient::Recovery {
            account_id,
            kem_public: recovery_of(words).kem_public(),
        },
    ] {
        wraps.extend(writer.wrap_all(&chain, &space_keys, to).unwrap());
    }
    state.spaces.insert(
        space_id,
        ServerSpace {
            feed: Feed::new(&chain),
            chain,
            entries,
            log: Vec::new(),
            envelopes: BTreeMap::new(),
            records_key: 0,
        },
    );
    state.store_wraps(space_id, wraps);
    drop(state);
    let writer = Writer::of(world, laptop);
    writer.push(
        &mut world.state(),
        space_id,
        &[("elsewhere", Write::Body(b"second"))],
    );

    space_id
}

pub(crate) fn pushes(world: &World) -> Vec<CommitPush> {
    world
        .server
        .seen()
        .iter()
        .filter(|request| request.method == "POST" && request.path.ends_with("/commits"))
        .map(|request| serde_json::from_slice(&request.body).unwrap())
        .collect()
}

pub(crate) fn entry_posts(world: &World) -> usize {
    world
        .server
        .seen()
        .iter()
        .filter(|request| request.method == "POST" && request.path.ends_with("/entries"))
        .count()
}

pub(crate) fn envelope_of(world: &World, record: RecordId) -> RecordEnvelope {
    let space = world.space_of();
    world.state().spaces[&space].envelopes[&record].clone()
}

#[test]
fn a_rotation_rewrites_every_record_byte_for_byte_and_retires_the_old_keys() {
    let (world, laptop, _, _) = filled();
    let phone = join(&world, &laptop);
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let held = read(&world, &laptop);
    let ids_keys = |world: &World| -> Vec<_> {
        world.state().spaces[&space]
            .chain
            .unretired_keys()
            .into_iter()
            .filter(|(_, purpose)| *purpose == KeyPurpose::RecordIds)
            .collect()
    };
    let ids = ids_keys(&world);

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    assert_rotated(&world, &laptop, &before, &held, "rotation");
    assert_eq!(ids_keys(&world), ids);
    // The device that was offline reads all of it, deleted records included.
    assert_eq!(read(&world, &phone), held);
    assert!(pending(&world, &laptop).is_none());
    assert_eq!(pushes(&world).len(), 1);
    // And recovery holds the new keys.
    let state = world.state();
    for (key_id, _) in rotated_keys(&state, space) {
        assert!(wraps_of(&state).iter().any(|wrap| {
            wrap.key_id == key_id && matches!(wrap.recipient, KeyRecipient::Recovery { .. })
        }));
    }
}

#[test]
fn a_rotation_of_one_space_leaves_the_others_alone() {
    let (world, laptop, words, _) = filled();
    let first = world.space_of();
    let second = second_space(&world, &laptop, &words);
    let kept = rotated_keys(&world.state(), second);
    let before = rotated_keys(&world.state(), first);

    let done = run(
        &world,
        &laptop,
        &mut begin(&world, &laptop, Scope::Space(first)).unwrap(),
    );

    assert_eq!(done, Ok(Rotated::default()));
    assert_eq!(rotated_keys(&world.state(), second), kept);
    assert!(
        rotated_keys(&world.state(), first)
            .iter()
            .all(|key| !before.contains(key))
    );
}

#[test]
fn a_rotation_of_the_account_rotates_every_space() {
    let (world, laptop, words, _) = filled();
    let first = world.space_of();
    let second = second_space(&world, &laptop, &words);
    let before = [first, second].map(|space| rotated_keys(&world.state(), space));
    let held = read(&world, &laptop);

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    for (space, before) in [first, second].into_iter().zip(before) {
        let state = world.state();
        let keys = rotated_keys(&state, space);
        assert!(keys.iter().all(|key| !before.contains(key)), "{keys:?}");
        assert_eq!(under_keys(&state, space).len(), 1);
    }
    assert_eq!(read(&world, &laptop), held);
}

fn many(world: &World, writer: &Writer, count: usize, body: &[u8], to_a_commit: usize) {
    let names: Vec<String> = (0..count).map(|number| format!("n{number}")).collect();

    for chunk in names.chunks(to_a_commit) {
        let records: Vec<_> = chunk
            .iter()
            .map(|name| (name.as_str(), Write::Body(body)))
            .collect();
        writer.write(world, &records);
    }
}

#[test]
fn more_records_than_a_commit_takes_are_counted_as_they_are_rewritten() {
    let (world, laptop, _) = account();
    let writer = Writer::of(&world, &laptop);
    many(&world, &writer, 300, b"x", 256);
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let held = read(&world, &laptop);
    let mut seen = Vec::new();

    let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();
    rotating
        .run(
            &mut laptop.replica(&world),
            &mut laptop.session(&world),
            |progress| seen.push(progress),
        )
        .unwrap();

    let sizes: Vec<_> = pushes(&world)
        .iter()
        .map(|push| push.records.len())
        .collect();
    assert_eq!(sizes, [256, 44]);
    seen.dedup();
    let at = |done, left| Progress { done, left };
    assert_eq!(seen, [at(0, 300), at(256, 44), at(300, 0)]);
    assert_rotated(&world, &laptop, &before, &held, "300 records");
}

#[test]
fn records_larger_than_an_answer_takes_are_rewritten_in_more_commits() {
    let (world, laptop, _) = account();
    let writer = Writer::of(&world, &laptop);
    let body = vec![7; 1_000_000];
    many(&world, &writer, 14, &body, 7);
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let held = read(&world, &laptop);

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    let sizes: Vec<_> = pushes(&world)
        .iter()
        .map(|push| push.records.len())
        .collect();
    assert_eq!(sizes.iter().sum::<usize>(), 14);
    assert!(sizes.len() == 2 && sizes[0] >= 10, "{sizes:?}");
    assert_rotated(&world, &laptop, &before, &held, "large records");
}

/// An answer holds 16 MiB of envelopes, and a push that much with its commit.
#[test]
fn a_full_answer_does_not_make_a_push_too_large() {
    const ANSWER: usize = 16 * 1024 * 1024;
    let (world, laptop, _) = account();
    let writer = Writer::of(&world, &laptop);
    let space = world.space_of();
    let body = vec![7; 1_000_000];
    many(&world, &writer, 12, &body, 6);
    let size = |world: &World| -> usize {
        world.state().spaces[&space]
            .envelopes
            .values()
            .map(|envelope| serde_json::to_vec(envelope).unwrap().len() + 1)
            .sum()
    };
    // One more record that fills the answer to the last few hundred bytes.
    let mut length = 500_000;
    loop {
        writer.write(&world, &[("filler", Write::Body(&vec![7; length]))]);
        let total = size(&world);
        if (ANSWER - 1000..ANSWER - 100).contains(&total) {
            break;
        }
        length = (length + (ANSWER - 500) * 3 / 4) - total * 3 / 4;
    }
    let before = rotated_keys(&world.state(), space);
    let held = read(&world, &laptop);

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    assert_eq!(pushes(&world).len(), 2);
    assert_rotated(&world, &laptop, &before, &held, "full answer");
}
