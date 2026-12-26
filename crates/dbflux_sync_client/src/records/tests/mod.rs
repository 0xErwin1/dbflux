#![allow(
    clippy::unwrap_used,
    clippy::unwrap_in_result,
    clippy::expect_used,
    clippy::indexing_slicing
)]

mod binding;
mod blocked;
mod ids;
mod pushing;
mod reading;

use std::collections::BTreeMap;

use dbflux_sync_protocol::{CollectionName, LocalId, RecordHeader, RecordId, SpaceId};
use zeroize::Zeroizing;

use crate::{
    flow::{
        FlowError,
        tests::{Machine, account, join, rotate::Writer},
    },
    records::{Change, NotSent, Record, Records, Unread},
    test_support::World,
};

const FORMAT: u32 = 7;

/// The header of the records the other writer of the tests makes too.
fn header(local: &str) -> RecordHeader {
    RecordHeader {
        collection: CollectionName::new("snippet").unwrap(),
        local_id: LocalId::new(local).unwrap(),
        format: FORMAT,
    }
}

fn put(local: &str, body: &[u8], base: u64) -> Change {
    Change {
        header: header(local),
        body: Some(Zeroizing::new(body.to_vec())),
        base,
    }
}

fn delete(local: &str, base: u64) -> Change {
    Change {
        header: header(local),
        body: None,
        base,
    }
}

/// An account of a laptop and a phone, and the space they share.
fn two() -> (World, Machine, Machine) {
    let (world, laptop, _) = account();
    let phone = join(&world, &laptop);

    (world, laptop, phone)
}

fn records(world: &World, machine: &Machine) -> Records {
    Records::of(machine.host(world), world.space_of()).unwrap()
}

/// What a read of the whole feed from `after` gives, piece by piece.
#[derive(Default)]
struct Whole {
    records: BTreeMap<String, Record>,
    unread: Vec<Unread>,
    positions: Vec<u64>,
}

impl Whole {
    fn body(&self, local: &str) -> Option<&[u8]> {
        self.records[local].body.as_deref().map(Vec::as_slice)
    }

    fn position(&self) -> u64 {
        *self.positions.last().unwrap()
    }
}

fn read_from(world: &World, machine: &Machine, after: u64) -> Result<Whole, FlowError> {
    let mut records = records(world, machine);
    let mut replica = machine.replica(world);
    let mut session = machine.session(world);
    let mut whole = Whole::default();
    let mut position = after;

    loop {
        let piece = records.read(&mut replica, &mut session, position)?;
        position = piece.position;
        whole.positions.push(position);
        for record in piece.records {
            let local = String::from(record.header.local_id.clone());
            assert!(whole.records.insert(local, record).is_none(), "given twice");
        }
        whole.unread.extend(piece.unread);
        if !piece.more {
            return Ok(whole);
        }
    }
}

/// What the laptop reads of the whole feed.
fn read(world: &World, machine: &Machine) -> Whole {
    read_from(world, machine, 0).unwrap()
}

/// What pushing everything ended in, by place.
#[derive(Debug, Default)]
struct Outcome {
    sent: BTreeMap<usize, u64>,
    refused: BTreeMap<usize, NotSent>,
    commits: Vec<Vec<usize>>,
}

/// Drives `changes` until none is left, or a call fails.
fn drive(
    world: &World,
    machine: &Machine,
    records: &mut Records,
    changes: Vec<Change>,
    outcome: &mut Outcome,
) -> Result<(), FlowError> {
    let mut replica = machine.replica(world);
    let mut session = machine.session(world);
    let mut left: Vec<(usize, Change)> = changes.into_iter().enumerate().collect();

    while !left.is_empty() {
        let (places, batch): (Vec<usize>, Vec<Change>) = left.drain(..).unzip();
        let prepared = records.prepare(&mut replica, &mut session, &batch)?;
        let mut keep: Vec<Option<Change>> = batch.into_iter().map(Some).collect();
        let mut decided = 0;
        for (at, why) in prepared.refused {
            keep[at] = None;
            outcome.refused.insert(places[at], why);
            decided += 1;
        }
        if let Some(commit) = prepared.commit {
            let carried = commit.changes().iter().map(|&at| places[at]).collect();
            let stored = records.send(commit, &mut replica, &mut session)?;
            outcome.commits.push(carried);
            for (at, version) in stored {
                keep[at] = None;
                outcome.sent.insert(places[at], version);
                decided += 1;
            }
        }
        left = places
            .into_iter()
            .zip(keep)
            .filter_map(|(place, change)| change.map(|change| (place, change)))
            .collect();
        assert!(decided > 0, "nothing was decided");
    }

    Ok(())
}

fn push(world: &World, machine: &Machine, changes: Vec<Change>) -> Result<Outcome, FlowError> {
    let mut outcome = Outcome::default();
    drive(
        world,
        machine,
        &mut records(world, machine),
        changes,
        &mut outcome,
    )?;

    Ok(outcome)
}

/// Every change went, each with the version it was told.
fn pushed(world: &World, machine: &Machine, changes: Vec<Change>) -> Outcome {
    let count = changes.len();
    let outcome = push(world, machine, changes).unwrap();

    assert_eq!(outcome.refused, BTreeMap::new());
    assert_eq!(outcome.sent.len(), count);
    outcome
}

fn other(world: &World, machine: &Machine) -> Writer {
    Writer::of(world, machine)
}

fn record_id_of(world: &World, space: SpaceId, record: u64) -> Vec<RecordId> {
    world.state().spaces[&space].log[usize::try_from(record).unwrap()]
        .commit
        .records
        .iter()
        .map(|reference| reference.record_id)
        .collect()
}
