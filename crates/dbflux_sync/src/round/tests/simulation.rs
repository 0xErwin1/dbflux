//! The checks of the pure simulation over the real loop: devices that edit,
//! sync through lost requests and rotations, and end equal, with nothing a
//! person wrote lost and no copy nobody caused.

use std::collections::BTreeSet;

use super::exchange::rotate_keys;
use super::*;
use crate::plan::Notice;
use crate::plan::tests::{Book, Dice};

type Key = (SyncCollection, String);

struct Person {
    peer: Peer,
    /// The pending items that a person changed here.
    by_person: BTreeSet<Key>,
}

impl Person {
    fn forget_clean(&mut self) {
        let pending: BTreeSet<Key> = self
            .peer
            .device
            .snapshot()
            .pending
            .into_iter()
            .map(|change| (change.collection, change.record_id))
            .collect();
        self.by_person.retain(|key| pending.contains(key));
    }

    /// One round, with a request lost on the way at times.
    fn sync(&mut self, world: &World, dice: &mut Dice) {
        if dice.chance(35) {
            world.cut_after(dice.below(12), dice.chance(50));
        }
        let first_syncs: Vec<SyncCollection> = self
            .peer
            .enabled()
            .into_iter()
            .filter(|(_, done)| !done)
            .map(|(kind, _)| kind)
            .collect();

        let round = match self.peer.run(world) {
            Ok(round) => round,
            Err(stopped) => *stopped.done,
        };

        let _unreached = world.cut_pending();
        for notice in &round.notices {
            let Notice::Conflict { collection, id, .. } = notice else {
                continue;
            };
            assert!(
                first_syncs.contains(collection)
                    || self.by_person.contains(&(*collection, id.clone())),
                "a copy of {id} that no person caused on {}",
                self.peer.device.name
            );
        }
        self.forget_clean();
    }
}

fn simulate(seed: u64, names: &[&'static str]) {
    let (world, peers) = devices(names);
    let mut people: Vec<Person> = peers
        .into_iter()
        .map(|peer| {
            peer.enable(&world);
            Person {
                peer,
                by_person: BTreeSet::new(),
            }
        })
        .collect();
    let mut book = Book::default();
    let dice = &mut Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);

    for person in &mut people {
        for _ in 0..1 + dice.below(4) {
            book.create(&person.peer.device, &mut person.by_person, dice, None);
        }
        for equal in [("e", "q", "eq1"), ("e", "r", "eq2")] {
            if dice.chance(50) {
                book.create(
                    &person.peer.device,
                    &mut person.by_person,
                    dice,
                    Some(equal),
                );
            }
        }
    }

    for _ in 0..2 {
        for _ in 0..14 {
            let at = dice.below(people.len());
            let person = &mut people[at];
            match dice.below(10) {
                0..=4 => book.act(&person.peer.device, &mut person.by_person, dice),
                5 if dice.chance(30) => rotate_keys(&world, &person.peer),
                _ => person.sync(&world, dice),
            }
        }
        let mut peers: Vec<&mut Peer> = people.iter_mut().map(|person| &mut person.peer).collect();
        settle(&world, &mut peers);
        for person in &mut people {
            person.forget_clean();
        }
        let held: Vec<_> = people.iter().map(|person| person.peer.items()).collect();
        for other in &held[1..] {
            assert_eq!(&held[0], other, "the devices differ, seed {seed}");
        }
        book.require_nothing_lost(&held);
    }
}

#[test]
fn two_devices_end_equal_over_the_real_loop() {
    for seed in 1..=4 {
        eprintln!("seed {seed}");
        simulate(seed, &["a", "b"]);
    }
}

#[test]
fn three_devices_end_equal_over_the_real_loop() {
    for seed in 5..=7 {
        eprintln!("seed {seed}");
        simulate(seed, &["a", "b", "c"]);
    }
}
