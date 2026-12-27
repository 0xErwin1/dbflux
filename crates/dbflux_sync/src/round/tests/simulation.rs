//! The checks of the pure simulation over the real loop: devices that edit,
//! sync through lost requests, late answers and rotations, and end equal, with
//! nothing a person wrote lost and no copy nobody caused.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use super::exchange::rotate_keys;
use super::*;
use crate::plan::Notice;
use crate::plan::tests::{Book, Dice};

type Key = (SyncCollection, String);

/// What the people of the devices write, also while a round runs.
pub(super) struct People {
    pub(super) book: Book,
    pub(super) dice: Dice,
    /// Each device through a connection of its own.
    pub(super) devices: Vec<Device>,
    /// The pending items that a person changed, by device.
    pub(super) by_person: Vec<BTreeSet<Key>>,
}

impl People {
    pub(super) fn act(&mut self, device: usize) {
        self.book.act(
            &self.devices[device],
            &mut self.by_person[device],
            &mut self.dice,
        );
    }

    fn forget_clean(&mut self, device: usize) {
        let pending: BTreeSet<Key> = self.devices[device]
            .snapshot()
            .pending
            .into_iter()
            .map(|change| (change.collection, change.record_id))
            .collect();
        self.by_person[device].retain(|key| pending.contains(key));
    }
}

struct Sim {
    world: World,
    /// The processes, and the device whose database each one has.
    peers: Vec<(Peer, usize)>,
    people: People,
    /// Whether a second process shares a database: its rounds are not told
    /// apart, so copies are not checked.
    twins: bool,
}

impl Sim {
    /// Devices `names`, and with `twin` a second process of the first one.
    fn new(seed: u64, names: &[&'static str], twin: bool) -> Self {
        let (world, peers) = devices(names);
        for peer in &peers {
            peer.enable(&world);
        }
        let people = People {
            book: Book::default(),
            dice: Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            devices: peers.iter().map(|peer| peer.device.shadow()).collect(),
            by_person: peers.iter().map(|_| BTreeSet::new()).collect(),
        };
        let mut peers: Vec<(Peer, usize)> = peers.into_iter().zip(0..).collect();
        if twin {
            let first = &peers[0].0;
            let machine = first.machine.twin();
            let engine = Engine::of(machine.host(&world), world.space_of(), names[0]);
            let second = Peer {
                device: first.device.shadow(),
                machine,
                engine: engine.expect("engine"),
                // Its conflict copies need ids of their own.
                next_id: 1_000_000,
            };
            peers.push((second, 0));
        }

        Self {
            world,
            peers,
            people,
            twins: twin,
        }
    }

    /// One round, with a request lost on the way at times. Between its requests
    /// and at its conflict copies the person edits, and the other process of a
    /// database runs a round.
    fn sync(&mut self, at: usize) {
        if self.people.dice.chance(35) {
            let (left, done) = (self.people.dice.below(12), self.people.dice.chance(50));
            self.world.cut_after(left, done);
        }
        let commits = self.world.commit_bodies().len();
        let device = self.peers[at].1;
        let first_syncs: Vec<SyncCollection> = self.peers[at]
            .0
            .enabled()
            .into_iter()
            .filter(|(_, done)| !done)
            .map(|(kind, _)| kind)
            .collect();
        let mut other = match (self.twins, at) {
            (true, 0) => self.peers.pop(),
            _ => None,
        };
        let mut pauses = Dice(self.people.dice.below(1 << 30) as u64 | 1);

        let (world, people) = (&self.world, &mut self.people);
        let ran = run_paused(
            world,
            &mut self.peers[at].0,
            move |_| pauses.chance(8),
            true,
            || {
                if people.dice.chance(70) {
                    people.act(device);
                }
                if let Some((other, _)) = &mut other
                    && people.dice.chance(20)
                {
                    let _may_be_cut = other.run(world);
                }
            },
        );
        self.peers.extend(other);
        let round = ran.unwrap_or_else(|stopped| *stopped.done);
        let _unreached = self.world.cut_pending();

        for notice in round.notices.iter().filter(|_| !self.twins) {
            let Notice::Conflict { collection, id, .. } = notice else {
                continue;
            };
            assert!(
                first_syncs.contains(collection)
                    || self.people.by_person[device].contains(&(*collection, id.clone())),
                "a copy of {id} that no person caused on {}",
                self.peers[at].0.device.name
            );
        }
        // The server stores a commit it was sent only now, after the person
        // went on.
        let sent = self.world.commit_bodies();
        if sent.len() > commits && self.people.dice.chance(40) {
            if self.people.dice.chance(50) {
                self.people.act(device);
            }
            let _may_be_taken = self.world.store_late(&sent[sent.len() - 1]);
        }
        self.people.forget_clean(device);
    }

    fn run(&mut self, seed: u64) {
        let count = self.people.devices.len();
        for device in 0..count {
            let People {
                book,
                dice,
                devices,
                by_person,
            } = &mut self.people;
            for _ in 0..1 + dice.below(4) {
                book.create(&devices[device], &mut by_person[device], dice, None);
            }
            for equal in [("e", "q", "eq1"), ("e", "r", "eq2")] {
                if dice.chance(50) {
                    book.create(&devices[device], &mut by_person[device], dice, Some(equal));
                }
            }
        }

        for _ in 0..2 {
            for _ in 0..14 {
                match self.people.dice.below(10) {
                    0..=4 => {
                        let device = self.people.dice.below(count);
                        self.people.act(device);
                    }
                    5 if self.people.dice.chance(30) => {
                        rotate_keys(&self.world, &self.peers[0].0);
                    }
                    _ => {
                        let at = self.people.dice.below(self.peers.len());
                        self.sync(at);
                    }
                }
            }
            self.check(seed);
        }
    }

    fn check(&mut self, seed: u64) {
        let mut peers: Vec<&mut Peer> = self.peers.iter_mut().map(|(peer, _)| peer).collect();
        settle(&self.world, &mut peers);
        for device in 0..self.people.devices.len() {
            self.people.forget_clean(device);
        }
        let held: Vec<_> = self.people.devices.iter().map(contents).collect();
        for other in &held[1..] {
            assert_eq!(&held[0], other, "the devices differ, seed {seed}");
        }
        self.people.book.require_nothing_lost(&held);
    }
}

fn simulate(seed: u64, names: &[&'static str], twin: bool) {
    eprintln!("seed {seed}");
    Sim::new(seed, names, twin).run(seed);
}

#[test]
fn two_devices_end_equal_over_the_real_loop() {
    for seed in 1..=4 {
        simulate(seed, &["a", "b"], false);
    }
}

#[test]
fn three_devices_end_equal_over_the_real_loop() {
    for seed in 5..=7 {
        simulate(seed, &["a", "b", "c"], false);
    }
}

#[test]
fn a_second_process_over_one_database_loses_nothing() {
    for seed in 8..=10 {
        simulate(seed, &["a", "b"], true);
    }
}

/// A writer on a thread of its own, so that edits fall between any two calls
/// of the round to storage. It writes only rows of its own, and counts a text
/// as replaced only when its write replaced it.
#[test]
fn a_writer_beside_the_round_loses_nothing() {
    let (world, mut laptop, mut phone) = two();
    for at in 0..20 {
        phone
            .device
            .query(&format!("p{at}"), "n", &format!("phone {at}"));
    }
    phone.sync(&world);
    let database = laptop.device.runtime.dbflux_db_path().to_path_buf();
    let over = Arc::new(AtomicBool::new(false));
    let stop = over.clone();
    let writes = Arc::new(AtomicUsize::new(0));
    let wrote = writes.clone();

    let written = std::thread::scope(|scope| {
        let editing = scope.spawn(move || {
            let mut current: Vec<String> = Vec::new();
            let mut turn = 0;
            while !stop.load(Ordering::SeqCst) && turn < 2000 {
                turn += 1;
                let text = format!("laptop {turn}");
                if current.len() < 10 {
                    dbflux_storage::test_support::execute_at(
                        &database,
                        "INSERT INTO st_saved_queries (id, name, sql, created_at)
                         VALUES (?1, 'n', ?2, '2026-01-01T00:00:00Z')",
                        &[format!("l{turn}").into(), text.as_str().into()],
                    )
                    .expect("insert");
                    current.push(text);
                    wrote.fetch_add(1, Ordering::SeqCst);
                    continue;
                }
                let at = turn % current.len();
                let replaced = dbflux_storage::test_support::execute_at(
                    &database,
                    "UPDATE st_saved_queries SET sql = ?2 WHERE sql = ?1",
                    &[current[at].as_str().into(), text.as_str().into()],
                )
                .expect("edit");
                // A conflict copy may hold the same text under another id.
                if replaced > 0 {
                    current[at] = text;
                    wrote.fetch_add(1, Ordering::SeqCst);
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            current
        });
        // The rounds start once the writer is at work.
        while writes.load(Ordering::SeqCst) == 0 && !editing.is_finished() {
            std::thread::yield_now();
        }
        let before = writes.load(Ordering::SeqCst);
        for _ in 0..6 {
            laptop.sync(&world);
            phone.sync(&world);
        }
        assert!(
            writes.load(Ordering::SeqCst) > before,
            "the writer wrote nothing during the rounds"
        );
        over.store(true, Ordering::SeqCst);
        editing.join().expect("writer")
    });

    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.items(), phone.items());
    let texts = laptop.texts();
    for text in written {
        assert!(texts.contains(&text), "lost {text}");
    }
    assert_eq!(
        texts
            .iter()
            .filter(|text| text.starts_with("phone "))
            .count(),
        20
    );
}
