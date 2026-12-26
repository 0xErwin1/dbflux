//! People who turn kinds on and off, preview and accept, on several devices at
//! once, with cuts, while they edit.
//!
//! No choice of one device is undone by another's change of the other kind, no
//! copy goes because a kind was turned off, and nothing of a deleted kind is
//! left in the account when the device that deletes it says it finished.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_storage::bootstrap::StorageRuntime;

use super::super::exchange::rotate_keys;
use super::super::simulation::People;
use super::*;
use crate::plan::tests::{Book, Dice};

type Rows = BTreeMap<(SyncCollection, String), RecordContent>;

/// Contents the people write on more than one device.
const EQUAL: [&str; 2] = ["eq1", "eq2"];
/// Requests of one call before which something else can happen.
const PAUSES: usize = 6;
/// What a person asks for, deletions and kinds turned on again most.
const CHOICES: [Choice; 5] = [
    Choice::On,
    Choice::On,
    Choice::Off,
    Choice::OffAndDelete,
    Choice::OffAndDelete,
];

/// What has to hold however the calls of the devices are interleaved.
#[derive(Default)]
struct Watch {
    /// By kind, the counter and whether it is off. Neither a change nor a
    /// choice built on an old one may take it back.
    chosen: [(i64, bool); 2],
    /// The counter of the deletion each device was seen doing.
    deleting: BTreeMap<(&'static str, SyncCollection), i64>,
    backups: u32,
    seed: u64,
}

impl Watch {
    fn choice(&mut self, world: &World, peer: &Peer) {
        let Some((query, snippet)) = account_choice(world, peer) else {
            return;
        };
        for (at, (on, generation)) in [query, snippet].into_iter().enumerate() {
            let now = (generation, !on);
            assert!(
                now >= self.chosen[at],
                "seed {}: a choice was undone, {:?} then {now:?}",
                self.seed,
                self.chosen[at]
            );
            self.chosen[at] = now;
        }
    }

    fn backup(&mut self, peer: &Peer) -> std::path::PathBuf {
        self.backups += 1;
        peer.backup(&format!("backup-{}-{}.db", self.seed, self.backups))
    }

    fn observe_deleting(&mut self, peer: &Peer) {
        for (kind, state) in peer.kinds() {
            let KindState::Deleting { .. } = state else {
                continue;
            };
            let saved = peer
                .device
                .tracking
                .preferences()
                .expect("preferences")
                .expect("saved");
            let generation = Preferences::from_saved(&saved)
                .expect("choice")
                .of(kind)
                .generation;
            self.deleting.insert((peer.device.name, kind), generation);
        }
    }

    /// Once a device finished deleting a kind, the account holds nothing of it,
    /// unless another device chose again meanwhile.
    fn deleted(&mut self, world: &World, peer: &Peer) {
        self.observe_deleting(peer);
        for (kind, state) in peer.kinds() {
            if matches!(state, KindState::Deleting { .. }) {
                continue;
            }
            let Some(generation) = self.deleting.remove(&(peer.device.name, kind)) else {
                continue;
            };
            let Some((query, snippet)) = account_choice(world, peer) else {
                continue;
            };
            let chosen = if kind == QUERY { query } else { snippet };
            if state == KindState::Off && chosen == (false, generation) {
                assert_eq!(
                    every_live(world, peer, kind),
                    Vec::<String>::new(),
                    "seed {}: left in the account",
                    self.seed
                );
            }
        }
    }

    /// `Off` ends a deletion and leaves the rest, so what follows it is no
    /// finished deletion. One it did not end is seen again after the call.
    fn asked(&mut self, device: &'static str, kind: SyncCollection, choice: Choice) {
        if choice == Choice::Off {
            self.deleting.remove(&(device, kind));
        }
    }

    /// A decision or a round that nothing interrupts.
    fn call(&mut self, world: &World, peer: &mut Peer, dice: &mut Dice, cut: bool) {
        let kind = SyncCollection::ALL[dice.below(2)];
        let backup = self.backup(peer);
        let failed = match dice.below(8) {
            0..=3 => {
                let choice = CHOICES[dice.below(5)];
                self.asked(peer.device.name, kind, choice);
                peer.set(world, kind, choice).err()
            }
            4..=5 => match peer.preview(world) {
                Ok(preview) => peer.accept(world, &preview, &backup).err(),
                Err(error) => Some(error),
            },
            _ => {
                let _may_be_cut = peer.run(world);
                None
            }
        };
        self.expect(failed, cut, false);
        self.observe_deleting(peer);
    }

    /// Errors are those of a lost request or of what the account became
    /// meanwhile. A choice that others wrote each time it was read ends as
    /// unreadable.
    fn expect(&self, failed: Option<ChoiceError>, cut: bool, raced: bool) {
        let Some(error) = failed else {
            return;
        };
        let of_the_account = matches!(
            error,
            ChoiceError::NotSyncedHere(_)
                | ChoiceError::NotCaughtUp
                | ChoiceError::NoLongerOn(_)
                | ChoiceError::ChangedElsewhere
        ) || (raced && matches!(error, ChoiceError::Unreadable));
        assert!(of_the_account || cut, "seed {}: {error:?}", self.seed);
    }
}

struct Sim {
    world: World,
    peers: Vec<Peer>,
    people: People,
    watch: Watch,
}

impl Sim {
    fn new(seed: u64, names: &[&'static str]) -> Self {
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

        Self {
            world,
            peers,
            people,
            watch: Watch {
                seed,
                ..Watch::default()
            },
        }
    }

    fn rows(&self) -> Vec<Rows> {
        self.people.devices.iter().map(contents).collect()
    }

    /// No item left a device unless a person removed it.
    fn require_kept(&self, before: &[Rows]) {
        for (rows, device) in before.iter().zip(&self.people.devices) {
            let held: BTreeSet<String> = contents(device).values().map(text).collect();
            for content in rows.values() {
                let token = text(content);
                assert!(
                    held.contains(&token) || self.people.book.is_dead(&token),
                    "seed {}: {token} left {} and no person removed it",
                    self.watch.seed,
                    device.name
                );
            }
        }
    }

    /// A call of one device, during which its person goes on and the others
    /// decide and sync.
    fn step(&mut self, at: usize) {
        let dice = &mut self.people.dice;
        let cut = dice.chance(25);
        if cut {
            self.world.cut_after(dice.below(16), dice.chance(50));
        }
        let mut pauses = Dice(dice.below(1 << 30) as u64 | 1);
        let often = [10, 25, 50][dice.below(3)];
        let call = dice.below(9);
        let kind = SyncCollection::ALL[dice.below(2)];
        let choice = CHOICES[dice.below(5)];
        let backup = self.watch.backup(&self.peers[at]);

        let mut me = self.peers.remove(at);
        if call <= 3 {
            self.watch.asked(me.device.name, kind, choice);
        }
        let mut left = PAUSES;
        let mut raced = false;
        let failed = {
            let (world, peers, people, watch) = (
                &self.world,
                &mut self.peers,
                &mut self.people,
                &mut self.watch,
            );
            let Peer {
                device,
                machine,
                engine,
                next_id,
            } = &mut me;
            // A runtime cannot cross threads, so the call opens its own.
            let database = device.runtime.dbflux_db_path().to_path_buf();
            let name = device.name;

            paused_while(
                world,
                move |_| pauses.chance(often),
                || {
                    if left == 0 {
                        return;
                    }
                    left -= 1;
                    if people.dice.chance(30) {
                        people.act(at);
                    }
                    if people.dice.chance(60) {
                        let other = people.dice.below(peers.len());
                        raced = true;
                        watch.call(world, &mut peers[other], &mut people.dice, cut);
                    }
                    if !cut {
                        watch.choice(world, &peers[0]);
                    }
                },
                move |wait| {
                    let runtime = StorageRuntime::for_path(database).expect("runtime");
                    let mut tracking = runtime.change_tracking().expect("tracking");
                    let mut replica = machine.replica(world);
                    let mut session = machine.session(world);
                    match call {
                        0..=3 => engine
                            .set_kind(&mut replica, &mut session, &tracking, kind, choice)
                            .err()
                            .map(|not_set| not_set.error),
                        4..=5 => engine
                            .preview(&mut replica, &mut session, &tracking)
                            .and_then(|preview| {
                                engine.accept(
                                    &mut replica,
                                    &mut session,
                                    &tracking,
                                    &runtime,
                                    &preview,
                                    &backup,
                                )
                            })
                            .err(),
                        _ => {
                            let _may_be_cut = run_round(
                                engine,
                                machine,
                                world,
                                &mut tracking,
                                (name, next_id),
                                wait,
                            );
                            None
                        }
                    }
                },
            )
        };
        self.world.honest_again();
        self.peers.insert(at, me);
        let cut = cut && !self.world.cut_pending();
        self.watch.expect(failed, cut, raced);
        // A commit the server takes late.
        if cut
            && self.people.dice.chance(30)
            && let Some(last) = self.world.commit_bodies().last()
        {
            let _may_be_taken = self.world.store_late(last);
        }
    }

    fn check_all(&mut self, before: &[Rows]) {
        self.require_kept(before);
        self.watch.choice(&self.world, &self.peers[0]);
        for peer in &self.peers {
            self.watch.deleted(&self.world, peer);
        }
    }

    fn run(&mut self) {
        let count = self.peers.len();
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
            for equal in [("e", "q", EQUAL[0]), ("e", "r", EQUAL[1])] {
                if dice.chance(50) {
                    book.create(&devices[device], &mut by_person[device], dice, Some(equal));
                }
            }
        }
        // Most accounts start in sync, so that there is something to delete.
        if self.people.dice.chance(70) {
            settle(&self.world, &mut self.peers.iter_mut().collect::<Vec<_>>());
        }

        for _ in 0..20 {
            let at = self.people.dice.below(count);
            match self.people.dice.below(10) {
                0..=1 => self.people.act(at),
                2 if self.people.dice.chance(25) => rotate_keys(&self.world, &self.peers[0]),
                3 => self.peers[at].restart(&self.world),
                _ => {
                    let before = self.rows();
                    self.step(at);
                    self.check_all(&before);
                }
            }
        }
        self.everything_on();
        self.check();
    }

    /// Without faults: both kinds on for the account and accepted everywhere.
    fn everything_on(&mut self) {
        let before = self.rows();
        for kind in SyncCollection::ALL {
            self.peers[0].sync(&self.world);
            self.peers[0]
                .set(&self.world, kind, Choice::On)
                .expect("on");
        }
        for at in 0..self.peers.len() {
            self.peers[at].sync(&self.world);
            let backup = self.watch.backup(&self.peers[at]);
            let preview = self.peers[at].preview(&self.world).expect("preview");
            self.peers[at]
                .accept(&self.world, &preview, &backup)
                .expect("accept");
        }
        settle(&self.world, &mut self.peers.iter_mut().collect::<Vec<_>>());
        self.check_all(&before);
    }

    fn check(&self) {
        let held = self.rows();
        for other in &held[1..] {
            assert_eq!(
                &held[0], other,
                "the devices differ, seed {}",
                self.watch.seed
            );
        }
        self.people.book.require_nothing_lost(&held);
        for peer in &self.peers {
            assert_eq!(
                peer.enabled(),
                [(QUERY, true), (SNIPPET, true)],
                "seed {}",
                self.watch.seed
            );
        }
        let mut seen = BTreeSet::new();
        for content in held[0].values() {
            let whole = String::from_utf8_lossy(&bytes(&Body::Item(content.clone()))).into_owned();
            assert!(
                EQUAL.contains(&text(content).as_str()) || seen.insert(whole),
                "seed {}: {} is there twice",
                self.watch.seed,
                text(content)
            );
        }
    }
}

fn simulate(seed: u64, names: &[&'static str]) {
    eprintln!("seed {seed} of {} devices", names.len());
    Sim::new(seed, names).run();
}

#[test]
fn two_devices_whose_people_change_the_kinds_end_equal() {
    for seed in 1..=3 {
        simulate(seed, &["a", "b"]);
    }
}

#[test]
fn three_devices_whose_people_change_the_kinds_end_equal() {
    for seed in 4..=5 {
        simulate(seed, &["a", "b", "c"]);
    }
}
