//! People who turn kinds on and off, preview and accept, at any time and on any
//! device, with cuts, while others edit.

use std::collections::{BTreeMap, BTreeSet};

use super::super::exchange::rotate_keys;
use super::super::simulation::People;
use super::*;
use crate::plan::tests::{Book, Dice};

type Rows = BTreeMap<(SyncCollection, String), RecordContent>;

/// Contents the people write on more than one device.
const EQUAL: [&str; 2] = ["eq1", "eq2"];

struct Sim {
    world: World,
    peers: Vec<Peer>,
    people: People,
    /// The counter of the deletion each device was seen doing.
    deleting: BTreeMap<(usize, SyncCollection), i64>,
    backups: u32,
    seed: u64,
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
            deleting: BTreeMap::new(),
            backups: 0,
            seed,
        }
    }

    fn backup(&mut self, at: usize) -> std::path::PathBuf {
        self.backups += 1;
        self.peers[at].backup(&format!("backup-{}-{}.db", self.seed, self.backups))
    }

    /// One thing a person or the application does on a device. Errors are those
    /// of a lost request or of what the account became meanwhile.
    fn operate(&mut self, at: usize) {
        let cut = self.people.dice.chance(30);
        if cut {
            let (left, done) = (self.people.dice.below(14), self.people.dice.chance(50));
            self.world.cut_after(left, done);
        }
        let before = self.people.devices_rows(at);
        let off = self.off(at);
        let kind = SyncCollection::ALL[self.people.dice.below(2)];
        let mut acted = false;
        let failed = match self.people.dice.below(10) {
            0..=1 => {
                let choice =
                    [Choice::On, Choice::Off, Choice::OffAndDelete][self.people.dice.below(3)];
                let failed = self.peers[at].set(&self.world, kind, choice).err();
                if failed.is_none() && choice == Choice::OffAndDelete {
                    self.observe_deleting(at);
                }
                failed
            }
            2..=3 => {
                let backup = self.backup(at);
                match self.peers[at].preview(&self.world) {
                    Ok(preview) => self.peers[at].accept(&self.world, &preview, &backup).err(),
                    Err(error) => Some(error),
                }
            }
            4 => {
                self.peers[at].restart(&self.world);
                None
            }
            _ => {
                acted = self.sync(at);
                None
            }
        };
        let cut = cut && !self.world.cut_pending();
        if let Some(error) = failed {
            let of_the_account = matches!(
                error,
                ChoiceError::NotSyncedHere(_)
                    | ChoiceError::NotCaughtUp
                    | ChoiceError::NoLongerOn(_)
                    | ChoiceError::ChangedElsewhere
            );
            assert!(of_the_account || cut, "seed {}: {error:?}", self.seed);
        }

        let after = self.people.devices_rows(at);
        if !acted {
            for kind in off {
                let of = |rows: &Rows| {
                    rows.iter()
                        .filter(|(key, _)| key.0 == kind)
                        .map(|(key, content)| (key.clone(), content.clone()))
                        .collect::<Vec<_>>()
                };
                assert_eq!(
                    of(&before),
                    of(&after),
                    "seed {}: a kind that is off changed",
                    self.seed
                );
            }
        }
        let held: BTreeSet<String> = after.values().map(text).collect();
        for content in before.values() {
            let token = text(content);
            assert!(
                held.contains(&token) || self.people.book.is_dead(&token),
                "seed {}: {token} left {} and no person removed it",
                self.seed,
                self.peers[at].device.name
            );
        }
        self.require_deleted(at);
    }

    fn off(&self, at: usize) -> Vec<SyncCollection> {
        self.peers[at]
            .kinds()
            .into_iter()
            .filter(|(_, state)| *state == KindState::Off)
            .map(|(kind, _)| kind)
            .collect()
    }

    /// A round, during which the person goes on. `true` if they did.
    fn sync(&mut self, at: usize) -> bool {
        let mut pauses = Dice(self.people.dice.below(1 << 30) as u64 | 1);
        let (world, people) = (&self.world, &mut self.people);
        let mut acted = false;
        let _may_be_cut = run_paused(
            world,
            &mut self.peers[at],
            move |_| pauses.chance(6),
            true,
            || {
                if people.dice.chance(60) {
                    acted = true;
                    people.act(at);
                }
            },
        );

        acted
    }

    fn observe_deleting(&mut self, at: usize) {
        for (kind, state) in self.peers[at].kinds() {
            let KindState::Deleting { .. } = state else {
                continue;
            };
            let saved = self.peers[at]
                .device
                .tracking
                .preferences()
                .expect("preferences")
                .expect("saved");
            let generation = Preferences::from_saved(&saved)
                .expect("choice")
                .of(kind)
                .generation;
            self.deleting.insert((at, kind), generation);
        }
    }

    /// Once a device finished deleting a kind, the account holds nothing of it,
    /// unless another device chose again meanwhile.
    fn require_deleted(&mut self, at: usize) {
        self.observe_deleting(at);
        for (kind, state) in self.peers[at].kinds() {
            if matches!(state, KindState::Deleting { .. }) {
                continue;
            }
            let Some(generation) = self.deleting.remove(&(at, kind)) else {
                continue;
            };
            let Some((query, snippet)) = account_choice(&self.world, &self.peers[at]) else {
                continue;
            };
            let chosen = if kind == QUERY { query } else { snippet };
            if state == KindState::Off && chosen == (false, generation) {
                assert_eq!(
                    every_live(&self.world, &self.peers[at], kind),
                    Vec::<String>::new(),
                    "seed {}: left in the account",
                    self.seed
                );
            }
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

        for _ in 0..30 {
            let at = self.people.dice.below(count);
            match self.people.dice.below(10) {
                0..=2 => self.people.act(at),
                3 if self.people.dice.chance(20) => rotate_keys(&self.world, &self.peers[0]),
                _ => self.operate(at),
            }
        }
        self.everything_on();
        self.check();
    }

    /// Without faults: both kinds on for the account and accepted everywhere.
    fn everything_on(&mut self) {
        for kind in SyncCollection::ALL {
            self.peers[0].sync(&self.world);
            self.peers[0]
                .set(&self.world, kind, Choice::On)
                .expect("on");
        }
        for at in 0..self.peers.len() {
            self.peers[at].sync(&self.world);
            let backup = self.backup(at);
            let preview = self.peers[at].preview(&self.world).expect("preview");
            self.peers[at]
                .accept(&self.world, &preview, &backup)
                .expect("accept");
            self.require_deleted(at);
        }
        let mut peers: Vec<&mut Peer> = self.peers.iter_mut().collect();
        settle(&self.world, &mut peers);
    }

    fn check(&self) {
        let held: Vec<Rows> = self.people.devices.iter().map(contents).collect();
        for other in &held[1..] {
            assert_eq!(&held[0], other, "the devices differ, seed {}", self.seed);
        }
        self.people.book.require_nothing_lost(&held);
        for peer in &self.peers {
            assert_eq!(
                peer.enabled(),
                [(QUERY, true), (SNIPPET, true)],
                "seed {}",
                self.seed
            );
        }
        let mut seen = BTreeSet::new();
        for content in held[0].values() {
            let whole = format!(
                "{}",
                String::from_utf8_lossy(&bytes(&Body::Item(content.clone())))
            );
            assert!(
                EQUAL.contains(&text(content).as_str()) || seen.insert(whole),
                "seed {}: {} is there twice",
                self.seed,
                text(content)
            );
        }
    }
}

impl People {
    fn devices_rows(&self, at: usize) -> Rows {
        contents(&self.devices[at])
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
