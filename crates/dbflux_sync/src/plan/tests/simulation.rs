//! Devices over one feed, through cuts, lost answers, short pieces, rotations
//! and changes of the choice of kinds, checked each time everything is quiet.

use std::collections::BTreeSet;

use dbflux_storage::{KindChoice, PendingChange, SentChange};

use super::*;
use crate::choice::kind_steps;
use crate::push::push_order;

type Key = (SyncCollection, String);

/// Version, body and commit.
type Held = (u64, Option<Vec<u8>>, u64);

#[derive(Default)]
struct Feed {
    records: BTreeMap<Key, Held>,
    choice: Option<(u64, Preferences)>,
    head: u64,
    /// The text of each commit that was stored.
    stored: BTreeSet<String>,
}

struct Peer {
    device: Device,
    /// The pending items that a person changed here.
    by_person: BTreeSet<Key>,
    commits: u32,
}

/// What can go wrong in one attempt. Chances are percentages.
#[derive(Clone, Copy)]
struct Faults {
    cut: usize,
    /// Pulls and cannot push.
    offline: usize,
    /// The answer to a commit is lost.
    lose: usize,
    /// The most records in a piece, and changes in a commit.
    piece: usize,
    commit: usize,
    /// End the first sync only once the push is stored.
    late_end: bool,
}

const NO_FAULTS: Faults = Faults {
    cut: 0,
    offline: 0,
    lose: 0,
    piece: 1000,
    commit: 1000,
    late_end: false,
};

/// The body or SQL, which tells each thing a person wrote apart.
fn token(content: &RecordContent) -> String {
    match content {
        RecordContent::SavedSqlQuery(query) => query.sql.clone(),
        RecordContent::Snippet(snippet) => snippet.body.clone(),
        RecordContent::SshTunnel(tunnel) => tunnel.host.clone(),
    }
}

fn name(content: &RecordContent) -> String {
    match content {
        RecordContent::SavedSqlQuery(query) => query.name.clone(),
        RecordContent::Snippet(snippet) => snippet.name.clone(),
        RecordContent::SshTunnel(tunnel) => tunnel.name.clone(),
    }
}

impl Peer {
    fn new(device: Device) -> Self {
        Self {
            device,
            by_person: BTreeSet::new(),
            commits: 0,
        }
    }

    /// One attempt of the engine. `true` if it reached the head and pushed all.
    fn sync(&mut self, feed: &mut Feed, dice: &mut Dice, faults: Faults) -> bool {
        for sent in self.device.tracking.sent().expect("sent") {
            if feed.stored.contains(&sent.commit) {
                self.device.tracking.settle_sent(sent.id).expect("settle");
            } else {
                self.device.tracking.drop_sent(sent.id).expect("drop");
            }
        }
        self.choose(feed);

        if self.device.tracking.enabled().expect("enabled").is_empty() {
            return true;
        }
        if !self.pull(feed, dice, faults) {
            return false;
        }
        if !faults.late_end {
            self.device.finish_first_sync();
        }
        if dice.chance(faults.offline) {
            return false;
        }

        let order = push_order(&self.device.snapshot().pending);
        for part in [order.first, order.then] {
            for piece in part.chunks(faults.commit) {
                if !self.commit(feed, piece, dice, faults) {
                    return false;
                }
            }
        }
        self.device.finish_first_sync();

        true
    }

    /// Plans and applies the feed piece by piece. `false` if it was cut.
    fn pull(&mut self, feed: &Feed, dice: &mut Dice, faults: Faults) -> bool {
        let enabled = self.device.tracking.enabled().expect("enabled");
        let position = if enabled.iter().any(|kind| !kind.first_sync_done) {
            0
        } else {
            self.device.tracking.feed_position().expect("position") as u64
        };
        let mut due: Vec<_> = feed
            .records
            .iter()
            .filter(|(_, record)| record.2 > position)
            .collect();
        due.sort_by_key(|(key, record)| (record.2, (*key).clone()));

        let mut at = 0;
        while at < due.len() {
            // A piece ends where a commit does.
            let mut to = (at + 1 + dice.below(faults.piece)).min(due.len());
            while to < due.len() && due[to].1.2 == due[to - 1].1.2 {
                to += 1;
            }
            let records: Vec<Record> = due[at..to]
                .iter()
                .map(|((kind, id), (version, body, _))| {
                    raw_record(kind.name(), id, FORMAT, *version, body.as_deref())
                })
                .collect();

            let plan = self.device.plan_of(&records, &[], due[to - 1].1.2);
            self.require_conflicts_by_a_person(&plan);
            self.device
                .tracking
                .apply(&plan.batch)
                .unwrap_or_else(|error| panic!("refused {error}: {:?}", plan.batch.operations));
            self.forget_clean();
            at = to;
            if dice.chance(faults.cut) {
                return false;
            }
        }

        true
    }

    /// A copy is made of what a person changed, or during a first sync of what
    /// this device held while it was not syncing.
    fn require_conflicts_by_a_person(&self, plan: &Plan) {
        let enabled = self.device.tracking.enabled().expect("enabled");
        for notice in &plan.notices {
            let Notice::Conflict { collection, id, .. } = notice else {
                continue;
            };
            let in_first_sync = enabled
                .iter()
                .any(|kind| kind.collection == *collection && !kind.first_sync_done);
            assert!(
                in_first_sync || self.by_person.contains(&(*collection, id.clone())),
                "a copy of {id} that no person caused on {}",
                self.device.name
            );
        }
    }

    fn forget_clean(&mut self) {
        let pending: BTreeSet<Key> = self
            .device
            .snapshot()
            .pending
            .into_iter()
            .map(|change| (change.collection, change.record_id))
            .collect();
        self.by_person.retain(|key| pending.contains(key));
    }

    /// `false` if no answer came.
    fn commit(
        &mut self,
        feed: &mut Feed,
        piece: &[PendingChange],
        dice: &mut Dice,
        faults: Faults,
    ) -> bool {
        let items = contents(&self.device);
        let mut sent = Vec::new();
        let mut writes = Vec::new();
        for change in piece {
            let key = (change.collection, change.record_id.clone());
            let version = feed.records.get(&key).map_or(0, |record| record.0) + 1;
            assert_eq!(
                version as i64 - 1,
                change.synced_version,
                "base of {key:?} on {}",
                self.device.name
            );
            let body = (!change.deleted).then(|| Body::Item(items[&key].clone()));
            let digest = body.as_ref().map(|body| body.digest().expect("digest"));
            let bytes = body.map(|body| body.encode().expect("encode").to_vec());
            writes.push((key, version, bytes));
            sent.push(SentChange {
                change: change.clone(),
                version: version as i64,
                digest,
            });
        }

        self.commits += 1;
        let text = format!("{}-{}", self.device.name, self.commits);
        let id = self.device.tracking.save_sent(&text, &sent).expect("save");
        let lost = dice.chance(faults.lose);
        if lost && dice.chance(50) {
            return false;
        }
        feed.head += 1;
        for (key, version, bytes) in writes {
            feed.records.insert(key, (version, bytes, feed.head));
        }
        feed.stored.insert(text);
        if lost {
            return false;
        }

        self.device.tracking.settle_sent(id).expect("settle");
        self.forget_clean();
        // Nothing came in between, so its own commit is applied.
        self.device.apply(&RemoteBatch {
            space_id: SPACE.into(),
            feed_position: feed.head as i64,
            ..RemoteBatch::default()
        });

        true
    }

    /// The person accepts every first sync at once.
    fn choose(&self, feed: &Feed) {
        let enabled = self.device.tracking.enabled().expect("enabled");
        let account = feed.choice.map(|(_, preferences)| preferences);
        let choices: Vec<KindChoice> = kind_steps(account.as_ref(), &enabled)
            .into_iter()
            .map(|(collection, step)| match step {
                KindStep::TurnOff => KindChoice::Disable { collection },
                KindStep::FirstSync { generation } => KindChoice::Enable {
                    collection,
                    generation,
                },
            })
            .collect();
        let state = feed.choice.map(|(version, preferences)| {
            saved_choice(version as i64, &Body::Preferences(preferences))
        });
        self.device
            .tracking
            .choose(SPACE, &choices, state)
            .expect("choose");
    }

    fn follows(&self, feed: &Feed) -> bool {
        let enabled = self.device.tracking.enabled().expect("enabled");
        let account = feed.choice.map(|(_, preferences)| preferences);
        kind_steps(account.as_ref(), &enabled).is_empty()
    }

    fn syncs(&self, kind: SyncCollection) -> bool {
        let enabled = self.device.tracking.enabled().expect("enabled");
        enabled.iter().any(|on| on.collection == kind)
    }
}

/// Few prefixes, some with the suffixes sync gives, so that they collide.
const PREFIXES: [&str; 5] = ["p", "q", "p-2", "p-3", "r"];

fn put_local(device: &Device, key: &Key, name: &str, prefix: &str, token: &str) {
    if key.0 == QUERY {
        device.query(&key.1, name, token);
    } else {
        device.snippet(&key.1, name, prefix, token);
    }
}

fn delete_local(device: &Device, key: &Key) {
    if key.0 == QUERY {
        device.delete_query(&key.1);
    } else {
        device.sql("DELETE FROM snp_snippets WHERE id = ?1", &[&key.1]);
    }
}

/// What the people of a simulation wrote, and what they replaced or deleted
/// since.
#[derive(Default)]
pub(crate) struct Book {
    next: usize,
    written: BTreeSet<String>,
    dead: BTreeSet<String>,
}

fn free_prefix(device: &Device, dice: &mut Dice) -> Option<&'static str> {
    let taken: BTreeSet<String> = device.prefixes().into_values().collect();
    let start = dice.below(PREFIXES.len());
    (0..PREFIXES.len())
        .map(|step| PREFIXES[(start + step) % PREFIXES.len()])
        .find(|prefix| !taken.contains(*prefix))
}

impl Book {
    fn fresh(&mut self) -> String {
        self.next += 1;
        let token = format!("t{}", self.next);
        self.written.insert(token.clone());
        token
    }

    /// A new item, or with `equal` one that another device may hold too.
    pub(crate) fn create(
        &mut self,
        device: &Device,
        by_person: &mut BTreeSet<Key>,
        dice: &mut Dice,
        equal: Option<(&str, &str, &str)>,
    ) {
        let kind = SyncCollection::FIRST[dice.below(2)];
        self.next += 1;
        let key = (kind, format!("{:02}-{}", dice.below(90), self.next));
        let (name, prefix, token) = match equal {
            Some((name, prefix, token)) => {
                let prefixes = device.prefixes();
                if kind == SNIPPET && prefixes.values().any(|taken| taken == prefix) {
                    return;
                }
                self.written.insert(token.into());
                (name, prefix, token.to_string())
            }
            None => {
                let Some(prefix) = free_prefix(device, dice) else {
                    return;
                };
                ("n", prefix, self.fresh())
            }
        };
        put_local(device, &key, name, prefix, &token);
        by_person.insert(key);
    }

    /// One change a person makes.
    pub(crate) fn act(&mut self, device: &Device, by_person: &mut BTreeSet<Key>, dice: &mut Dice) {
        let items: Vec<_> = contents(device).into_iter().collect();
        if items.is_empty() || dice.chance(15) {
            return self.create(device, by_person, dice, None);
        }
        let (key, content) = items[dice.below(items.len())].clone();
        match dice.below(7) {
            0 | 1 => {
                self.dead.insert(token(&content));
                let token = self.fresh();
                let sql = if key.0 == QUERY {
                    "UPDATE st_saved_queries SET sql = ?2 WHERE id = ?1"
                } else {
                    "UPDATE snp_snippets SET body = ?2 WHERE id = ?1"
                };
                device.sql(sql, &[&key.1, &token]);
            }
            2 => {
                self.dead.insert(token(&content));
                delete_local(device, &key);
            }
            // Deleted and made again under its id.
            3 => {
                self.dead.insert(token(&content));
                delete_local(device, &key);
                let Some(prefix) = free_prefix(device, dice) else {
                    return;
                };
                let token = self.fresh();
                put_local(device, &key, &name(&content), prefix, &token);
            }
            4 if key.0 == SNIPPET => {
                let Some(prefix) = free_prefix(device, dice) else {
                    return;
                };
                let set = "UPDATE snp_snippets SET prefix = ?2 WHERE id = ?1";
                device.sql(set, &[&key.1, prefix]);
            }
            5 if key.0 == SNIPPET => {
                return trade_prefixes(device, by_person, &items, &key, &content);
            }
            _ => return,
        }
        by_person.insert(key);
    }

    /// Whether a person replaced or deleted it.
    pub(crate) fn is_dead(&self, token: &str) -> bool {
        self.dead.contains(token)
    }

    /// Every body that was written is on a device, unless a person replaced or
    /// deleted it.
    pub(crate) fn require_nothing_lost(&self, held: &[BTreeMap<Key, RecordContent>]) {
        let present: BTreeSet<String> = held.iter().flat_map(|h| h.values().map(token)).collect();
        for token in &self.written {
            assert!(
                self.dead.contains(token) || present.contains(token),
                "lost {token}"
            );
        }
    }
}

fn trade_prefixes(
    device: &Device,
    by_person: &mut BTreeSet<Key>,
    items: &[(Key, RecordContent)],
    key: &Key,
    content: &RecordContent,
) {
    let other = items.iter().find(|(k, _)| k.0 == SNIPPET && k != key);
    let (Some((other, RecordContent::Snippet(theirs))), RecordContent::Snippet(mine)) =
        (other, content)
    else {
        return;
    };
    let set = "UPDATE snp_snippets SET prefix = ?2 WHERE id = ?1";
    device.sql(set, &[&key.1, "tmp"]);
    device.sql(set, &[&other.1, &mine.prefix]);
    device.sql(set, &[&key.1, &theirs.prefix]);
    by_person.extend([key.clone(), other.clone()]);
}

struct World {
    feed: Feed,
    peers: Vec<Peer>,
    book: Book,
}

impl World {
    fn new(devices: Vec<Device>) -> Self {
        Self {
            feed: Feed::default(),
            peers: devices.into_iter().map(Peer::new).collect(),
            book: Book::default(),
        }
    }

    fn create(&mut self, at: usize, dice: &mut Dice, equal: Option<(&str, &str, &str)>) {
        let peer = &mut self.peers[at];
        self.book
            .create(&peer.device, &mut peer.by_person, dice, equal);
    }

    fn act(&mut self, at: usize, dice: &mut Dice) {
        let peer = &mut self.peers[at];
        self.book.act(&peer.device, &mut peer.by_person, dice);
    }

    fn rotate(&mut self) {
        self.feed.head += 1;
        for record in self.feed.records.values_mut() {
            record.0 += 1;
            record.2 = self.feed.head;
        }
        if let Some(choice) = &mut self.feed.choice {
            choice.0 += 1;
        }
    }

    /// A kind turned on or off for the account, with or without deletion.
    fn turn(&mut self, kind: SyncCollection, on: bool, delete: bool) {
        let (version, mut choice) = self.feed.choice.unwrap_or_default();
        let slot = if kind == QUERY {
            &mut choice.saved_sql_query
        } else {
            &mut choice.snippet
        };
        if slot.on == on {
            return;
        }
        *slot = KindPreference {
            on,
            generation: slot.generation + i64::from(on || delete),
        };
        self.feed.head += 1;
        self.feed.choice = Some((version + 1, choice));
        if delete {
            self.feed.head += 1;
            for ((of, _), record) in &mut self.feed.records {
                if *of == kind && record.1.is_some() {
                    *record = (record.0 + 1, None, self.feed.head);
                }
            }
        }
    }

    /// Syncs everyone without faults until nothing moves, then checks.
    fn settle(&mut self) {
        let mut no_dice = Dice(1);
        for _ in 0..30 {
            let before = self.feed.head;
            let mut all = true;
            for peer in &mut self.peers {
                all &= peer.sync(&mut self.feed, &mut no_dice, NO_FAULTS);
                all &= peer.follows(&self.feed);
            }
            if all && before == self.feed.head {
                return self.check();
            }
        }
        panic!("never quiet");
    }

    /// The devices and the feed hold the same, and nothing written is lost.
    fn check(&self) {
        let held: Vec<_> = self.peers.iter().map(|p| contents(&p.device)).collect();
        for kind in SyncCollection::FIRST {
            if !self.peers.iter().all(|peer| peer.syncs(kind)) {
                continue;
            }
            let of = |all: &BTreeMap<Key, RecordContent>| {
                all.iter()
                    .filter(|(key, _)| key.0 == kind)
                    .map(|(key, content)| (key.clone(), content.clone()))
                    .collect::<Vec<_>>()
            };
            for other in &held[1..] {
                assert_eq!(of(&held[0]), of(other), "the devices differ");
            }
            for (key, content) in of(&held[0]) {
                let bytes = Body::Item(content).encode().expect("encode");
                let feed = self.feed.records[&key].1.as_deref();
                assert!(
                    feed == Some(bytes.as_slice()),
                    "the feed differs on {key:?}"
                );
            }
        }
        self.book.require_nothing_lost(&held);
    }

    fn run(&mut self, dice: &mut Dice, faults: Faults, kinds: bool) {
        let count = self.peers.len();
        for at in 0..count {
            if dice.chance(50) {
                let prefix = dice.one(&PREFIXES);
                self.peers[at].device.built_in("bi", prefix);
            }
            for _ in 0..dice.below(5) {
                self.create(at, dice, None);
            }
            for equal in [("e", "q", "eq1"), ("e", "r", "eq2"), ("e", "q", "eq1")] {
                if dice.chance(50) {
                    self.create(at, dice, Some(equal));
                }
            }
        }

        for _ in 0..3 {
            for _ in 0..24 {
                let at = dice.below(count);
                match dice.below(10) {
                    0..=4 => self.act(at, dice),
                    5 if dice.chance(30) => self.rotate(),
                    6 if kinds && dice.chance(50) => {
                        let kind = SyncCollection::FIRST[dice.below(2)];
                        let (on, delete) = (dice.chance(50), dice.chance(50));
                        self.turn(kind, on, delete && !on);
                    }
                    _ => {
                        self.peers[at].sync(&mut self.feed, dice, faults);
                    }
                }
            }
            self.settle();
        }
    }
}

fn simulate(seeds: std::ops::RangeInclusive<u64>, names: &[&'static str], kinds: bool) {
    let mut devices: Vec<Device> = names.iter().map(|name| Device::off(name)).collect();

    for seed in seeds {
        devices.iter().for_each(reset);
        let mut world = World::new(std::mem::take(&mut devices));
        let dice = &mut Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let faults = Faults {
            cut: 10,
            offline: 40,
            lose: 20,
            piece: 1 + dice.below(4),
            commit: 1 + dice.below(3),
            late_end: kinds,
        };

        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            world.run(dice, faults, kinds);
        }));
        if let Err(panic) = outcome {
            eprintln!("seed {seed} of {} devices, kinds {kinds}", names.len());
            std::panic::resume_unwind(panic);
        }
        devices = world.peers.into_iter().map(|peer| peer.device).collect();
    }
}

#[test]
fn two_devices_end_with_the_same_items_and_no_copy_nobody_caused() {
    simulate(1..=20, &["a", "b"], false);
}

#[test]
fn three_devices_end_with_the_same_items_and_no_copy_nobody_caused() {
    simulate(1..=20, &["a", "b", "c"], false);
}

#[test]
fn devices_follow_kinds_turned_off_and_on() {
    simulate(1..=20, &["a", "b", "c"], true);
}
