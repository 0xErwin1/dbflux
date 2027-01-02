//! The loop against the real client over its server double and a real database.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_storage::{RecordContent, SyncCollection};
use std::sync::{Arc, Mutex, atomic::AtomicBool, atomic::Ordering, mpsc};

use dbflux_sync_client::{
    flow::{revoke, rotate},
    records::{Change, Records},
    test_support::{Machine, Reply, Request, World, account, join},
};
use dbflux_sync_protocol::{CollectionName, LocalId, RecordHeader};
use zeroize::Zeroizing;

use super::*;
use crate::body::{Body, FORMAT, PREFERENCES, PREFERENCES_ID};
use crate::choice::{KindPreference, Preferences};
use crate::plan::tests::{Device, QUERY, SNIPPET, contents, query_content};

mod choice;
pub(super) mod cuts;
mod decide;
mod directions;
mod exchange;
mod first_sync;
mod goes_up;
mod limits;
mod names;
mod push;
mod refs;
pub(super) mod simulation;
mod ssh_tunnels;
mod waiting;

/// One installation: the items of its database and what sync keeps of it.
pub(super) struct Peer {
    pub(super) device: Device,
    pub(super) machine: Machine,
    pub(super) engine: Engine,
    /// Of the conflict copies.
    next_id: u32,
}

impl Peer {
    fn of(world: &World, machine: Machine, name: &'static str) -> Self {
        let engine = Engine::of(machine.host(world), world.space_of(), name).expect("engine");

        Self {
            device: Device::off(name),
            machine,
            engine,
            next_id: 0,
        }
    }

    /// Turns both kinds on, as accepting their first sync does.
    pub(super) fn enable(&self, world: &World) {
        for kind in SyncCollection::FIRST {
            self.enable_kind(world, kind, 0);
        }
    }

    pub(super) fn enable_kind(&self, world: &World, kind: SyncCollection, generation: i64) {
        let space = world.space_of().to_string();
        self.device
            .tracking
            .enable(&space, kind, generation)
            .expect("enable");
    }

    pub(super) fn run(&mut self, world: &World) -> Result<Round, Stopped> {
        self.run_between(world, || {})
    }

    /// A round that calls `between` each time it makes a conflict copy, which
    /// is after its snapshot and before it applies.
    pub(super) fn run_between(
        &mut self,
        world: &World,
        between: impl FnMut(),
    ) -> Result<Round, Stopped> {
        run_round(
            &mut self.engine,
            &self.machine,
            world,
            &mut self.device.tracking,
            (self.device.name, &mut self.next_id),
            between,
        )
    }

    pub(super) fn sync(&mut self, world: &World) -> Round {
        self.run(world).expect("round")
    }

    pub(super) fn items(&self) -> BTreeMap<(SyncCollection, String), RecordContent> {
        contents(&self.device)
    }

    /// The bodies of the queries and snippets, sorted.
    pub(super) fn texts(&self) -> Vec<String> {
        let mut texts: Vec<String> = self.items().values().map(text).collect();
        texts.sort();
        texts
    }

    pub(super) fn pending(&self) -> usize {
        self.device.snapshot().pending.len()
    }

    pub(super) fn enabled(&self) -> Vec<(SyncCollection, bool)> {
        self.device
            .tracking
            .enabled()
            .expect("enabled")
            .into_iter()
            .map(|kind| (kind.collection, kind.first_sync_done))
            .collect()
    }

    pub(super) fn open_commits(&self) -> usize {
        self.device.tracking.sent().expect("sent").len()
    }

    pub(super) fn unread(&self) -> Vec<String> {
        self.device.tracking.unread(None, 10_000).expect("unread")
    }
}

/// Over the parts of a [`Peer`] that can cross threads.
fn run_round(
    engine: &mut Engine,
    machine: &Machine,
    world: &World,
    tracking: &mut ChangeTracking,
    (name, next): (&str, &mut u32),
    mut between: impl FnMut(),
) -> Result<Round, Stopped> {
    let mut replica = machine.replica(world);
    let mut session = machine.session(world);

    engine.round_with_ids(&mut replica, &mut session, tracking, &mut || {
        between();
        *next += 1;
        format!("copy-{name}-{next}")
    })
}

pub(super) fn text(content: &RecordContent) -> String {
    match content {
        RecordContent::SavedSqlQuery(query) => query.sql.clone(),
        RecordContent::Snippet(snippet) => snippet.body.clone(),
        RecordContent::SshTunnel(tunnel) => tunnel.host.clone(),
    }
}

/// An account of `names`, both kinds still off on each.
pub(super) fn devices(names: &[&'static str]) -> (World, Vec<Peer>) {
    let (world, first, _words) = account();
    let others: Vec<Machine> = names.iter().skip(1).map(|_| join(&world, &first)).collect();
    let peers = std::iter::once(first)
        .chain(others)
        .zip(names)
        .map(|(machine, name)| Peer::of(&world, machine, name))
        .collect();

    (world, peers)
}

pub(super) fn one() -> (World, Peer) {
    let (world, mut peers) = devices(&["laptop"]);
    let laptop = peers.pop().expect("laptop");
    laptop.enable(&world);

    (world, laptop)
}

/// A laptop and a phone with both kinds on.
pub(super) fn two() -> (World, Peer, Peer) {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let phone = peers.pop().expect("phone");
    let laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    phone.enable(&world);

    (world, laptop, phone)
}

/// Rounds of every device until none has anything left or brings anything.
pub(super) fn settle(world: &World, peers: &mut [&mut Peer]) {
    let mut last = Vec::new();
    for _ in 0..8 {
        // A device that only pushes reports nothing changed, so the feed has to
        // stand still too.
        let before = head(world, peers[0]);
        last = peers.iter_mut().map(|peer| peer.sync(world)).collect();
        if head(world, peers[0]) == before
            && last
                .iter()
                .all(|round| !round.left && round.changed.is_empty())
        {
            return;
        }
    }
    let pending: Vec<_> = peers
        .iter()
        .map(|peer| (peer.device.snapshot().pending, peer.open_commits()))
        .collect();
    panic!("never quiet: {last:?} {pending:?}");
}

/// The head of the feed.
pub(super) fn head(world: &World, peer: &Peer) -> u64 {
    let mut replica = peer.machine.replica(world);
    replica
        .pull(&mut peer.machine.session(world))
        .expect("pull");
    replica
        .space(&world.space_of())
        .expect("space")
        .1
        .head()
        .seq
}

fn header(collection: &str, id: &str, format: u32) -> RecordHeader {
    RecordHeader {
        collection: CollectionName::new(collection).expect("collection"),
        local_id: LocalId::new(id).expect("id"),
        format,
    }
}

/// Where the feed holds a record: its version and the commit that wrote it.
#[allow(clippy::unwrap_in_result)]
pub(super) fn in_feed(
    world: &World,
    peer: &Peer,
    collection: &str,
    id: &str,
) -> Option<(u64, u64)> {
    let records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    let record_id = records
        .record_id(&mut replica, &mut session, &header(collection, id, FORMAT))
        .expect("record id");
    let (_, feed) = replica.space(&world.space_of()).expect("space");

    feed.record(&record_id)
        .map(|state| (state.version, state.commit_seq))
}

/// The body of a record of the feed, as it is now.
pub(super) fn feed_body(world: &World, peer: &Peer, collection: &str, id: &str) -> Option<Vec<u8>> {
    let mut records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    let record_id = records
        .record_id(&mut replica, &mut session, &header(collection, id, FORMAT))
        .expect("record id");
    let (found, _) = records
        .again(&mut replica, &mut session, &[record_id])
        .expect("again");
    found
        .into_iter()
        .find(|record| record.record_id == record_id)
        .and_then(|record| record.body.map(|body| body.to_vec()))
}

/// Writes records into the account as another build or a person's other device
/// would, without the loop.
pub(super) fn write(world: &World, peer: &Peer, changes: &[(&str, &str, u32, Option<Vec<u8>>)]) {
    head(world, peer);
    let mut records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    let changes: Vec<Change> = changes
        .iter()
        .map(|(collection, id, format, body)| Change {
            header: header(collection, id, *format),
            body: body.clone().map(Zeroizing::new),
            base: in_feed(world, peer, collection, id).map_or(0, |(version, _)| version),
        })
        .collect();
    let prepared = records
        .prepare(&mut replica, &mut session, &changes)
        .expect("prepare");
    assert!(prepared.refused.is_empty());
    let commit = prepared.commit.expect("commit");
    assert_eq!(commit.changes().len(), changes.len());
    records
        .send(commit, &mut replica, &mut session)
        .expect("send");
}

pub(super) fn bytes(body: &Body) -> Vec<u8> {
    body.encode().expect("encode").to_vec()
}

pub(super) fn choice(saved_sql_query: (bool, i64), snippet: (bool, i64)) -> Vec<u8> {
    let kind = |(on, generation)| KindPreference { on, generation };

    bytes(&Body::Preferences(Preferences {
        saved_sql_query: kind(saved_sql_query),
        snippet: kind(snippet),
    }))
}

pub(super) fn write_choice(world: &World, peer: &Peer, body: Vec<u8>) {
    write(
        world,
        peer,
        &[(PREFERENCES, PREFERENCES_ID, FORMAT, Some(body))],
    );
}

/// Both sides of a few changes, ready for the laptop's next round: the phone
/// has pushed its own, so the laptop meets a conflict, a deletion, a new item
/// of each kind and a prefix it uses too.
pub(super) fn diverged() -> (World, Peer, Peer) {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "report", "base");
    laptop.device.query("q2", "old", "gone");
    laptop.device.query("q3", "kept", "kept");
    settle(&world, &mut [&mut laptop, &mut phone]);

    phone.device.set_sql("q1", "theirs");
    phone.device.query("q5", "new on phone", "from phone");
    phone.device.snippet("s2", "phone", "sel", "phone snippet");
    phone.sync(&world);

    laptop.device.set_sql("q1", "mine");
    laptop.device.delete_query("q2");
    laptop.device.set_sql("q3", "edited");
    laptop.device.query("q4", "new on laptop", "from laptop");
    laptop
        .device
        .snippet("s1", "laptop", "sel", "laptop snippet");

    (world, laptop, phone)
}

/// What [`diverged`] has to end in on every device, each thing once.
pub(super) const CONVERGED: [&str; 7] = [
    "edited",
    "from laptop",
    "from phone",
    "laptop snippet",
    "mine",
    "phone snippet",
    "theirs",
];

pub(super) fn assert_converged(world: &World, laptop: &mut Peer, phone: &mut Peer, context: &str) {
    settle(world, &mut [laptop, phone]);
    assert_eq!(laptop.items(), phone.items(), "{context}");
    assert_eq!(laptop.texts(), CONVERGED, "{context}");
    let mut prefixes: Vec<String> = laptop.device.prefixes().into_values().collect();
    prefixes.sort();
    assert_eq!(prefixes, ["sel", "sel-2"], "{context}");
    for peer in [laptop, phone] {
        assert_eq!(peer.pending(), 0, "{context}");
        assert_eq!(peer.open_commits(), 0, "{context}");
        assert_eq!(peer.unread(), Vec::<String>::new(), "{context}");
        assert_eq!(
            peer.enabled(),
            [(QUERY, true), (SNIPPET, true)],
            "{context}"
        );
    }
}

enum Paused {
    Reached,
    Done,
}

/// Says that the round is over, also if it panics.
struct Ends(mpsc::Sender<Paused>);

impl Drop for Ends {
    fn drop(&mut self) {
        let _gone = self.0.send(Paused::Done);
    }
}

/// A round of `peer` that waits before each request `at` picks, while `during`
/// runs on this thread. The requests `during` makes are not picked.
pub(super) fn run_meanwhile(
    world: &World,
    peer: &mut Peer,
    at: impl FnMut(&Request) -> bool + Send + 'static,
    during: impl FnMut(),
) -> Result<Round, Stopped> {
    run_paused(world, peer, at, false, during)
}

/// [`run_meanwhile`] that with `at_copies` also waits at each conflict copy,
/// between the snapshot and the apply.
pub(super) fn run_paused(
    world: &World,
    peer: &mut Peer,
    at: impl FnMut(&Request) -> bool + Send + 'static,
    at_copies: bool,
    during: impl FnMut(),
) -> Result<Round, Stopped> {
    let Peer {
        device,
        machine,
        engine,
        next_id,
    } = peer;
    let (name, tracking) = (device.name, &mut device.tracking);

    paused_while(world, at, during, move |wait| {
        run_round(engine, machine, world, tracking, (name, next_id), || {
            if at_copies {
                wait();
            }
        })
    })
}

/// Runs `call` on another thread. It waits before each request `at` picks, and
/// wherever it calls `wait`, while `during` runs on this one.
pub(super) fn paused_while<T: Send>(
    world: &World,
    mut at: impl FnMut(&Request) -> bool + Send + 'static,
    mut during: impl FnMut(),
    call: impl FnOnce(&dyn Fn()) -> T + Send,
) -> T {
    let (paused, pauses) = mpsc::channel();
    let (resume, resumed) = mpsc::channel::<()>();
    let armed = Arc::new(AtomicBool::new(true));
    let armed_there = armed.clone();
    let turn = Arc::new(Mutex::new((paused.clone(), resumed)));
    let wait = move || {
        if !armed_there.load(Ordering::SeqCst) {
            return;
        }
        let turn = turn.lock().expect("lock");
        if turn.0.send(Paused::Reached).is_ok() {
            let _gone = turn.1.recv();
        }
    };
    let wait = Arc::new(wait);
    let at_request = wait.clone();
    let at = Mutex::new(move |request: &Request| at(request));
    world.before_each_request(move |request| {
        if (at.lock().expect("lock"))(request) {
            at_request();
        }
    });

    let ran = std::thread::scope(|scope| {
        let running = scope.spawn(move || {
            let _ends = Ends(paused);
            call(&*wait)
        });
        let resume = resume;
        while matches!(pauses.recv(), Ok(Paused::Reached)) {
            armed.store(false, Ordering::SeqCst);
            during();
            armed.store(true, Ordering::SeqCst);
            if resume.send(()).is_err() {
                break;
            }
        }
        running.join().expect("call")
    });
    armed.store(false, Ordering::SeqCst);

    ran
}

/// Picks the request number `number`, counted from 1, among those `of` picks.
pub(super) fn nth(
    number: usize,
    of: impl Fn(&Request) -> bool + Send + 'static,
) -> impl FnMut(&Request) -> bool + Send + 'static {
    let mut seen = 0;

    move |request| {
        if !of(request) {
            return false;
        }
        seen += 1;
        seen == number
    }
}

pub(super) fn is_heads(request: &Request) -> bool {
    request.path == "/v1/heads"
}

/// A request to store a commit that does not arrive.
pub(super) fn never_arrives(world: &World) {
    world.answer_instead(|request| {
        (request.method == "POST" && request.path.ends_with("/commits")).then(Reply::dropped)
    });
}

/// Loses the commit of the next round of `peer` on the way.
pub(super) fn lose_commit(world: &World, peer: &mut Peer) {
    never_arrives(world);
    peer.run(world).expect_err("lost");
    world.honest_again();
    assert!(peer.open_commits() > 0);
}

/// The version the feed holds of a record.
pub(super) fn version(world: &World, peer: &Peer, collection: &str, id: &str) -> Option<u64> {
    in_feed(world, peer, collection, id).map(|(version, _)| version)
}
