//! The names of the devices, and that their records disturb nothing else.

use std::sync::{Arc, Mutex};

use dbflux_storage::RemoteBatch;
use dbflux_sync_protocol::{DeviceId, DeviceName, DeviceSystem, RecordId};

use super::exchange::rotate_keys;
use super::*;
use crate::body::DeviceInfo;

const NAMES: &str = "device_info";
const LINUX: DeviceSystem = DeviceSystem::Linux;
/// Requests of a call that finds nothing new: two to log in, the heads and two
/// for the keys.
const UNCHANGED: usize = 5;

fn name(text: &str) -> DeviceName {
    DeviceName::new(text).expect("name")
}

fn info(text: &str, system: DeviceSystem) -> DeviceInfo {
    DeviceInfo {
        name: name(text),
        system,
    }
}

fn id(world: &World, peer: &Peer) -> DeviceId {
    peer.machine.member(world).device_id
}

fn call(
    world: &World,
    peer: &mut Peer,
    text: &str,
    system: DeviceSystem,
) -> Result<(), RoundError> {
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    peer.engine
        .name_device(&mut replica, &mut session, &name(text), system)
}

fn named(world: &World, peer: &mut Peer, text: &str) {
    call(world, peer, text, LINUX).expect("name");
}

fn ask(world: &World, peer: &mut Peer) -> Result<BTreeMap<DeviceId, DeviceInfo>, RoundError> {
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    peer.engine.device_names(&mut replica, &mut session)
}

fn names(world: &World, peer: &mut Peer) -> BTreeMap<DeviceId, DeviceInfo> {
    ask(world, peer).expect("names")
}

fn name_version(world: &World, peer: &Peer, of: DeviceId) -> Option<u64> {
    version(world, peer, NAMES, &of.to_string())
}

fn restart(world: &World, peer: &mut Peer) {
    let host = peer.machine.host(world);
    peer.engine = Engine::of(host, world.space_of(), peer.device.name).expect("engine");
}

/// How many requests `call` makes, and how many records each of its requests
/// for envelopes is answered with.
fn asked(world: &World, call: impl FnOnce()) -> (usize, Vec<usize>) {
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let seen = bodies.clone();
    world.tamper_replies(move |request, reply| {
        if request.path.ends_with("/envelopes/read") {
            let body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
            let records = body["records"].as_array().expect("records").len();
            seen.lock().expect("lock").push(records);
        }
        reply
    });
    let before = world.requests();
    call();
    world.honest_again();
    let envelopes = bodies.lock().expect("lock").clone();

    (world.requests() - before, envelopes)
}

fn record_of(world: &World, peer: &Peer, of: DeviceId) -> RecordId {
    let records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);

    records
        .record_id(
            &mut replica,
            &mut session,
            &header(NAMES, &of.to_string(), FORMAT),
        )
        .expect("record id")
}

/// The server no longer gives this record.
fn keep_back(world: &World, record_id: RecordId) {
    keep_back_for(world, record_id, usize::MAX);
}

/// The next `answers` requests for envelopes do not give this record.
fn keep_back_for(world: &World, record_id: RecordId, answers: usize) {
    let kept = serde_json::json!(record_id);
    let left = Mutex::new(answers);
    world.tamper_replies(move |request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let mut left = left.lock().expect("lock");
        if *left == 0 {
            return reply;
        }
        *left -= 1;
        let body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        let given: Vec<_> = body["records"]
            .as_array()
            .expect("records")
            .iter()
            .filter(|record| record["record_id"] != kept)
            .collect();
        Reply::json(serde_json::json!({ "records": given }))
    });
}

#[test]
fn a_device_writes_its_name_once_and_not_again_while_nothing_changed() {
    let (world, mut laptop) = one();

    named(&world, &mut laptop, "Desk");
    let own = id(&world, &laptop);
    assert_eq!(name_version(&world, &laptop, own), Some(1));
    let commits = world.commit_bodies().len();
    let (_, envelopes) = asked(&world, || named(&world, &mut laptop, "Desk"));
    assert_eq!(envelopes, [1]);
    let again = asked(&world, || named(&world, &mut laptop, "Desk"));

    assert_eq!(again, (UNCHANGED, Vec::new()));
    assert_eq!(world.commit_bodies().len(), commits);
    assert_eq!(name_version(&world, &laptop, own), Some(1));
    assert_eq!(names(&world, &mut laptop)[&own], info("Desk", LINUX));
}

#[test]
fn a_changed_name_or_system_is_written_over() {
    let (world, mut laptop, mut phone) = two();
    let own = id(&world, &laptop);
    named(&world, &mut laptop, "Desk");
    assert_eq!(names(&world, &mut phone)[&own], info("Desk", LINUX));

    named(&world, &mut laptop, "Study");
    assert_eq!(names(&world, &mut phone)[&own], info("Study", LINUX));
    call(&world, &mut laptop, "Study", DeviceSystem::Macos).expect("name");

    assert_eq!(name_version(&world, &laptop, own), Some(3));
    let seen = names(&world, &mut phone);
    assert_eq!(seen[&own], info("Study", DeviceSystem::Macos));
}

#[test]
fn devices_see_each_other_and_ask_only_for_what_changed() {
    let (world, mut peers) = devices(&["laptop", "phone", "tablet"]);
    let ids: Vec<DeviceId> = peers.iter().map(|peer| id(&world, peer)).collect();
    for peer in &mut peers {
        let text = peer.device.name;
        named(&world, peer, text);
    }
    let mut laptop = peers.remove(0);
    let mut phone = peers.remove(0);
    restart(&world, &mut laptop);

    let mut seen = BTreeMap::new();
    let first = asked(&world, || seen = names(&world, &mut laptop));
    let second = asked(&world, || assert_eq!(names(&world, &mut laptop), seen));
    named(&world, &mut phone, "pocket");
    let third = asked(&world, || seen = names(&world, &mut laptop));

    assert_eq!(first.1, [3]);
    assert_eq!(second, (UNCHANGED, Vec::new()));
    assert_eq!(third.1, [1]);
    // The new commits, then the heads, the keys and one request of envelopes.
    assert_eq!((first.0, third.0), (UNCHANGED + 5, UNCHANGED + 5));
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[&ids[0]], info("laptop", LINUX));
    assert_eq!(seen[&ids[1]], info("pocket", LINUX));
    assert_eq!(seen[&ids[2]], info("tablet", LINUX));
}

#[test]
fn after_a_restart_the_names_are_there_and_nothing_is_written_again() {
    let (world, mut laptop, mut phone) = two();
    named(&world, &mut laptop, "Desk");
    named(&world, &mut phone, "Pocket");
    let before = names(&world, &mut laptop);
    let commits = world.commit_bodies().len();

    restart(&world, &mut laptop);
    named(&world, &mut laptop, "Desk");

    assert_eq!(names(&world, &mut laptop), before);
    assert_eq!(before.len(), 2);
    assert_eq!(world.commit_bodies().len(), commits);
}

#[test]
fn a_rotation_seals_a_name_again_and_it_says_the_same() {
    let (world, mut laptop, mut phone) = two();
    let own = id(&world, &laptop);
    named(&world, &mut laptop, "Desk");
    let before = names(&world, &mut phone);
    assert_eq!(before[&own], info("Desk", LINUX));
    rotate_keys(&world, &phone);
    let commits = world.commit_bodies().len();

    named(&world, &mut laptop, "Desk");

    assert_eq!(names(&world, &mut phone), before);
    assert_eq!(world.commit_bodies().len(), commits);
    assert_eq!(name_version(&world, &laptop, own), Some(2));
}

/// What another device can leave under the id of a name.
fn unusable() -> [(&'static str, u32, Option<Vec<u8>>); 6] {
    let body = |text: &str| Some(text.as_bytes().to_vec());
    let long = format!(r#"{{"name":"{}","system":"linux"}}"#, "a".repeat(65));

    [
        ("not json", FORMAT, body("nonsense")),
        ("an array", FORMAT, body(r#"["a","linux"]"#)),
        (
            "a control character",
            FORMAT,
            body(r#"{"name":"a\u001b","system":"linux"}"#),
        ),
        ("too long", FORMAT, body(&long)),
        (
            "a newer format",
            FORMAT + 1,
            body(r#"{"name":"a","system":"linux"}"#),
        ),
        ("deleted", FORMAT, None),
    ]
}

/// Writes `body` as the name of `of`, a tombstone over one that was there.
fn leave(world: &World, by: &Peer, of: DeviceId, format: u32, body: Option<Vec<u8>>) {
    let local = of.to_string();
    if body.is_none() {
        write(world, by, &[(NAMES, &local, FORMAT, Some(b"x".to_vec()))]);
    }
    write(world, by, &[(NAMES, &local, format, body)]);
}

#[test]
fn a_record_that_says_no_name_is_no_failure() {
    for (what, format, body) in unusable() {
        let (world, mut laptop, mut phone) = two();
        named(&world, &mut laptop, "Desk");
        let theirs = id(&world, &phone);
        leave(&world, &laptop, theirs, format, body);

        let seen = names(&world, &mut laptop);
        let commits = world.commit_bodies().len();
        named(&world, &mut phone, "Pocket");

        assert_eq!(seen.len(), 1, "{what}");
        // A newer format is never written over.
        let written = world.commit_bodies().len() - commits;
        assert_eq!(written, usize::from(format == FORMAT), "{what}");
        let known = names(&world, &mut laptop).contains_key(&theirs);
        assert_eq!(known, format == FORMAT, "{what}");
    }
}

#[test]
fn a_name_the_server_keeps_back_is_no_failure() {
    let (world, mut laptop, mut phone) = two();
    named(&world, &mut laptop, "Desk");
    named(&world, &mut phone, "Pocket");
    let theirs = id(&world, &phone);
    keep_back(&world, record_of(&world, &laptop, theirs));

    let seen = names(&world, &mut laptop);
    let commits = world.commit_bodies().len();
    named(&world, &mut phone, "Other");

    assert_eq!(seen.len(), 1);
    assert!(!seen.contains_key(&theirs));
    assert_eq!(world.commit_bodies().len(), commits);
    world.honest_again();
    assert_eq!(names(&world, &mut laptop)[&theirs], info("Pocket", LINUX));
}

#[test]
fn a_full_space_or_a_retry_later_is_no_failure() {
    let (world, mut laptop) = one();
    let own = id(&world, &laptop);
    world.limit_commits(Some(0));
    named(&world, &mut laptop, "Desk");
    assert_eq!(name_version(&world, &laptop, own), None);
    world.limit_commits(None);

    world.answer_instead(|request| {
        (request.method == "POST" && request.path.ends_with("/commits"))
            .then(|| Reply::error(429, "too_many_requests"))
    });
    named(&world, &mut laptop, "Desk");
    world.honest_again();
    assert_eq!(name_version(&world, &laptop, own), None);

    named(&world, &mut laptop, "Desk");
    assert_eq!(name_version(&world, &laptop, own), Some(1));
}

#[test]
fn a_name_that_lost_its_place_in_the_feed_is_written_by_the_next_call() {
    let (world, mut laptop, mut phone) = two();
    let own = id(&world, &laptop);
    let commit = |request: &Request| request.method == "POST" && request.path.ends_with("/commits");

    let Peer {
        machine, engine, ..
    } = &mut laptop;

    let ran = paused_while(
        &world,
        nth(1, commit),
        || {
            phone.device.query("q1", "n", "first");
            phone.sync(&world);
        },
        |_| {
            let mut replica = machine.replica(&world);
            let mut session = machine.session(&world);
            engine.name_device(&mut replica, &mut session, &name("Desk"), LINUX)
        },
    );

    ran.expect("name");
    world.honest_again();
    assert_eq!(name_version(&world, &laptop, own), None);
    named(&world, &mut laptop, "Desk");
    assert_eq!(name_version(&world, &laptop, own), Some(1));
}

#[test]
fn a_revoked_device_keeps_its_name() {
    let (world, mut laptop, mut phone) = two();
    named(&world, &mut phone, "Pocket");
    let theirs = id(&world, &phone);
    let mut replica = laptop.machine.replica(&world);
    let mut session = laptop.machine.session(&world);
    revoke::start(
        laptop.machine.host(&world),
        theirs,
        &mut replica,
        &mut session,
    )
    .expect("start")
    .revoke(false)
    .expect("decide")
    .run(&mut replica, &mut session)
    .expect("revoke");

    assert_eq!(names(&world, &mut laptop)[&theirs], info("Pocket", LINUX));
    restart(&world, &mut laptop);
    assert_eq!(names(&world, &mut laptop)[&theirs], info("Pocket", LINUX));
}

fn cut_while_naming(left: usize, done: bool) -> bool {
    let (world, mut laptop, mut phone) = two();
    let own = id(&world, &laptop);
    named(&world, &mut phone, "Pocket");
    let context = format!("cut {left}, done {done}");
    world.cut_after(left, done);

    let ran =
        call(&world, &mut laptop, "Desk", LINUX).and_then(|()| ask(&world, &mut laptop).map(drop));

    let unreached = world.cut_pending();
    assert!(unreached || ran.is_err() || done, "{context}");
    named(&world, &mut laptop, "Desk");
    assert_eq!(name_version(&world, &laptop, own), Some(1), "{context}");
    let seen = names(&world, &mut phone);
    assert_eq!(seen[&own], info("Desk", LINUX), "{context}");
    assert_eq!(names(&world, &mut laptop), seen, "{context}");

    unreached
}

#[test]
fn a_call_goes_on_after_a_cut_at_any_request() {
    for done in [false, true] {
        let mut left = 0;
        while !cut_while_naming(left, done) {
            left += 1;
        }
        assert!(left > 6, "only {left} requests");
    }
}

fn quiet(round: &Round, peer: &Peer, context: &str) {
    assert!(round.notices.is_empty(), "{context}: {:?}", round.notices);
    assert!(!round.left && round.held.is_empty(), "{context}: {round:?}");
    assert_eq!(peer.unread(), Vec::<String>::new(), "{context}");
}

/// A laptop with a synced query, and a name of the phone that the laptop has
/// not pulled yet.
fn with_a_name(format: u32, body: Option<Vec<u8>>) -> (World, Peer, Peer) {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "n", "one");
    settle(&world, &mut [&mut laptop, &mut phone]);
    leave(&world, &phone, id(&world, &phone), format, body);

    (world, laptop, phone)
}

fn usable_and_not() -> Vec<(&'static str, u32, Option<Vec<u8>>)> {
    let body = info("Pocket", LINUX).encode().expect("encode").to_vec();
    let mut cases = vec![("a name", FORMAT, Some(body))];
    cases.extend(unusable());
    cases
}

#[test]
fn a_round_takes_no_notice_of_names() {
    for (what, format, body) in usable_and_not() {
        let (world, mut laptop, _phone) = with_a_name(format, body);

        let round = laptop.sync(&world);

        quiet(&round, &laptop, what);
        assert!(round.changed.is_empty(), "{what}");
        assert_eq!(laptop.texts(), ["one"], "{what}");
    }
}

#[test]
fn a_round_takes_no_notice_of_a_name_the_server_keeps_back() {
    let (world, mut laptop, phone) = with_a_name(FORMAT, Some(b"x".to_vec()));
    keep_back(&world, record_of(&world, &laptop, id(&world, &phone)));

    let round = laptop.sync(&world);

    quiet(&round, &laptop, "kept back");
}

/// One listed as unread before this device knew whose it was.
#[test]
fn a_name_listed_as_unread_is_taken_off_the_list() {
    let (world, mut laptop, phone) = with_a_name(FORMAT, Some(b"x".to_vec()));
    let record_id = record_of(&world, &laptop, id(&world, &phone));
    laptop
        .device
        .tracking
        .apply(&RemoteBatch {
            space_id: world.space_of().to_string(),
            unread: vec![record_id.to_string()],
            ..RemoteBatch::default()
        })
        .expect("apply");
    keep_back(&world, record_id);

    let round = laptop.sync(&world);

    quiet(&round, &laptop, "listed");
}

#[test]
fn a_preview_takes_no_notice_of_names() {
    for kept_back in [false, true] {
        let (world, mut peers) = devices(&["laptop", "phone"]);
        let mut phone = peers.pop().expect("phone");
        let mut laptop = peers.pop().expect("laptop");
        phone.enable(&world);
        phone.device.query("q1", "n", "one");
        phone.sync(&world);
        write_choice(&world, &phone, choice((true, 0), (true, 0)));
        let theirs = id(&world, &phone);
        leave(&world, &phone, theirs, FORMAT + 1, Some(b"{}".to_vec()));
        if kept_back {
            keep_back(&world, record_of(&world, &laptop, theirs));
        }
        let mut replica = laptop.machine.replica(&world);
        let mut session = laptop.machine.session(&world);

        let preview = laptop
            .engine
            .preview(&mut replica, &mut session, &laptop.device.tracking)
            .expect("preview");

        assert!(preview.unreadable.is_empty(), "{:?}", preview.unreadable);
        assert!(preview.stays_here.is_empty() && preview.differences.is_empty());
        assert_eq!(preview.kinds.len(), 2);
    }
}

#[test]
fn a_deletion_of_a_kind_counts_no_names() {
    let (world, mut laptop, phone) = with_a_name(FORMAT, Some(b"x".to_vec()));
    keep_back(&world, record_of(&world, &laptop, id(&world, &phone)));
    let mut replica = laptop.machine.replica(&world);
    let mut session = laptop.machine.session(&world);
    let done = laptop
        .engine
        .set_kind(
            &mut replica,
            &mut session,
            &laptop.device.tracking,
            QUERY,
            Choice::OffAndDelete,
        )
        .expect("set");
    assert!(done.notices.is_empty(), "{:?}", done.notices);
    assert_eq!(laptop.unread(), Vec::<String>::new());
    let kinds = laptop.engine.kinds(&laptop.device.tracking).expect("kinds");
    assert_eq!(kinds[0].1, KindState::Deleting { left: 1 });

    let round = laptop.sync(&world);

    quiet(&round, &laptop, "deleting");
    assert_eq!(laptop.enabled(), [(SNIPPET, true)]);
}

fn of_round(world: &World, peer: &mut Peer) -> BTreeMap<DeviceId, DeviceInfo> {
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    replica.pull(&mut session).expect("pull");
    peer.engine
        .names_of_round(&mut replica, &mut session)
        .expect("names")
}

#[test]
fn after_a_round_the_names_cost_nothing_while_none_changed() {
    let (world, mut laptop, mut phone) = two();
    let other = id(&world, &phone);
    named(&world, &mut phone, "Pocket");
    laptop.sync(&world);
    let mut replica = laptop.machine.replica(&world);
    let mut session = laptop.machine.session(&world);
    replica.pull(&mut session).expect("pull");
    let mut seen = BTreeMap::new();

    let first = asked(&world, || {
        seen = laptop
            .engine
            .names_of_round(&mut replica, &mut session)
            .expect("names");
    });
    let second = asked(&world, || {
        let again = laptop.engine.names_of_round(&mut replica, &mut session);
        assert_eq!(again.expect("names"), seen);
    });

    assert_eq!(seen[&other], info("Pocket", LINUX));
    assert_eq!(first.1, [1]);
    assert_eq!(second, (0, Vec::new()));
    named(&world, &mut phone, "Bag");
    assert_eq!(of_round(&world, &mut laptop)[&other], info("Bag", LINUX));
}

#[test]
fn a_name_the_server_did_not_answer_is_not_written_over() {
    let (world, mut laptop, mut phone) = two();
    let own = id(&world, &phone);
    named(&world, &mut phone, "Pocket");
    restart(&world, &mut phone);
    let commits = world.commit_bodies().len();
    keep_back_for(&world, record_of(&world, &laptop, own), 1);

    named(&world, &mut phone, "Pocket");

    assert_eq!(world.commit_bodies().len(), commits);
    assert_eq!(name_version(&world, &laptop, own), Some(1));
    world.honest_again();
    assert_eq!(names(&world, &mut laptop)[&own], info("Pocket", LINUX));
}

#[test]
fn a_cached_name_the_feed_has_moved_past_is_left_out() {
    let (world, mut laptop, mut phone) = two();
    let (own, theirs) = (id(&world, &laptop), id(&world, &phone));
    named(&world, &mut laptop, "Desk");
    named(&world, &mut phone, "Pocket");
    names(&world, &mut laptop);
    named(&world, &mut laptop, "Study");
    let mut replica = laptop.machine.replica(&world);
    let mut session = laptop.machine.session(&world);
    replica.pull(&mut session).expect("pull");
    named(&world, &mut phone, "Bag");

    // Asking for the changed name pulls, which brings the other change.
    let seen = laptop
        .engine
        .names_of_round(&mut replica, &mut session)
        .expect("names");

    assert_eq!(seen.get(&own), Some(&info("Study", LINUX)));
    assert_eq!(seen.get(&theirs), None);
    let next = laptop.engine.names_of_round(&mut replica, &mut session);
    assert_eq!(next.expect("names")[&theirs], info("Bag", LINUX));
}

#[test]
fn a_deletion_that_a_full_space_keeps_open_counts_no_listed_name() {
    let (world, mut laptop, phone) = with_a_name(FORMAT, Some(b"x".to_vec()));
    let record_id = record_of(&world, &laptop, id(&world, &phone));
    let mut replica = laptop.machine.replica(&world);
    let mut session = laptop.machine.session(&world);
    for (kind, choice) in [(SNIPPET, Choice::Off), (QUERY, Choice::OffAndDelete)] {
        let tracking = &laptop.device.tracking;
        laptop
            .engine
            .set_kind(&mut replica, &mut session, tracking, kind, choice)
            .expect("set");
    }
    laptop
        .device
        .tracking
        .apply(&RemoteBatch {
            space_id: world.space_of().to_string(),
            unread: vec![record_id.to_string()],
            ..RemoteBatch::default()
        })
        .expect("apply");
    world.limit_commits(Some(0));

    let round = laptop.sync(&world);

    assert!(round.space_full);
    assert_eq!(laptop.unread(), Vec::<String>::new());
    let kinds = laptop.engine.kinds(&laptop.device.tracking).expect("kinds");
    assert_eq!(kinds[0].1, KindState::Deleting { left: 1 });
}

/// A device that joins the account and writes its name, which the server then
/// keeps back.
fn joins_unseen(world: &World, by: &Peer) -> (Peer, DeviceId) {
    let mut tablet = Peer::of(world, join(world, &by.machine), "tablet");
    named(world, &mut tablet, "Slate");
    let theirs = id(world, &tablet);
    keep_back(world, record_of(world, &tablet, theirs));

    (tablet, theirs)
}

#[test]
fn a_round_finds_the_name_of_a_device_that_joined_during_it() {
    let (world, mut laptop, phone) = two();
    let mut joined = None;

    let round = run_meanwhile(&world, &mut laptop, nth(2, is_heads), || {
        joined = Some(joins_unseen(&world, &phone));
    })
    .expect("round");

    let (_tablet, theirs) = joined.expect("joined");
    quiet(&round, &laptop, "joined");
    world.honest_again();
    assert_eq!(of_round(&world, &mut laptop)[&theirs], info("Slate", LINUX));
}

#[test]
fn a_preview_finds_the_name_of_a_device_that_joined_during_it() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    phone.device.query("q1", "n", "one");
    phone.sync(&world);
    write_choice(&world, &phone, choice((true, 0), (true, 0)));
    let Peer {
        device,
        machine,
        engine,
        ..
    } = &mut laptop;
    let tracking = &mut device.tracking;
    let world_ref = &world;
    let mut joined = None;

    let preview = paused_while(
        world_ref,
        nth(2, is_heads),
        || joined = Some(joins_unseen(&world, &phone)),
        // Moved, as the database is only `Send`.
        move |_| {
            let mut replica = machine.replica(world_ref);
            let mut session = machine.session(world_ref);
            engine.preview(&mut replica, &mut session, tracking)
        },
    )
    .expect("preview");

    assert!(joined.is_some());
    assert!(preview.unreadable.is_empty(), "{:?}", preview.unreadable);
}
