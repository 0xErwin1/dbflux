use std::collections::BTreeMap;

use dbflux_storage::{GateReason, GateState};
use dbflux_sync::Choice;
use dbflux_sync_client::{
    KeyringError, Saved,
    flow::{
        approve::{self, Approve},
        change, create,
        join::{self, Poll},
        recover, revoke, rotate,
    },
    test_support::{MemoryStore, Reply, account, join as join_machine},
};

use super::*;
use crate::sync::worker::{FlowKind, StoppedReason};

const INVITE: &str = "DBF-7Q2M-XKLD";

/// Runs `flow` with the replica and the session of the rig.
fn with_member<T>(
    rig: &Rig,
    flow: impl FnOnce(
        Host,
        &mut dbflux_sync_client::Replica<SyncStore>,
        &mut dbflux_sync_client::Session,
    ) -> T,
) -> T {
    let store = rig.store();
    let host = rig.host(&store);
    let member = host.saved().expect("saved").member().expect("member");
    let mut replica = host.replica(member, store.clone()).expect("replica");
    let mut session = host.session(member).expect("session");
    replica.pull(&mut session).expect("pull");

    flow(host, &mut replica, &mut session)
}

fn saved(rig: &Rig) -> Saved {
    rig.host(&rig.store()).saved().expect("saved")
}

#[test]
fn a_cut_creation_is_told_and_not_run() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    {
        let store = rig.store();
        let shown = create::start(rig.host(&store), "bo@example.com", INVITE).expect("start");
        let words = shown.words().expect("words").to_string();
        let check = shown.written();
        let asked = check.positions().map(|position| {
            words
                .split_ascii_whitespace()
                .nth(position - 1)
                .expect("word")
                .to_owned()
        });
        let mut creating = check
            .answer([&asked[0], &asked[1], &asked[2]])
            .expect("answer");
        rig.world
            .answer_instead(|request| (request.path == "/v1/accounts").then(Reply::dropped));
        creating.run(&store).expect_err("cut");
    }
    rig.world.honest_again();
    let before = rig.world.requests();

    rig.start();
    rig.advance(secs(3600));

    assert_eq!(rig.status(), Status::Off);
    assert_eq!(rig.state().unfinished, [FlowKind::Creating]);
    assert_eq!(rig.gate(), GateState::Open);
    assert_eq!(rig.world.requests(), before);
}

#[test]
fn a_cut_change_of_words_is_told_and_not_run() {
    let (world, laptop, words) = account();
    let mut rig = Rig::new(world);
    join(&rig, &laptop);
    with_member(&rig, |host, replica, session| {
        let change::Start::Ready(shown) =
            change::start(host, &words, false, replica, session).expect("start")
        else {
            panic!("expected new words");
        };
        let new = shown.words().expect("words").to_string();
        let check = shown.written();
        let asked = check.positions().map(|position| {
            new.split_ascii_whitespace()
                .nth(position - 1)
                .expect("word")
                .to_owned()
        });
        let mut changing = check
            .answer([&asked[0], &asked[1], &asked[2]])
            .expect("answer");
        rig.world.answer_instead(|request| {
            (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
        });
        changing.run(replica, session).expect_err("cut");
    });
    rig.world.honest_again();
    let sent = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&sent);
    rig.world.before_each_request(move |request| {
        if request.method == "POST" && request.path == "/v1/identity" {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });

    rig.start();

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.state().unfinished, [FlowKind::ChangingWords]);
    assert_eq!(sent.load(Ordering::SeqCst), 0);
}

#[test]
fn a_saved_revocation_and_the_rotation_that_follows_are_run() {
    let (mut rig, laptop, _) = member();
    let target = laptop.machine.member(&rig.world).device_id;
    with_member(&rig, |host, replica, session| {
        let asking = revoke::start(host, target, replica, session).expect("start");
        asking.revoke(false).expect("decided");
    });

    rig.start();

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.state().unfinished, Vec::new());
    rig.stop();
    let host = rig.host(&rig.store());
    assert!(matches!(
        revoke::resumed(host.clone()).expect("revocation"),
        revoke::Pending::Nothing
    ));
    assert!(rotate::resumed(host).expect("rotation").is_none());
    assert!(laptop.machine.session(&rig.world).heads().is_err());
}

#[test]
fn a_saved_rotation_is_run() {
    let (mut rig, _laptop, _) = member();
    with_member(&rig, |host, replica, session| {
        rotate::start(host, rotate::Scope::Account, replica, session).expect("start");
    });

    rig.start();

    assert_eq!(rig.status(), Status::UpToDate);
    rig.stop();
    let host = rig.host(&rig.store());
    assert!(rotate::resumed(host).expect("rotation").is_none());
}

#[test]
fn a_push_that_waits_for_a_rotation_rotates_and_goes_up() {
    let (world, laptop, _) = account();
    let phone = join_machine(&world, &laptop);
    let target = phone.member(&world).device_id;
    let mut rig = Rig::new(world);
    join(&rig, &laptop);
    enable(&rig.ui, &rig.world, &[QUERY, SNIPPET]);
    rig.start();
    revoke::start(
        laptop.host(&rig.world),
        target,
        &mut laptop.replica(&rig.world),
        &mut laptop.session(&rig.world),
    )
    .expect("start")
    .revoke(false)
    .expect("decided")
    .run(
        &mut laptop.replica(&rig.world),
        &mut laptop.session(&rig.world),
    )
    .expect("revoked");

    rig.save_query("mine", "select 1");
    rig.sync_now();

    assert_eq!(rig.status(), Status::UpToDate);
    assert!(!rig.world.commit_bodies().is_empty());
    let mut peer = Peer::of(&rig.world, laptop);
    peer.enable(&rig.world);
    peer.sync(&rig.world);
    assert_eq!(queries(&peer.runtime), ["select 1"]);
}

fn revoke_the_rig(rig: &Rig, laptop: &Peer, device: DeviceId, wipe: bool) {
    let world = &rig.world;
    revoke::start(
        laptop.machine.host(world),
        device,
        &mut laptop.machine.replica(world),
        &mut laptop.machine.session(world),
    )
    .expect("start")
    .revoke(wipe)
    .expect("decided")
    .run(
        &mut laptop.machine.replica(world),
        &mut laptop.machine.session(world),
    )
    .expect("revoked");
}

#[test]
fn a_revoked_device_leaves_and_keeps_or_deletes_as_ordered() {
    for wipe in [false, true] {
        let (rig, laptop, device) = up_to_date();
        rig.save_query("mine", "select 1");
        rig.sync_now();
        revoke_the_rig(&rig, &laptop, device, wipe);
        rig.save_query("never synced", "select 9");
        rig.events();

        rig.sync_now();

        let Status::Revoked(revocation) = rig.status() else {
            panic!("expected to be revoked, not {:?}", rig.status());
        };
        let by = revocation.by.expect("who and when");
        assert_eq!(
            by.signer,
            dbflux_sync_protocol::Signer::Device {
                device_id: laptop.machine.member(&rig.world).device_id
            }
        );
        let deleted: BTreeMap<_, _> = match wipe {
            true => [(QUERY, 1)].into_iter().collect(),
            false => BTreeMap::new(),
        };
        assert_eq!(revocation.deleted, deleted);
        let kept: &[&str] = match wipe {
            true => &["select 9"],
            false => &["select 1", "select 9"],
        };
        assert_eq!(rig.queries(), kept, "wipe {wipe}");
        assert_eq!(rig.gate(), GateState::Open);
        assert!(rig.keyring.is_empty());
        let tracking = rig.ui.change_tracking().expect("tracking");
        assert!(tracking.enabled().expect("enabled").is_empty());
        assert_eq!(rig.audit.rows().len(), 1);
        let changed = rig
            .events()
            .iter()
            .any(|event| matches!(event, SyncEvent::ItemsChanged(_)));
        assert_eq!(changed, wipe);

        let before = rig.world.requests();
        rig.advance(secs(3600));
        rig.sync_now();
        assert_eq!(rig.world.requests(), before);
        assert!(matches!(rig.status(), Status::Revoked(_)));
    }
}

#[test]
fn a_revocation_found_at_start_is_followed() {
    let (mut rig, laptop, device) = up_to_date();
    rig.save_query("mine", "select 1");
    rig.sync_now();
    rig.stop();
    revoke_the_rig(&rig, &laptop, device, true);

    rig.start();

    assert!(matches!(rig.status(), Status::Revoked(_)));
    assert!(rig.queries().is_empty());
    rig.stop();
    assert!(saved(&rig).member().is_none());
}

#[test]
fn a_leave_that_the_keyring_cuts_is_finished_when_asked() {
    let (rig, laptop, device) = up_to_date();
    rig.save_query("mine", "select 1");
    rig.sync_now();
    revoke_the_rig(&rig, &laptop, device, true);
    rig.keyring.fail_deletes(true);

    rig.sync_now();

    assert_eq!(
        rig.status(),
        Status::Stopped(StoppedReason::Keyring(KeyringError::Failed))
    );
    assert!(rig.queries().is_empty());
    rig.keyring.fail_deletes(false);

    rig.sync_now();

    let Status::Revoked(revocation) = rig.status() else {
        panic!("expected to be revoked, not {:?}", rig.status());
    };
    assert_eq!(revocation.deleted, [(QUERY, 1)].into_iter().collect());
    assert_eq!(rig.gate(), GateState::Open);
}

#[test]
fn a_kind_being_deleted_stays_editable_while_the_gate_is_closed() {
    let (mut rig, _laptop, _) = up_to_date();
    rig.save_query("mine", "select 1");
    rig.sync_now();
    rig.stop();
    with_member(&rig, |host, replica, session| {
        // The choice is saved and sent. The deletions are for the next round.
        let tracking = rig.ui.change_tracking().expect("tracking");
        Engine::of(host, rig.world.space_of(), "desk")
            .expect("engine")
            .set_kind(replica, session, &tracking, QUERY, Choice::OffAndDelete)
            .expect("set");
    });
    rig.world.answer_instead(|_| Some(Reply::dropped()));

    rig.start();

    assert_eq!(
        rig.gate(),
        GateState::Closed {
            reason: GateReason::Offline,
            open_kinds: vec![QUERY],
        }
    );
}

#[test]
fn a_cut_recovery_is_told_and_not_run() {
    let (world, _laptop, words) = account();
    let mut rig = Rig::new(world);
    {
        let store = rig.store();
        let mut recovering =
            recover::start(rig.host(&store), "ana@example.com", &words).expect("start");
        rig.world.answer_instead(|request| {
            (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
        });
        recovering.run(&store).expect_err("cut");
    }

    assert_waits_without_an_account(&mut rig, FlowKind::Recovering);
}

#[test]
fn a_join_cut_after_its_codes_is_told_and_not_run() {
    let (world, laptop, _) = account();
    let mut rig = Rig::new(world);
    {
        let world = &rig.world;
        let store = rig.store();
        let now = Instant::now();
        let name = DeviceName::new("desk").expect("name");
        let mut request =
            join::start(rig.host(&store), name, DeviceSystem::Linux, now, &store).expect("join");
        request.send(now).expect("send");
        let code = request.codes().expect("code").0.to_string();
        let Approve::Compare(compare) =
            approve::start(laptop.host(world), &mut laptop.session(world), &code).expect("approve")
        else {
            panic!("expected a request to compare");
        };
        compare
            .codes_match()
            .run(&mut laptop.replica(world), &mut laptop.session(world))
            .expect("add");
        let Poll::Answered(reply) = request.poll(Instant::now()).expect("poll") else {
            panic!("expected a reply");
        };
        world.answer_instead(|_| Some(Reply::dropped()));
        reply.codes_match().run(&store).expect_err("cut");
    }

    assert_waits_without_an_account(&mut rig, FlowKind::Joining);
}

fn assert_waits_without_an_account(rig: &mut Rig, kind: FlowKind) {
    rig.world.honest_again();
    let before = rig.world.requests();

    rig.start();
    rig.advance(secs(3600));

    assert_eq!(rig.status(), Status::Off);
    assert_eq!(rig.state().unfinished, [kind]);
    assert_eq!(rig.world.requests(), before);
}

#[test]
fn a_cut_approval_is_told_while_rounds_go_on() {
    let (mut rig, _laptop, _) = member();
    with_member(&rig, |host, replica, session| {
        let new = Machine::default();
        let now = Instant::now();
        let name = DeviceName::new("phone").expect("name");
        let copy = MemoryStore::default();
        let mut request =
            join::start(new.host(&rig.world), name, DeviceSystem::Linux, now, &copy).expect("join");
        request.send(now).expect("send");
        let code = request.codes().expect("code").0.to_string();
        let Approve::Compare(compare) = approve::start(host, session, &code).expect("approve")
        else {
            panic!("expected a request to compare");
        };
        rig.world.answer_instead(|request| {
            (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
        });
        compare
            .codes_match()
            .run(replica, session)
            .expect_err("cut");
    });
    rig.world.honest_again();

    rig.start();

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.state().unfinished, [FlowKind::Approval]);
}

#[test]
fn a_rotation_that_could_not_finish_is_told_while_rounds_go_on() {
    let (mut rig, _laptop, _) = member();
    with_member(&rig, |host, replica, session| {
        rotate::start(host, rotate::Scope::Account, replica, session).expect("start");
    });
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path.ends_with("/entries"))
            .then(|| Reply::error(422, "space_full"))
    });

    rig.start();

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.state().unfinished, [FlowKind::Rotation]);
    assert_eq!(rig.gate(), GateState::Open);
}
