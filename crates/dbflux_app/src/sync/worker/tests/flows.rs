use std::{collections::BTreeMap, fs};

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

pub(super) fn revoke_the_rig(rig: &Rig, laptop: &Peer, device: DeviceId, wipe: bool) {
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

fn no_room_for_keys(rig: &Rig) {
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path.ends_with("/entries"))
            .then(|| Reply::error(422, "space_full"))
    });
}

#[test]
fn a_write_while_a_rotation_waits_for_room_goes_up_once_there_is_room() {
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
    no_room_for_keys(&rig);
    rig.save_query("mine", "select 1");
    rig.sync_now();
    assert_eq!(rig.status(), Status::ServerError(None));
    assert_eq!(rig.audit.rows().len(), 1);

    rig.world.honest_again();
    rig.advance(secs(300));

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.gate(), GateState::Open);
}

#[test]
fn a_rotation_that_waited_for_room_is_run_later() {
    let (mut rig, _laptop, _) = member();
    with_member(&rig, |host, replica, session| {
        rotate::start(host, rotate::Scope::Account, replica, session).expect("start");
    });
    no_room_for_keys(&rig);
    rig.start();
    rig.world.honest_again();

    for _ in 0..3 {
        rig.advance(secs(30));
    }

    assert_eq!(rig.state().unfinished, []);
    assert_eq!(rig.status(), Status::UpToDate);
}

#[test]
fn a_revocation_the_server_refuses_is_told_while_rounds_go_on() {
    let (mut rig, laptop, _) = member();
    let target = laptop.machine.member(&rig.world).device_id;
    with_member(&rig, |host, replica, session| {
        let asking = revoke::start(host, target, replica, session).expect("start");
        asking.revoke(false).expect("decided");
    });
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity")
            .then(|| Reply::error(422, "rejected"))
    });

    rig.start();

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.state().unfinished, [FlowKind::Revocation]);

    rig.world.honest_again();
    rig.advance(secs(30));

    assert_eq!(rig.state().unfinished, []);
}

fn queries_being_deleted() -> (Rig, Peer, DeviceId) {
    let (mut rig, laptop, device) = up_to_date();
    rig.save_query("mine", "select 1");
    rig.sync_now();
    rig.stop();
    with_member(&rig, |host, replica, session| {
        let tracking = rig.ui.change_tracking().expect("tracking");
        Engine::of(host, rig.world.space_of(), "desk")
            .expect("engine")
            .set_kind(replica, session, &tracking, QUERY, Choice::OffAndDelete)
            .expect("set");
    });

    (rig, laptop, device)
}

#[test]
fn a_kind_being_deleted_stays_editable_without_an_open_account() {
    let (mut rig, _laptop, _) = queries_being_deleted();
    let lock = rig.ui.try_sync_lock().expect("lock").expect("free");
    rig.start();
    assert_eq!(rig.status(), Status::OtherProcess);
    let other_process = rig.gate().closes(QUERY);
    drop(lock);
    rig.keyring.fail(Some(KeyringError::Locked));
    rig.advance(secs(10));
    let keyring = rig.gate().closes(QUERY);

    assert_eq!((other_process, keyring), (None, None));
    assert_eq!(rig.gate().closes(SNIPPET), Some(GateReason::Stopped));
}

#[test]
fn a_wipe_keeps_a_kind_that_is_being_deleted() {
    let (mut rig, laptop, device) = queries_being_deleted();
    revoke_the_rig(&rig, &laptop, device, true);

    rig.start();

    let Status::Revoked(revocation) = rig.status() else {
        panic!("expected to be revoked, not {:?}", rig.status());
    };
    assert_eq!(revocation.deleted, BTreeMap::new());
    assert_eq!(rig.queries(), ["select 1"]);
}

#[test]
fn a_second_revocation_tells_only_its_own() {
    let (rig, laptop, device) = up_to_date();
    rig.save_query("mine", "select 1");
    rig.sync_now();
    revoke_the_rig(&rig, &laptop, device, true);
    rig.sync_now();
    let device = join(&rig, &laptop.machine);
    rig.advance(secs(10));
    assert_eq!(rig.status(), Status::UpToDate);
    revoke_the_rig(&rig, &laptop, device, false);

    rig.sync_now();

    let Status::Revoked(revocation) = rig.status() else {
        panic!("expected to be revoked, not {:?}", rig.status());
    };
    assert_eq!(revocation.deleted, BTreeMap::new());
}

#[test]
fn a_wipe_takes_what_was_edited_after_it_was_synced() {
    let (rig, laptop, device) = up_to_date();
    rig.save_query("edited", "select 1");
    let gone = rig.save_query("gone", "select 2");
    rig.sync_now();
    revoke_the_rig(&rig, &laptop, device, true);
    test_support::execute_batch(&rig.ui, "UPDATE st_saved_queries SET sql = 'select 11'")
        .expect("edit");
    rig.ui.saved_queries().delete(&gone).expect("delete");
    rig.save_query("fresh", "select 4");

    rig.sync_now();

    assert!(matches!(rig.status(), Status::Revoked(_)));
    assert_eq!(rig.queries(), ["select 4"]);
}

#[test]
fn the_gate_is_closed_while_a_revoked_device_leaves() {
    let (rig, laptop, device) = up_to_date();
    revoke_the_rig(&rig, &laptop, device, false);
    rig.gates.lock().expect("gates").clear();

    rig.sync_now();

    let gates = rig.gates.lock().expect("gates");
    assert_eq!(
        gates[0].closes(QUERY),
        Some(GateReason::Stopped),
        "{gates:?}"
    );
}

fn assert_revoked_with(rig: &Rig, deleted: usize) {
    let Status::Revoked(revocation) = rig.status() else {
        panic!("expected to be revoked, not {:?}", rig.status());
    };
    assert!(revocation.by.is_some());
    assert_eq!(revocation.deleted, [(QUERY, deleted)].into_iter().collect());
}

#[test]
fn a_revocation_is_told_after_a_restart_until_it_is_shown() {
    let (mut rig, laptop, device) = up_to_date();
    rig.save_query("mine", "select 1");
    rig.sync_now();
    revoke_the_rig(&rig, &laptop, device, true);
    rig.sync_now();
    rig.stop();

    rig.start();

    assert_revoked_with(&rig, 1);
    rig.stop();
    {
        let store = rig.store();
        let host = rig.host(&store);
        let saved = host.saved().expect("saved");
        let [notice] = saved.notices() else {
            panic!("{:?}", saved.notices());
        };
        host.notice_shown(notice).expect("shown");
    }
    rig.start();

    assert_eq!(rig.status(), Status::Off);
}

/// A leave that `break_it` cuts, and the restart after `mend`.
fn cut_leave_then_restart(break_it: impl FnOnce(&Rig), mend: impl FnOnce(&Rig)) {
    let (mut rig, laptop, device) = up_to_date();
    rig.save_query("mine", "select 1");
    rig.sync_now();
    revoke_the_rig(&rig, &laptop, device, true);
    rig.save_query("never synced", "select 9");
    break_it(&rig);
    rig.sync_now();
    assert!(!matches!(rig.status(), Status::Revoked(_)), "not cut");
    rig.stop();
    mend(&rig);

    rig.start();

    assert_revoked_with(&rig, 1);
    assert_eq!(rig.queries(), ["select 9"]);
    assert_eq!(saved_after_stop(&mut rig).notices().len(), 1);
}

fn saved_after_stop(rig: &mut Rig) -> Saved {
    rig.stop();
    saved(rig)
}

/// A cut at a write of the database.
fn cut_at(event: &'static str) {
    let database = |rig: &Rig, sql: &str| {
        test_support::execute_batch_at(&rig.database, sql).expect("sql");
    };

    cut_leave_then_restart(
        |rig| {
            let sql = format!("CREATE TRIGGER cut {event} BEGIN SELECT RAISE(ABORT, 'cut'); END");
            database(rig, &sql);
        },
        |rig| database(rig, "DROP TRIGGER IF EXISTS cut"),
    );
}

#[test]
fn a_leave_cut_after_it_was_saved_deletes_on_the_next_start() {
    cut_at("BEFORE DELETE ON st_saved_queries");
}

#[test]
fn a_leave_cut_after_the_deletion_keeps_what_it_deleted() {
    cut_at("BEFORE DELETE ON syn_kinds");
}

/// The next try finds nothing left to delete, so it would not say it.
#[test]
fn a_deletion_is_told_although_the_leave_fails_after_it() {
    let (rig, laptop, device) = up_to_date();
    rig.save_query("mine", "select 1");
    rig.sync_now();
    revoke_the_rig(&rig, &laptop, device, true);
    let sql = "CREATE TRIGGER cut BEFORE DELETE ON syn_kinds BEGIN SELECT RAISE(ABORT, 'cut'); END";
    test_support::execute_batch_at(&rig.database, sql).expect("trigger");
    rig.events();

    rig.sync_now();

    assert!(!matches!(rig.status(), Status::Revoked(_)), "not cut");
    let told = rig
        .events()
        .into_iter()
        .any(|event| matches!(event, SyncEvent::ItemsChanged(kinds) if kinds.contains(&QUERY)));
    assert!(told);
    assert_eq!(rig.queries(), Vec::<String>::new());
}

#[test]
fn a_leave_cut_after_tracking_is_off_keeps_what_it_deleted() {
    cut_at("BEFORE UPDATE ON syn_store WHEN NEW.flow_state LIKE '%\"leaving\":true%'");
}

#[test]
fn a_leave_cut_inside_its_finish_keeps_what_it_deleted() {
    cut_at("BEFORE DELETE ON syn_store_messages");
}

#[test]
fn who_revoked_this_device_keeps_its_name_after_a_restart() {
    let (mut rig, laptop, device) = up_to_date();
    {
        let mut replica = laptop.machine.replica(&rig.world);
        let mut session = laptop.machine.session(&rig.world);
        let name = DeviceName::new("laptop of Ana").expect("name");
        Engine::of(
            laptop.machine.host(&rig.world),
            rig.world.space_of(),
            "laptop",
        )
        .expect("engine")
        .name_device(&mut replica, &mut session, &name, DeviceSystem::Linux)
        .expect("named");
    }
    rig.sync_now();
    revoke_the_rig(&rig, &laptop, device, false);

    rig.sync_now();

    for restarted in [false, true] {
        if restarted {
            rig.restart();
        }
        let Status::Revoked(revocation) = rig.status() else {
            panic!("expected to be revoked, not {:?}", rig.status());
        };
        assert_eq!(
            revocation.by_name.as_deref(),
            Some("laptop of Ana"),
            "{restarted}"
        );
    }
}

/// The files of the directory of the backups.
fn left_in_backups(rig: &Rig) -> Vec<String> {
    let directory = rig.database.with_file_name("backups");
    let mut names: Vec<String> = fs::read_dir(directory)
        .expect("backups")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .into_string()
                .expect("name")
        })
        .collect();
    names.sort();
    names
}

/// The files sync makes, and others that are only near them.
const SYNC_BACKUPS: [&str; 3] = [
    "before-sync-dbflux-2026-01-02.db",
    "before-sync-dbflux-2026-01-02-3.db",
    ".before-sync-dbflux-2026-01-02.db.0b0e0d5e-7a0c-4a53-9a55-3a2a5f9b4c1e.partial",
];
const OTHER_FILES: [&str; 8] = [
    "before-sync-dbflux-2026-01-02.db.old",
    "before-sync-dbflux-mine.db",
    "before-sync-dbflux-2026-01-02-x.db",
    "keep.db",
    "notes-before-sync-dbflux-2026-01-02.db",
    // Of the database of another release channel, which shares the directory.
    "before-sync-dbflux-nightly-2026-01-02.db",
    ".before-sync-dbflux-nightly-2026-01-02.db.0b0e0d5e-7a0c-4a53-9a55-3a2a5f9b4c1e.partial",
    // With no database in its name, so whose it is is not known.
    "before-sync-2026-01-02.db",
];

fn fill_backups(rig: &Rig) {
    let directory = rig.database.with_file_name("backups");
    fs::create_dir_all(&directory).expect("directory");
    for name in SYNC_BACKUPS.iter().chain(&OTHER_FILES) {
        fs::write(directory.join(name), "data").expect("file");
    }
}

fn others() -> Vec<String> {
    let mut names: Vec<String> = OTHER_FILES.map(str::to_owned).to_vec();
    names.sort();
    names
}

#[test]
fn a_revocation_with_deletion_deletes_the_backups_that_sync_made() {
    let (rig, laptop, device) = up_to_date();
    fill_backups(&rig);
    let directory = rig.database.with_file_name("backups");
    let outside = rig.database.with_file_name("outside.db");
    fs::write(&outside, "data").expect("file");
    fs::create_dir(directory.join("before-sync-dbflux-2026-01-03.db")).expect("directory");
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, directory.join("before-sync-dbflux-2026-01-04.db"))
        .expect("link");
    let mut stay = others();
    stay.push("before-sync-dbflux-2026-01-03.db".to_owned());
    #[cfg(unix)]
    stay.push("before-sync-dbflux-2026-01-04.db".to_owned());
    stay.sort();
    revoke_the_rig(&rig, &laptop, device, true);

    rig.sync_now();

    assert!(matches!(rig.status(), Status::Revoked(_)));
    assert_eq!(left_in_backups(&rig), stay);
    assert!(outside.exists());
}

#[test]
fn a_revocation_without_deletion_and_turning_off_keep_the_backups() {
    for revoke in [false, true] {
        let (rig, laptop, device) = up_to_date();
        fill_backups(&rig);
        let before = left_in_backups(&rig);

        if revoke {
            revoke_the_rig(&rig, &laptop, device, false);
            rig.sync_now();
        } else {
            rig.ask(Request::TurnOff {
                delete_local: true,
                without_server: false,
            });
        }

        assert!(matches!(rig.status(), Status::Off | Status::Revoked(_)));
        assert_eq!(left_in_backups(&rig), before, "{revoke}");
    }
}

#[test]
fn backups_are_gone_when_a_cut_leave_is_finished() {
    let (mut rig, laptop, device) = up_to_date();
    fill_backups(&rig);
    revoke_the_rig(&rig, &laptop, device, true);
    rig.keyring.fail_deletes(true);
    rig.sync_now();
    rig.keyring.fail_deletes(false);

    rig.restart();

    assert!(matches!(rig.status(), Status::Revoked(_)));
    assert_eq!(left_in_backups(&rig), others());
}

#[cfg(unix)]
#[test]
fn a_backup_that_cannot_be_deleted_is_told_and_does_not_stop_the_leave() {
    use std::os::unix::fs::PermissionsExt;

    let (rig, laptop, device) = up_to_date();
    fill_backups(&rig);
    let directory = rig.database.with_file_name("backups");
    let mode = |mode| {
        fs::set_permissions(&directory, fs::Permissions::from_mode(mode)).expect("mode");
    };
    revoke_the_rig(&rig, &laptop, device, true);
    mode(0o500);

    rig.sync_now();
    mode(0o700);

    assert!(matches!(rig.status(), Status::Revoked(_)));
    assert!(rig.keyring.is_empty());
    let kept = directory.join(SYNC_BACKUPS[0]).display().to_string();
    let rows = rig.audit.rows();
    assert!(
        rows.iter().any(|row| row
            .error_message
            .as_deref()
            .is_some_and(|text| text.contains(&kept))),
        "{rows:?}"
    );
}

#[test]
fn what_a_wipe_deletes_is_not_left_in_the_database_files() {
    let (rig, laptop, device) = up_to_date();
    rig.save_query("mine", "zq-wiped-marker");
    rig.sync_now();
    let holds = || {
        let mut log = rig.database.clone().into_os_string();
        log.push("-wal");
        let mut bytes = fs::read(&rig.database).expect("database");
        bytes.extend(fs::read(log).unwrap_or_default());
        bytes
            .windows(b"zq-wiped-marker".len())
            .any(|at| at == b"zq-wiped-marker")
    };
    assert!(holds());
    revoke_the_rig(&rig, &laptop, device, true);

    rig.sync_now();

    assert!(matches!(rig.status(), Status::Revoked(_)));
    assert!(!holds());
}

#[test]
fn the_revocation_takes_back_what_was_told_about_this_device() {
    takes_back_what_was_told(false);
}

#[test]
fn a_leave_that_fails_and_is_tried_again_takes_back_what_was_told() {
    takes_back_what_was_told(true);
}

fn takes_back_what_was_told(cut: bool) {
    let (mut rig, laptop, device) = up_to_date();
    let account_id = laptop.machine.member(&rig.world).account_id;
    let told = dbflux_sync_client::Notice::AddedMeanwhile {
        account_id,
        device_id: device,
    };
    rig.stop();
    {
        let store = rig.store();
        let base = dbflux_sync_client::FlowStore::load(&store).expect("saved");
        let mut json = serde_json::to_value(&base).expect("json");
        json["notices"] = serde_json::to_value([&told]).expect("json");
        let next = serde_json::from_value(json).expect("saved");
        dbflux_sync_client::FlowStore::save(&store, &base, &next).expect("save");
    }
    rig.start();
    revoke_the_rig(&rig, &laptop, device, false);

    if cut {
        let sql =
            "CREATE TRIGGER cut BEFORE DELETE ON syn_kinds BEGIN SELECT RAISE(ABORT, 'cut'); END";
        test_support::execute_batch_at(&rig.database, sql).expect("trigger");
        rig.sync_now();
        assert!(!matches!(rig.status(), Status::Revoked(_)), "not cut");
        test_support::execute_batch_at(&rig.database, "DROP TRIGGER cut").expect("drop");
    }
    rig.sync_now();
    assert!(matches!(rig.status(), Status::Revoked(_)));

    let events = rig.events();
    assert!(
        events.iter().any(|event| matches!(
            event,
            SyncEvent::AccountNoticesDropped(dropped) if dropped.contains(&told)
        )),
        "{events:?}"
    );
}

/// Whose it is is not known, so it stays and the person is told where.
#[test]
fn a_backup_with_no_database_in_its_name_is_audited() {
    let (rig, laptop, device) = up_to_date();
    fill_backups(&rig);
    revoke_the_rig(&rig, &laptop, device, true);

    rig.sync_now();

    let directory = rig.database.with_file_name("backups");
    let unnamed = directory.join("before-sync-2026-01-02.db");
    assert!(unnamed.exists());
    assert!(audited(&rig, &unnamed), "{:?}", rig.audit.rows());
}

fn audited(rig: &Rig, path: &std::path::Path) -> bool {
    let path = path.display().to_string();

    rig.audit.rows().iter().any(|row| {
        row.error_message
            .as_deref()
            .is_some_and(|text| text.contains(&path))
    })
}

#[cfg(unix)]
#[test]
fn a_directory_of_backups_that_is_a_link_is_audited() {
    let (rig, laptop, device) = up_to_date();
    let real = rig.database.with_file_name("big-disk");
    fs::create_dir_all(&real).expect("directory");
    let directory = rig.database.with_file_name("backups");
    std::os::unix::fs::symlink(&real, &directory).expect("link");
    let backup = directory.join("before-sync-dbflux-2026-01-02.db");
    rig.ui.backup_to(&backup).expect("backup");
    revoke_the_rig(&rig, &laptop, device, true);

    rig.sync_now();

    assert!(backup.exists());
    assert!(audited(&rig, &directory), "{:?}", rig.audit.rows());
}

/// The database and its log hold `marker` somewhere.
fn on_disk(rig: &Rig, marker: &str) -> bool {
    let mut log = rig.database.clone().into_os_string();
    log.push("-wal");
    let mut bytes = fs::read(&rig.database).expect("database");
    bytes.extend(fs::read(log).unwrap_or_default());
    bytes
        .windows(marker.len())
        .any(|at| at == marker.as_bytes())
}

/// What a wipe or turning off with deletion deleted before a cut is still
/// erased, although nothing is left to delete.
#[test]
fn deleting_here_erases_also_when_nothing_is_left_to_delete() {
    for revoke in [true, false] {
        let (rig, laptop, device) = up_to_date();
        let id = rig.save_query("gone", "zq-wiped-marker");
        rig.sync_now();
        rig.ui.saved_queries().delete(&id).expect("delete");
        rig.sync_now();
        assert!(on_disk(&rig, "zq-wiped-marker"));

        if revoke {
            revoke_the_rig(&rig, &laptop, device, true);
            rig.sync_now();
        } else {
            rig.ask(Request::TurnOff {
                delete_local: true,
                without_server: false,
            });
        }

        assert!(!on_disk(&rig, "zq-wiped-marker"), "{revoke}");
    }
}

/// While another connection reads, the database cannot be rewritten: the leave
/// goes on and says so.
#[test]
fn an_erasing_that_cannot_be_done_is_audited_and_does_not_stop_the_leave() {
    let (rig, laptop, device) = up_to_date();
    rig.save_query("mine", "select 1");
    rig.sync_now();
    revoke_the_rig(&rig, &laptop, device, true);
    let runtime = StorageRuntime::for_path(rig.database.clone()).expect("runtime");
    let reader = runtime.change_tracking().expect("reader");
    reader.hold_read().expect("held");
    rig.events();

    rig.sync_now();
    drop(reader);

    assert!(matches!(rig.status(), Status::Revoked(_)));
    assert!(rig.keyring.is_empty());
    assert!(
        rig.audit
            .rows()
            .iter()
            .any(|row| format!("{row:?}").contains("stays readable")),
        "{:?}",
        rig.audit.rows()
    );
    let changed = rig
        .events()
        .iter()
        .any(|event| matches!(event, SyncEvent::ItemsChanged(_)));
    assert!(changed);
}
