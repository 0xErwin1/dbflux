//! What a flow does when the server, another device or the clock gets in its
//! way, and what of it is still to be done afterwards.

use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::{Instant, SystemTime},
};

use dbflux_storage::{GateState, repositories::state::saved_queries::SavedQueryDto};
use dbflux_sync_client::{
    Notice,
    flow::{change::Words, join, revoke},
    test_support::{Machine, MemoryStore, Reply, account, join as join_machine},
};
use dbflux_sync_protocol::{DeviceId, DeviceName, DeviceSystem};

use super::*;
use crate::sync::worker::{FlowKind, Reason, Refused};

fn bad_gateway() -> Reply {
    Reply::new(502, "<html>502 Bad Gateway</html>")
}

const BAD_GATEWAY: Answer = Answer::Failed(Reason::Server(Some(502)));

fn joining() -> (Rig, Machine, RequestId, Secret) {
    let (world, laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();
    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: "desk".to_owned(),
    });
    let FlowStep::JoinCode { code, .. } = told.step(told.id) else {
        panic!("expected a code: {:?}", told.events);
    };

    (rig, laptop, told.id, code)
}

fn since(rig: &Rig, flow: RequestId) -> Told {
    Told {
        id: flow,
        events: rig.events(),
    }
}

/// The code of a new device that waits for an approval.
pub(super) fn newcomer(rig: &Rig) -> Secret {
    let now = Instant::now();
    let mut request = join::start(
        Machine::default().host(&rig.world),
        DeviceName::new("thinkpad").expect("name"),
        DeviceSystem::Linux,
        now,
        &MemoryStore::default(),
    )
    .expect("join");
    request.send(now).expect("send");

    Secret::new(request.codes().expect("codes").0.to_string())
}

pub(super) fn asking(rig: &Rig, target: DeviceId) -> (RequestId, Vec<DeviceId>) {
    let told = rig.ask(Request::Revoke { device: target });
    let FlowStep::Revoking { added, .. } = told.step(told.id) else {
        panic!("expected the question: {:?}", told.events);
    };

    (told.id, added)
}

pub(super) fn revoke_step(also: &[DeviceId]) -> Step {
    Step::Revoke {
        wipe: false,
        also: also.to_vec(),
    }
}

pub(super) fn listed(rig: &Rig) -> Vec<DeviceId> {
    rig.state().devices.iter().map(|device| device.id).collect()
}

pub(super) fn laptop_of(rig: &Rig, peer: &Peer) -> DeviceId {
    peer.machine.member(&rig.world).device_id
}

/// The rig, the laptop, and a device the laptop added after them.
pub(super) fn with_a_third() -> (Rig, Peer, DeviceId, DeviceId) {
    let (rig, peer, _) = up_to_date();
    let third = join_machine(&rig.world, &peer.machine)
        .member(&rig.world)
        .device_id;
    rig.sync_now();
    let laptop = laptop_of(&rig, &peer);

    (rig, peer, laptop, third)
}

/// The rig, the laptop, a device the laptop added and one that device added:
/// revoking the third shows the fourth, and neither sent the recovery wraps.
pub(super) fn with_a_chain() -> (Rig, Peer, DeviceId, DeviceId) {
    let (rig, peer, _) = up_to_date();
    let third = join_machine(&rig.world, &peer.machine);
    let fourth = join_machine(&rig.world, &third)
        .member(&rig.world)
        .device_id;
    let third = third.member(&rig.world).device_id;
    rig.sync_now();

    (rig, peer, third, fourth)
}

pub(super) fn drop_identity_posts(rig: &Rig) {
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
}

fn may_be_in_account(events: &[SyncEvent]) -> Vec<DeviceId> {
    events
        .iter()
        .filter_map(|event| match event {
            SyncEvent::MayBeInAccount(device) => Some(*device),
            _ => None,
        })
        .collect()
}

/// An approval whose keys never reached the server.
pub(super) fn cut_while_adding(rig: &Rig) -> (RequestId, Secret) {
    let code = newcomer(rig);
    let flow = rig.ask(Request::Approve { code: code.clone() }).id;
    rig.world.answer_instead(|request| {
        (request.method != "GET" && request.path.ends_with("/key-wraps")).then(Reply::dropped)
    });
    let told = rig.say(flow, Step::CodesMatch);
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    rig.world.honest_again();

    (flow, code)
}

#[test]
fn an_error_of_the_server_keeps_a_join_that_waits() {
    for approved_first in [false, true] {
        let (rig, laptop, flow, code) = joining();
        if approved_first {
            super::joining::approve_on(&rig.world, &laptop, &code);
        }
        rig.world.answer_instead(|request| {
            (request.method == "GET" && request.path.ends_with("/reply")).then(bad_gateway)
        });
        rig.advance(secs(2));
        assert!(!since(&rig, flow).closed(flow), "{approved_first}");
        rig.world.honest_again();
        if !approved_first {
            super::joining::approve_on(&rig.world, &laptop, &code);
        }

        rig.advance(secs(2));

        let told = since(&rig, flow);
        assert!(matches!(told.step(flow), FlowStep::JoinCompare { .. }));
        assert!(!rig.keyring.is_empty());
    }
}

#[test]
fn a_join_that_only_gets_errors_ends_at_its_deadline() {
    let (rig, _laptop, flow, _code) = joining();
    rig.world.answer_instead(|request| {
        (request.method == "GET" && request.path.ends_with("/reply")).then(bad_gateway)
    });

    rig.advance(secs(600));
    rig.advance(secs(2));

    let told = since(&rig, flow);
    assert!(matches!(
        told.steps(flow).as_slice(),
        [
            FlowStep::Ended(Reason::Expired { added: None }),
            FlowStep::Closed
        ]
    ));
    assert!(rig.keyring.is_empty());
    // Dropped by the worker, not left for the next look to find and tell.
    assert!(
        told.events
            .iter()
            .all(|event| !matches!(event, SyncEvent::AccountNotices(_))),
        "{:?}",
        told.events
    );
}

#[test]
fn a_poll_falls_due_at_the_deadline_and_not_after_it() {
    let (rig, _laptop, flow, _code) = joining();
    rig.advance(secs(599));
    assert!(since(&rig, flow).steps(flow).is_empty());

    rig.advance(secs(1));

    assert!(since(&rig, flow).closed(flow));
}

#[test]
fn an_error_of_the_server_keeps_an_approval_that_is_adding() {
    let (rig, _peer, _) = up_to_date();
    let flow = rig
        .ask(Request::Approve {
            code: newcomer(&rig),
        })
        .id;
    rig.world.answer_instead(|request| {
        (request.method == "PUT" && request.path.ends_with("/reply")).then(bad_gateway)
    });

    let told = rig.say(flow, Step::CodesMatch);

    assert_eq!(told.answer(), BAD_GATEWAY);
    assert!(!told.closed(flow));
    rig.world.honest_again();
    let told = rig.say(flow, Step::TryAgain);
    assert!(matches!(told.step(flow), FlowStep::Added { .. }));
}

#[test]
fn an_error_of_the_server_keeps_a_revocation_and_what_follows_it() {
    let (rig, _peer, laptop, third) = with_a_third();
    let (flow, added) = asking(&rig, laptop);
    assert_eq!(added, [third]);
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(bad_gateway)
    });

    let told = rig.say(flow, revoke_step(&[third]));

    assert_eq!(told.answer(), BAD_GATEWAY);
    assert!(!told.closed(flow));
    rig.world.honest_again();
    let told = rig.say(flow, Step::TryAgain);
    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    assert_eq!(listed(&rig).len(), 1);
}

#[test]
fn an_error_of_the_server_keeps_a_change_of_words_that_is_not_signed() {
    let (world, laptop, words) = account();
    let mut rig = Rig::new(world);
    join(&rig, &laptop);
    rig.start();
    let told = rig.ask(Request::ChangeWords {
        words: Secret::new(words),
        seen_by_others: false,
    });
    let flow = told.id;
    let FlowStep::Words(new) = told.step(flow) else {
        panic!("expected the new words");
    };
    let FlowStep::AskWords(positions) = rig.say(flow, Step::WordsWritten).step(flow) else {
        panic!("expected positions");
    };
    rig.world
        .answer_instead(|request| (request.method == "GET").then(bad_gateway));

    let told = rig.say(flow, Step::AskedWords(words_at(&new, positions)));

    assert_eq!(told.answer(), BAD_GATEWAY);
    assert!(!told.closed(flow));
    rig.world.honest_again();
    let told = rig.say(flow, Step::TryAgain);
    assert!(
        told.steps(flow)
            .iter()
            .any(|step| matches!(step, FlowStep::WordsOutcome(Words::New))),
        "{:?}",
        told.events
    );
}

#[test]
fn a_device_of_the_decision_that_is_revoked_already_counts_as_done() {
    let (rig, peer, _) = up_to_date();
    let [second, third] = [(); 2].map(|()| {
        join_machine(&rig.world, &peer.machine)
            .member(&rig.world)
            .device_id
    });
    rig.sync_now();
    let (flow, added) = asking(&rig, laptop_of(&rig, &peer));
    assert_eq!(added.len(), 2);
    let world = &rig.world;
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    revoke::start(peer.machine.host(world), second, &mut replica, &mut session)
        .expect("start")
        .revoke(false)
        .expect("decided")
        .run(&mut replica, &mut session)
        .expect("revoked");

    let told = rig.say(flow, revoke_step(&[second, third]));

    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    assert_eq!(listed(&rig).len(), 1);
}

#[test]
fn the_network_going_between_two_devices_loses_neither() {
    let mut lost = Vec::new();
    for left in 0..14 {
        let (rig, _peer, laptop, third) = with_a_third();
        let (flow, _) = asking(&rig, laptop);
        let posted = AtomicUsize::new(0);
        let after = AtomicUsize::new(0);
        rig.world.answer_instead(move |request| {
            if posted.load(Ordering::SeqCst) > 0 {
                return (after.fetch_add(1, Ordering::SeqCst) >= left).then(Reply::dropped);
            }
            if request.method == "POST" && request.path == "/v1/identity" {
                posted.fetch_add(1, Ordering::SeqCst);
            }
            None
        });
        let told = rig.say(flow, revoke_step(&[third]));
        rig.world.honest_again();
        let closed = told.closed(flow);
        rig.advance(secs(600));
        if closed && listed(&rig).contains(&third) {
            lost.push(left);
        }
    }

    assert_eq!(lost, Vec::<usize>::new());
}

#[test]
fn a_restart_goes_on_with_every_device_of_the_decision() {
    let (mut rig, _peer, laptop, third) = with_a_third();
    let (flow, _) = asking(&rig, laptop);
    drop_identity_posts(&rig);
    rig.say(flow, revoke_step(&[third]));
    rig.world.honest_again();

    rig.restart();

    assert_eq!(listed(&rig).len(), 1);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn what_did_not_begin_is_dropped_by_cancel_and_by_discard() {
    for cancel in [true, false] {
        let (mut rig, _peer, laptop, third) = with_a_third();
        let (flow, _) = asking(&rig, laptop);
        drop_identity_posts(&rig);
        rig.say(flow, revoke_step(&[third]));
        let told = if cancel {
            rig.world.honest_again();
            rig.ask(Request::Cancel(flow))
        } else {
            rig.world.answer_instead(|request| {
                (request.method == "POST" && request.path == "/v1/identity")
                    .then(|| Reply::error(422, "rejected"))
            });
            rig.restart();
            rig.ask(Request::Discard(FlowKind::Revocation))
        };
        assert_eq!(
            told.answer(),
            Answer::Failed(Reason::StillRevoking),
            "{cancel}"
        );

        rig.world.honest_again();
        rig.restart();

        let devices = listed(&rig);
        assert!(!devices.contains(&laptop), "{cancel}");
        assert!(devices.contains(&third), "{cancel}");
    }
}

#[test]
fn a_device_the_target_added_after_the_question_is_told() {
    for restart in [false, true] {
        let (mut rig, peer, _) = up_to_date();
        let laptop = laptop_of(&rig, &peer);
        let (flow, added) = asking(&rig, laptop);
        assert_eq!(added, Vec::new());
        if restart {
            drop_identity_posts(&rig);
            rig.say(flow, revoke_step(&[]));
            rig.world.honest_again();
            rig.stop();
        }
        let third = join_machine(&rig.world, &peer.machine)
            .member(&rig.world)
            .device_id;

        let events = if restart {
            rig.start();
            rig.events()
        } else {
            rig.say(flow, revoke_step(&[])).events
        };

        assert!(!listed(&rig).contains(&laptop), "{restart}");
        let told: Vec<DeviceId> = events
            .iter()
            .filter_map(|event| match event {
                SyncEvent::AccountNotices(notices) => Some(notices),
                _ => None,
            })
            .flatten()
            .filter_map(|notice| match notice {
                Notice::AddedMeanwhile { device_id, .. } => Some(*device_id),
                _ => None,
            })
            .collect();
        assert_eq!(told, [third], "{restart}");
    }
}

/// Refuses the revocation as one that would lose the key `nth` of the space.
fn would_lose(rig: &Rig, peer: &Peer, nth: usize) {
    let space_id = rig.world.space_of();
    let mut replica = peer.machine.replica(&rig.world);
    replica
        .pull(&mut peer.machine.session(&rig.world))
        .expect("pull");
    let (chain, _) = replica.space(&space_id).expect("space");
    let (key_id, _) = chain.unretired_keys()[nth];
    let refusal = serde_json::json!({
        "error": "recovery_keys_missing",
        "missing_keys": [{ "space_id": space_id, "key_ids": [key_id] }],
    });
    rig.world.answer_instead(move |request| {
        if request.method == "GET" && request.path.contains("/key-wraps") {
            return Some(Reply::json(serde_json::json!({ "key_wraps": [] })));
        }
        (request.method == "POST" && request.path == "/v1/identity")
            .then(|| Reply::new(422, refusal.to_string()))
    });
}

#[test]
fn keys_are_given_up_only_if_they_are_the_ones_shown() {
    for cancel_first in [false, true] {
        let (rig, peer, _) = up_to_date();
        let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
        would_lose(&rig, &peer, 0);
        let told = rig.say(flow, revoke_step(&[]));
        assert_eq!(
            told.answer(),
            Answer::Failed(Reason::KeysNotHeld(1)),
            "{:?}",
            told.events
        );
        if cancel_first {
            rig.world.answer_instead(|_| Some(Reply::dropped()));
            rig.ask(Request::Cancel(flow));
        }
        rig.world.honest_again();
        // As many keys as before, and another one.
        would_lose(&rig, &peer, 1);

        let told = rig.say(flow, Step::GiveUpKeys);

        assert_eq!(
            told.answer(),
            Answer::Failed(Reason::KeysNotHeld(1)),
            "{cancel_first}: {:?}",
            told.events
        );
        assert_eq!(listed(&rig).len(), 2);
    }
}

#[test]
fn the_time_left_of_a_join_counts_from_when_its_request_was_made() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    let flow = rig
        .ask(Request::Join {
            server: rig.server(),
            name: "desk".to_owned(),
        })
        .id;
    rig.world.honest_again();
    rig.advance(secs(300));

    let told = rig.say(flow, Step::TryAgain);

    let FlowStep::JoinCode { until, .. } = told.step(flow) else {
        panic!("expected a code: {:?}", told.events);
    };
    let left = until.duration_since(SystemTime::now()).expect("ahead");
    assert!(left <= secs(300), "told {left:?}, and 300 s are left");
    assert!(left > secs(240), "told {left:?}");
}

#[test]
fn an_approval_that_cannot_start_again_is_not_listed_any_more() {
    let (rig, _peer, _) = up_to_date();
    let (flow, code) = cut_while_adding(&rig);
    rig.ask(Request::Cancel(flow));
    assert_eq!(rig.state().unfinished, [FlowKind::Approval]);
    rig.world.answer_instead(|request| {
        (request.method == "GET" && request.path.ends_with("/request"))
            .then(|| Reply::error(404, "not_found"))
    });

    let told = rig.ask(Request::Approve { code });

    assert!(matches!(
        told.answer(),
        Answer::Failed(Reason::Expired { .. })
    ));
    assert_eq!(rig.state().unfinished, Vec::new());
    assert!(
        told.events
            .iter()
            .any(|event| matches!(event, SyncEvent::AccountNotices(_))),
        "{:?}",
        told.events
    );
}

#[test]
fn codes_that_differ_at_a_repeat_end_the_approval_that_was_begun() {
    let (rig, _peer, _) = up_to_date();
    let (flow, code) = cut_while_adding(&rig);
    rig.ask(Request::Cancel(flow));
    let device = rig.state().unfinished_approval.expect("listed");
    let flow = rig.ask(Request::Approve { code }).id;

    let told = rig.say(flow, Step::CodesDiffer);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(may_be_in_account(&told.events), [device]);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn an_approval_that_is_being_added_is_not_listed_as_unfinished() {
    let (rig, _peer, _) = up_to_date();
    cut_while_adding(&rig);

    rig.sync_now();

    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn a_flow_that_was_discarded_keeps_nothing_else_waiting() {
    let (world, _laptop, words) = account();
    let mut rig = Rig::new(world);
    rig.start();
    let recover = |rig: &Rig| Request::Recover {
        server: rig.server(),
        email: Secret::new("ana@example.com"),
        words: Secret::new(words.clone()),
        name: "mine".to_owned(),
    };
    drop_identity_posts(&rig);
    let flow = rig.ask(recover(&rig)).id;
    rig.world.honest_again();
    rig.ask(Request::Cancel(flow));
    assert_eq!(rig.state().unfinished, [FlowKind::Recovering]);

    // Both are taken before anything else is looked at.
    rig.worker()
        .send(Request::Discard(FlowKind::Recovering))
        .expect("running");
    let told = rig.ask(recover(&rig));

    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    assert_ne!(
        told.answer(),
        Answer::Refused(Refused::Unfinished(FlowKind::Recovering))
    );
}

/// A device that syncs a query, with the server then gone or refusing it.
fn cut_off(refused: bool) -> (Rig, Peer, DeviceId) {
    let (mut rig, peer, device) = member();
    rig.start();
    rig.save_query("synced", "SELECT 1");
    rig.sync_now();
    rig.world.answer_instead(move |_| {
        Some(match refused {
            false => Reply::dropped(),
            true => Reply::error(401, "login_failed"),
        })
    });
    rig.restart();
    assert_ne!(rig.gate(), GateState::Open);

    (rig, peer, device)
}

fn turn_off(rig: &Rig, delete_local: bool, without_server: bool) -> Told {
    rig.ask(Request::TurnOff {
        delete_local,
        without_server,
    })
}

fn told_it_stays_listed(events: &[SyncEvent], device: DeviceId) -> bool {
    events.iter().any(|event| {
        matches!(event, SyncEvent::AccountNotices(notices) if notices.iter().any(|notice| {
            matches!(notice, Notice::LeftListed { device_id, .. } if *device_id == device)
        }))
    })
}

#[test]
fn a_server_that_is_gone_or_refuses_keeps_nothing_read_only() {
    for refused in [false, true] {
        let (rig, _peer, device) = cut_off(refused);
        let told = turn_off(&rig, false, false);
        assert!(matches!(told.answer(), Answer::Failed(_)), "{refused}");

        let told = turn_off(&rig, false, true);

        assert_eq!(told.answer(), Answer::Done, "{refused}: {:?}", told.events);
        assert_eq!(rig.status(), Status::Off);
        assert_eq!(rig.gate(), GateState::Open);
        assert!(rig.keyring.is_empty());
        let events = [told.events, rig.events()].concat();
        assert!(told_it_stays_listed(&events, device), "{events:?}");
        let query = SavedQueryDto::new("new".to_owned(), "SELECT 2".to_owned(), None);
        rig.ui.saved_queries().insert(&query).expect("writable");
    }
}

#[test]
fn turning_off_without_the_server_deletes_what_was_synced_and_keeps_what_waits() {
    let (mut rig, _peer, _) = member();
    rig.start();
    rig.save_query("synced", "SELECT 1");
    rig.sync_now();
    let edited = rig.save_query("edited", "SELECT 2");
    rig.sync_now();
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    rig.ui
        .saved_queries()
        .set_sql(&edited, "SELECT 20")
        .expect("edit");

    let told = turn_off(&rig, true, true);

    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    assert_eq!(rig.queries(), ["SELECT 20"]);
}

#[test]
fn a_rotation_that_waits_does_not_keep_a_device_in() {
    let (rig, peer, device) = up_to_date();
    rig.save_query("mine", "SELECT 1");
    rig.sync_now();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|request| {
        (request.method == "POST"
            && (request.path.ends_with("/entries") || request.path.ends_with("/commits")))
        .then(|| Reply::error(422, "space_full"))
    });
    rig.say(flow, revoke_step(&[]));
    rig.advance(secs(600));
    let told = turn_off(&rig, false, false);
    assert_eq!(
        told.answer(),
        Answer::Refused(Refused::Unfinished(FlowKind::Rotation))
    );

    let told = turn_off(&rig, false, true);

    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    assert_eq!(rig.status(), Status::Off);
    assert!(
        told_it_stays_listed(&told.events, device) || told_it_stays_listed(&rig.events(), device)
    );
}

#[test]
fn the_words_and_the_other_devices_work_after_leaving_without_the_server() {
    let (world, laptop, words) = account();
    let mut rig = Rig::new(world);
    let device = join(&rig, &laptop);
    let mut peer = Peer::of(&rig.world, laptop);
    enable(&rig.ui, &rig.world, &[QUERY, SNIPPET]);
    peer.enable(&rig.world);
    rig.start();
    rig.save_query("synced", "SELECT 1");
    rig.sync_now();
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    turn_off(&rig, true, true);
    rig.world.honest_again();

    peer.sync(&rig.world);
    let told = rig.ask(Request::Recover {
        server: rig.server(),
        email: Secret::new("ana@example.com"),
        words: Secret::new(words),
        name: "again".to_owned(),
    });

    assert_eq!(queries(&peer.runtime), ["SELECT 1"]);
    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    // Until another device revokes it.
    assert!(listed(&rig).contains(&device));
}

#[test]
fn keys_given_up_for_one_device_are_asked_again_for_the_next() {
    let (rig, peer, third, fourth) = with_a_chain();
    let (flow, _) = asking(&rig, third);
    // The first entry of each device is told that recovery would lose a key,
    // the same one for both. That of the first device is then refused, as when
    // the key got a wrap meanwhile: it goes without giving the key up.
    let space_id = rig.world.space_of();
    let mut replica = peer.machine.replica(&rig.world);
    replica
        .pull(&mut peer.machine.session(&rig.world))
        .expect("pull");
    let (key_id, _) = replica.space(&space_id).expect("space").0.unretired_keys()[0];
    let refusal = serde_json::json!({
        "error": "recovery_keys_missing",
        "missing_keys": [{ "space_id": space_id, "key_ids": [key_id] }],
    });
    let entries = AtomicUsize::new(0);
    rig.world.answer_instead(move |request| {
        if request.method == "GET" && request.path.contains("/key-wraps") {
            return Some(Reply::json(serde_json::json!({ "key_wraps": [] })));
        }
        if request.method != "POST" || request.path != "/v1/identity" {
            return None;
        }
        match entries.fetch_add(1, Ordering::SeqCst) {
            0 | 3 => Some(Reply::new(422, refusal.to_string())),
            1 => Some(Reply::new(
                422,
                serde_json::json!({ "error": "rejected" }).to_string(),
            )),
            _ => None,
        }
    });
    let told = rig.say(flow, revoke_step(&[fourth]));
    assert_eq!(told.answer(), Answer::Failed(Reason::KeysNotHeld(1)));

    let told = rig.say(flow, Step::GiveUpKeys);

    assert_eq!(
        told.answer(),
        Answer::Failed(Reason::KeysNotHeld(1)),
        "{:?}",
        told.events
    );
    assert!(matches!(told.step(flow), FlowStep::LoseKeys(1)));
    assert!(listed(&rig).contains(&fourth));
    assert!(!listed(&rig).contains(&third));
}

/// The dialog of the decision stays open at its second device.
#[test]
fn a_rotation_that_is_owed_runs_while_the_dialog_waits_on_the_next_device() {
    let (mut rig, _peer, third, fourth) = with_a_chain();
    let (flow, _) = asking(&rig, third);
    let entries = AtomicUsize::new(0);
    rig.world.answer_instead(move |request| {
        if request.method != "POST" || request.path != "/v1/identity" {
            return None;
        }
        (entries.fetch_add(1, Ordering::SeqCst) > 0).then(|| Reply::new(500, "failed"))
    });

    let told = rig.say(flow, revoke_step(&[fourth]));

    assert!(!told.closed(flow));
    assert!(!listed(&rig).contains(&third));
    rig.stop();
    let store = rig.store();
    let owed = dbflux_sync_client::flow::rotate::resumed(rig.host(&store)).expect("saved");
    assert!(owed.is_none(), "the rotation was not run");
}

/// Approved while this device is offline, and then the code runs out: accepted
/// that no notice is left, and the device is in the account.
#[test]
fn a_code_that_expires_offline_after_it_was_approved_leaves_no_notice() {
    let (world, laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();
    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: "desk".to_owned(),
    });
    let FlowStep::JoinCode { code, .. } = told.step(told.id) else {
        panic!("expected a code: {:?}", told.events);
    };
    super::joining::approve_on(&rig.world, &laptop, &code);
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    rig.advance(secs(600));
    rig.advance(secs(2));
    rig.world.honest_again();

    rig.stop();
    let store = rig.store();
    assert!(
        rig.host(&store)
            .saved()
            .expect("saved")
            .notices()
            .is_empty()
    );
    let mut replica = laptop.replica(&rig.world);
    replica.pull(&mut laptop.session(&rig.world)).expect("pull");
    let active = replica
        .identity()
        .expect("identity")
        .active_devices()
        .count();
    assert_eq!(active, 2);
}

/// The keyring does not let the keys go while the leave runs with a flow in
/// hand: the dialog is closed all the same and keeps nothing else out.
#[test]
fn a_leave_that_is_cut_with_a_flow_in_hand_closes_it() {
    let (rig, peer, device) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    drop_identity_posts(&rig);
    rig.say(flow, revoke_step(&[]));
    rig.world.honest_again();
    super::flows::revoke_the_rig(&rig, &peer, device, false);
    rig.world.tamper_replies(|request, reply| {
        if request.path != "/v1/heads" {
            return reply;
        }
        let mut heads: serde_json::Value = serde_json::from_slice(reply.body()).expect("heads");
        heads["identity_head"]["seq"] = 0.into();
        Reply::json(heads)
    });
    rig.sync_now();
    rig.world.honest_again();
    rig.keyring.fail_deletes(true);

    let told = rig.say(flow, Step::TryAgain);

    assert!(told.closed(flow), "{:?}", told.events);
    rig.keyring.fail_deletes(false);
    rig.sync_now();
    assert!(matches!(rig.status(), Status::Revoked(_)));
    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: "desk".to_owned(),
    });
    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
}
