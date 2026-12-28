use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use dbflux_sync_client::{
    Notice,
    flow::{change, rotate},
    test_support::{Reply, account, join as join_machine},
};
use dbflux_sync_protocol::DeviceId;

use super::*;
use crate::sync::worker::{FlowKind, Reason, Refused};

fn asking(rig: &Rig, target: DeviceId) -> (RequestId, Vec<DeviceId>) {
    let told = rig.ask(Request::Revoke { device: target });
    assert_eq!(told.answer(), Answer::Done);
    let FlowStep::Revoking { added, .. } = told.step(told.id) else {
        panic!("expected the question: {:?}", told.events);
    };

    (told.id, added)
}

fn revoke(also: Vec<DeviceId>) -> Step {
    Step::Revoke { wipe: false, also }
}

fn laptop_of(rig: &Rig, peer: &Peer) -> DeviceId {
    peer.machine.member(&rig.world).device_id
}

fn listed(rig: &Rig) -> Vec<DeviceId> {
    rig.state().devices.iter().map(|device| device.id).collect()
}

/// The server gives no wraps, so this device holds no key to pass on.
fn holds_no_key(rig: &Rig) {
    rig.world.answer_instead(|request| {
        (request.method == "GET" && request.path.contains("/key-wraps"))
            .then(|| Reply::json(serde_json::json!({ "key_wraps": [] })))
    });
}

/// A revocation that asks about keys this device does not hold.
fn losing_keys(rig: &Rig, target: DeviceId) -> RequestId {
    let (flow, _) = asking(rig, target);
    holds_no_key(rig);
    let told = rig.say(flow, revoke(Vec::new()));
    assert!(
        matches!(told.answer(), Answer::Failed(Reason::KeysNotHeld(count)) if count > 0),
        "{:?}",
        told.events
    );
    assert!(matches!(told.step(flow), FlowStep::LoseKeys(_)));

    flow
}

#[test]
fn a_revocation_goes_to_the_end_and_the_keys_are_rotated() {
    let (rig, peer, device) = up_to_date();
    let laptop = laptop_of(&rig, &peer);
    let (flow, added) = asking(&rig, laptop);
    // This device is never offered, although the target added it.
    assert_eq!(added, Vec::new());

    let told = rig.say(flow, revoke(Vec::new()));

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    assert_eq!(listed(&rig), [device]);
    assert_eq!(rig.state().unfinished, Vec::new());
    assert_eq!(rig.status(), Status::UpToDate);
}

#[test]
fn devices_the_target_added_are_revoked_with_it() {
    let (rig, peer, device) = up_to_date();
    let other = join_machine(&rig.world, &peer.machine)
        .member(&rig.world)
        .device_id;
    rig.sync_now();
    let laptop = laptop_of(&rig, &peer);
    let (flow, added) = asking(&rig, laptop);
    assert_eq!(added, [other]);

    let told = rig.say(flow, revoke(added));

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(listed(&rig), [device]);
}

#[test]
fn a_device_that_cannot_be_revoked_opens_nothing() {
    let (rig, _peer, device) = up_to_date();

    let told = rig.ask(Request::Revoke { device });
    assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
    let told = rig.ask(Request::Revoke {
        device: DeviceId::new(uuid::Uuid::new_v4()),
    });
    assert_eq!(told.answer(), Answer::Failed(Reason::UnknownDevice));
    assert!(told.steps(told.id).is_empty());
}

#[test]
fn cancel_at_the_question_saves_nothing() {
    let (rig, peer, _) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));

    let told = rig.ask(Request::Cancel(flow));

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    rig.advance(secs(60));
    assert_eq!(listed(&rig).len(), 2);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn a_revocation_that_fails_is_tried_again() {
    let (rig, peer, device) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    let told = rig.say(flow, revoke(Vec::new()));
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert!(matches!(told.step(flow), FlowStep::Working));
    rig.world.honest_again();

    let told = rig.say(flow, Step::TryAgain);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(listed(&rig), [device]);
}

#[test]
fn a_cut_revocation_is_run_by_itself_after_a_restart() {
    let (mut rig, peer, device) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    rig.say(flow, revoke(Vec::new()));
    rig.world.honest_again();

    rig.restart();

    assert_eq!(listed(&rig), [device]);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn keys_that_are_not_held_are_given_up_only_by_the_person() {
    let (rig, peer, device) = up_to_date();
    let flow = losing_keys(&rig, laptop_of(&rig, &peer));

    let told = rig.say(flow, Step::GiveUpKeys);

    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    rig.world.honest_again();
    rig.sync_now();
    assert_eq!(listed(&rig), [device]);
}

#[test]
fn cancel_at_the_keys_keeps_the_device() {
    let (rig, peer, _) = up_to_date();
    let flow = losing_keys(&rig, laptop_of(&rig, &peer));
    rig.world.honest_again();

    let told = rig.ask(Request::Cancel(flow));

    assert_eq!(told.answer(), Answer::Done);
    rig.advance(secs(600));
    assert_eq!(listed(&rig).len(), 2);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn a_revocation_that_waits_is_taken_up_or_dropped_after_a_restart() {
    for discard in [false, true] {
        let (mut rig, peer, device) = up_to_date();
        losing_keys(&rig, laptop_of(&rig, &peer));
        rig.restart();
        assert_eq!(rig.state().unfinished, [FlowKind::Revocation], "{discard}");

        if discard {
            rig.world.honest_again();
            let told = rig.ask(Request::Discard(FlowKind::Revocation));
            assert_eq!(told.answer(), Answer::Done);
            rig.advance(secs(600));
            assert_eq!(listed(&rig).len(), 2);
        } else {
            let told = rig.ask(Request::Continue(FlowKind::Revocation));
            assert!(matches!(told.step(told.id), FlowStep::LoseKeys(_)));
            let told = rig.say(told.id, Step::GiveUpKeys);
            assert_eq!(told.answer(), Answer::Done);
            rig.world.honest_again();
            rig.sync_now();
            assert_eq!(listed(&rig), [device]);
        }
        // Keys that were given up leave the rotation that follows waiting.
        let left = rig.state().unfinished;
        assert!(!left.contains(&FlowKind::Revocation), "{discard}: {left:?}");
    }
}

#[test]
fn cancel_after_an_entry_without_an_answer_closes_and_says_it_still_revokes() {
    let (rig, peer, device) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    rig.say(flow, revoke(Vec::new()));
    rig.world.honest_again();

    let told = rig.ask(Request::Cancel(flow));

    // What was sent may still be stored, so the worker goes on with it.
    assert_eq!(told.answer(), Answer::Failed(Reason::StillRevoking));
    assert!(told.closed(flow));
    rig.advance(secs(60));
    assert_eq!(listed(&rig), [device]);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn cancel_that_does_not_reach_the_server_keeps_the_dialog_and_can_be_sent_again() {
    let (rig, peer, _) = up_to_date();
    let flow = losing_keys(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|_| Some(Reply::dropped()));

    for _ in 0..2 {
        let told = rig.ask(Request::Cancel(flow));
        assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
        assert!(!told.closed(flow), "{:?}", told.events);
    }
    rig.world.honest_again();
    let told = rig.ask(Request::Cancel(flow));

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    rig.advance(secs(600));
    assert_eq!(listed(&rig).len(), 2);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn keys_are_given_up_at_once_after_a_cancel_that_failed() {
    let (rig, peer, device) = up_to_date();
    let flow = losing_keys(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    rig.ask(Request::Cancel(flow));
    holds_no_key(&rig);

    let told = rig.say(flow, Step::GiveUpKeys);

    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    rig.world.honest_again();
    rig.sync_now();
    assert_eq!(listed(&rig), [device]);
}

#[test]
fn discarding_what_may_still_be_stored_says_it_still_revokes() {
    let (mut rig, peer, _) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    rig.say(flow, revoke(Vec::new()));
    // A later entry that is refused leaves the first one still out there.
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity")
            .then(|| Reply::error(422, "rejected"))
    });
    rig.restart();
    assert_eq!(rig.state().unfinished, [FlowKind::Revocation]);

    let told = rig.ask(Request::Discard(FlowKind::Revocation));

    assert_eq!(told.answer(), Answer::Failed(Reason::StillRevoking));
    assert_eq!(rig.state().unfinished, [FlowKind::Revocation]);
}

/// The devices of each state told before the request was answered.
fn listed_before_the_answer(told: &Told) -> Vec<Vec<DeviceId>> {
    told.events
        .iter()
        .take_while(|event| !matches!(event, SyncEvent::Answer(..)))
        .filter_map(|event| match event {
            SyncEvent::State(state) => Some(state.devices.iter().map(|held| held.id).collect()),
            _ => None,
        })
        .collect()
}

#[test]
fn the_list_of_devices_is_told_as_soon_as_a_revocation_ends() {
    let (rig, peer, device) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));

    let told = rig.say(flow, revoke(Vec::new()));

    assert_eq!(
        listed_before_the_answer(&told).last(),
        Some(&vec![device]),
        "{:?}",
        told.events
    );
}

#[test]
fn a_revocation_that_is_finished_after_a_restart_tells_the_list_of_devices() {
    let (mut rig, peer, device) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    rig.say(flow, revoke(Vec::new()));
    rig.stop();
    // The entry of the revocation arrives, and nothing that is written after
    // it: the rotation that follows fails before a round runs.
    let revoked = AtomicBool::new(false);
    rig.world.answer_instead(move |request| {
        if request.method == "POST" && request.path == "/v1/identity" {
            revoked.store(true, Ordering::SeqCst);
            return None;
        }
        (revoked.load(Ordering::SeqCst) && request.method != "GET").then(Reply::dropped)
    });

    rig.start();

    assert_eq!(listed(&rig), [device], "{:?}", rig.state());
}

/// The server shows less than before, which closes the account of the worker
/// until something is asked of it again.
fn close_the_account(rig: &Rig) {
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
}

#[test]
fn a_flow_in_hand_while_the_device_is_found_revoked_is_not_kept() {
    let (rig, peer, device) = up_to_date();
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    rig.say(flow, revoke(Vec::new()));
    rig.world.honest_again();
    close_the_account(&rig);
    super::flows::revoke_the_rig(&rig, &peer, device, false);
    rig.events();

    let told = rig.say(flow, Step::TryAgain);

    assert!(matches!(rig.status(), Status::Revoked(_)));
    let steps = told.steps(flow);
    assert!(
        matches!(
            steps[..],
            [.., FlowStep::Ended(Reason::Revoked), FlowStep::Closed]
        ),
        "{steps:?}"
    );
    let told = rig.ask(Request::Cancel(flow));
    assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: "desk".to_owned(),
    });
    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
}

/// The devices whose words the person is told to change.
fn words_to_change(rig: &mut Rig) -> Vec<DeviceId> {
    rig.stop();
    let devices = {
        let store = rig.store();
        let saved = rig.host(&store).saved().expect("saved");
        saved
            .notices()
            .iter()
            .filter_map(|notice| match notice {
                Notice::WordsSetByRevoked { device_id, .. } => Some(*device_id),
                _ => None,
            })
            .collect()
    };
    rig.start();

    devices
}

/// [`up_to_date`] after the laptop replaced the words of the account.
fn with_words_of_the_laptop() -> (Rig, Peer) {
    let (world, laptop, words) = account();
    let mut rig = Rig::new(world);
    join(&rig, &laptop);
    let peer = Peer::of(&rig.world, laptop);
    enable(&rig.ui, &rig.world, &[QUERY, SNIPPET]);
    peer.enable(&rig.world);
    replace_words(&rig, &peer, &words);
    rig.start();
    assert_eq!(rig.status(), Status::UpToDate);

    (rig, peer)
}

fn replace_words(rig: &Rig, peer: &Peer, words: &str) {
    let world = &rig.world;
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    let change::Start::Ready(shown) = change::start(
        peer.machine.host(world),
        words,
        false,
        &mut replica,
        &mut session,
    )
    .expect("start") else {
        panic!("expected the new words");
    };
    let new = Secret::new(shown.words().expect("words").to_string());
    let check = shown.written();
    let asked = words_at(&new, check.positions());
    let mut changing = check
        .answer([asked[0].expose(), asked[1].expose(), asked[2].expose()])
        .expect("answer");
    changing.run(&mut replica, &mut session).expect("changed");
    changing.close().expect("closed");
}

#[test]
fn words_that_the_revoked_device_set_are_told_to_be_changed() {
    for restarted in [false, true] {
        let (mut rig, peer) = with_words_of_the_laptop();
        let laptop = laptop_of(&rig, &peer);
        let (flow, _) = asking(&rig, laptop);
        rig.events();

        if restarted {
            rig.world.answer_instead(|request| {
                (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
            });
            rig.say(flow, revoke(Vec::new()));
            rig.world.honest_again();
            rig.restart();
        } else {
            assert_eq!(rig.say(flow, revoke(Vec::new())).answer(), Answer::Done);
        }

        assert_eq!(words_to_change(&mut rig), [laptop], "{restarted}");
    }
}

#[test]
fn a_rotation_that_is_owed_is_not_held_by_the_next_device_of_the_decision() {
    let (mut rig, _peer, third, fourth) = super::interrupted::with_a_chain();
    let (flow, _) = asking(&rig, third);
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    let told = rig.say(flow, revoke(vec![fourth]));
    // The decision was taken: it is saved and waits for the server.
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    rig.stop();
    // The first entry arrives, and the server fails for the second.
    let entries = AtomicUsize::new(0);
    rig.world.answer_instead(move |request| {
        if request.method != "POST" || request.path != "/v1/identity" {
            return None;
        }
        (entries.fetch_add(1, Ordering::SeqCst) > 0).then(|| Reply::new(500, "failed"))
    });

    rig.start();
    assert!(
        !listed(&rig).contains(&third),
        "the first one was not revoked"
    );
    rig.stop();

    let store = rig.store();
    let owed = rotate::resumed(rig.host(&store)).expect("saved");
    assert!(owed.is_none(), "the rotation was not run");
}

/// The words the person is told to change, for one change of them.
#[test]
fn one_change_of_words_is_told_once_and_until_somebody_else_changes_them() {
    let (world, laptop, words) = account();
    let mut rig = Rig::new(world);
    join(&rig, &laptop);
    let peer = Peer::of(&rig.world, laptop);
    enable(&rig.ui, &rig.world, &[QUERY, SNIPPET]);
    peer.enable(&rig.world);
    // The third device, which the laptop added, sets the words.
    let third = join_machine(&rig.world, &peer.machine);
    let third_id = third.member(&rig.world).device_id;
    let new = {
        let world = &rig.world;
        let (mut replica, mut session) = (third.replica(world), third.session(world));
        replica.pull(&mut session).expect("pull");
        let change::Start::Ready(shown) =
            change::start(third.host(world), &words, false, &mut replica, &mut session)
                .expect("start")
        else {
            panic!("expected the new words");
        };
        let new = Secret::new(shown.words().expect("words").to_string());
        let check = shown.written();
        let asked = words_at(&new, check.positions());
        let mut changing = check
            .answer([asked[0].expose(), asked[1].expose(), asked[2].expose()])
            .expect("answer");
        changing.run(&mut replica, &mut session).expect("changed");
        changing.close().expect("closed");
        new
    };
    rig.start();
    assert_eq!(rig.status(), Status::UpToDate);
    let (flow, _) = asking(&rig, laptop_of(&rig, &peer));
    assert_eq!(rig.say(flow, revoke(vec![third_id])).answer(), Answer::Done);
    assert_eq!(words_to_change(&mut rig), [third_id]);
    rig.events();

    let told = rig.ask(Request::ChangeWords {
        words: new,
        seen_by_others: false,
    });
    let flow = told.id;
    let FlowStep::Words(next) = told.step(flow) else {
        panic!("expected the words: {:?}", told.events);
    };
    let FlowStep::AskWords(at) = rig.say(flow, Step::WordsWritten).step(flow) else {
        panic!("expected positions");
    };
    let done = rig.say(flow, Step::AskedWords(words_at(&next, at)));
    assert_eq!(done.answer(), Answer::Done);
    rig.sync_now();

    let events = [done.events, rig.events()].concat();
    assert!(
        events.iter().any(|event| matches!(
            event,
            SyncEvent::AccountNoticesDropped(dropped)
                if matches!(dropped[..], [Notice::WordsSetByRevoked { .. }])
        )),
        "{events:?}"
    );
    assert!(words_to_change(&mut rig).is_empty());
}

#[test]
fn only_the_devices_of_the_question_can_be_decided() {
    let (rig, peer, device) = up_to_date();
    let third = join_machine(&rig.world, &peer.machine)
        .member(&rig.world)
        .device_id;
    rig.sync_now();
    let laptop = laptop_of(&rig, &peer);
    // The laptop added the third, so the question about the third shows nobody.
    let (flow, added) = asking(&rig, third);
    assert_eq!(added, Vec::new());
    for other in [laptop, device] {
        let before = rig.world.requests();

        let told = rig.say(flow, revoke(vec![other]));

        assert_eq!(
            told.answer(),
            Answer::Refused(Refused::NotNow),
            "{:?}",
            told.events
        );
        assert!(!told.closed(flow));
        assert_eq!(rig.world.requests(), before);
        assert_eq!(rig.state().unfinished, Vec::new());
        assert_eq!(listed(&rig).len(), 3);
    }

    // The dialog is still at its question.
    assert_eq!(rig.say(flow, revoke(Vec::new())).answer(), Answer::Done);
}
