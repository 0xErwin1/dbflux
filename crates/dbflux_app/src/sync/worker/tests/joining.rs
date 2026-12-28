use std::sync::atomic::{AtomicUsize, Ordering};

use dbflux_sync_client::{
    Notice,
    flow::approve::{self, Approve},
    test_support::{Machine, Reply, World, account},
};
use dbflux_sync_protocol::{DeviceId, DeviceSystem};

use super::*;
use crate::sync::worker::{FlowKind, Reason, Refused};

fn rig() -> (Rig, Machine) {
    let (world, laptop, _words) = account();
    let mut rig = Rig::new(world);
    rig.start();

    (rig, laptop)
}

fn join(rig: &Rig) -> Request {
    Request::Join {
        server: rig.server(),
        name: "thinkpad".to_owned(),
    }
}

/// The other device approves `code`, and gives what it saw of this one.
pub(super) fn approve_on(world: &World, laptop: &Machine, code: &Secret) -> (String, DeviceSystem) {
    let mut session = laptop.session(world);
    let Approve::Compare(compare) =
        approve::start(laptop.host(world), &mut session, code.expose()).expect("approve")
    else {
        panic!("expected a request to compare");
    };
    let seen = (compare.name().as_str().to_owned(), compare.system());
    compare
        .codes_match()
        .run(&mut laptop.replica(world), &mut laptop.session(world))
        .expect("add");
    approve::close(&laptop.host(world)).expect("close");

    seen
}

fn showing_a_code(rig: &Rig) -> (RequestId, Secret) {
    let told = rig.ask(join(rig));
    assert_eq!(told.answer(), Answer::Done);
    let FlowStep::JoinCode { code, .. } = told.step(told.id) else {
        panic!("expected a code: {:?}", told.events);
    };

    (told.id, code)
}

fn comparing(rig: &Rig, laptop: &Machine) -> RequestId {
    let (flow, code) = showing_a_code(rig);
    approve_on(&rig.world, laptop, &code);
    rig.advance(secs(2));
    let told = Told {
        id: flow,
        events: rig.events(),
    };
    assert!(matches!(told.step(flow), FlowStep::JoinCompare { .. }));

    flow
}

fn polls(rig: &Rig) -> Arc<AtomicUsize> {
    let polled = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&polled);
    rig.world.before_each_request(move |request| {
        if request.method == "GET" && request.path.ends_with("/reply") {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });

    polled
}

fn dropped_notice(events: &[SyncEvent]) -> bool {
    events.iter().any(|event| {
        matches!(event, SyncEvent::AccountNotices(notices)
            if notices.iter().any(|notice| matches!(notice, Notice::JoinDropped { .. })))
    })
}

/// A pull that does not get through, after the person confirmed.
fn confirmed_and_cut(rig: &Rig, laptop: &Machine) -> RequestId {
    let flow = comparing(rig, laptop);
    rig.world.answer_instead(|request| {
        request
            .path
            .starts_with("/v1/identity")
            .then(Reply::dropped)
    });
    let told = rig.say(flow, Step::CodesMatch);
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert!(matches!(told.step(flow), FlowStep::Working));
    rig.world.honest_again();

    flow
}

#[test]
fn a_join_waits_for_the_other_device_and_goes_to_the_end() {
    let (rig, laptop) = rig();
    let polled = polls(&rig);
    let (flow, code) = showing_a_code(&rig);
    rig.advance(secs(2));
    rig.advance(secs(2));
    assert!(polled.load(Ordering::SeqCst) >= 2);

    let (name, _) = approve_on(&rig.world, &laptop, &code);
    assert_eq!(name, "thinkpad");
    rig.advance(secs(2));
    let told = rig.say(flow, Step::CodesMatch);

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.state().devices.len(), 2);
    let after = polled.load(Ordering::SeqCst);
    rig.advance(secs(60));
    assert_eq!(polled.load(Ordering::SeqCst), after);
}

#[test]
fn a_code_that_nobody_approves_expires_and_is_not_polled_again() {
    let (rig, _laptop) = rig();
    let polled = polls(&rig);
    let (flow, _code) = showing_a_code(&rig);

    rig.advance(secs(600));

    let told = Told {
        id: flow,
        events: rig.events(),
    };
    let steps = told.steps(flow);
    assert!(matches!(
        steps.as_slice(),
        [
            FlowStep::Ended(Reason::Expired { added: None }),
            FlowStep::Closed
        ]
    ));
    assert!(rig.keyring.is_empty());
    assert!(!dropped_notice(&[told.events, rig.events()].concat()));
    let after = polled.load(Ordering::SeqCst);
    rig.advance(secs(60));
    assert_eq!(polled.load(Ordering::SeqCst), after);
    assert_eq!(rig.status(), Status::Off);
    showing_a_code(&rig);
}

#[test]
fn cancel_while_the_code_waits_ends_the_polls() {
    let (rig, _laptop) = rig();
    let polled = polls(&rig);
    let (flow, _code) = showing_a_code(&rig);

    let told = rig.ask(Request::Cancel(flow));

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    let after = polled.load(Ordering::SeqCst);
    rig.advance(secs(60));
    assert_eq!(polled.load(Ordering::SeqCst), after);
    assert!(rig.keyring.is_empty());
    assert!(rig.lock_is_free());
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn codes_that_differ_or_a_cancel_after_the_reply_drop_the_device() {
    for cancel in [false, true] {
        let (rig, laptop) = rig();
        let flow = comparing(&rig, &laptop);

        let told = match cancel {
            true => rig.ask(Request::Cancel(flow)),
            false => rig.say(flow, Step::CodesDiffer),
        };

        assert_eq!(told.answer(), Answer::Done);
        assert!(told.closed(flow));
        assert!(
            dropped_notice(&[told.events, rig.events()].concat()),
            "{cancel}"
        );
        assert_eq!(rig.status(), Status::Off);
        assert!(rig.keyring.is_empty());
    }
}

#[test]
fn a_request_that_does_not_reach_the_server_is_sent_again() {
    let (rig, laptop) = rig();
    rig.world.answer_instead(|_| Some(Reply::dropped()));

    let told = rig.ask(join(&rig));

    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    let flow = told.id;
    assert!(matches!(told.step(flow), FlowStep::Working));
    rig.world.honest_again();
    let told = rig.say(flow, Step::TryAgain);
    assert_eq!(told.answer(), Answer::Done);
    let FlowStep::JoinCode { code, .. } = told.step(flow) else {
        panic!("expected a code");
    };
    approve_on(&rig.world, &laptop, &code);
}

#[test]
fn a_confirmed_join_that_fails_is_tried_again() {
    let (rig, laptop) = rig();
    let flow = confirmed_and_cut(&rig, &laptop);

    let told = rig.say(flow, Step::TryAgain);

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    assert_eq!(rig.status(), Status::UpToDate);
}

#[test]
fn a_cut_join_goes_on_or_is_discarded_after_a_restart() {
    for discard in [false, true] {
        let (mut rig, laptop) = rig();
        confirmed_and_cut(&rig, &laptop);
        rig.restart();
        assert_eq!(rig.state().unfinished, [FlowKind::Joining]);
        assert!(rig.state().unfinished_may_exist);

        let told = rig.ask(match discard {
            true => Request::Discard(FlowKind::Joining),
            false => Request::Continue(FlowKind::Joining),
        });

        assert_eq!(told.answer(), Answer::Done, "{discard}");
        assert_eq!(rig.state().unfinished, Vec::new());
        if discard {
            assert!(dropped_notice(&[told.events, rig.events()].concat()));
            assert_eq!(rig.status(), Status::Off);
            assert!(rig.keyring.is_empty());
        } else {
            assert_eq!(rig.status(), Status::UpToDate);
        }
    }
}

#[test]
fn a_join_cut_before_the_codes_were_confirmed_is_dropped_and_told() {
    let (mut rig, _laptop) = rig();
    showing_a_code(&rig);

    rig.restart();

    assert!(dropped_notice(&rig.events()));
    assert_eq!(rig.status(), Status::Off);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn a_join_is_refused_where_it_makes_no_sense() {
    let (rig, laptop) = rig();
    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: String::new(),
    });
    assert_eq!(told.answer(), Answer::Failed(Reason::DeviceName));
    assert!(told.steps(told.id).is_empty());
    let flow = comparing(&rig, &laptop);
    let told = rig.say(flow, Step::WordsWritten);
    assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
    rig.say(flow, Step::CodesMatch);

    let told = rig.ask(join(&rig));

    assert_eq!(told.answer(), Answer::Refused(Refused::AccountExists));
}

#[test]
fn cancel_before_the_request_arrived_drops_it_and_after_the_confirmation_keeps_it() {
    let (rig, _laptop) = rig();
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    let flow = rig.ask(join(&rig)).id;
    rig.world.honest_again();

    let told = rig.ask(Request::Cancel(flow));

    assert_eq!(told.answer(), Answer::Done);
    assert!(rig.keyring.is_empty());
    assert_eq!(rig.state().unfinished, Vec::new());

    let (rig, laptop) = self::rig();
    let flow = confirmed_and_cut(&rig, &laptop);
    let told = rig.ask(Request::Cancel(flow));
    assert!(told.closed(flow));
    assert_eq!(rig.state().unfinished, [FlowKind::Joining]);
}

/// The joins that this device is still told it may have left behind.
fn left_behind(rig: &mut Rig) -> Vec<DeviceId> {
    rig.stop();
    let devices = {
        let store = rig.store();
        let saved = rig.host(&store).saved().expect("saved");
        saved
            .notices()
            .iter()
            .filter_map(|notice| match notice {
                Notice::JoinDropped { device_id, .. } => Some(*device_id),
                _ => None,
            })
            .collect()
    };
    rig.start();

    devices
}

#[test]
fn a_dropped_join_is_told_until_the_account_says_that_device_is_revoked() {
    let (mut rig, laptop) = rig();
    let flow = comparing(&rig, &laptop);
    rig.say(flow, Step::CodesDiffer);
    let flow = comparing(&rig, &laptop);
    rig.say(flow, Step::CodesMatch);
    assert_eq!(rig.status(), Status::UpToDate);
    let dropped = left_behind(&mut rig);
    let [dropped] = dropped[..] else {
        panic!("one dropped join: {dropped:?}");
    };

    // Still a device of the account.
    rig.sync_now();
    assert_eq!(left_behind(&mut rig), [dropped]);

    let peer = Peer::of(&rig.world, laptop);
    super::flows::revoke_the_rig(&rig, &peer, dropped, false);
    rig.events();
    rig.sync_now();

    let told = rig.events().into_iter().any(|event| {
        matches!(event, SyncEvent::AccountNoticesDropped(notices)
            if matches!(notices[..], [Notice::JoinDropped { device_id, .. }] if device_id == dropped))
    });
    assert!(told);
    assert!(left_behind(&mut rig).is_empty());
}

#[test]
fn cancel_of_a_code_that_may_be_approved_says_that_this_device_may_be_added() {
    let (rig, laptop) = rig();
    let (flow, code) = showing_a_code(&rig);
    approve_on(&rig.world, &laptop, &code);

    let told = rig.ask(Request::Cancel(flow));

    assert_eq!(told.answer(), Answer::Done);
    assert!(dropped_notice(&[told.events, rig.events()].concat()));
}

/// The code lives from when it is made, however long the server takes to take
/// the request.
#[test]
fn the_deadline_of_a_code_does_not_count_the_time_the_request_took() {
    let (rig, _laptop) = rig();
    rig.world.before_each_request(|request| {
        if request.method != "GET" && request.path.contains("/enrollments") {
            std::thread::sleep(std::time::Duration::from_secs(3));
        }
    });
    let asked = std::time::SystemTime::now();

    let told = rig.ask(join(&rig));

    let FlowStep::JoinCode { until, .. } = told.step(told.id) else {
        panic!("expected a code: {:?}", told.events);
    };
    let shown = until.duration_since(asked).expect("ahead");
    assert!(shown < secs(602), "told {shown:?} after it was asked for");
}
