//! The stream that says a head moved.

use dbflux_sync_client::test_support::{PULL, Reply};

use super::*;

/// [`member`] up to date, with one stream open.
fn listening() -> (Rig, Peer) {
    let (mut rig, peer, _) = member();
    rig.world.serve_streams();
    rig.start();
    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.world.streams(), 1);

    (rig, peer)
}

/// Returns once the stream that `end` ends was opened again and pulled after.
fn until_reopened(rig: &Rig, end: impl FnOnce()) {
    let streams = rig.world.streams();
    end();
    rig.world.until_streams(streams + 1);
    rig.settle();
}

#[test]
fn what_another_device_wrote_arrives_when_it_is_announced() {
    let (rig, mut laptop) = listening();
    save_query(&laptop.runtime, "theirs", "select 3");
    laptop.sync(&rig.world);
    rig.advance(secs(2));
    assert!(rig.queries().is_empty(), "nothing is due yet");

    until_reopened(&rig, || rig.world.announce());

    assert_eq!(rig.queries(), ["select 3"]);
    assert_eq!(rig.status(), Status::UpToDate);
}

#[test]
fn what_was_written_while_no_stream_was_open_is_pulled_once_one_is() {
    let (rig, mut laptop) = listening();
    save_query(&laptop.runtime, "theirs", "select 3");
    laptop.sync(&rig.world);
    rig.advance(secs(25));

    until_reopened(&rig, || rig.world.end_streams());

    assert_eq!(rig.queries(), ["select 3"]);
}

#[test]
fn a_device_has_one_stream_open_however_many_rounds_it_runs() {
    let (rig, _laptop) = listening();

    for _ in 0..5 {
        rig.advance(secs(30));
        rig.sync_now();
    }

    assert_eq!(rig.world.streams(), 1);
}

#[test]
fn a_server_with_no_streams_is_asked_ever_less_and_syncs_as_before() {
    let (mut rig, mut laptop, _) = member();
    rig.start();
    save_query(&laptop.runtime, "theirs", "select 3");
    laptop.sync(&rig.world);

    for _ in 0..60 {
        rig.advance(secs(10));
        assert_eq!(rig.status(), Status::UpToDate);
    }

    assert_eq!(rig.queries(), ["select 3"]);
    let asked = rig.world.streams();
    assert!((2..=8).contains(&asked), "asked {asked} times in 10 min");
    assert!(
        rig.audit
            .rows()
            .iter()
            .all(|row| row.error_message.is_none())
    );
}

#[test]
fn a_busy_server_is_left_alone_for_as_long_as_it_asks() {
    let (mut rig, _laptop, _) = member();
    rig.world.refuse_streams(Reply::busy(120));
    rig.start();
    assert_eq!(rig.world.streams(), 1);

    rig.advance(secs(119));
    assert_eq!(rig.world.streams(), 1);

    rig.advance(secs(2));
    assert_eq!(rig.world.streams(), 2);
    assert_eq!(rig.status(), Status::UpToDate);
}

#[test]
fn what_one_account_was_asked_to_wait_does_not_hold_for_the_next() {
    let (mut rig, laptop, _) = member();
    rig.world.refuse_streams(Reply::busy(3600));
    rig.start();
    assert_eq!(rig.world.streams(), 1);
    let told = rig.ask(Request::TurnOff {
        delete_local: false,
        without_server: false,
    });
    assert_eq!(told.answer(), Answer::Done);

    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: "desk".to_owned(),
    });
    let flow = told.id;
    let FlowStep::JoinCode { code, .. } = told.step(flow) else {
        panic!("expected a code: {:?}", told.events);
    };
    joining::approve_on(&rig.world, &laptop.machine, &code);
    rig.advance(secs(2));
    assert_eq!(rig.say(flow, Step::CodesMatch).answer(), Answer::Done);

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.world.streams(), 2);
}

#[test]
fn a_server_that_announces_without_end_does_not_keep_the_device_going() {
    for body in [PULL, ""] {
        let (mut rig, _laptop, _) = member();
        rig.world.answer_streams(body);
        rig.start();
        rig.settle();
        let (streams, requests) = (rig.world.streams(), rig.world.requests());

        rig.settle();
        rig.advance(secs(1));

        assert_eq!(rig.world.streams(), streams, "{body:?}");
        assert_eq!(rig.world.requests(), requests, "{body:?}");
    }
}

#[test]
fn a_session_that_ended_is_listened_to_again_after_the_next_login() {
    let (rig, mut laptop) = listening();
    rig.world.end_sessions();
    rig.advance(secs(25));
    until_reopened(&rig, || rig.world.end_streams());

    // The round that signs in again, and the stream after it.
    rig.advance(secs(30));
    rig.advance(secs(30));
    save_query(&laptop.runtime, "theirs", "select 3");
    laptop.sync(&rig.world);
    until_reopened(&rig, || rig.world.announce());

    assert_eq!(rig.queries(), ["select 3"]);
}

#[test]
fn an_open_stream_keeps_neither_a_stop_nor_a_drop_waiting() {
    let (mut rig, _laptop) = listening();
    rig.stop();
    assert!(rig.lock_is_free());

    rig.start();
    assert_eq!(rig.status(), Status::UpToDate);
    drop(rig.worker.take());
    let bound = Instant::now() + secs(20);
    while !rig.lock_is_free() {
        assert!(Instant::now() < bound, "the worker outlives its handle");
        std::thread::sleep(Duration::from_millis(5));
    }
}
