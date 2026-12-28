#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::time::{Duration, SystemTime};

use dbflux_app::sync::worker::{
    Answer, FlowKind, FlowStep, Reason, Request, RequestId, Secret, Status, Step, SyncState,
};
use dbflux_sync_client::flow::{
    approve::{self, Approve},
    join::{self, Poll},
};
use dbflux_sync_client::test_support::{Machine, MemoryStore, Reply, World, account};
use dbflux_sync_protocol::{DeviceName, DeviceSystem};
use dbflux_ui_base::keyboard_coverage::FrameCapture;
use dbflux_ui_base::sync::DeviceId;
use gpui::{MouseButton, MouseDownEvent, MouseUpEvent, TestAppContext};

use crate::settings::sync_section::dialog::tests::{answer_again, open_live};
use crate::settings::sync_section::tests::{Rig, member, off, open};

const CODE: &str = "7KQ4M9XTRB2WHZD5NC8EF3VAG0";
const CHECK: &str = "K7M2Q9XD4HTBR6WN";
const NEW_CHECK: &str = "3FZP8NCAV5JE1YGS";

fn join_code(seconds: u64) -> FlowStep {
    FlowStep::JoinCode {
        code: Secret::new(CODE),
        check: Secret::new(CHECK),
        until: SystemTime::now() + Duration::from_secs(seconds),
    }
}

fn join_compare() -> FlowStep {
    FlowStep::JoinCompare {
        check: Secret::new(NEW_CHECK),
    }
}

/// The join dialog, sent.
fn join_sent(rig: &mut Rig<'_>) -> RequestId {
    rig.state(off());
    rig.open_from("sync-join");
    rig.window.simulate_input("https://sync.example.com");
    rig.press("tab");
    rig.press("ctrl-a");
    rig.window.simulate_input("thinkpad");
    rig.settle();
    rig.click("sync-primary");
    rig.settle();

    rig.last_id()
}

fn join_comparing(rig: &mut Rig<'_>) -> RequestId {
    let flow = join_sent(rig);
    rig.flow(flow, join_code(600));
    rig.answer(flow, Answer::Done);
    rig.flow(flow, join_compare());

    flow
}

fn last_step(rig: &mut Rig<'_>) -> (RequestId, Step) {
    match rig.sent().pop() {
        Some(Request::Step(flow, step)) => (flow, step),
        other => panic!("expected a step: {other:?}"),
    }
}

fn never_matched(rig: &mut Rig<'_>) -> bool {
    !rig.sent()
        .iter()
        .any(|request| matches!(request, Request::Step(_, Step::CodesMatch)))
}

#[gpui::test]
fn a_join_shows_its_code_and_the_time_left(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = join_sent(&mut rig);
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::Join { server, name }]
            if server == "https://sync.example.com" && name == "thinkpad"
    ));
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Sending\u{2026}");

    rig.flow(flow, join_code(492));
    rig.answer(flow, Answer::Done);
    rig.assert_drawn(
        &["sync-join-code", "sync-check-code", "sync-check-help"],
        &["sync-primary"],
    );
    let exposed = rig.exposed(&capture);
    for secret in ["7KQ4", "3VAG0", "K7M2", "R6WN"] {
        assert!(!exposed.contains(secret), "{secret} is exposed");
    }
    assert!(rig.text_of(&capture, "sync-time-left").starts_with("8:1"));

    rig.click("sync-copy-code");
    let copied = rig
        .window
        .update(|_, cx| cx.read_from_clipboard().and_then(|item| item.text()));
    assert_eq!(copied.as_deref(), Some(CODE));

    rig.window.executor().advance_clock(Duration::from_secs(60));
    assert!(rig.text_of(&capture, "sync-time-left").starts_with("7:1"));
    // At zero the dialog waits for what the worker says.
    rig.window
        .executor()
        .advance_clock(Duration::from_secs(900));
    assert_eq!(rig.text_of(&capture, "sync-time-left"), "0:00 left");
    assert_eq!(rig.sent().len(), 1);
}

#[gpui::test]
fn the_question_starts_on_different_and_enter_answers_it(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = join_comparing(&mut rig);
    rig.assert_drawn(
        &["sync-different", "sync-match", "sync-new-check-help"],
        &["sync-cancel"],
    );

    rig.enter_on_focused();

    let (to, step) = last_step(&mut rig);
    assert_eq!(to, flow);
    assert!(matches!(step, Step::CodesDiffer), "{step:?}");
    assert!(never_matched(&mut rig));
}

#[gpui::test]
fn they_match_is_never_answered_by_closing_a_late_event_or_a_double_click(cx: &mut TestAppContext) {
    let mut rig = open(cx);

    for how in ["escape", "modal-close"] {
        let flow = join_comparing(&mut rig);
        if how == "escape" {
            rig.press(how);
        } else {
            rig.click(how);
        }
        assert!(!rig.open_now(), "{how}");
        assert!(matches!(
            rig.sent().last(),
            Some(Request::Cancel(id)) if *id == flow
        ));
    }

    // Enter that arrives before the question does nothing to it.
    let flow = join_sent(&mut rig);
    rig.press("enter");
    rig.flow(flow, join_code(600));
    rig.answer(flow, Answer::Done);
    rig.press("enter");
    rig.flow(flow, join_compare());

    // The second click of a double click lands where the button appeared.
    rig.settle();
    let position = rig
        .window
        .debug_bounds("sync-match")
        .expect("the button")
        .center();
    rig.window.simulate_event(MouseDownEvent {
        button: MouseButton::Left,
        position,
        modifiers: gpui::Modifiers::default(),
        click_count: 2,
        first_mouse: false,
    });
    rig.window.simulate_event(MouseUpEvent {
        button: MouseButton::Left,
        position,
        modifiers: gpui::Modifiers::default(),
        click_count: 2,
    });
    rig.settle();
    assert!(never_matched(&mut rig));

    // Reached with Tab, it is a deliberate answer.
    rig.press("tab");
    rig.enter_on_focused();
    let (to, step) = last_step(&mut rig);
    assert_eq!(to, flow);
    assert!(matches!(step, Step::CodesMatch), "{step:?}");
}

#[gpui::test]
fn a_join_that_matched_goes_on_to_the_end_or_is_tried_again(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = join_comparing(&mut rig);

    rig.click("sync-match");
    rig.settle();
    let matched = rig.last_id();
    assert_eq!(rig.text_of(&capture, "sync-match"), "Adding\u{2026}");
    assert!(rig.text_of(&capture, "sync-cancel").starts_with("Close"));

    rig.working(flow, matched, Reason::Offline);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not reach the server."
    );
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Try again");
    let retried = answer_again(&mut rig);
    let (to, step) = last_step(&mut rig);
    assert_eq!(to, flow);
    assert!(matches!(step, Step::TryAgain), "{step:?}");

    rig.flow(flow, FlowStep::Closed);
    rig.answer(retried, Answer::Done);
    assert!(!rig.open_now());
}

#[gpui::test]
fn every_ending_of_a_join_is_one_dialog_with_its_message(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);

    // Different: said, and a new code is one button away.
    let flow = join_comparing(&mut rig);
    rig.click("sync-different");
    let answered = rig.last_id();
    rig.flow(flow, FlowStep::Closed);
    rig.answer(answered, Answer::Done);
    assert!(
        rig.text_of(&capture, "sync-dialog")
            .contains("Could not add this device")
    );
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The check codes differ. On your other device, revoke thinkpad."
    );
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Get a new code");
    rig.click("sync-primary");
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Join { name, .. }) if name == "thinkpad"
    ));
    rig.press("escape");

    for (reason, message) in [
        (Reason::Expired { added: None }, "The code expired."),
        (
            Reason::ReplyRefused,
            "The reply did not pass the checks. On your other device, revoke thinkpad.",
        ),
        (
            Reason::RevokedWhileJoining,
            "This device was revoked before it finished joining.",
        ),
    ] {
        let flow = join_sent(&mut rig);
        rig.flow(flow, join_code(600));
        rig.answer(flow, Answer::Done);
        rig.flow(flow, FlowStep::Ended(reason));
        rig.flow(flow, FlowStep::Closed);
        assert_eq!(rig.text_of(&capture, "sync-dialog-banner"), message);
        assert_eq!(rig.text_of(&capture, "sync-primary"), "Get a new code");
        rig.assert_drawn(&["sync-cancel"], &["sync-join-code", "sync-check-code"]);
        rig.press("escape");
    }

    let flow = join_sent(&mut rig);
    rig.answer(flow, Answer::Failed(Reason::Offline));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not reach the server."
    );
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Try again");
    rig.click("sync-primary");
    assert!(matches!(rig.sent().last(), Some(Request::Join { .. })));
}

#[gpui::test]
fn an_unfinished_join_goes_on(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(SyncState {
        unfinished: vec![FlowKind::Joining],
        ..off()
    });
    rig.open_from("sync-continue-joining");
    let flow = rig.last_id();
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::Continue(FlowKind::Joining)]
    ));
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Adding\u{2026}");

    rig.working(flow, flow, Reason::Offline);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not reach the server."
    );
    rig.click("sync-primary");
    let (to, step) = last_step(&mut rig);
    assert_eq!(to, flow);
    assert!(matches!(step, Step::TryAgain), "{step:?}");
}

fn approve_sent(rig: &mut Rig<'_>) -> RequestId {
    rig.state(member(Status::UpToDate));
    rig.open_from("sync-add-device");
    rig.window.simulate_input(CODE);
    rig.settle();
    rig.click("sync-primary");
    rig.settle();

    rig.last_id()
}

fn compare_step() -> FlowStep {
    FlowStep::Compare {
        name: "phone".to_owned(),
        system: DeviceSystem::Linux,
        check: Secret::new(CHECK),
    }
}

fn approve_comparing(rig: &mut Rig<'_>) -> RequestId {
    let flow = approve_sent(rig);
    rig.flow(flow, compare_step());
    rig.answer(flow, Answer::Done);

    flow
}

#[gpui::test]
fn an_approval_compares_adds_and_shows_the_new_code(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = approve_sent(&mut rig);
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::Approve { code }] if code.expose() == CODE
    ));
    assert!(!rig.exposed(&capture).contains("7KQ4"));

    rig.flow(flow, compare_step());
    rig.answer(flow, Answer::Done);
    let shown = rig.text_of(&capture, "sync-dialog");
    for text in [
        "Do the check codes match?",
        "phone",
        "Linux",
        "Check code of this request",
        "It gets everything you sync.",
    ] {
        assert!(shown.contains(text), "{text} in {shown}");
    }
    assert!(!rig.exposed(&capture).contains("K7M2"));

    rig.click("sync-match");
    let matched = rig.last_id();
    assert_eq!(rig.text_of(&capture, "sync-match"), "Adding\u{2026}");
    rig.flow(
        flow,
        FlowStep::Added {
            device: DeviceId::new(uuid::Uuid::from_bytes([7; 16])),
            check: Secret::new(NEW_CHECK),
            unopened: 0,
        },
    );
    rig.answer(matched, Answer::Done);
    assert!(
        rig.text_of(&capture, "sync-dialog")
            .contains("Device added")
    );
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Done");
    rig.assert_drawn(
        &["sync-check-code", "sync-new-check-help"],
        &["sync-cancel"],
    );
    assert!(!rig.exposed(&capture).contains("3FZP"));

    rig.click("sync-primary");
    assert!(!rig.open_now());
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Cancel(id)) if *id == flow
    ));
}

#[gpui::test]
fn the_approval_question_starts_on_different_too(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = approve_comparing(&mut rig);

    rig.enter_on_focused();
    let (to, step) = last_step(&mut rig);
    assert_eq!(to, flow);
    assert!(matches!(step, Step::CodesDiffer), "{step:?}");
    assert!(never_matched(&mut rig));

    let answered = rig.last_id();
    rig.flow(flow, FlowStep::Closed);
    rig.answer(answered, Answer::Done);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The check codes differ. On your new device, get a new code."
    );
    assert!(rig.text_of(&capture, "sync-cancel").starts_with("Close"));
    rig.assert_drawn(&[], &["sync-primary"]);
}

#[gpui::test]
fn each_failure_of_an_approval_is_said_where_it_is_drawn(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let added = Some(DeviceId::new(uuid::Uuid::from_bytes([0xb2; 16])));

    let first = approve_sent(&mut rig);
    rig.answer(first, Answer::Failed(Reason::NoRequest));
    assert_eq!(
        rig.text_of(&capture, "sync-code-input-error"),
        "No request for this code. It is mistyped or expired."
    );
    rig.press("escape");

    for (reason, message) in [
        (
            Reason::CodeTaken,
            "Another device answered this code. Nothing was added.",
        ),
        (
            Reason::AnsweredByOther { added, also: None },
            "Another device answered this code. b2b2-b2b2 may have been added: revoke it.",
        ),
        (
            Reason::Expired { added },
            "The code expired. b2b2-b2b2 may have been added: revoke it if you do not \
             recognize it.",
        ),
    ] {
        let flow = approve_sent(&mut rig);
        rig.answer(flow, Answer::Failed(reason));
        assert_eq!(rig.text_of(&capture, "sync-dialog-banner"), message);
        rig.assert_drawn(&["sync-cancel"], &["sync-primary", "sync-code-input"]);
        rig.press("escape");
    }

    let flow = approve_sent(&mut rig);
    rig.answer(flow, Answer::Failed(Reason::Offline));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The connection was lost."
    );
    rig.click("sync-primary");
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Approve { code }) if code.expose() == CODE
    ));
    rig.press("escape");

    let flow = approve_comparing(&mut rig);
    rig.click("sync-match");
    let matched = rig.last_id();
    rig.working(flow, matched, Reason::Offline);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The connection was lost."
    );
    rig.click("sync-primary");
    let (to, step) = last_step(&mut rig);
    assert_eq!(to, flow);
    assert!(matches!(step, Step::TryAgain), "{step:?}");
}

/// The worker has no way to go on with an approval but its code.
#[gpui::test]
fn continuing_an_approval_asks_for_the_code_again(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(SyncState {
        unfinished: vec![FlowKind::Approval],
        unfinished_approval: Some(DeviceId::new(uuid::Uuid::from_bytes([3; 16]))),
        ..member(Status::UpToDate)
    });

    rig.open_from("sync-continue-approval");

    rig.assert_drawn(&["sync-code-input"], &[]);
    assert!(rig.sent().is_empty());
}

#[gpui::test]
fn this_device_joins_through_the_worker(cx: &mut TestAppContext) {
    let (world, laptop, _words) = account();
    let mut rig = open_live(cx);
    rig.until("off", |rig| rig.drawn("sync-join"));

    rig.open_from("sync-join");
    rig.window.simulate_input(world.origin().as_str());
    rig.settle();
    rig.click("sync-primary");
    rig.until("the code", |rig| rig.drawn("sync-join-code"));
    rig.click("sync-copy-code");
    let code = rig
        .window
        .update(|_, cx| cx.read_from_clipboard().and_then(|item| item.text()))
        .expect("the copied code");

    approve_on(&world, &laptop, &code);
    rig.until("the question", |rig| rig.drawn("sync-match"));
    rig.click("sync-match");

    rig.until("an account", |rig| {
        !rig.drawn("sync-dialog") && rig.has_account()
    });
    rig.until("the section", |rig| rig.drawn("sync-devices"));
}

/// The other device approves `code`.
fn approve_on(world: &World, laptop: &Machine, code: &str) {
    let mut session = laptop.session(world);
    let Approve::Compare(compare) =
        approve::start(laptop.host(world), &mut session, code).expect("approve")
    else {
        panic!("expected a request to compare");
    };
    compare
        .codes_match()
        .run(&mut laptop.replica(world), &mut laptop.session(world))
        .expect("add");
    approve::close(&laptop.host(world)).expect("close");
}

#[gpui::test]
fn another_device_is_approved_through_the_worker(cx: &mut TestAppContext) {
    let (world, _laptop, words) = account();
    let mut rig = open_live(cx);
    rig.until("off", |rig| rig.drawn("sync-recover"));
    rig.open_from("sync-recover");
    rig.window.simulate_input(world.origin().as_str());
    rig.type_into("sync-email", "ana@example.com");
    rig.paste_into("sync-words-input", &words);
    rig.click("sync-primary");
    rig.until("an account", |rig| {
        !rig.drawn("sync-dialog") && rig.drawn("sync-add-device")
    });
    rig.wait_until_synced();

    let new = Machine::default();
    let copy = MemoryStore::default();
    let mut request = join::start(
        new.host(&world),
        DeviceName::new("phone").expect("name"),
        DeviceSystem::Linux,
        std::time::Instant::now(),
        &copy,
    )
    .expect("join");
    request.send(std::time::Instant::now()).expect("send");
    let (code, _check) = request.codes().expect("codes");

    rig.open_from("sync-add-device");
    rig.window.simulate_input(code.as_str());
    rig.settle();
    rig.click("sync-primary");
    rig.until("the question", |rig| rig.drawn("sync-match"));
    rig.click("sync-match");
    rig.until("added", |rig| {
        rig.drawn("sync-check-code") && !rig.drawn("sync-match")
    });
    rig.click("sync-primary");
    rig.settle();

    let later = std::time::Instant::now() + Duration::from_secs(5);
    let Ok(Poll::Answered(reply)) = request.poll(later) else {
        panic!("expected the reply");
    };
    reply.codes_match().run(&copy).expect("joined");
}

#[gpui::test]
fn codes_that_differ_keep_their_instruction_when_dropping_fails(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = join_comparing(&mut rig);
    rig.click("sync-different");
    let answered = rig.last_id();

    rig.flow(flow, FlowStep::Closed);
    rig.answer(answered, Answer::Failed(Reason::TryAgain));

    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The check codes differ. On your other device, revoke thinkpad."
    );
}

/// The join dialog over the real worker, sent while the server does `failing`.
fn join_that_fails<'a>(
    cx: &'a mut TestAppContext,
    world: &World,
    failing: fn() -> Reply,
) -> Rig<'a> {
    world.answer_instead(move |_| Some(failing()));
    let mut rig = open_live(cx);
    rig.until("off", |rig| rig.drawn("sync-join"));
    rig.open_from("sync-join");
    rig.window.simulate_input(world.origin().as_str());
    rig.settle();
    rig.click("sync-primary");
    rig.until("the failure", |rig| rig.drawn("sync-dialog-banner"));

    rig
}

/// Whether the worker has answered everything that was asked of it.
fn all_answered(rig: &mut Rig<'_>) -> bool {
    rig.window.update(|_, cx| {
        let sync = rig.sync.read(cx);
        sync.sent().iter().all(|(id, _)| !sync.is_open(*id))
    })
}

fn join_after_trying_again(cx: &mut TestAppContext, failing: fn() -> Reply) {
    let (world, laptop, _words) = account();
    let mut rig = join_that_fails(cx, &world, failing);

    world.answer_instead(|_| None);
    rig.click("sync-primary");
    rig.until("an answer", all_answered);
    rig.assert_drawn(&["sync-join-code"], &["sync-dialog-banner"]);
    rig.click("sync-copy-code");
    let code = rig
        .window
        .update(|_, cx| cx.read_from_clipboard().and_then(|item| item.text()))
        .expect("the copied code");

    approve_on(&world, &laptop, &code);
    rig.until("the question", |rig| rig.drawn("sync-match"));
    rig.click("sync-match");
    rig.until("an account", |rig| {
        !rig.drawn("sync-dialog") && rig.has_account()
    });
}

#[gpui::test]
fn trying_again_after_a_join_that_did_not_reach_the_server_joins(cx: &mut TestAppContext) {
    join_after_trying_again(cx, Reply::dropped);
}

#[gpui::test]
fn trying_again_after_a_join_the_server_failed_joins(cx: &mut TestAppContext) {
    join_after_trying_again(cx, || Reply::error(503, "unavailable"));
}

#[gpui::test]
fn cancelling_after_a_second_failure_leaves_room_for_another_join(cx: &mut TestAppContext) {
    let (world, _laptop, _words) = account();
    let mut rig = join_that_fails(cx, &world, Reply::dropped);

    rig.click("sync-primary");
    rig.until("the second failure", all_answered);
    rig.click("sync-cancel");
    rig.settle();

    world.answer_instead(|_| None);
    rig.open_from("sync-join");
    rig.window.simulate_input(world.origin().as_str());
    rig.settle();
    rig.click("sync-primary");
    rig.until("the code", |rig| rig.drawn("sync-join-code"));
}

#[gpui::test]
fn the_help_of_the_request_has_its_own_name(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    approve_comparing(&mut rig);

    let name = rig.exposed(&capture);

    assert!(name.contains("Help: Check code of this request"), "{name}");
}

#[gpui::test]
fn what_a_join_or_an_approval_refuses_goes_when_its_field_changes(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let join = join_sent(&mut rig);
    rig.answer(join, Answer::Failed(Reason::ServerAddress));
    rig.assert_drawn(&["sync-server-error"], &[]);
    rig.type_into("sync-server", "x");
    rig.assert_drawn(&[], &["sync-server-error"]);
    rig.press("escape");

    let approval = approve_sent(&mut rig);
    rig.answer(approval, Answer::Failed(Reason::BadCode));
    rig.assert_drawn(&["sync-code-input-error"], &[]);
    rig.type_into("sync-code-input", "7");
    rig.assert_drawn(&[], &["sync-code-input-error"]);
}

#[gpui::test]
fn an_approval_the_server_failed_is_tried_again(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = approve_sent(&mut rig);

    rig.flow(flow, FlowStep::Closed);
    rig.answer(flow, Answer::Failed(Reason::Server(Some(503))));

    assert_eq!(rig.text_of(&capture, "sync-primary"), "Try again");
    rig.click("sync-primary");
    assert!(matches!(rig.sent().last(), Some(Request::Approve { .. })));
}

#[gpui::test]
fn the_second_device_of_a_taken_code_is_not_given_the_compared_name(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = approve_comparing(&mut rig);
    rig.click("sync-match");
    let answered = rig.last_id();
    let other = DeviceId::new(uuid::Uuid::from_bytes([0xb2; 16]));
    let mine = DeviceId::new(uuid::Uuid::from_bytes([0xc3; 16]));

    rig.flow(flow, FlowStep::Closed);
    rig.answer(
        answered,
        Answer::Failed(Reason::AnsweredByOther {
            added: Some(other),
            also: Some(mine),
        }),
    );

    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Another device answered this code. b2b2-b2b2, phone may have been added: revoke it."
    );
}

#[gpui::test]
fn the_join_code_leaves_the_clipboard_with_its_dialog(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let flow = join_sent(&mut rig);
    rig.flow(flow, join_code(600));
    rig.answer(flow, Answer::Done);
    rig.click("sync-copy-code");
    let clipboard = |rig: &mut Rig<'_>| {
        rig.window
            .update(|_, cx| cx.read_from_clipboard().and_then(|item| item.text()))
            .unwrap_or_default()
    };
    assert_eq!(clipboard(&mut rig), CODE);

    rig.press("escape");

    assert_eq!(clipboard(&mut rig), "");
}
