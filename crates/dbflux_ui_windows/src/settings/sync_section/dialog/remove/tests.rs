#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use dbflux_app::sync::worker::{
    Answer, DeviceInfo, FlowKind, FlowStep, Reason, Refused, Request, RequestId, Status, Step,
    SyncState,
};
use dbflux_sync_client::test_support::{Reply, World, account, join};
use dbflux_ui_base::keyboard_coverage::FrameCapture;
use dbflux_ui_base::sync::DeviceId;
use dbflux_ui_base::user_error::capture::capture_user_error_events;
use gpui::TestAppContext;

use crate::settings::sync_section::dialog::tests::{answer_again, open_live};
use crate::settings::sync_section::tests::{Rig, member, off, open};

fn device(n: u8) -> DeviceId {
    DeviceId::new(uuid::Uuid::from_bytes([n; 16]))
}

/// This device and three more, two of them with the same name.
fn four_devices() -> SyncState {
    let mut state = member(Status::UpToDate);
    for (n, name) in [(3, "device-2"), (4, "device-4")] {
        state.devices.push(DeviceInfo {
            id: device(n),
            name: Some(name.to_owned()),
            added_ms: None,
            last_seen_ms: None,
            this_device: false,
        });
    }

    state
}

fn revoking_step(added: &[u8]) -> FlowStep {
    FlowStep::Revoking {
        added: added.iter().map(|n| device(*n)).collect(),
        set_words: false,
    }
}

/// The dialog of revoking `device-2`, before the worker asks.
fn revoke_opened(rig: &mut Rig<'_>, state: SyncState) -> RequestId {
    rig.state(state);
    rig.open_from(&format!("sync-revoke-{}", device(2)));

    rig.last_id()
}

fn revoke_asked(rig: &mut Rig<'_>) -> RequestId {
    let flow = revoke_opened(rig, member(Status::UpToDate));
    rig.flow(flow, revoking_step(&[]));
    rig.answer(flow, Answer::Done);

    flow
}

/// The decision, sent.
fn revoke_decided(rig: &mut Rig<'_>) -> (RequestId, RequestId) {
    let flow = revoke_asked(rig);
    rig.click("sync-primary");
    rig.settle();

    (flow, rig.last_id())
}

#[gpui::test]
fn revoking_asks_first_with_what_the_device_added(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    revoke_opened(&mut rig, four_devices());
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::Revoke { device: target }] if *target == device(2)
    ));
    assert!(
        rig.text_of(&capture, "sync-dialog")
            .contains("Revoke device-2?")
    );
    rig.click("sync-primary");
    assert_eq!(rig.sent().len(), 1, "not before the worker has asked");
    rig.press("escape");
    let flow = revoke_opened(&mut rig, four_devices());

    rig.flow(flow, revoking_step(&[3, 4]));
    rig.answer(flow, Answer::Done);
    let shown = rig.text_of(&capture, "sync-dialog");
    for text in [
        "Also delete its synced data when it connects",
        "Also revoke device-2 (0303-0303), added by it",
        "Also revoke device-4, added by it",
    ] {
        assert!(shown.contains(text), "{text} in {shown}");
    }
    rig.assert_drawn(&["sync-wipe-help"], &[]);

    // Cancel has the keyboard, and nothing was decided.
    rig.enter_on_focused();
    assert!(!rig.open_now());
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Cancel(id)) if *id == flow
    ));
}

#[gpui::test]
fn the_boxes_say_what_is_revoked_and_success_closes(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = revoke_opened(&mut rig, four_devices());
    rig.flow(flow, revoking_step(&[3, 4]));
    rig.answer(flow, Answer::Done);

    rig.click("sync-wipe");
    rig.click(&format!("sync-also-{}", device(4)));
    rig.click("sync-primary");
    let decided = rig.last_id();

    let sent = rig.sent();
    let Some(Request::Step(to, Step::Revoke { wipe: true, also })) = sent.last() else {
        panic!("{sent:?}");
    };
    assert_eq!((*to, also.as_slice()), (flow, [device(4)].as_slice()));
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Revoking\u{2026}");
    assert!(rig.text_of(&capture, "sync-cancel").starts_with("Close"));

    rig.flow(flow, FlowStep::Closed);
    rig.answer(decided, Answer::Done);
    assert!(!rig.open_now());
}

#[gpui::test]
fn a_revocation_that_does_not_reach_the_server_is_tried_again(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let first = revoke_opened(&mut rig, member(Status::UpToDate));
    rig.answer(first, Answer::Failed(Reason::Offline));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not revoke device-2: the server could not be reached."
    );
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Try again");
    rig.click("sync-primary");
    assert!(matches!(rig.sent().last(), Some(Request::Revoke { .. })));
    rig.press("escape");
    assert!(!rig.open_now(), "nothing was decided");

    let (flow, decided) = revoke_decided(&mut rig);
    rig.working(flow, decided, Reason::Server(Some(503)));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "The server answered 503."
    );
    let retried = answer_again(&mut rig);
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::TryAgain)) if *id == flow
    ));
    rig.working(flow, retried, Reason::TryAgain);
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not revoke device-2"
    );
}

#[gpui::test]
fn keys_that_would_be_lost_are_given_up_only_with_their_button(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let (flow, decided) = revoke_decided(&mut rig);
    rig.flow(flow, FlowStep::LoseKeys(1));
    rig.answer(decided, Answer::Failed(Reason::KeysNotHeld(1)));

    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Only device-2 has some keys: the 24 words will not recover what they protect."
    );
    rig.assert_drawn(&["sync-keys-help"], &[]);
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Revoke anyway");

    let anyway = answer_again(&mut rig);
    assert!(anyway != decided);
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::GiveUpKeys)) if *id == flow
    ));
    rig.press("escape");
    let cancelled = rig.last_id();
    rig.answer(cancelled, Answer::Done);

    let (flow, decided) = revoke_decided(&mut rig);
    rig.flow(flow, FlowStep::LoseKeys(1));
    rig.answer(decided, Answer::Failed(Reason::KeysNotHeld(1)));
    rig.enter_on_focused();
    assert!(
        matches!(rig.sent().last(), Some(Request::Cancel(id)) if *id == flow),
        "Cancel had the keyboard"
    );
}

#[gpui::test]
fn a_cancel_that_fails_keeps_the_dialog_and_one_too_late_is_told(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let (flow, decided) = revoke_decided(&mut rig);
    rig.working(flow, decided, Reason::Offline);

    rig.click("sync-cancel");
    let cancelled = rig.last_id();
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Cancel(id)) if *id == flow
    ));
    assert!(rig.open_now(), "not before the worker says so");

    rig.answer(cancelled, Answer::Failed(Reason::Offline));
    assert!(rig.open_now());
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Could not revoke device-2: the server could not be reached."
    );

    rig.press("escape");
    let cancelled = rig.last_id();
    let (_, reported) =
        capture_user_error_events(|| rig.answer(cancelled, Answer::Failed(Reason::StillRevoking)));
    assert_eq!(reported.len(), 1);
    assert!(!rig.open_now());

    let (flow, _decided) = revoke_decided(&mut rig);
    rig.click("sync-cancel");
    let cancelled = rig.last_id();
    rig.flow(flow, FlowStep::Closed);
    rig.answer(cancelled, Answer::Done);
    assert!(!rig.open_now());
}

#[gpui::test]
fn an_unfinished_revocation_goes_on(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(SyncState {
        unfinished: vec![FlowKind::Revocation],
        ..member(Status::UpToDate)
    });
    rig.open_from("sync-continue-revocation");
    let flow = rig.last_id();
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::Continue(FlowKind::Revocation)]
    ));
    rig.assert_drawn(&["sync-dialog"], &["sync-wipe"]);

    rig.flow(flow, FlowStep::LoseKeys(2));
    rig.answer(flow, Answer::Failed(Reason::KeysNotHeld(2)));
    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Only the revoked device has some keys: the 24 words will not recover what they protect."
    );
    rig.click("sync-primary");
    assert!(matches!(
        rig.sent().last(),
        Some(Request::Step(id, Step::GiveUpKeys)) if *id == flow
    ));
}

#[gpui::test]
fn turning_off_takes_its_box_and_cancel_has_the_keyboard(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    rig.state(member(Status::UpToDate));
    rig.open_from("sync-turn-off");
    let shown = rig.text_of(&capture, "sync-dialog");
    assert!(shown.contains("Turn off sync on this device?"), "{shown}");
    rig.assert_drawn(&["sync-delete-help"], &["sync-dialog-banner"]);
    rig.enter_on_focused();
    assert!(!rig.open_now());
    assert!(rig.sent().is_empty());

    rig.open_from("sync-turn-off");
    rig.click("sync-delete-local");
    rig.click("sync-primary");
    let asked = rig.last_id();
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::TurnOff {
            delete_local: true,
            without_server: false
        }]
    ));
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Turning off\u{2026}");
    rig.answer(asked, Answer::Done);
    assert!(!rig.open_now());
}

#[gpui::test]
fn after_any_failure_it_can_be_turned_off_anyway(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);

    for (answer, line) in [
        (
            Answer::Failed(Reason::Offline),
            "Could not turn off sync: the server could not be reached.",
        ),
        (
            Answer::Failed(Reason::Server(Some(503))),
            "The server answered 503.",
        ),
        (
            Answer::Refused(Refused::FlowOpen),
            "Could not turn off sync",
        ),
    ] {
        rig.state(member(Status::UpToDate));
        rig.open_from("sync-turn-off");
        rig.click("sync-primary");
        let asked = rig.last_id();
        rig.answer(asked, answer);
        assert_eq!(rig.text_of(&capture, "sync-dialog-banner"), line);
        assert_eq!(rig.text_of(&capture, "sync-primary"), "Turn off anyway");

        rig.click("sync-primary");
        assert!(matches!(
            rig.sent().last(),
            Some(Request::TurnOff {
                delete_local: false,
                without_server: true
            })
        ));
        rig.press("escape");
    }

    rig.open_from("sync-turn-off");
    rig.click("sync-primary");
    let asked = rig.last_id();
    rig.answer(asked, Answer::Refused(Refused::NoAccount));
    assert!(!rig.open_now());
}

#[gpui::test]
fn the_only_device_is_told_what_it_takes_to_get_the_data_back(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let mut state = member(Status::UpToDate);
    state.devices.truncate(1);
    rig.state(state);

    rig.open_from("sync-turn-off");

    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "This is your only device. Only the 24 words can get the data back."
    );
}

#[gpui::test]
fn the_screens_of_devices_have_keyboard_paths(cx: &mut TestAppContext) {
    use crate::keyboard_coverage::SETTINGS;
    use crate::settings::keyboard_tests::{SYNC_DIALOG_SURFACE, SYNC_SURFACE};
    use dbflux_app::sync::worker::Secret;
    use dbflux_ui_base::keyboard_coverage::{Coverage, MODAL_CHROME};

    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let check = |rig: &mut Rig<'_>, expected: &str| {
        rig.settle();
        let covered = Coverage::new(SETTINGS)
            .with_surface(SYNC_SURFACE)
            .with_surface(SYNC_DIALOG_SURFACE)
            .with_surface(MODAL_CHROME)
            .assert_covered(&capture.frame(rig.window));
        assert!(
            covered.iter().any(|id| id == expected),
            "{expected} in {covered:?}"
        );
    };

    rig.state(off());
    rig.open_from("sync-join");
    rig.window.simulate_input("https://sync.example.com");
    rig.settle();
    rig.click("sync-primary");
    let flow = rig.last_id();
    rig.flow(
        flow,
        FlowStep::JoinCode {
            code: Secret::new("7KQ4M9XTRB2WHZD5NC8EF3VAG0"),
            check: Secret::new("K7M2Q9XD4HTBR6WN"),
            until: std::time::SystemTime::now(),
        },
    );
    rig.answer(flow, Answer::Done);
    check(&mut rig, "sync-copy-code");
    check(&mut rig, "sync-check-help");
    rig.flow(
        flow,
        FlowStep::JoinCompare {
            check: Secret::new("3FZP8NCAV5JE1YGS"),
        },
    );
    check(&mut rig, "sync-different");
    check(&mut rig, "sync-match");
    check(&mut rig, "sync-new-check-help");
    rig.press("escape");

    let flow = revoke_opened(&mut rig, four_devices());
    rig.flow(flow, revoking_step(&[4]));
    rig.answer(flow, Answer::Done);
    check(&mut rig, "sync-wipe");
    check(&mut rig, "sync-wipe-help");
    rig.click("sync-primary");
    let decided = rig.last_id();
    rig.flow(flow, FlowStep::LoseKeys(1));
    rig.answer(decided, Answer::Failed(Reason::KeysNotHeld(1)));
    check(&mut rig, "sync-keys-help");
    rig.press("escape");
    let cancelled = rig.last_id();
    rig.answer(cancelled, Answer::Done);

    rig.state(member(Status::UpToDate));
    rig.open_from("sync-turn-off");
    check(&mut rig, "sync-delete-local");
    check(&mut rig, "sync-delete-help");
}

/// Recovers the account of the double, whose devices the section then lists.
fn recovered<'a>(cx: &'a mut TestAppContext, world: &World, words: &str) -> Rig<'a> {
    let mut rig = open_live(cx);
    rig.until("off", |rig| rig.drawn("sync-recover"));
    rig.open_from("sync-recover");
    rig.window.simulate_input(world.origin().as_str());
    rig.type_into("sync-email", "ana@example.com");
    rig.paste_into("sync-words-input", words);
    rig.click("sync-primary");
    rig.until("an account", |rig| {
        !rig.drawn("sync-dialog") && rig.drawn("sync-turn-off")
    });
    rig.wait_until_synced();

    rig
}

fn devices(rig: &mut Rig<'_>) -> usize {
    rig.window
        .update(|_, cx| rig.sync.read(cx).state().devices.len())
}

#[gpui::test]
fn two_devices_are_revoked_through_the_worker(cx: &mut TestAppContext) {
    let (world, laptop, words) = account();
    let added = join(&world, &laptop);
    let mut rig = recovered(cx, &world, &words);
    let target = laptop.member(&world).device_id;
    let also = added.member(&world).device_id;
    let revoke = format!("sync-revoke-{target}");
    let also = format!("sync-also-{also}");
    rig.until("the three", |rig| devices(rig) == 3 && rig.drawn(&revoke));

    rig.open_from(&revoke);
    rig.until("the question", |rig| rig.drawn(&also));
    rig.click(&also);
    rig.click("sync-primary");

    rig.until("one device", |rig| {
        !rig.drawn("sync-dialog") && devices(rig) == 1
    });
}

#[gpui::test]
fn sync_is_turned_off_with_the_server_gone(cx: &mut TestAppContext) {
    let (world, _laptop, words) = account();
    let mut rig = recovered(cx, &world, &words);
    world.answer_instead(|_| Some(Reply::dropped()));

    rig.open_from("sync-turn-off");
    rig.click("sync-primary");
    rig.until("the failure", |rig| rig.drawn("sync-dialog-banner"));
    rig.click("sync-primary");

    rig.until("no account", |rig| {
        !rig.drawn("sync-dialog") && !rig.has_account()
    });
    rig.until("the ways to turn it on", |rig| rig.drawn("sync-create"));
}

#[gpui::test]
fn a_discard_that_is_too_late_is_told_in_the_section(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    rig.state(SyncState {
        unfinished: vec![FlowKind::Revocation],
        ..member(Status::UpToDate)
    });
    rig.click("sync-discard-revocation");
    let discarded = rig.last_id();

    let (_, reported) =
        capture_user_error_events(|| rig.answer(discarded, Answer::Failed(Reason::StillRevoking)));

    let [told] = reported.as_slice() else {
        panic!("{reported:?}");
    };
    assert!(
        told.values()
            .any(|value| value.contains("The revocation was sent and will be finished.")),
        "{told:?}"
    );
}

/// The box of a kind that is synced, cleared.
fn turning_off(rig: &mut Rig<'_>) {
    rig.state(member(Status::UpToDate));
    rig.click("sync-kind-snippet");
    rig.settle();
}

#[gpui::test]
fn turning_a_kind_off_asks_with_the_count_and_cancel_has_the_keyboard(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    turning_off(&mut rig);
    let shown = rig.text_of(&capture, "sync-dialog");
    for text in [
        "Stop syncing your snippets?",
        "Also delete the 3 snippets from the server",
        "Cannot be undone.",
    ] {
        assert!(shown.contains(text), "{text} in {shown}");
    }
    rig.assert_drawn(&["sync-keep-help"], &[]);
    rig.enter_on_focused();
    assert!(!rig.open_now());
    assert!(rig.sent().is_empty());

    turning_off(&mut rig);
    assert_eq!(rig.text_of(&capture, "sync-primary"), "Stop syncing");
    rig.click("sync-primary");
    let asked = rig.last_id();
    assert!(matches!(
        rig.sent().as_slice(),
        [Request::SetKind {
            choice: dbflux_ui_base::sync::Choice::Off,
            ..
        }]
    ));
    rig.answer(asked, Answer::Done);
    assert!(!rig.open_now());
}

#[gpui::test]
fn what_could_not_be_deleted_is_said_as_drawn(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);

    for (reason, line, label) in [
        (
            Reason::Offline,
            "Your snippets are still on the server",
            "Try again",
        ),
        (
            Reason::SpaceFull,
            "The space is full: delete some items first.",
            "Stop and delete from server",
        ),
        (
            Reason::ChangedElsewhere,
            "Could not stop syncing your snippets",
            "Try again",
        ),
        (
            Reason::Server(Some(503)),
            "The server answered 503.",
            "Try again",
        ),
    ] {
        turning_off(&mut rig);
        rig.click("sync-delete-kind");
        assert_eq!(
            rig.text_of(&capture, "sync-primary"),
            "Stop and delete from server"
        );
        rig.click("sync-primary");
        let asked = rig.last_id();
        assert!(matches!(
            rig.sent().last(),
            Some(Request::SetKind {
                choice: dbflux_ui_base::sync::Choice::OffAndDelete,
                ..
            })
        ));
        assert_eq!(rig.text_of(&capture, "sync-primary"), "Deleting\u{2026}");
        assert!(rig.text_of(&capture, "sync-cancel").starts_with("Close"));

        rig.answer(asked, Answer::Failed(reason));
        assert_eq!(rig.text_of(&capture, "sync-dialog-banner"), line);
        assert_eq!(rig.text_of(&capture, "sync-primary"), label);
        rig.press("escape");
    }
}

#[gpui::test]
fn the_keys_that_would_be_lost_are_of_the_device_it_is_about_now(cx: &mut TestAppContext) {
    let mut rig = open(cx);
    let capture = FrameCapture::observe(rig.window);
    let flow = revoke_opened(&mut rig, four_devices());
    rig.flow(flow, revoking_step(&[3, 4]));
    rig.answer(flow, Answer::Done);
    rig.click(&format!("sync-also-{}", device(4)));
    rig.click("sync-primary");
    let decided = rig.last_id();

    // The first one is revoked, and the next one has keys of its own.
    let mut left = four_devices();
    left.devices.retain(|known| known.id != device(2));
    rig.state(left);
    rig.flow(flow, FlowStep::LoseKeys(1));
    rig.answer(decided, Answer::Failed(Reason::KeysNotHeld(1)));

    assert_eq!(
        rig.text_of(&capture, "sync-dialog-banner"),
        "Only device-4 has some keys: the 24 words will not recover what they protect."
    );
}
