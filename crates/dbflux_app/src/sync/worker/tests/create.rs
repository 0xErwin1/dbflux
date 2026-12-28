use dbflux_storage::GateState;
use dbflux_sync_client::{
    KeyringError,
    test_support::{Reply, World},
};

use super::*;
use crate::sync::worker::{FlowKind, Reason, Refused, StoppedReason};

fn rig() -> Rig {
    let mut rig = Rig::new(World::empty());
    rig.start();

    rig
}

fn create(rig: &Rig, invite: &str) -> Request {
    Request::Create {
        server: rig.server(),
        email: Secret::new(EMAIL),
        invite: Secret::new(invite),
        name: "mine".to_owned(),
    }
}

/// A creation at the step that shows the words.
fn shown(rig: &Rig) -> (RequestId, Secret) {
    let told = rig.ask(create(rig, INVITE));
    assert_eq!(told.answer(), Answer::Done);
    let FlowStep::Words(words) = told.step(told.id) else {
        panic!("expected the words: {:?}", told.events);
    };

    (told.id, words)
}

/// A creation that asks three words back.
fn asked(rig: &Rig) -> (RequestId, Secret, [usize; 3]) {
    let (flow, words) = shown(rig);
    let told = rig.say(flow, Step::WordsWritten);
    let FlowStep::AskWords(positions) = told.step(flow) else {
        panic!("expected positions: {:?}", told.events);
    };

    (flow, words, positions)
}

fn drop_accounts(rig: &Rig) {
    rig.world
        .answer_instead(|request| (request.path == "/v1/accounts").then(Reply::dropped));
}

#[test]
fn a_creation_goes_to_the_end_and_syncs() {
    let rig = rig();
    let (flow, words, positions) = asked(&rig);
    assert_eq!(words.expose().split_ascii_whitespace().count(), 24);

    let told = rig.say(flow, Step::AskedWords(words_at(&words, positions)));

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    let state = rig.state();
    assert_eq!(state.status, Status::UpToDate);
    assert_eq!(state.unfinished, Vec::new());
    let account = state.account.expect("account");
    assert_eq!(account.server, rig.server());
    assert_eq!(state.devices.len(), 1);
    assert!(state.devices[0].this_device);
    assert_eq!(state.devices[0].id, account.device);
    assert_eq!(state.devices[0].name.as_deref(), Some("mine"));
    assert!(state.devices[0].added_ms.is_some());
    assert!(state.kinds.iter().all(|kind| kind.waiting));
}

#[test]
fn a_wrong_word_is_told_and_the_same_words_are_asked_again() {
    let rig = rig();
    let (flow, words, positions) = asked(&rig);
    let mut answer = words_at(&words, positions);
    answer[1] = Secret::new("zzz");

    let told = rig.say(flow, Step::AskedWords(answer));

    assert_eq!(
        told.answer(),
        Answer::Failed(Reason::WrongWords(vec![positions[1]]))
    );
    assert!(!told.closed(flow));
    assert!(rig.state().account.is_none());
    let told = rig.say(flow, Step::AskedWords(words_at(&words, positions)));
    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.status(), Status::UpToDate);
}

#[test]
fn an_invite_or_server_that_is_no_good_opens_nothing() {
    let rig = rig();

    let told = rig.ask(create(&rig, "DBF-0000-0000"));
    assert_eq!(told.answer(), Answer::Failed(Reason::InviteInvalid));
    assert!(told.steps(told.id).is_empty());

    let told = rig.ask(Request::Create {
        server: "not a server".to_owned(),
        email: Secret::new(EMAIL),
        invite: Secret::new(INVITE),
        name: "mine".to_owned(),
    });
    assert_eq!(told.answer(), Answer::Failed(Reason::ServerAddress));

    rig.world.answer_instead(|_| Some(Reply::dropped()));
    let told = rig.ask(create(&rig, INVITE));
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    rig.world.honest_again();

    assert_eq!(rig.status(), Status::Off);
    assert!(rig.lock_is_free());
    shown(&rig);
}

#[test]
fn a_second_flow_and_a_step_out_of_place_are_refused() {
    let rig = rig();
    let (flow, words) = shown(&rig);

    let told = rig.ask(create(&rig, INVITE));
    assert_eq!(told.answer(), Answer::Refused(Refused::FlowOpen));
    let told = rig.say(flow, Step::CodesMatch);
    assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
    let told = rig.say(flow, Step::AskedWords(words_at(&words, [1, 2, 3])));
    assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
    let told = rig.ask(Request::TurnOff {
        delete_local: false,
        without_server: false,
    });
    assert_eq!(told.answer(), Answer::Refused(Refused::FlowOpen));

    // Nothing was queued, and the flow is where it was.
    let told = rig.say(flow, Step::WordsWritten);
    assert_eq!(told.answer(), Answer::Done);
}

#[test]
fn cancel_before_anything_is_saved_leaves_nothing() {
    let rig = rig();
    for at_the_check in [false, true] {
        let flow = if at_the_check {
            asked(&rig).0
        } else {
            shown(&rig).0
        };

        let told = rig.ask(Request::Cancel(flow));

        assert_eq!(told.answer(), Answer::Done);
        assert!(told.closed(flow));
        assert_eq!(rig.status(), Status::Off);
        assert_eq!(rig.state().unfinished, Vec::new());
        assert!(rig.keyring.is_empty());
        assert!(rig.lock_is_free());
        let told = rig.say(flow, Step::WordsWritten);
        assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
    }
}

#[test]
fn a_creation_that_fails_stays_open_and_is_tried_again() {
    let rig = rig();
    let (flow, words, positions) = asked(&rig);
    drop_accounts(&rig);

    let told = rig.say(flow, Step::AskedWords(words_at(&words, positions)));

    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert!(matches!(told.step(flow), FlowStep::Working));
    rig.world.honest_again();
    let told = rig.say(flow, Step::TryAgain);
    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    assert_eq!(rig.status(), Status::UpToDate);
}

#[test]
fn a_cut_creation_goes_on_after_a_restart() {
    let mut rig = rig();
    let (flow, words, positions) = asked(&rig);
    drop_accounts(&rig);
    rig.say(flow, Step::AskedWords(words_at(&words, positions)));
    rig.world.honest_again();
    rig.restart();
    assert_eq!(rig.state().unfinished, [FlowKind::Creating]);
    assert!(rig.state().unfinished_may_exist);
    let told = rig.ask(create(&rig, INVITE));
    assert_eq!(
        told.answer(),
        Answer::Refused(Refused::Unfinished(FlowKind::Creating))
    );

    let told = rig.ask(Request::Continue(FlowKind::Creating));
    assert_eq!(told.answer(), Answer::Failed(Reason::NeedsDetails));
    let flow = told.id;

    let told = rig.say(
        flow,
        Step::Details {
            email: Secret::new(EMAIL),
            invite: Secret::new(INVITE),
        },
    );
    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn a_cut_creation_is_discarded_after_a_restart() {
    let mut rig = rig();
    let (flow, words, positions) = asked(&rig);
    drop_accounts(&rig);
    rig.say(flow, Step::AskedWords(words_at(&words, positions)));
    // Closing the dialog keeps what may be on the server.
    let told = rig.ask(Request::Cancel(flow));
    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.state().unfinished, [FlowKind::Creating]);
    rig.restart();

    let told = rig.ask(Request::Discard(FlowKind::Creating));

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.status(), Status::Off);
    assert_eq!(rig.state().unfinished, Vec::new());
    assert!(rig.keyring.is_empty());
    assert!(rig.lock_is_free());
    assert_eq!(rig.gate(), GateState::Open);
    let told = rig.ask(Request::Discard(FlowKind::Creating));
    assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
}

#[test]
fn continue_says_that_it_works_until_the_first_round_ends() {
    let mut rig = rig();
    let (flow, words, positions) = asked(&rig);
    drop_accounts(&rig);
    rig.say(flow, Step::AskedWords(words_at(&words, positions)));
    rig.world.honest_again();
    rig.restart();
    let flow = rig.ask(Request::Continue(FlowKind::Creating)).id;
    assert_eq!(rig.status(), Status::Off);

    let told = rig.say(
        flow,
        Step::Details {
            email: Secret::new(EMAIL),
            invite: Secret::new(INVITE),
        },
    );

    let statuses: Vec<Status> = told
        .events
        .iter()
        .filter_map(|event| match event {
            SyncEvent::State(state) => Some(state.status.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(statuses.first(), Some(&Status::Syncing), "{statuses:?}");
    assert_eq!(statuses.last(), Some(&Status::UpToDate), "{statuses:?}");
    assert!(!statuses.contains(&Status::Off), "{statuses:?}");
}

#[test]
fn a_creation_that_fails_again_is_not_left_as_working() {
    let rig = rig();
    let (flow, words, positions) = asked(&rig);
    drop_accounts(&rig);

    rig.say(flow, Step::AskedWords(words_at(&words, positions)));

    assert_eq!(rig.status(), Status::Off);
}

#[test]
fn a_keyring_that_cannot_be_used_is_told_before_any_words_or_code() {
    for fault in [KeyringError::Unavailable, KeyringError::Locked] {
        let rig = rig();
        rig.keyring.fail(Some(fault));
        let server = rig.server();
        let requests = [
            create(&rig, INVITE),
            Request::Join {
                server: server.clone(),
                name: "mine".to_owned(),
            },
            Request::Recover {
                server,
                email: Secret::new(EMAIL),
                words: Secret::new("one"),
                name: "mine".to_owned(),
            },
        ];

        for request in requests {
            let before = rig.world.requests();

            let told = rig.ask(request);

            assert_eq!(
                told.answer(),
                Answer::Failed(Reason::Stopped(StoppedReason::Keyring(fault))),
                "{:?}",
                told.events
            );
            assert!(told.steps(told.id).is_empty(), "{:?}", told.events);
            assert_eq!(rig.world.requests(), before);
        }
    }
}
