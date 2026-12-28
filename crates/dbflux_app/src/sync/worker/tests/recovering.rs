use std::sync::atomic::{AtomicUsize, Ordering};

use dbflux_sync_client::{
    Notice,
    test_support::{Reply, account},
};

use super::*;
use crate::sync::worker::{FlowKind, Reason, Refused};

/// The address `account` creates its account with.
const OWNER: &str = "ana@example.com";

fn rig() -> (Rig, Secret) {
    let (world, _laptop, words) = account();
    let mut rig = Rig::new(world);
    rig.start();

    (rig, Secret::new(words))
}

fn recover(rig: &Rig, words: &Secret) -> Request {
    Request::Recover {
        server: rig.server(),
        email: Secret::new(OWNER),
        words: words.clone(),
        name: "mine".to_owned(),
    }
}

/// A recovery whose addition gets no answer: the device may have been added.
fn cut_at_the_addition(rig: &Rig, words: &Secret) -> RequestId {
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    let told = rig.ask(recover(rig, words));
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert!(matches!(told.step(told.id), FlowStep::Working));
    rig.world.honest_again();

    told.id
}

fn abandoned_notice(events: &[SyncEvent]) -> bool {
    events.iter().any(|event| {
        matches!(event, SyncEvent::AccountNotices(notices)
            if notices.iter().any(|notice| matches!(notice, Notice::RecoveryAbandoned { .. })))
    })
}

#[test]
fn a_recovery_goes_to_the_end_and_syncs() {
    let (rig, words) = rig();

    let told = rig.ask(recover(&rig, &words));

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(told.id));
    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.state().devices.len(), 2);
    let told = rig.ask(recover(&rig, &words));
    assert_eq!(told.answer(), Answer::Refused(Refused::AccountExists));
}

#[test]
fn words_that_are_no_good_are_told_apart_and_leave_nothing() {
    let (rig, words) = rig();
    let mut unknown: Vec<&str> = words.expose().split_ascii_whitespace().collect();
    unknown[10] = "zzz";
    let (_, _, other) = account();
    let cases = [
        (unknown.join(" "), Reason::UnknownWords(vec![11])),
        ("one two".to_owned(), Reason::WordCount(2)),
        (other.to_string(), Reason::WordsRefused),
    ];

    for (words, reason) in cases {
        let told = rig.ask(recover(&rig, &Secret::new(words)));

        assert_eq!(told.answer(), Answer::Failed(reason));
        assert!(told.steps(told.id).is_empty());
        assert!(rig.keyring.is_empty());
        assert!(rig.lock_is_free());
    }
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    let told = rig.ask(recover(&rig, &words));
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert_eq!(rig.status(), Status::Off);
}

#[test]
fn a_recovery_that_fails_is_tried_again() {
    let (rig, words) = rig();
    let flow = cut_at_the_addition(&rig, &words);

    let told = rig.say(flow, Step::TryAgain);

    assert_eq!(told.answer(), Answer::Done);
    assert!(told.closed(flow));
    assert_eq!(rig.status(), Status::UpToDate);
}

#[test]
fn cancel_before_anything_was_sent_leaves_nothing() {
    let (rig, words) = rig();
    // The start reads the chain in two pages; the run does not get to read it.
    let read = AtomicUsize::new(0);
    rig.world.answer_instead(move |request| {
        let chain = request.method == "GET" && request.path.starts_with("/v1/identity");
        (chain && read.fetch_add(1, Ordering::SeqCst) >= 2).then(Reply::dropped)
    });
    let told = rig.ask(recover(&rig, &words));
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));

    let told = rig.ask(Request::Cancel(told.id));

    assert_eq!(told.answer(), Answer::Done);
    assert!(rig.keyring.is_empty());
    assert_eq!(rig.state().unfinished, Vec::new());
    assert!(rig.lock_is_free());
}

#[test]
fn a_cut_recovery_takes_only_its_own_words_after_a_restart() {
    let (mut rig, words) = rig();
    let flow = cut_at_the_addition(&rig, &words);
    let told = rig.ask(Request::Cancel(flow));
    assert!(told.closed(flow));
    rig.restart();
    assert_eq!(rig.state().unfinished, [FlowKind::Recovering]);
    assert!(rig.state().unfinished_may_exist);

    let told = rig.ask(Request::Continue(FlowKind::Recovering));
    assert_eq!(told.answer(), Answer::Done);
    let flow = told.id;
    assert!(matches!(told.step(flow), FlowStep::NeedsWords));
    let (_, _, other) = account();
    let told = rig.say(flow, Step::Words(Secret::new(other.to_string())));
    assert_eq!(told.answer(), Answer::Failed(Reason::OtherWords));
    assert!(!told.closed(flow));
    let told = rig.say(flow, Step::Words(words));

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn a_cut_recovery_is_started_over() {
    let (mut rig, words) = rig();
    cut_at_the_addition(&rig, &words);
    rig.restart();

    let told = rig.ask(Request::Discard(FlowKind::Recovering));

    assert_eq!(told.answer(), Answer::Done);
    assert!(abandoned_notice(&[told.events, rig.events()].concat()));
    assert_eq!(rig.status(), Status::Off);
    assert!(rig.keyring.is_empty());
    let told = rig.ask(recover(&rig, &words));
    assert_eq!(told.answer(), Answer::Done);
}
