use std::sync::atomic::{AtomicUsize, Ordering};

use dbflux_sync_client::{
    flow::{change, change::Words, recover},
    test_support::{Machine, Reply, account},
};

use super::*;
use crate::sync::worker::{FlowKind, Reason, Refused};

fn rig() -> (Rig, Machine, Secret) {
    let (world, laptop, words) = account();
    let mut rig = Rig::new(world);
    join(&rig, &laptop);
    rig.start();
    assert_eq!(rig.status(), Status::UpToDate);

    (rig, laptop, Secret::new(words))
}

fn change_of(words: &Secret) -> Request {
    Request::ChangeWords {
        words: words.clone(),
        seen_by_others: false,
    }
}

fn shown(rig: &Rig, words: &Secret) -> (RequestId, Secret) {
    let told = rig.ask(change_of(words));
    assert_eq!(told.answer(), Answer::Done);
    let FlowStep::Words(new) = told.step(told.id) else {
        panic!("expected the new words: {:?}", told.events);
    };

    (told.id, new)
}

fn asked(rig: &Rig, words: &Secret) -> (RequestId, Secret, [Secret; 3]) {
    let (flow, new) = shown(rig, words);
    let told = rig.say(flow, Step::WordsWritten);
    let FlowStep::AskWords(positions) = told.step(flow) else {
        panic!("expected positions: {:?}", told.events);
    };
    let answer = words_at(&new, positions);

    (flow, new, answer)
}

/// Whether `words` are the ones in force, asked of the server.
fn open_the_account(rig: &Rig, words: &Secret) -> bool {
    let host = Machine::default().host(&rig.world);
    recover::start(host, "ana@example.com", words.expose()).is_ok()
}

fn cut_at_the_change(rig: &Rig, words: &Secret) -> (RequestId, Secret) {
    let (flow, new, answer) = asked(rig, words);
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    let told = rig.say(flow, Step::AskedWords(answer));
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert!(matches!(told.step(flow), FlowStep::Working));
    rig.world.honest_again();

    (flow, new)
}

fn outcome(told: &Told, flow: RequestId) -> Option<Words> {
    told.steps(flow).into_iter().find_map(|step| match step {
        FlowStep::WordsOutcome(words) => Some(words),
        _ => None,
    })
}

fn holds_no_key(rig: &Rig) {
    rig.world.answer_instead(|request| {
        (request.method == "GET" && request.path.contains("/key-wraps"))
            .then(|| Reply::json(serde_json::json!({ "key_wraps": [] })))
    });
}

#[test]
fn the_words_are_changed_after_the_new_ones_are_confirmed() {
    let (rig, _laptop, words) = rig();
    let (flow, new, answer) = asked(&rig, &words);
    // Rounds go on while the dialog is open.
    rig.save_query("later", "SELECT 2");
    rig.advance(secs(1));
    rig.advance(secs(5));
    assert_eq!(rig.status(), Status::UpToDate);

    let told = rig.say(flow, Step::AskedWords(answer));

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(outcome(&told, flow), Some(Words::New));
    assert!(told.closed(flow));
    assert_eq!(rig.state().unfinished, Vec::new());
    assert!(open_the_account(&rig, &new));
    assert!(!open_the_account(&rig, &words));
}

#[test]
fn words_that_may_have_been_seen_rotate_the_keys() {
    let (rig, _laptop, words) = rig();
    let entries = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&entries);
    rig.world.before_each_request(move |request| {
        if request.method == "POST" && request.path.ends_with("/entries") {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });
    let told = rig.ask(Request::ChangeWords {
        words,
        seen_by_others: true,
    });
    let flow = told.id;
    let FlowStep::Words(new) = told.step(flow) else {
        panic!("expected the new words");
    };
    let FlowStep::AskWords(positions) = rig.say(flow, Step::WordsWritten).step(flow) else {
        panic!("expected positions");
    };
    assert_eq!(entries.load(Ordering::SeqCst), 0);

    let told = rig.say(flow, Step::AskedWords(words_at(&new, positions)));

    assert_eq!(told.answer(), Answer::Done);
    assert!(entries.load(Ordering::SeqCst) > 0);
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn words_that_do_not_open_the_account_open_nothing() {
    let (rig, _laptop, words) = rig();
    let (_, _, other) = account();

    let told = rig.ask(change_of(&Secret::new(other.to_string())));
    assert_eq!(told.answer(), Answer::Failed(Reason::WordsRefused));
    assert!(told.steps(told.id).is_empty());
    let told = rig.ask(change_of(&Secret::new("one two")));
    assert_eq!(told.answer(), Answer::Failed(Reason::WordCount(2)));
    shown(&rig, &words);
}

#[test]
fn cancel_before_the_change_is_signed_leaves_the_words() {
    let (rig, _laptop, words) = rig();
    for at_the_check in [false, true] {
        let flow = match at_the_check {
            true => asked(&rig, &words).0,
            false => shown(&rig, &words).0,
        };

        let told = rig.ask(Request::Cancel(flow));

        assert_eq!(told.answer(), Answer::Done);
        assert!(told.closed(flow));
        rig.advance(secs(60));
        assert_eq!(rig.state().unfinished, Vec::new());
        assert!(open_the_account(&rig, &words));
    }
}

#[test]
fn a_wrong_word_is_asked_again() {
    let (rig, _laptop, words) = rig();
    let (flow, _new, answer) = asked(&rig, &words);
    let mut wrong = answer.clone();
    wrong[0] = Secret::new("zzz");

    let told = rig.say(flow, Step::AskedWords(wrong));

    assert!(matches!(
        told.answer(),
        Answer::Failed(Reason::WrongWords(ref positions)) if positions.len() == 1
    ));
    let told = rig.say(flow, Step::AskedWords(answer));
    assert_eq!(outcome(&told, flow), Some(Words::New));
}

#[test]
fn a_change_without_an_answer_is_tried_again() {
    let (rig, _laptop, words) = rig();
    let (flow, new) = cut_at_the_change(&rig, &words);

    let told = rig.say(flow, Step::TryAgain);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(outcome(&told, flow), Some(Words::New));
    assert!(open_the_account(&rig, &new));
}

#[test]
fn a_change_left_unfinished_goes_on_only_when_the_person_says_so() {
    let (mut rig, _laptop, words) = rig();
    let (flow, new) = cut_at_the_change(&rig, &words);
    let told = rig.ask(Request::Cancel(flow));
    assert!(told.closed(flow));
    rig.restart();
    assert_eq!(rig.state().unfinished, [FlowKind::ChangingWords]);
    assert!(open_the_account(&rig, &words));
    let told = rig.ask(Request::Discard(FlowKind::ChangingWords));
    assert_eq!(told.answer(), Answer::Refused(Refused::NotNow));
    let told = rig.ask(change_of(&words));
    assert_eq!(
        told.answer(),
        Answer::Refused(Refused::Unfinished(FlowKind::ChangingWords))
    );

    let told = rig.ask(Request::Continue(FlowKind::ChangingWords));

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(outcome(&told, told.id), Some(Words::New));
    assert_eq!(rig.state().unfinished, Vec::new());
    assert!(open_the_account(&rig, &new));
}

#[test]
fn keys_that_are_not_held_are_told_before_the_new_words() {
    let (rig, _laptop, words) = rig();
    holds_no_key(&rig);

    let told = rig.ask(change_of(&words));

    assert_eq!(told.answer(), Answer::Done);
    let flow = told.id;
    assert!(matches!(told.step(flow), FlowStep::LoseKeys(count) if count > 0));
    let told = rig.ask(Request::Cancel(flow));
    assert!(told.closed(flow));
    let told = rig.ask(change_of(&words));
    let flow = told.id;
    let told = rig.say(flow, Step::GiveUpKeys);
    assert!(matches!(told.step(flow), FlowStep::Words(_)));
}

#[test]
fn words_changed_from_another_device_end_the_flow() {
    let (rig, laptop, words) = rig();
    let (flow, _new, answer) = asked(&rig, &words);
    let world = &rig.world;
    let mut replica = laptop.replica(world);
    let mut session = laptop.session(world);
    let change::Start::Ready(shown) = change::start(
        laptop.host(world),
        words.expose(),
        false,
        &mut replica,
        &mut session,
    )
    .expect("start") else {
        panic!("expected new words");
    };
    let theirs = Secret::new(shown.words().expect("words").to_string());
    let check = shown.written();
    let back = words_at(&theirs, check.positions());
    let mut changing = check
        .answer([back[0].expose(), back[1].expose(), back[2].expose()])
        .expect("answer");
    changing.run(&mut replica, &mut session).expect("run");
    changing.close().expect("close");

    let told = rig.say(flow, Step::AskedWords(answer));

    assert_eq!(told.answer(), Answer::Failed(Reason::WordsChanged));
    assert!(told.closed(flow));
}
