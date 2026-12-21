use std::time::Duration;

use dbflux_driver_remote::{AuditUnavailable, ConfirmationPrompter, ConfirmationRequest};
use futures::StreamExt as _;

use super::RemoteConfirmations;

fn request(expires_in: Duration) -> ConfirmationRequest {
    ConfirmationRequest {
        machine: "vps-agents".to_string(),
        profile_name: "shop-eu".to_string(),
        environment: None,
        operation: "DELETE FROM sessions".to_string(),
        phrase: "shop-eu".to_string(),
        reasons: vec!["dangerous:delete_no_where".to_string()],
        expires_in,
    }
}

#[test]
fn nothing_is_asked_while_no_one_shows_the_questions() {
    let confirmations = RemoteConfirmations::new();

    assert_eq!(confirmations.confirm(request(Duration::from_secs(5))), None);
}

#[test]
fn the_operators_answer_reaches_the_thread_that_asked() {
    let confirmations = RemoteConfirmations::new();
    let mut questions = confirmations.take_questions().expect("the questions");

    let asking = std::thread::spawn({
        let confirmations = confirmations.clone();
        move || confirmations.confirm(request(Duration::from_secs(5)))
    });
    let pending = futures::executor::block_on(questions.next()).expect("a question");
    assert_eq!(pending.request.operation, "DELETE FROM sessions");
    pending.answer(Some("shop-eu".to_string()));

    assert_eq!(asking.join().unwrap(), Some("shop-eu".to_string()));
}

#[test]
fn a_declined_question_is_a_refusal() {
    let confirmations = RemoteConfirmations::new();
    let mut questions = confirmations.take_questions().expect("the questions");

    let asking = std::thread::spawn({
        let confirmations = confirmations.clone();
        move || confirmations.confirm(request(Duration::from_secs(5)))
    });
    futures::executor::block_on(questions.next())
        .expect("a question")
        .answer(None);

    assert_eq!(asking.join().unwrap(), None);
}

#[test]
fn a_dialog_closed_without_an_answer_is_a_refusal() {
    let confirmations = RemoteConfirmations::new();
    let mut questions = confirmations.take_questions().expect("the questions");

    let asking = std::thread::spawn({
        let confirmations = confirmations.clone();
        move || confirmations.confirm(request(Duration::from_secs(5)))
    });
    drop(futures::executor::block_on(questions.next()));

    assert_eq!(asking.join().unwrap(), None);
}

#[test]
fn a_question_nobody_answers_stops_waiting_when_the_challenge_expires() {
    let confirmations = RemoteConfirmations::new();
    let _questions = confirmations.take_questions().expect("the questions");

    assert_eq!(
        confirmations.confirm(request(Duration::from_millis(50))),
        None
    );
}

#[test]
fn the_questions_can_be_taken_once() {
    let confirmations = RemoteConfirmations::new();

    assert!(confirmations.take_questions().is_some());
    assert!(confirmations.take_questions().is_none());
}

#[test]
fn an_answer_says_whether_the_thread_that_asked_still_waits() {
    let confirmations = RemoteConfirmations::new();
    let mut questions = confirmations.take_questions().expect("the questions");

    let asking = std::thread::spawn({
        let confirmations = confirmations.clone();
        move || confirmations.confirm(request(Duration::from_millis(50)))
    });
    let pending = futures::executor::block_on(questions.next()).expect("a question");
    assert_eq!(asking.join().unwrap(), None);

    assert!(
        !pending.answer(Some("shop-eu".to_string())),
        "the challenge expired: nobody receives the phrase"
    );
}

#[test]
fn a_waiting_thread_receives_the_answer_and_it_is_reported_delivered() {
    let confirmations = RemoteConfirmations::new();
    let mut questions = confirmations.take_questions().expect("the questions");

    let asking = std::thread::spawn({
        let confirmations = confirmations.clone();
        move || confirmations.confirm(request(Duration::from_secs(5)))
    });
    let pending = futures::executor::block_on(questions.next()).expect("a question");

    assert!(pending.answer(None));
    assert_eq!(asking.join().unwrap(), None);
}

#[test]
fn the_time_left_runs_from_the_moment_the_machine_asked() {
    let confirmations = RemoteConfirmations::new();
    let mut questions = confirmations.take_questions().expect("the questions");

    let asking = std::thread::spawn({
        let confirmations = confirmations.clone();
        move || confirmations.confirm(request(Duration::from_millis(80)))
    });
    let pending = futures::executor::block_on(questions.next()).expect("a question");
    assert!(pending.remaining() > Duration::ZERO);
    assert!(pending.remaining() <= Duration::from_millis(80));

    assert_eq!(asking.join().unwrap(), None);
    assert_eq!(pending.remaining(), Duration::ZERO);
}

fn unaudited(detail: &str) -> AuditUnavailable {
    AuditUnavailable {
        machine: "vps-agents".to_string(),
        profile_name: "shop-eu".to_string(),
        detail: detail.to_string(),
    }
}

#[test]
fn an_unaudited_action_reaches_the_place_that_shows_the_notices() {
    let confirmations = RemoteConfirmations::new();
    let mut notices = confirmations.take_notices().expect("the notices");

    confirmations.audit_unavailable(unaudited("not written"));

    assert_eq!(
        futures::executor::block_on(notices.next()),
        Some(unaudited("not written"))
    );
}

#[test]
fn the_notices_can_be_taken_by_one_place_only() {
    let confirmations = RemoteConfirmations::new();

    assert!(confirmations.take_notices().is_some());
    assert!(confirmations.take_notices().is_none());
}

#[test]
fn a_notice_nobody_can_show_is_not_kept_for_later() {
    let confirmations = RemoteConfirmations::new();

    confirmations.audit_unavailable(unaudited("before anyone listens"));
    let mut notices = confirmations.take_notices().expect("the notices");

    confirmations.audit_unavailable(unaudited("after"));
    assert_eq!(
        futures::executor::block_on(notices.next()),
        Some(unaudited("after"))
    );
}

#[test]
fn showing_the_notices_does_not_make_the_desktop_able_to_ask() {
    let confirmations = RemoteConfirmations::new();
    let _notices = confirmations.take_notices().expect("the notices");

    assert_eq!(confirmations.confirm(request(Duration::from_secs(5))), None);
}
