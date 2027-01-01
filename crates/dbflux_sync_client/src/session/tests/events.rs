use std::{sync::mpsc, thread};

use super::*;
use crate::{NetworkFault, test_support::PULL};

fn signed_in(world: &World) -> Session {
    let mut session = world.session(1);
    session.sign_in().unwrap();
    session
}

fn told(world: &World) -> Result<bool, ApiError> {
    signed_in(world).listener().unwrap().open()?.wait()
}

#[test]
fn there_is_no_listener_before_the_first_login() {
    let world = World::new();

    assert!(world.session(1).listener().is_none());
}

#[test]
fn a_stream_is_open_before_it_says_anything_and_then_says_that_a_head_moved() {
    let world = World::new();
    world.serve_streams();
    let stream = signed_in(&world).listener().unwrap().open().unwrap();

    let (sender, ended) = mpsc::channel();
    thread::spawn(move || sender.send(stream.wait()));
    assert!(ended.recv_timeout(Duration::from_millis(100)).is_err());
    world.announce();

    assert_eq!(ended.recv_timeout(Duration::from_secs(20)), Ok(Ok(true)));
}

#[test]
fn a_stream_that_ends_with_nothing_says_nothing() {
    let world = World::new();
    world.serve_streams();
    let stream = signed_in(&world).listener().unwrap().open().unwrap();

    world.end_streams();

    assert_eq!(stream.wait(), Ok(false));
}

#[test]
fn only_the_pull_event_says_that_a_head_moved() {
    let world = World::new();

    for (body, says) in [
        (PULL, true),
        ("", false),
        (": still here\n\n", false),
        ("event: pulled\ndata:\n\n", false),
    ] {
        world.answer_streams(body);
        assert_eq!(told(&world), Ok(says), "{body:?}");
    }
}

#[test]
fn a_stream_reads_a_bounded_answer() {
    let world = World::new();
    world.answer_streams(&"x".repeat(4 * 1024 + 1));

    assert_eq!(
        told(&world),
        Err(ApiError::Server(ServerFault::AnswerTooLarge))
    );
}

#[test]
fn a_refused_stream_says_why() {
    let world = World::new();
    let refused = |reply| {
        world.refuse_streams(reply);
        told(&world).unwrap_err()
    };

    assert_eq!(
        refused(Reply::busy(7)),
        ApiError::Wait {
            retry_after: Some(Duration::from_secs(7)),
            status: 503,
        }
    );
    assert_eq!(
        refused(Reply::error(404, "not_found")),
        ApiError::Refused(Refusal::NotFound)
    );
    assert_eq!(
        refused(Reply::new(200, "{}")),
        ApiError::Server(ServerFault::Unexpected)
    );
}

#[test]
fn a_listener_does_not_sign_in_again() {
    let world = World::new();
    world.serve_streams();
    let listener = signed_in(&world).listener().unwrap();
    world.state().expire_sessions();
    let logins = world.server.count("POST", "/v1/sessions");

    assert_eq!(listener.open().unwrap_err(), ApiError::SessionEnded);
    assert_eq!(world.server.count("POST", "/v1/sessions"), logins);
}

#[test]
fn a_stream_that_never_ends_is_left_at_the_deadline() {
    let world = World::new();
    world.serve_streams();
    let mut session = signed_in(&world);
    session.client =
        Client::with_deadline(world.server.origin.clone(), Duration::from_millis(300)).unwrap();

    let stream = session.listener().unwrap().open().unwrap();

    assert_eq!(stream.wait(), Err(ApiError::Network(NetworkFault::Timeout)));
}
