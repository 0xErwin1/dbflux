mod contract;
mod double;
mod events;
mod limits;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use dbflux_sync_protocol::{
    AccountId, Author, Ciphertext, Hash, IdentityEntry, KeyCommitment, KeyId, KeyPurpose,
    KeyRecipient, KeyWrap, Nonce, PublicKey, RecordId, RequestId, SealedEnrollment, Signature,
    Signer, SpaceId, SpaceOp, Suite, UnsignedLogin, WrappedKey,
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Session, SignerKeys};
use crate::{
    ApiError, ChallengeFor, Client, IdentityAppend, Moved, NewAccount, Refusal, ServerFault,
    SpaceKeys, SpaceWraps,
    test_support::{Reply, TestServer, World, device_id},
};

fn always_ended(world: &World) {
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(401, "session_required"),
        _ => reply,
    });
}

#[test]
fn a_session_that_ended_signs_in_again_once() {
    let world = World::new();
    let mut session = world.session(1);

    session.heads().unwrap();
    session.heads().unwrap();
    assert_eq!(world.server.count("POST", "/v1/sessions"), 1);

    world.state().expire_sessions();
    session.heads().unwrap();

    assert_eq!(world.server.count("POST", "/v1/sessions"), 2);
    assert_eq!(world.server.count("GET", "/v1/heads"), 4);
}

#[test]
fn a_server_that_always_asks_to_sign_in_gets_one_login_per_call() {
    let world = World::new();
    always_ended(&world);
    let mut session = world.session(1);

    for logins in [1, 2] {
        assert_eq!(session.heads().unwrap_err(), ApiError::SessionEnded);
        assert_eq!(world.server.count("POST", "/v1/sessions"), logins);
    }

    // With a session in hand, the one login of a call follows the refusal.
    world.honest_again();
    session.heads().unwrap();
    always_ended(&world);
    assert_eq!(session.heads().unwrap_err(), ApiError::SessionEnded);
    assert_eq!(world.server.count("POST", "/v1/sessions"), 4);
}

#[test]
fn a_refused_login_is_tried_with_one_new_challenge() {
    let world = World::new();
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/sessions" => Reply::error(401, "login_failed"),
        _ => reply,
    });
    let mut session = world.session(1);

    assert_eq!(session.heads().unwrap_err(), ApiError::LoginFailed);
    assert_eq!(world.server.count("POST", "/v1/challenges"), 2);
    assert_eq!(world.server.count("POST", "/v1/sessions"), 2);
    assert_eq!(world.server.count("GET", "/v1/heads"), 0);
}

#[test]
fn a_challenge_for_another_account_is_not_signed() {
    let world = World::new();
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/challenges" => Reply::json(serde_json::json!({
            "account_id": "11111111-1111-4111-8111-111111111111",
            "challenge": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        })),
        _ => reply,
    });

    let result = world.session(1).sign_in();

    assert_eq!(result, Err(ApiError::Server(ServerFault::Unexpected)));
    assert_eq!(world.server.count("POST", "/v1/sessions"), 0);
}

#[test]
fn the_recovery_keys_sign_in() {
    let world = World::new();
    let (account_id, keys) = {
        let state = world.state();
        (state.account_id, state.recovery_keys())
    };
    let client = Client::new(world.server.origin.clone()).unwrap();
    let mut session = Session::new(client, account_id, SignerKeys::Recovery(keys));

    session.sign_in().unwrap();

    assert_eq!(session.identity_entries(0).unwrap().len(), 2);
}

#[test]
fn the_token_shows_nowhere() {
    let world = World::new();
    let mut session = world.session(1);
    session.heads().unwrap();
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/devices" => Reply::error(422, request.bearer.as_deref().unwrap()),
        _ => reply,
    });

    let error = session.devices().unwrap_err();

    let token = world.server.seen().last().unwrap().bearer.clone().unwrap();
    let shown = format!("{session:?} {error} {error:?}");
    assert!(token.starts_with("secret-token-"));
    assert!(!shown.contains("secret-token"), "{shown}");
}

#[test]
fn ending_a_session_forgets_its_token() {
    let world = World::new();
    let mut session = world.session(1);
    session.end().unwrap();
    assert!(world.server.seen().is_empty());

    session.heads().unwrap();
    world.tamper(|_, request, reply| match request.method.as_str() {
        "DELETE" => Reply::new(204, ""),
        _ => reply,
    });
    session.end().unwrap();
    session.heads().unwrap();

    assert_eq!(world.server.count("DELETE", "/v1/sessions/current"), 1);
    assert_eq!(world.server.count("POST", "/v1/sessions"), 2);
}

const HASH: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";

/// An answer the route accepts, written by hand from the API.
fn valid_answer(path: &str) -> String {
    let id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    let head = format!(r#"{{"seq":1,"hash":"{HASH}"}}"#);

    match path {
        "/v1/challenges" => format!(r#"{{"account_id":"{id}","challenge":"{HASH}"}}"#),
        "/v1/sessions" => r#"{"token":"t0","expires_at_ms":1}"#.to_owned(),
        "/v1/accounts" => format!(r#"{{"account_id":"{id}"}}"#),
        "/v1/invites/check" => r#"{"error":"rejected"}"#.to_owned(),
        "/v1/heads" => format!(r#"{{"identity_head":{head},"spaces":[]}}"#),
        "/v1/identity" => r#"{"entries":[]}"#.to_owned(),
        "/v1/devices" => r#"{"devices":[]}"#.to_owned(),
        path if path.ends_with("/entries") => r#"{"entries":[]}"#.to_owned(),
        path if path.ends_with("/commits") => r#"{"commits":[]}"#.to_owned(),
        path if path.ends_with("/key-wraps") => r#"{"key_wraps":[]}"#.to_owned(),
        path if path.ends_with("/read") => r#"{"records":[]}"#.to_owned(),
        _ => format!(
            r#"{{"suite":1,"request_id":"{id}","nonce":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","ciphertext":"AAAA"}}"#
        ),
    }
}

#[test]
fn a_token_that_is_not_one_is_refused_when_it_arrives() {
    let world = World::new();

    for token in ["", "two words", "line\nbreak", "tab\t", "caf\u{e9}"] {
        world.tamper(move |_, request, reply| match request.path.as_str() {
            "/v1/sessions" => Reply::json(serde_json::json!({"token": token, "expires_at_ms": 1})),
            _ => reply,
        });
        let mut session = world.session(1);

        let result = session.sign_in();

        assert_eq!(
            result,
            Err(ApiError::Server(ServerFault::Unexpected)),
            "{token:?}"
        );
        world.honest_again();
        let logins = world.server.count("POST", "/v1/sessions");
        session.heads().unwrap();
        assert_eq!(world.server.count("POST", "/v1/sessions"), logins + 1);
    }
}
