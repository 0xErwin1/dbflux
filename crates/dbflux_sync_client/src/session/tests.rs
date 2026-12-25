use dbflux_sync_protocol::{
    Ciphertext, KeyCommitment, KeyId, KeyPurpose, Nonce, RecordId, RequestId, SealedEnrollment,
    SpaceOp, Suite,
};
use uuid::Uuid;

use super::{Session, SignerKeys};
use crate::{
    ApiError, Client, IdentityAppend, ServerFault,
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

#[test]
fn the_routes_with_a_session_send_their_bodies() {
    let server = TestServer::start(|request| match request.path.as_str() {
        "/v1/challenges" => Reply::json(serde_json::json!({
            "account_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "challenge": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        })),
        "/v1/sessions" => Reply::json(serde_json::json!({"token": "t0", "expires_at_ms": 1})),
        _ => Reply::new(204, ""),
    });
    let world = World::new();
    let space = world.space;
    let (account_id, identity_entry, entry, push, keys) = {
        let state = world.state();
        let op = SpaceOp::IntroduceKey {
            key_id: KeyId::new(Uuid::from_u128(9)),
            purpose: KeyPurpose::Records,
            commitment: KeyCommitment::new([9; 32]),
        };
        (
            state.account_id,
            state.entries[1].clone(),
            state.space_entry(space, state.spaces[&space].chain.head(), 1, op),
            state.next_push(space, 1, 1),
            state.keys(1),
        )
    };
    let signer = SignerKeys::Device {
        device_id: device_id(1),
        keys,
    };
    let client = Client::new(server.origin.clone()).unwrap();
    let mut session = Session::new(client, account_id, signer);
    let reply = SealedEnrollment {
        suite: Suite::V1,
        request_id: RequestId::new(Uuid::from_u128(5)),
        nonce: Nonce::new([1; 24]),
        ciphertext: Ciphertext::new(vec![0; 17]),
    };
    let append = IdentityAppend {
        entry: &identity_entry,
        key_wraps: &[],
        abandoned_keys: &[],
    };

    session.append_identity(&append).unwrap();
    session.put_enrollment_reply(&reply).unwrap();
    session.append_space_entry(space, &entry, &[]).unwrap();
    session.put_key_wraps(space, &[]).unwrap();
    session.push(space, &push).unwrap();
    // Answered `204` here, which a read is not.
    session.enrollment_request(reply.request_id).unwrap_err();
    session.key_wraps(space).unwrap_err();
    session.devices().unwrap_err();
    session
        .read_envelopes(space, &[RecordId::new(Uuid::from_u128(7))])
        .unwrap_err();

    let id = reply.request_id;
    let base = format!("/v1/spaces/{space}");
    let seen = server.seen();
    let sent: Vec<_> = seen
        .iter()
        .skip(2)
        .map(|request| {
            assert_eq!(request.bearer.as_deref(), Some("t0"));
            format!("{} {}", request.method, request.path)
        })
        .collect();
    assert_eq!(
        sent,
        [
            "POST /v1/identity".to_owned(),
            format!("PUT /v1/enrollments/{id}/reply"),
            format!("POST {base}/entries"),
            format!("POST {base}/key-wraps"),
            format!("POST {base}/commits"),
            format!("GET /v1/enrollments/{id}/request"),
            format!("GET {base}/key-wraps"),
            "GET /v1/devices".to_owned(),
            format!("POST {base}/envelopes/read"),
        ]
    );
    assert_eq!(seen[2].json(), serde_json::json!({"entry": identity_entry}));
    assert_eq!(seen[4].json(), serde_json::json!({"entry": entry}));
    assert_eq!(seen[6].json(), serde_json::to_value(&push).unwrap());
}
