use std::time::Duration;

use dbflux_sync_protocol::{
    AccountId, Author, Ciphertext, Commit, DeviceId, Hash, IdentityEntry, IdentityOp, Nonce,
    Origin, RecordId, RecordRef, RequestId, SealedEnrollment, Signature, Signer, SpaceCutoff,
    SpaceId, Suite,
};
use uuid::Uuid;

use reqwest::Method;
use zeroize::Zeroizing;

use super::{COMMIT_PAGE, Call, Client, IDENTITY_PAGE, PAGE_ITEMS, Token};
use crate::{
    ApiError, ChallengeFor, NetworkFault, NewAccount, ServerFault,
    test_support::{Reply, TestServer},
};

fn client(server: &TestServer) -> Client {
    Client::new(server.origin.clone()).unwrap()
}

fn check(client: &Client) -> Result<(), ApiError> {
    client.check_invite("invite", "a@example.com")
}

#[test]
fn a_redirect_is_not_followed() {
    let elsewhere = TestServer::start(|_| Reply::new(204, ""));
    let location = format!("{}/v1/invites/check", elsewhere.origin.as_str());
    let server = TestServer::start(move |_| Reply::new(307, "").header("Location", &location));

    let result = check(&client(&server));

    assert_eq!(result, Err(ApiError::Server(ServerFault::Redirect)));
    assert!(elsewhere.seen().is_empty());
}

#[test]
fn an_answer_over_its_limit_is_not_read() {
    let server = TestServer::start(|request| {
        let status = if request.path == "/v1/invites/check" {
            422
        } else {
            200
        };
        Reply::new(status, vec![b' '; 2 * 1024 * 1024])
    });
    let client = client(&server);
    let too_large = ApiError::Server(ServerFault::AnswerTooLarge);

    let challenge = client.challenge(&ChallengeFor::Email("a@example.com"));

    assert_eq!(challenge.unwrap_err(), too_large);
    assert_eq!(check(&client), Err(too_large));
}

#[test]
fn a_server_that_stalls_ends_in_a_timeout() {
    let server = TestServer::start(|_| {
        let mut reply = Reply::new(200, "{}");
        reply.stall = Some(Duration::from_secs(20));
        reply
    });
    let client = Client::with_deadline(server.origin.clone(), Duration::from_millis(400)).unwrap();

    let result = client.challenge(&ChallengeFor::Email("a@example.com"));

    assert_eq!(
        result.unwrap_err(),
        ApiError::Network(NetworkFault::Timeout)
    );
}

#[test]
fn a_server_that_is_not_there_is_a_network_fault() {
    let origin = Origin::new("http://127.0.0.1:1").unwrap();

    let result = check(&Client::new(origin).unwrap());

    assert_eq!(result, Err(ApiError::Network(NetworkFault::Unreachable)));
}

#[test]
fn a_status_other_than_the_routes_own_is_a_fault() {
    let server = TestServer::start(|_| Reply::new(200, "{}"));

    assert_eq!(
        check(&client(&server)),
        Err(ApiError::Server(ServerFault::Status(200)))
    );
}

#[test]
fn the_routes_without_a_session_send_their_bodies() {
    let server = TestServer::start(|request| match request.path.as_str() {
        "/v1/invites/check" => Reply::new(204, ""),
        "/v1/challenges" => Reply::json(serde_json::json!({
            "account_id": "11111111-1111-4111-8111-111111111111",
            "challenge": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        })),
        _ => Reply::error(404, "not_found"),
    });
    let client = client(&server);
    let request_id = RequestId::new(Uuid::from_u128(5));
    let sealed = SealedEnrollment {
        suite: Suite::V1,
        request_id,
        nonce: Nonce::new([1; 24]),
        ciphertext: Ciphertext::new(vec![0; 528]),
    };

    check(&client).unwrap();
    client
        .challenge(&ChallengeFor::Email("a@example.com"))
        .unwrap();
    client.put_enrollment_request(&sealed).unwrap_err();
    client.enrollment_reply(request_id).unwrap_err();

    let seen = server.seen();
    let routes: Vec<_> = seen
        .iter()
        .map(|request| format!("{} {}", request.method, request.path))
        .collect();
    assert_eq!(
        routes,
        [
            "POST /v1/invites/check".to_owned(),
            "POST /v1/challenges".to_owned(),
            format!("PUT /v1/enrollments/{request_id}/request"),
            format!("GET /v1/enrollments/{request_id}/reply"),
        ]
    );
    assert_eq!(
        seen[0].json(),
        serde_json::json!({"invite": "invite", "email": "a@example.com"})
    );
    assert_eq!(
        seen[1].json(),
        serde_json::json!({"email": "a@example.com"})
    );
    assert!(seen.iter().all(|request| request.bearer.is_none()));
}

#[test]
fn the_largest_pages_fit_their_limits() {
    let id = Uuid::from_u128(u128::MAX);
    let seq = (1 << 53) - 1;
    let hash = Hash::new([0xff; 32]);
    let cutoff = |number: u128| SpaceCutoff {
        space_id: SpaceId::new(Uuid::from_u128(number)),
        last_space_seq: seq,
        last_space_head: hash,
        last_feed_seq: seq,
        last_feed_head: hash,
    };
    let entry = IdentityEntry {
        seq,
        prev: hash,
        signer: Signer::Device {
            device_id: DeviceId::new(id),
        },
        created_at_ms: -(1 << 52),
        op: IdentityOp::RevokeDevice {
            device_id: DeviceId::new(id),
            wipe: false,
            cutoffs: (0..256).map(cutoff).collect(),
        },
        signature: Signature::new([0xff; 64]),
    };
    let reference = RecordRef {
        record_id: RecordId::new(id),
        version: seq,
        envelope_hash: hash,
    };
    let commit = Commit {
        seq,
        prev: hash,
        author: Author {
            account_id: AccountId::new(id),
            device_id: DeviceId::new(id),
            identity_seq: seq,
            identity_head: hash,
        },
        space_seq: seq,
        space_head: hash,
        created_at_ms: -(1 << 52),
        records: vec![reference; 256],
        signature: Signature::new([0xff; 64]),
    };

    assert!(serde_json::to_vec(&entry).unwrap().len() * PAGE_ITEMS < IDENTITY_PAGE);
    assert!(serde_json::to_vec(&commit).unwrap().len() * PAGE_ITEMS < COMMIT_PAGE);
}

/// Runs itself again with a proxy configured for the process: a loopback server
/// is reached directly, so a token sent in clear never goes to a proxy.
#[test]
fn a_loopback_server_is_not_reached_through_a_proxy() {
    const CHILD: &str = "DBFLUX_SYNC_PROXY_CHILD";

    if std::env::var_os(CHILD).is_some() {
        let server = TestServer::start(|_| Reply::new(204, ""));
        check(&client(&server)).unwrap();
        return;
    }

    let proxy = TestServer::start(|_| Reply::new(502, ""));
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    child
        .args([
            "client::tests::a_loopback_server_is_not_reached_through_a_proxy",
            "--exact",
        ])
        .env(CHILD, "1");
    for name in ["HTTP_PROXY", "http_proxy", "ALL_PROXY"] {
        child.env(name, proxy.origin.as_str());
    }
    let status = child
        .env_remove("NO_PROXY")
        .env_remove("no_proxy")
        .status()
        .unwrap();

    assert!(status.success());
    assert!(proxy.seen().is_empty());
}

#[test]
fn the_token_travels_as_a_sensitive_header() {
    let client = Client::new(Origin::new("http://127.0.0.1:1").unwrap()).unwrap();
    let token = Token(Zeroizing::new("t0".to_owned()));
    let call = Call::new(Method::GET, "/v1/heads").token(&token);

    let request = client.request(call).unwrap();

    let header = &request.headers()["authorization"];
    assert!(header.is_sensitive());
    assert_eq!(header.to_str().unwrap(), "Bearer t0");
    assert_eq!(request.url().as_str(), "http://127.0.0.1:1/v1/heads");
}

#[test]
fn an_account_created_under_another_id_is_a_fault() {
    let id = "11111111-1111-4111-8111-111111111111";
    let server = TestServer::start(move |_| Reply::new(201, format!(r#"{{"account_id":"{id}"}}"#)));
    let genesis = IdentityEntry {
        seq: 1,
        prev: Hash::ZERO,
        signer: Signer::Recovery,
        created_at_ms: 0,
        op: IdentityOp::RevokeDevice {
            device_id: DeviceId::new(Uuid::from_u128(1)),
            wipe: false,
            cutoffs: Vec::new(),
        },
        signature: Signature::new([0; 64]),
    };
    let create = |account_id| {
        client(&server).create_account(&NewAccount {
            invite: "invite",
            email: "a@example.com",
            account_id,
            genesis: &genesis,
            space_id: SpaceId::new(Uuid::from_u128(2)),
            space_entries: &[],
            key_wraps: &[],
        })
    };
    let asked = AccountId::new(id.parse().unwrap());

    assert_eq!(create(asked), Ok(asked));
    assert_eq!(
        create(AccountId::new(Uuid::from_u128(3))),
        Err(ApiError::Server(ServerFault::Unexpected))
    );
}
