use dbflux_sync_protocol::{CommitPush, SpaceEntry};

use super::*;

/// What the writes carry, the same on the sending and the expecting side.
struct Written {
    space: SpaceId,
    account_id: AccountId,
    identity_entry: IdentityEntry,
    entry: SpaceEntry,
    push: CommitPush,
    wrap: KeyWrap,
    sealed: SealedEnrollment,
}

fn written(world: &World) -> Written {
    let state = world.state();
    let space = world.space;
    let op = SpaceOp::IntroduceKey {
        key_id: KeyId::new(Uuid::from_u128(9)),
        purpose: KeyPurpose::Records,
        commitment: KeyCommitment::new([9; 32]),
    };

    Written {
        space,
        account_id: AccountId::new("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".parse().unwrap()),
        identity_entry: state.entries[1].clone(),
        entry: state.space_entry(space, state.spaces[&space].chain.head(), 1, op),
        push: state.next_push(space, 1, 1),
        wrap: wrap(),
        sealed: SealedEnrollment {
            suite: Suite::V1,
            request_id: RequestId::new(Uuid::from_u128(5)),
            nonce: Nonce::new([1; 24]),
            ciphertext: Ciphertext::new(vec![0; 17]),
        },
    }
}

fn send_every_write(client: &Client, session: &mut Session, written: &Written) {
    let Written {
        space,
        account_id,
        identity_entry,
        entry,
        push,
        wrap,
        sealed,
    } = written;
    let space = *space;
    let key_id = KeyId::new(Uuid::from_u128(9));
    let account = NewAccount {
        invite: "the-invite",
        email: "a@example.com",
        account_id: *account_id,
        genesis: identity_entry,
        space_id: space,
        space_entries: std::slice::from_ref(entry),
        key_wraps: std::slice::from_ref(wrap),
    };

    client.check_invite("the-invite", "a@example.com").unwrap();
    client.create_account(&account).unwrap();
    client.put_enrollment_request(sealed).unwrap();
    session
        .append_identity(&IdentityAppend {
            entry: identity_entry,
            key_wraps: &[SpaceWraps {
                space_id: space,
                key_wraps: std::slice::from_ref(wrap),
            }],
            abandoned_keys: &[SpaceKeys {
                space_id: space,
                key_ids: vec![key_id],
            }],
        })
        .unwrap();
    session.put_enrollment_reply(sealed).unwrap();
    session
        .append_space_entry(space, entry, std::slice::from_ref(wrap))
        .unwrap();
    session
        .put_key_wraps(space, std::slice::from_ref(wrap))
        .unwrap();
    session.push(space, push).unwrap();
    // Answered `204` here, which a read is not.
    session
        .read_envelopes(space, &[RecordId::new(Uuid::from_u128(7))])
        .unwrap_err();
    session.end().unwrap();
}

fn expected_writes(written: &Written) -> [(&'static str, String, Value); 12] {
    let Written {
        identity_entry,
        entry,
        push,
        wrap,
        sealed,
        ..
    } = written;
    let id = "00000000-0000-0000-0000-000000000005";
    let base = "/v1/spaces/11111111-1111-1111-1111-111111111111";
    let account_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    let record = "00000000-0000-0000-0000-000000000007";
    [
        (
            "POST",
            "/v1/invites/check".to_owned(),
            json!({"invite": "the-invite", "email": "a@example.com"}),
        ),
        (
            "POST",
            "/v1/accounts".to_owned(),
            json!({
                "invite": "the-invite",
                "email": "a@example.com",
                "account_id": account_id,
                "genesis": identity_entry,
                "space_id": "11111111-1111-1111-1111-111111111111",
                "space_entries": [entry],
                "key_wraps": [wrap],
            }),
        ),
        (
            "PUT",
            format!("/v1/enrollments/{id}/request"),
            json!(sealed),
        ),
        (
            "POST",
            "/v1/challenges".to_owned(),
            json!({"account_id": account_id}),
        ),
        ("POST", "/v1/sessions".to_owned(), Value::Null),
        (
            "POST",
            "/v1/identity".to_owned(),
            json!({
                "entry": identity_entry,
                "key_wraps": [{
                    "space_id": "11111111-1111-1111-1111-111111111111",
                    "key_wraps": [wrap],
                }],
                "abandoned_keys": [{
                    "space_id": "11111111-1111-1111-1111-111111111111",
                    "key_ids": ["00000000-0000-0000-0000-000000000009"],
                }],
            }),
        ),
        ("PUT", format!("/v1/enrollments/{id}/reply"), json!(sealed)),
        (
            "POST",
            format!("{base}/entries"),
            json!({"entry": entry, "key_wraps": [wrap]}),
        ),
        (
            "POST",
            format!("{base}/key-wraps"),
            json!({"key_wraps": [wrap]}),
        ),
        (
            "POST",
            format!("{base}/commits"),
            json!({"commit": push.commit, "records": push.records}),
        ),
        (
            "POST",
            format!("{base}/envelopes/read"),
            json!({"record_ids": [record]}),
        ),
        ("DELETE", "/v1/sessions/current".to_owned(), Value::Null),
    ]
}

#[test]
fn the_routes_that_write_send_exactly_what_the_api_names() {
    let server = TestServer::start(|request| match request.path.as_str() {
        "/v1/challenges" => Reply::new(200, valid_answer("/v1/challenges")),
        "/v1/sessions" => Reply::new(200, valid_answer("/v1/sessions")),
        "/v1/accounts" => Reply::new(201, valid_answer("/v1/accounts")),
        _ => Reply::new(204, ""),
    });
    let world = World::new();
    let written = written(&world);
    let signer = SignerKeys::Device {
        device_id: device_id(1),
        keys: world.state().keys(1),
    };
    let client = Client::new(server.origin.clone()).unwrap();
    let mut session = Session::new(client.clone(), written.account_id, signer);

    send_every_write(&client, &mut session, &written);

    let account_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    let expected = expected_writes(&written);
    let seen = server.seen();
    assert_eq!(seen.len(), expected.len());
    for (request, (method, path, body)) in seen.iter().zip(expected) {
        assert_eq!((request.method.as_str(), &request.path), (method, &path));
        match path.as_str() {
            "/v1/sessions" => {
                let login = request.json();
                assert_eq!(login["account_id"], account_id);
                assert_eq!(
                    login["signer"],
                    json!({"type": "device", "device_id": device_id(1)})
                );
                // In any order: `serde_json` keeps the one of the text when
                // another crate of the build asks it to.
                let mut keys: Vec<_> = login.as_object().unwrap().keys().collect();
                keys.sort();
                assert_eq!(keys, ["account_id", "challenge", "signature", "signer"]);
            }
            "/v1/sessions/current" => assert!(request.body.is_empty()),
            _ => assert_eq!(request.json(), body, "{path}"),
        }
        let anonymous = matches!(
            path.as_str(),
            "/v1/invites/check" | "/v1/accounts" | "/v1/challenges" | "/v1/sessions"
        ) || path.ends_with("/request");
        assert_eq!(
            request.bearer.as_deref() == Some("t0"),
            !anonymous,
            "{path}"
        );
    }
}

/// A wrap of no real key: only its shape travels.
fn wrap() -> KeyWrap {
    KeyWrap {
        suite: Suite::V1,
        key_id: KeyId::new(Uuid::from_u128(9)),
        purpose: KeyPurpose::Records,
        recipient: KeyRecipient::Recovery {
            account_id: AccountId::new(Uuid::from_u128(1)),
            recovery_kem_public: PublicKey::new([2; 32]),
        },
        sender: Author {
            account_id: AccountId::new(Uuid::from_u128(1)),
            device_id: device_id(1),
            identity_seq: 1,
            identity_head: Hash::new([3; 32]),
        },
        space_seq: 1,
        space_head: Hash::new([4; 32]),
        wrapped: WrappedKey::new(vec![5; 80]),
        signature: Signature::new([6; 64]),
    }
}

#[test]
fn the_names_of_every_answer_are_those_of_the_api() {
    let wrap = wrap();
    let served = json!({"key_wraps": [wrap]});
    let id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    let head = json!({"seq": 1, "hash": HASH});
    let heads = json!({
        "identity_head": head,
        "spaces": [{"space_id": id, "space_head": head, "feed_head": head}],
    });
    let server = TestServer::start(move |request| match request.path.as_str() {
        "/v1/heads" => Reply::json(heads.clone()),
        "/v1/devices" => Reply::json(json!({
            "devices": [{"device_id": id, "last_seen_at": 5}, {"device_id": id, "last_seen_at": null}]
        })),
        "/v1/accounts" => Reply::new(201, valid_answer("/v1/accounts")),
        path if path.ends_with("/key-wraps") => match request.query.is_empty() {
            true => Reply::json(served.clone()),
            false => Reply::json(json!({"key_wraps": []})),
        },
        path => Reply::new(200, valid_answer(path)),
    });
    let world = World::new();
    let client = Client::new(server.origin.clone()).unwrap();
    let signer = SignerKeys::Device {
        device_id: device_id(1),
        keys: world.state().keys(1),
    };
    let account_id = AccountId::new(id.parse().unwrap());
    let mut session = Session::new(client, account_id, signer);

    let heads = session.heads().unwrap();
    assert_eq!(heads.identity_head.seq, 1);
    assert_eq!(heads.spaces[0].feed_head.seq, 1);
    let devices = session.devices().unwrap();
    assert_eq!(
        (devices[0].last_seen_at, devices[1].last_seen_at),
        (Some(5), None)
    );
    assert_eq!(session.key_wraps(world.space).unwrap(), [wrap]);
    assert!(session.identity_entries(3).unwrap().is_empty());
    assert!(session.space_entries(world.space, 4).unwrap().is_empty());
    assert!(session.commits(world.space, 5).unwrap().is_empty());
    assert!(session.read_envelopes(world.space, &[]).unwrap().is_empty());
    let queries: Vec<_> = server
        .seen()
        .iter()
        .map(|request| request.query.clone())
        .filter(|query| !query.is_empty())
        .collect();
    let next_wraps =
        "after=00000000-0000-0000-0000-000000000009:01010101-0101-0101-0101-010101010101";
    assert_eq!(queries, [next_wraps, "after=3", "after=4", "after=5"]);
}

#[test]
fn a_page_of_wraps_that_does_not_go_on_ends_the_reading() {
    let served = json!({"key_wraps": [wrap()]});
    let server = TestServer::start(move |request| match request.path.as_str() {
        path if path.ends_with("/key-wraps") => Reply::json(served.clone()),
        path => Reply::new(200, valid_answer(path)),
    });
    let world = World::new();
    let signer = SignerKeys::Device {
        device_id: device_id(1),
        keys: world.state().keys(1),
    };
    let client = Client::new(server.origin.clone()).unwrap();
    let mut session = Session::new(client, world.state().account_id, signer);

    let error = session.key_wraps(world.space).unwrap_err();

    assert_eq!(error, ApiError::Server(ServerFault::Unexpected));
    let asked = server.seen();
    let pages: Vec<_> = asked
        .iter()
        .filter(|request| request.path.ends_with("/key-wraps"))
        .map(|request| request.query.clone())
        .collect();
    assert_eq!(pages.len(), 2);
    assert!(pages[1].starts_with("after="));
}

#[test]
fn wraps_that_never_end_are_not_read_for_ever() {
    let pages = std::sync::atomic::AtomicU64::new(1);
    let server = TestServer::start(move |request| match request.path.as_str() {
        path if path.ends_with("/key-wraps") => {
            let page = pages.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut wrap = wrap();
            wrap.key_id = KeyId::new(Uuid::from_u128(page.into()));
            Reply::json(json!({"key_wraps": [wrap]}))
        }
        path => Reply::new(200, valid_answer(path)),
    });
    let world = World::new();
    let signer = SignerKeys::Device {
        device_id: device_id(1),
        keys: world.state().keys(1),
    };
    let client = Client::new(server.origin.clone()).unwrap();
    let mut session = Session::new(client, world.state().account_id, signer);

    let error = session.key_wraps(world.space).unwrap_err();

    assert_eq!(error, ApiError::Server(ServerFault::AnswerTooLarge));
    let asked = server.seen();
    let asked = asked
        .iter()
        .filter(|request| request.path.ends_with("/key-wraps"));
    assert_eq!(asked.count(), 100);
}

#[test]
fn a_wrap_larger_than_the_protocol_allows_is_not_kept() {
    let mut large = wrap();
    large.key_id = KeyId::new(Uuid::from_u128(10));
    large.wrapped = WrappedKey::new(vec![5; 1 << 20]);
    let served = json!({"key_wraps": [wrap(), large]});
    let server = TestServer::start(move |request| match request.path.as_str() {
        path if path.ends_with("/key-wraps") => match request.query.is_empty() {
            true => Reply::json(served.clone()),
            false => Reply::json(json!({"key_wraps": []})),
        },
        path => Reply::new(200, valid_answer(path)),
    });
    let world = World::new();
    let signer = SignerKeys::Device {
        device_id: device_id(1),
        keys: world.state().keys(1),
    };
    let client = Client::new(server.origin.clone()).unwrap();
    let mut session = Session::new(client, world.state().account_id, signer);

    assert_eq!(session.key_wraps(world.space).unwrap(), [wrap()]);
}

#[test]
fn a_page_of_wraps_that_are_all_dropped_does_not_end_the_listing() {
    let mut large = wrap();
    large.wrapped = WrappedKey::new(vec![5; 1 << 20]);
    let mut kept = wrap();
    kept.key_id = KeyId::new(Uuid::from_u128(u128::MAX));
    let (first, second) = (large, kept.clone());
    let server = TestServer::start(move |request| match request.path.as_str() {
        path if path.ends_with("/key-wraps") => Reply::json(
            match (
                request.query.is_empty(),
                request.query.contains(&second.key_id.to_string()),
            ) {
                (true, _) => json!({"key_wraps": [first]}),
                (false, false) => json!({"key_wraps": [second]}),
                (false, true) => json!({"key_wraps": []}),
            },
        ),
        path => Reply::new(200, valid_answer(path)),
    });
    let world = World::new();
    let signer = SignerKeys::Device {
        device_id: device_id(1),
        keys: world.state().keys(1),
    };
    let client = Client::new(server.origin.clone()).unwrap();
    let mut session = Session::new(client, world.state().account_id, signer);

    assert_eq!(session.key_wraps(world.space).unwrap(), [kept]);
    let asked = server.seen();
    let cursors: Vec<_> = asked
        .iter()
        .filter(|request| request.path.ends_with("/key-wraps"))
        .map(|request| request.query.starts_with("after="))
        .collect();
    assert_eq!(cursors, [false, true, true]);
}
