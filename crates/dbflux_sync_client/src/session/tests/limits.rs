use super::*;

const KIB: usize = 1024;

/// A server whose answers are padded to the length the returned cell says.
fn padding_server() -> (TestServer, Arc<AtomicUsize>) {
    let size = Arc::new(AtomicUsize::new(0));
    let asked = Arc::clone(&size);
    let server = TestServer::start(move |request| {
        let size = asked.load(Ordering::SeqCst);
        let path = request.path.as_str();
        let body = valid_answer(&request.path);
        let status = match request.path.as_str() {
            "/v1/accounts" => 201,
            "/v1/invites/check" => 422,
            _ => 200,
        };

        // The two answers of a login stay small unless the limit of the
        // challenge is under test. The session has a test of its own.
        let challenge_under_test = size == 4 * KIB || size == 4 * KIB + 1;
        if path == "/v1/sessions" || (path == "/v1/challenges" && !challenge_under_test) {
            return Reply::new(200, body);
        }
        let mut body = body.into_bytes();
        body.resize(size.max(body.len()), b' ');
        Reply::new(status, body)
    });

    (server, size)
}

fn session_at(server: &TestServer, world: &World) -> Session {
    let signer = SignerKeys::Device {
        device_id: device_id(1),
        keys: world.state().keys(1),
    };
    let account_id = world.state().account_id;
    let client = Client::new(server.origin.clone()).unwrap();

    Session::new(client, account_id, signer)
}

type Call<'a> = (usize, Box<dyn FnMut() -> Result<(), ApiError> + 'a>);

/// Each answer at its limit is read, and one byte more is not.
fn assert_limits(size: &AtomicUsize, routes: Vec<Call<'_>>) {
    let too_large = Err(ApiError::Server(ServerFault::AnswerTooLarge));

    for (index, (limit, mut call)) in routes.into_iter().enumerate() {
        size.store(limit, Ordering::SeqCst);
        let at = call();
        size.store(limit + 1, Ordering::SeqCst);
        let over = call();
        size.store(0, Ordering::SeqCst);

        assert_ne!(at, too_large, "route {index}");
        assert_eq!(over, too_large, "route {index}");
    }
}

#[test]
fn every_route_with_a_session_reads_up_to_its_own_limit() {
    let (server, size) = padding_server();
    let world = World::new();
    let space = world.space;
    let request_id = RequestId::new(Uuid::from_u128(5));
    let session = std::cell::RefCell::new(session_at(&server, &world));
    session.borrow_mut().sign_in().unwrap();
    let session = &session;

    assert_limits(
        &size,
        vec![
            (
                256 * KIB,
                Box::new(|| session.borrow_mut().heads().map(drop)),
            ),
            (
                100 * 96 * KIB,
                Box::new(|| session.borrow_mut().identity_entries(0).map(drop)),
            ),
            (
                100 * 4 * KIB,
                Box::new(move || session.borrow_mut().space_entries(space, 0).map(drop)),
            ),
            (
                100 * 48 * KIB,
                Box::new(move || session.borrow_mut().commits(space, 0).map(drop)),
            ),
            (
                256 * KIB,
                Box::new(|| session.borrow_mut().devices().map(drop)),
            ),
            (
                16 * KIB * KIB,
                Box::new(move || session.borrow_mut().key_wraps(space).map(drop)),
            ),
            (
                16 * KIB * KIB + 64 * KIB,
                Box::new(move || session.borrow_mut().read_envelopes(space, &[]).map(drop)),
            ),
            (
                4 * KIB,
                Box::new(move || {
                    session
                        .borrow_mut()
                        .enrollment_request(request_id)
                        .map(drop)
                }),
            ),
        ],
    );
}

#[test]
fn every_route_without_a_session_reads_up_to_its_own_limit() {
    let (server, size) = padding_server();
    let world = World::new();
    let client = &Client::new(server.origin.clone()).unwrap();
    let account_id = world.state().account_id;
    let genesis = world.state().entries[0].clone();
    let account = &NewAccount {
        invite: "i",
        email: "e",
        account_id: AccountId::new("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa".parse().unwrap()),
        genesis: &genesis,
        space_id: world.space,
        space_entries: &[],
        key_wraps: &[],
    };
    let request_id = RequestId::new(Uuid::from_u128(5));

    assert_limits(
        &size,
        vec![
            (
                96 * KIB,
                Box::new(move || client.enrollment_reply(request_id).map(drop)),
            ),
            (
                4 * KIB,
                Box::new(|| client.create_account(account).map(drop)),
            ),
            (
                4 * KIB,
                Box::new(|| {
                    client
                        .challenge(&ChallengeFor::Account(account_id))
                        .map(drop)
                }),
            ),
            (KIB * KIB, Box::new(|| client.check_invite("i", "e"))),
        ],
    );
}

#[test]
fn the_answer_of_a_login_is_read_up_to_its_own_limit() {
    for (size, expected) in [
        (4 * KIB, Ok(())),
        (
            4 * KIB + 1,
            Err(ApiError::Server(ServerFault::AnswerTooLarge)),
        ),
    ] {
        let server = TestServer::start(move |request| {
            let mut body = valid_answer(&request.path).into_bytes();
            if request.path == "/v1/sessions" {
                body.resize(size, b' ');
            }
            Reply::new(200, body)
        });
        let mut session = session_at(&server, &World::new());

        assert_eq!(session.sign_in(), expected, "{size}");
        let paths: Vec<_> = server.seen().into_iter().map(|seen| seen.path).collect();
        assert_eq!(paths, ["/v1/challenges", "/v1/sessions"], "{size}");
    }
}
