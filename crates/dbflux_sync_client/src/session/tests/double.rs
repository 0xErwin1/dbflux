use super::*;

/// The double follows the API, so that the client is tried against it.
#[test]
fn a_recovery_session_reads_the_chains_and_no_records() {
    let world = World::new();
    let (account_id, keys) = {
        let state = world.state();
        (state.account_id, state.recovery_keys())
    };
    let client = Client::new(world.server.origin.clone()).unwrap();
    let mut session = Session::new(client, account_id, SignerKeys::Recovery(keys));

    assert_eq!(session.heads().unwrap().spaces.len(), 1);
    assert_eq!(session.space_entries(world.space, 0).unwrap().len(), 3);
    assert_eq!(
        session.commits(world.space, 0),
        Err(ApiError::Refused(Refusal::NotAllowed))
    );
}

#[test]
fn an_unknown_space_is_not_found() {
    let world = World::new();
    let mut session = world.session(1);
    let unknown = SpaceId::new(Uuid::from_u128(3));
    let not_found = Err(ApiError::Refused(Refusal::NotFound));

    assert_eq!(session.space_entries(unknown, 0).map(drop), not_found);
    assert_eq!(session.commits(unknown, 0).map(drop), not_found);
}

#[test]
fn a_challenge_works_once() {
    let world = World::new();
    let client = Client::new(world.server.origin.clone()).unwrap();
    let (account_id, keys) = {
        let state = world.state();
        (state.account_id, state.keys(1))
    };
    let challenged = client
        .challenge(&ChallengeFor::Account(account_id))
        .unwrap();
    let unsigned = UnsignedLogin {
        account_id,
        signer: Signer::Device {
            device_id: device_id(1),
        },
        challenge: challenged.challenge,
    };
    let signature = keys.sign(&unsigned.signature_input(client.origin()).unwrap());
    let login = unsigned.with_signature(signature);

    client.log_in(&login).unwrap();

    assert_eq!(client.log_in(&login).map(drop), Err(ApiError::LoginFailed));
}

#[test]
fn a_revocation_ends_the_sessions_of_the_device() {
    let world = World::new();
    let mut session = world.session(2);
    session.heads().unwrap();
    let cutoffs = world.state().cutoffs();
    world.state().revoke(2, cutoffs);

    assert_eq!(session.identity_entries(0).unwrap().len(), 3);
    assert_eq!(session.heads(), Err(ApiError::Refused(Refusal::NotAllowed)));
    assert_eq!(world.server.count("POST", "/v1/sessions"), 2);
}

#[test]
fn a_held_write_waits_and_a_moved_head_is_pulled_first() {
    let world = World::new();
    let push = world.state().next_push(world.space, 2, 1);
    world.state().held.insert(device_id(2));
    let mut session = world.session(2);

    assert_eq!(
        session.push(world.space, &push),
        Err(ApiError::Wait {
            retry_after: Some(Duration::from_secs(30)),
            status: 429
        })
    );
    assert_eq!(session.commits(world.space, 0).unwrap().len(), 0);

    world.state().held.clear();
    session.push(world.space, &push).unwrap();
    assert!(matches!(
        session.push(world.space, &push),
        Err(ApiError::PullFirst {
            moved: Moved::Appended,
            head
        }) if head.seq == 1
    ));
}

#[test]
fn an_account_takes_32_devices_and_recovery_one_more_per_session() {
    let world = World::new();
    for device in 3..=32 {
        world.state().add_device(device);
    }
    let add = |signer, device: u8| world.state().addition(signer, device);
    let append = |session: &mut Session, entry: &IdentityEntry| {
        session.append_identity(&IdentityAppend {
            entry,
            key_wraps: &[],
            abandoned_keys: &[],
        })
    };
    let full = Err(ApiError::Refused(Refusal::AccountFull));

    assert_eq!(append(&mut world.session(1), &add(Some(1), 33)), full);

    let (account_id, keys) = {
        let state = world.state();
        (state.account_id, state.recovery_keys())
    };
    let client = Client::new(world.server.origin.clone()).unwrap();
    let mut recovery = Session::new(client, account_id, SignerKeys::Recovery(keys));
    append(&mut recovery, &add(None, 33)).unwrap();
    assert_eq!(
        append(&mut recovery, &add(None, 34)),
        Err(ApiError::Refused(Refusal::NotAllowed))
    );
}
