use super::*;

#[test]
fn a_page_out_of_order_or_repeated_applies_nothing() {
    for change in [
        (|commits: &mut Vec<Value>| commits.swap(0, 1)) as fn(&mut Vec<Value>),
        |commits| commits.insert(0, commits[0].clone()),
        |commits| drop(commits.remove(0)),
    ] {
        let (world, mut device) = pulled(1);
        let space = world.space;
        world.commit(2, 1);
        world.commit(2, 2);
        rewrite(&world, &commits_path(&world), move |_, body| {
            change(list(body, "commits"));
        });

        assert_refused(&world, &mut device, |error| {
            *error == PullError::Contradiction(Chain::Feed(space))
        });
    }
}

#[test]
fn a_page_over_its_size_is_a_fault() {
    let (world, mut device) = pulled(0);
    world.commit(2, 1);
    rewrite(&world, &commits_path(&world), |_, body| {
        let commits = list(body, "commits");
        *commits = vec![commits[0].clone(); 101];
    });

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Api(ApiError::Server(ServerFault::Unexpected))
    });
}

#[test]
fn heads_beyond_what_a_server_holds_are_not_followed() {
    let fault =
        |error: &PullError| *error == PullError::Api(ApiError::Server(ServerFault::Unexpected));

    // At each limit the claim is followed, and the pages do not bear it out.
    for (field, limit) in [
        ("identity_head", 2_000),
        ("space_head", 1_000),
        ("feed_head", 100_000),
    ] {
        for (seq, followed) in [(limit, true), (limit + 1, false)] {
            let (world, mut device) = pulled(1);
            rewrite(&world, "/v1/heads", move |_, body| {
                if field == "identity_head" {
                    body[field]["seq"] = json!(seq);
                } else {
                    body["spaces"][0][field]["seq"] = json!(seq);
                }
            });

            let error = device.0.pull(&mut device.1).unwrap_err();

            assert_eq!(!fault(&error), followed, "{field} {seq}: {error:?}");
        }
    }
}

#[test]
fn at_most_256_spaces_are_followed() {
    for (spaces, followed) in [(256_u128, true), (257, false)] {
        let (world, mut device) = pulled(1);
        rewrite(&world, "/v1/heads", move |_, body| {
            let listed = list(body, "spaces");
            for number in 1..spaces {
                let mut extra = listed[0].clone();
                extra["space_id"] = json!(SpaceId::new(uuid::Uuid::from_u128(number)));
                listed.push(extra);
            }
        });

        let error = device.0.pull(&mut device.1).unwrap_err();

        let fault = error == PullError::Api(ApiError::Server(ServerFault::Unexpected));
        assert_eq!(!fault, followed, "{spaces}: {error:?}");
    }
}

#[test]
fn a_space_listed_twice_is_a_fault() {
    let (world, mut device) = pulled(1);
    rewrite(&world, "/v1/heads", |_, body| {
        let spaces = list(body, "spaces");
        spaces.push(spaces[0].clone());
    });

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Api(ApiError::Server(ServerFault::Unexpected))
    });
}

#[test]
fn a_bad_signature_applies_nothing_of_any_chain() {
    let (world, mut device) = pulled(1);
    let space = world.space;
    world.state().add_device(3);
    world.commit(2, 1);
    rewrite(&world, &commits_path(&world), |_, body| {
        if let Some(commit) = list(body, "commits").first_mut() {
            commit["created_at_ms"] = json!(1);
        }
    });

    assert_refused(
        &world,
        &mut device,
        |error| matches!(error, PullError::Refused(broken) if broken.chain == Chain::Feed(space)),
    );
}

#[test]
fn a_failure_of_the_network_in_between_applies_nothing() {
    let (world, mut device) = pulled(1);
    world.state().add_device(3);
    world.commit(2, 1);
    let path = commits_path(&world);
    world.tamper(move |_, request, reply| {
        if request.path == path {
            Reply::error(503, "busy")
        } else {
            reply
        }
    });

    assert_refused(&world, &mut device, |error| {
        matches!(error, PullError::Api(ApiError::Wait { .. }))
    });
}

#[test]
fn a_store_that_fails_leaves_the_copy_as_it_was() {
    let (world, mut device) = pulled(1);
    world.commit(2, 1);
    world.store.fail_appends(true);
    let space = world.space;

    assert_refused(&world, &mut device, |error| {
        matches!(error, PullError::Store(StoreError::Failed(_)))
    });
    assert_eq!(feed_seq(&device.0, space), 1);

    world.store.fail_appends(false);
    assert_eq!(device.0.pull(&mut device.1), Ok(Pulled::Synced));
    assert_eq!(feed_seq(&device.0, space), 2);
}

#[test]
fn two_pulls_that_race_on_one_store_append_once() {
    let (world, (mut first, mut session)) = pulled(1);
    let mut second = world.open(1).unwrap();
    let space = world.space;
    world.commit(2, 1);

    assert_eq!(first.pull(&mut session), Ok(Pulled::Synced));
    assert_eq!(
        second.pull(&mut session),
        Err(PullError::Store(StoreError::Changed))
    );

    assert_eq!(world.store.messages().spaces[&space].commits.len(), 2);
    assert_matches_server(&world, &world.open(1).unwrap());
}

#[test]
fn a_chain_without_this_device_as_it_is_refused() {
    let world = World::new();
    let account_id = world.state().account_id;
    let mut entry = world.state().device_entry(1);
    entry.kem_public = dbflux_sync_protocol::PublicKey::new([1; 32]);
    let anchor = Some(world.anchor(1));
    let mut replica = Replica::open(account_id, entry, anchor, world.store.clone()).unwrap();

    let error = replica.pull(&mut world.session(1)).unwrap_err();

    assert!(
        matches!(&error, PullError::Refused(broken)
            if matches!(broken.cause, VerifyError::JoinDeviceMismatch { .. })),
        "{error:?}"
    );
    assert_eq!(world.store.appends(), 0);
}
