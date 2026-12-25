use super::*;

/// More than a page of commits, then the phone is revoked at the last one.
fn revoked_past_a_page() -> (World, Device) {
    let (world, device) = pulled(1);
    for record in 1..130 {
        world.commit(2, record);
    }
    let cutoffs = world.state().cutoffs();
    world.state().revoke(2, cutoffs);

    (world, device)
}

#[test]
fn a_cutoff_on_a_later_page_is_reached_before_anything_is_judged() {
    let (world, mut device) = revoked_past_a_page();
    let before = world.server.count("GET", &commits_path(&world));

    assert_eq!(device.0.pull(&mut device.1), Ok(Pulled::Synced));

    assert_eq!(world.server.count("GET", &commits_path(&world)) - before, 2);
    assert_matches_server(&world, &world.open(1).unwrap());
}

#[test]
fn a_withheld_page_with_the_cutoff_applies_nothing() {
    let (world, mut device) = revoked_past_a_page();
    let space = world.space;
    rewrite(&world, &commits_path(&world), |request, body| {
        if request.after() > 1 {
            list(body, "commits").clear();
        }
    });

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Behind(Chain::Feed(space))
    });
}

fn revoked_writer(space: SpaceId) -> impl Fn(&PullError) -> bool {
    move |error| {
        matches!(error, PullError::Refused(broken)
            if broken.chain == Chain::Feed(space)
                && matches!(broken.cause, VerifyError::RevokedWriter { .. }))
    }
}

#[test]
fn a_commit_of_a_revoked_device_above_its_cutoff_applies_nothing() {
    // Unseen, and already applied before the revocation was seen.
    for applied in [false, true] {
        let (world, mut device) = pulled(1);
        let space = world.space;
        let cutoffs = world.state().cutoffs();
        world.commit(2, 5);
        if applied {
            device.0.pull(&mut device.1).unwrap();
        }
        world.state().revoke(2, cutoffs);

        assert_refused(&world, &mut device, revoked_writer(space));
    }
}

#[test]
fn a_cutoff_of_a_space_the_server_leaves_out_is_behind() {
    let (world, mut device) = pulled(0);
    let second = world.state().create_space(0x22);
    let cutoffs = world.state().cutoffs();
    world.state().revoke(2, cutoffs);
    world.state().spaces.remove(&second);

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Behind(Chain::Space(second))
    });
}

/// The phone has a copy; the laptop revokes it after more was written.
fn revoked_phone() -> (World, Device) {
    let world = World::new();
    world.commit(2, 1);
    let (mut replica, mut session) = (world.open(2).unwrap(), world.session(2));
    replica.pull(&mut session).unwrap();
    // Another revocation whose cutoff the phone's copy does not reach.
    world.state().add_device(3);
    world.commit(3, 2);
    let cutoffs = world.state().cutoffs();
    world.state().revoke(3, cutoffs);
    let cutoffs = world.state().cutoffs();
    world.state().revoke(2, cutoffs);

    (world, (replica, session))
}

#[test]
fn a_revoked_device_learns_it_from_the_chain_and_keeps_it() {
    let (world, (mut replica, mut session)) = revoked_phone();
    let space = world.space;

    let Ok(Pulled::Revoked(revocation)) = replica.pull(&mut session) else {
        panic!("not revoked");
    };

    assert_eq!(revocation.seq, world.state().identity.head().seq);
    assert_eq!(feed_seq(&replica, space), 1);
    let asked = world.server.seen().len();
    let mut again = world.open(2).unwrap();
    assert_eq!(again.revocation(), Some(&revocation));
    assert_eq!(
        again.pull(&mut session),
        Ok(Pulled::Revoked(revocation.clone()))
    );
    assert_eq!(world.server.seen().len(), asked);
    assert_eq!(feed_seq(&again, space), 1);
}

#[test]
fn a_revocation_in_the_identity_pages_stops_the_pull_of_a_device_given_heads() {
    let (world, (mut replica, mut session)) = revoked_phone();
    // The heads as an active device would get them.
    let heads = {
        let state = world.state();
        let spaces: Vec<_> = state
            .spaces
            .iter()
            .map(|(space_id, space)| {
                json!({
                    "space_id": space_id,
                    "space_head": space.chain.head(),
                    "feed_head": space.feed.head(),
                })
            })
            .collect();
        json!({"identity_head": state.identity.head(), "spaces": spaces})
    };
    world.tamper(move |_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::json(heads.clone()),
        _ => reply,
    });

    assert!(matches!(replica.pull(&mut session), Ok(Pulled::Revoked(_))));
}

#[test]
fn only_a_verified_revocation_says_that_a_device_is_revoked() {
    let world = World::new();
    let (mut replica, mut session) = world.laptop();
    replica.pull(&mut session).unwrap();
    let before = world.store.messages();

    // The server only says so.
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(403, "not_allowed"),
        _ => reply,
    });
    assert_eq!(
        replica.pull(&mut session),
        Err(ApiError::Refused(Refusal::NotAllowed).into())
    );

    // It refuses the login.
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(401, "session_required"),
        "/v1/sessions" => Reply::error(401, "login_failed"),
        _ => reply,
    });
    assert_eq!(
        replica.pull(&mut session),
        Err(ApiError::LoginFailed.into())
    );

    // It makes up a revocation that no device of the account signed.
    let forged = {
        let state = world.state();
        let op = IdentityOp::RevokeDevice {
            device_id: device_id(1),
            wipe: true,
            cutoffs: Vec::new(),
        };
        let mut entry = state.identity_entry(2, op);
        entry.created_at_ms = 1;
        entry
    };
    world.tamper(move |_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(403, "not_allowed"),
        "/v1/identity" if request.after() == 2 => Reply::json(json!({"entries": [forged]})),
        _ => reply,
    });
    let error = replica.pull(&mut session).unwrap_err();
    assert!(
        matches!(&error, PullError::Refused(broken) if broken.chain == Chain::Identity),
        "{error:?}"
    );

    assert_eq!(replica.revocation(), None);
    assert_eq!(world.store.messages(), before);
}

#[test]
fn a_server_that_never_runs_out_of_identity_pages_does_not_keep_a_revoked_check_going() {
    let world = World::new();
    let (mut replica, mut session) = world.laptop();
    replica.pull(&mut session).unwrap();
    world.tamper(|state, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(403, "not_allowed"),
        "/v1/identity" => Reply::json(json!({"entries": [state.entries[0]]})),
        _ => reply,
    });
    let asked = world.server.seen().len();

    assert_eq!(
        replica.pull(&mut session),
        Err(PullError::Contradiction(Chain::Identity))
    );
    assert!(world.server.seen().len() - asked <= 3);
}

#[test]
fn a_cutoff_on_a_later_page_of_the_space_chain_is_reached() {
    let (world, mut device) = pulled(1);
    let space = world.space;
    for key in 100..220 {
        world.state().introduce(space, key, KeyPurpose::Records);
    }
    let cutoffs = world.state().cutoffs();
    world.state().revoke(2, cutoffs);

    assert_eq!(device.0.pull(&mut device.1), Ok(Pulled::Synced));
    assert_matches_server(&world, &device.0);
}

#[test]
fn heads_that_stop_below_a_cutoff_apply_nothing() {
    for chain in ["space_head", "feed_head"] {
        let (world, mut device) = pulled(1);
        let space = world.space;
        // What the server says, and serves, ends before the phone's last writes.
        let old = world.state().clone();
        world.commit(2, 1);
        world.state().introduce(space, 0x53, KeyPurpose::Records);
        let cutoffs = world.state().cutoffs();
        let mut server = world.state().clone();
        server.revoke(2, cutoffs);
        let held = &old.spaces[&space];
        let head = json!(if chain == "space_head" {
            held.chain.head()
        } else {
            held.feed.head()
        });
        *world.state() = server;
        rewrite(&world, "/v1/heads", move |_, body| {
            body["spaces"][0][chain] = head.clone();
        });
        let expected = if chain == "space_head" {
            Chain::Space(space)
        } else {
            Chain::Feed(space)
        };

        assert_refused(&world, &mut device, |error| {
            matches!(error, PullError::Refused(broken)
                if broken.chain == expected
                    && matches!(broken.cause, VerifyError::CutoffNotReached { .. }))
        });
    }
}
