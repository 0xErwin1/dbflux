use super::*;

#[test]
fn a_pull_verifies_and_stores_everything() {
    let (world, (mut replica, mut session)) = pulled(3);

    assert_matches_server(&world, &replica);
    let stored = world.store.messages();
    assert_eq!(stored.identity, world.state().entries);
    assert_eq!(stored.spaces[&world.space].commits.len(), 3);
    assert_eq!(world.store.appends(), 1);

    assert_eq!(replica.pull(&mut session), Ok(Pulled::Synced));
    assert_eq!(world.store.appends(), 1);
}

#[test]
fn a_restart_between_any_two_pulls_keeps_the_same_copy() {
    let world = World::new();
    let space = world.space;
    let changes: [&dyn Fn(); 6] = [
        &|| {},
        &|| world.commit(1, 1),
        &|| world.commit(2, 1),
        &|| {
            let cutoffs = world.state().cutoffs();
            world.state().revoke(2, cutoffs);
        },
        &|| {
            world.state().introduce(space, 0x53, KeyPurpose::Records);
            world.commit(1, 1);
        },
        &|| {
            world.state().create_space(0x22);
        },
    ];

    for change in changes {
        change();
        let (mut replica, mut session) = world.laptop();
        assert_eq!(replica.pull(&mut session), Ok(Pulled::Synced));
        assert_matches_server(&world, &replica);
        assert_matches_server(&world, &world.open(1).unwrap());
    }
}

#[test]
fn a_server_restored_to_an_older_state_is_behind() {
    let (world, mut device) = pulled(1);
    let old = world.state().clone();
    world.commit(2, 1);
    device.0.pull(&mut device.1).unwrap();
    let space = world.space;

    *world.state() = old;

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Behind(Chain::Feed(space))
    });
}

#[test]
fn a_restored_server_that_wrote_something_else_contradicts_itself() {
    for extra in [0, 1] {
        let (world, mut device) = pulled(1);
        let old = world.state().clone();
        world.commit(2, 1);
        device.0.pull(&mut device.1).unwrap();
        let space = world.space;

        *world.state() = old;
        world.commit(1, 2);
        for record in 0..extra {
            world.commit(1, 10 + record);
        }

        assert_refused(&world, &mut device, |error| {
            *error == PullError::Contradiction(Chain::Feed(space))
        });
    }
}

#[test]
fn a_fork_of_the_identity_or_a_space_chain_is_a_contradiction() {
    let (world, mut device) = pulled(0);
    let old = world.state().clone();
    let space = world.space;
    world.state().add_device(3);
    world.state().introduce(space, 0x53, KeyPurpose::Records);
    device.0.pull(&mut device.1).unwrap();
    let new = world.state().clone();

    let mut forked = old.clone();
    forked.add_device(4);
    forked.introduce(space, 0x53, KeyPurpose::Records);
    forked.introduce(space, 0x54, KeyPurpose::Records);
    forked.add_device(5);
    *world.state() = forked;
    assert_refused(&world, &mut device, |error| {
        *error == PullError::Contradiction(Chain::Identity)
    });

    let mut forked = new.clone();
    forked.spaces = old.spaces.clone();
    forked.introduce(space, 0x54, KeyPurpose::Records);
    forked.introduce(space, 0x55, KeyPurpose::Records);
    *world.state() = forked;
    assert_refused(&world, &mut device, |error| {
        *error == PullError::Contradiction(Chain::Space(space))
    });
}

#[test]
fn heads_behind_at_another_hash_are_a_contradiction() {
    let (world, mut device) = pulled(2);
    let space = world.space;
    rewrite(&world, "/v1/heads", |_, body| {
        body["spaces"][0]["feed_head"]["seq"] = json!(1);
    });

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Contradiction(Chain::Feed(space))
    });
}

#[test]
fn a_space_the_server_leaves_out_is_behind_and_a_new_one_is_synced() {
    let (world, mut device) = pulled(1);
    let space = world.space;
    let second = world.state().create_space(0x22);
    device.0.pull(&mut device.1).unwrap();
    assert_matches_server(&world, &device.0);

    world.state().spaces.remove(&second);
    assert_refused(&world, &mut device, |error| {
        *error == PullError::Behind(Chain::Space(second))
    });

    world.state().spaces.clear();
    assert_refused(&world, &mut device, |error| {
        *error == PullError::Behind(Chain::Space(space))
    });
}

#[test]
fn a_pull_stops_at_the_heads_while_others_write() {
    let (world, (mut replica, mut session)) = pulled(1);
    world.commit(2, 1);
    let space = world.space;
    // Someone writes between the heads and every page.
    world.tamper(move |state, request, reply| {
        if request.path == "/v1/heads" {
            state.commit(space, 2, 2);
        }
        reply
    });

    assert_eq!(replica.pull(&mut session), Ok(Pulled::Synced));
    assert_eq!(feed_seq(&replica, space), 2);
    assert_eq!(replica.pull(&mut session), Ok(Pulled::Synced));
    assert_eq!(feed_seq(&replica, space), 3);
}

#[test]
fn heads_that_the_messages_do_not_reach_are_a_contradiction() {
    let (world, mut device) = pulled(1);
    let space = world.space;
    world.commit(2, 1);
    rewrite(&world, "/v1/heads", |_, body| {
        body["spaces"][0]["feed_head"]["hash"] = json!(dbflux_sync_protocol::Hash::new([9; 32]));
    });

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Contradiction(Chain::Feed(space))
    });
}

#[test]
fn a_damaged_copy_does_not_open() {
    let (world, _) = pulled(2);
    let good = world.store.messages();
    let space = world.space;
    let damages: [Damage<'_>; 4] = [
        (&|copy| drop(copy.identity.remove(0)), Chain::Identity),
        (
            &|copy| copy.spaces.get_mut(&space).unwrap().entries[1].created_at_ms = 1,
            Chain::Space(space),
        ),
        (
            &|copy| drop(copy.spaces.get_mut(&space).unwrap().commits.remove(0)),
            Chain::Feed(space),
        ),
        (
            &|copy| copy.spaces.get_mut(&space).unwrap().commits[1].created_at_ms = 1,
            Chain::Feed(space),
        ),
    ];

    for (damage, chain) in damages {
        let mut copy = good.clone();
        damage(&mut copy);
        world.store.set(copy);

        let error = world.open(1).err().unwrap();
        assert!(
            matches!(&error, OpenError::Damaged(broken) if broken.chain == chain),
            "{error:?}"
        );
    }
}

#[test]
fn a_pull_with_nothing_new_still_notices_that_the_store_moved_on() {
    let (world, (mut stale, mut session)) = pulled(1);
    let old = world.state().clone();
    world.commit(2, 1);
    world.open(1).unwrap().pull(&mut session).unwrap();
    *world.state() = old;

    assert_eq!(
        stale.pull(&mut world.session(1)),
        Err(PullError::Store(StoreError::Changed))
    );
}

#[test]
fn a_pull_that_answers_revoked_compares_the_store_too() {
    let (world, (mut stale, mut session)) = pulled(1);
    let cutoffs = world.state().cutoffs();
    let old = world.state().clone();
    world.state().revoke(1, cutoffs);
    let mut other = world.open(1).unwrap();
    let mut laptop = world.session(1);
    assert!(matches!(other.pull(&mut laptop), Ok(Pulled::Revoked(_))));

    // The store holds a revocation the stale replica has not seen, and the
    // server hides it.
    let revoked = world.state().clone();
    *world.state() = old;
    assert_eq!(
        stale.pull(&mut world.session(1)),
        Err(PullError::Store(StoreError::Changed))
    );

    // A replica that knows it is revoked, and a store that no longer is what it
    // read.
    *world.state() = revoked;
    world.store.set(Messages::default());
    assert_eq!(
        other.pull(&mut session),
        Err(PullError::Store(StoreError::Changed))
    );
}
