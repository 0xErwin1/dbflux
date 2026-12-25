use super::*;

#[test]
fn a_copy_without_a_space_a_revocation_names_does_not_open() {
    let (world, mut device) = pulled(0);
    let second = world.state().create_space(0x22);
    let cutoffs = world.state().cutoffs();
    world.state().revoke(2, cutoffs);
    device.0.pull(&mut device.1).unwrap();
    let mut copy = world.store.messages();
    copy.spaces.remove(&second);
    world.store.set(copy);

    let error = world.open(1).err().unwrap();

    assert!(
        matches!(&error, OpenError::Damaged(broken) if broken.chain == Chain::Space(second)),
        "{error:?}"
    );
}

fn open_with(world: &World, device: u8, anchor: Option<Anchor>) -> Replica<MemoryStore> {
    let (account_id, entry) = {
        let state = world.state();
        (state.account_id, state.device_entry(device))
    };

    Replica::open(account_id, entry, anchor, world.store.clone()).unwrap()
}

/// Opens the copy of `device` with `anchor` and pulls once.
fn first_pull(world: &World, device: u8, anchor: Option<Anchor>) -> Result<Pulled, PullError> {
    let mut session = world.session(device);

    open_with(world, device, anchor).pull(&mut session)
}

/// The server swaps in an account of its own with `device` in it, also revoked
/// with a wipe order, and the first pull must store nothing either way.
fn assert_invented_is_refused(
    world: &World,
    device: u8,
    anchor: impl Fn() -> Anchor,
    refused: impl Fn(&AnchorError) -> bool,
) {
    let entry = world.state().device_entry(device);

    for revoked in [false, true] {
        let mut session = world.session(device);
        let real = world.state().clone();
        let mut invented = State::invented_with(entry.clone());
        if revoked {
            let cutoffs = invented.cutoffs();
            invented.revoke_wiping(entry.device_id, cutoffs);
        }
        let mut replica = open_with(world, device, Some(anchor()));
        *world.state() = invented;

        let error = replica.pull(&mut session).unwrap_err();

        assert!(
            matches!(&error, PullError::Anchor(why) if refused(why)),
            "revoked {revoked}: {error:?}"
        );
        assert_eq!(world.store.appends(), 0);
        assert!(replica.identity().is_none());
        *world.state() = real;
    }
}

#[test]
fn an_empty_copy_without_an_anchor_asks_the_server_nothing() {
    let world = World::new();

    assert_eq!(first_pull(&world, 1, None), Err(PullError::NoAnchor));

    assert!(world.server.seen().is_empty());
    assert_eq!(world.store.appends(), 0);
}

#[test]
fn a_copy_that_holds_an_identity_chain_needs_no_anchor() {
    let (world, _) = pulled(1);
    world.commit(2, 1);

    assert_eq!(first_pull(&world, 1, None), Ok(Pulled::Synced));
}

#[test]
fn the_genesis_this_device_made_refuses_an_invented_account() {
    let world = World::new();
    let anchor = world.anchor(1);

    assert_invented_is_refused(
        &world,
        1,
        || anchor.clone(),
        |why| *why == AnchorError::Genesis,
    );

    assert_eq!(first_pull(&world, 1, Some(anchor)), Ok(Pulled::Synced));
}

#[test]
fn a_genesis_of_another_device_anchors_nothing() {
    let world = World::new();
    // What a client would pass had it read the entry from the server.
    let served = world.state().entries[0].clone();

    let result = first_pull(&world, 2, Some(Anchor::created(served)));

    assert_eq!(result, Err(AnchorError::Genesis.into()));
    assert_eq!(world.store.appends(), 0);
}

#[test]
fn the_enrollment_reply_refuses_an_invented_account() {
    let world = World::new();
    world.commit(1, 1);
    let reply = world.reply();

    assert_invented_is_refused(
        &world,
        2,
        || Anchor::joined(reply.clone()),
        |why| matches!(why, AnchorError::Reply(_)),
    );

    let anchor = Some(Anchor::joined(reply));
    assert_eq!(first_pull(&world, 2, anchor), Ok(Pulled::Synced));
}

#[test]
fn a_reply_of_another_account_is_refused() {
    let world = World::new();
    let mut reply = world.reply();
    reply.account_id = AccountId::new(uuid::Uuid::from_u128(4));

    let result = first_pull(&world, 2, Some(Anchor::joined(reply)));

    assert!(
        matches!(
            result,
            Err(PullError::Anchor(AnchorError::Reply(
                VerifyError::OtherAccount { .. }
            )))
        ),
        "{result:?}"
    );
    assert_eq!(world.store.appends(), 0);
}

#[test]
fn heads_of_the_reply_not_reached_yet_store_nothing_until_they_are() {
    let world = World::new();
    let old = world.state().clone();
    world.commit(1, 1);
    let reply = world.reply();
    let new = world.state().clone();
    *world.state() = old;

    let error = first_pull(&world, 2, Some(Anchor::joined(reply.clone()))).unwrap_err();

    assert!(
        matches!(
            error,
            PullError::Anchor(AnchorError::ReplyNotReached(
                VerifyError::JoinHeadNotReached { .. }
            ))
        ),
        "{error:?}"
    );
    assert!(error.to_string().contains("pull again"));
    assert_eq!(world.store.appends(), 0);

    *world.state() = new;
    let anchor = Some(Anchor::joined(reply));
    assert_eq!(first_pull(&world, 2, anchor), Ok(Pulled::Synced));
}

#[test]
fn the_phrase_refuses_an_invented_account() {
    let world = World::new();
    world.state().add_device_by_recovery(3);
    let phrase = world.state().recovery_keys();

    assert_invented_is_refused(
        &world,
        3,
        || Anchor::recovered(&phrase),
        |why| *why == AnchorError::Phrase,
    );

    let anchor = Some(Anchor::recovered(&phrase));
    assert_eq!(first_pull(&world, 3, anchor), Ok(Pulled::Synced));
}

#[test]
fn a_phrase_that_is_not_the_newest_is_refused() {
    let world = World::new();
    world.state().add_device_by_recovery(3);
    let old = world.state().recovery_keys();
    world.state().change_phrase();

    let result = first_pull(&world, 3, Some(Anchor::recovered(&old)));

    assert_eq!(result, Err(AnchorError::Phrase.into()));
    assert_eq!(world.store.appends(), 0);

    let newest = world.state().recovery_keys();
    let anchor = Some(Anchor::recovered(&newest));
    assert_eq!(first_pull(&world, 3, anchor), Ok(Pulled::Synced));
}

#[test]
fn a_device_revoked_before_its_first_pull_learns_it_only_through_its_anchor() {
    let world = World::new();
    world.state().add_device_by_recovery(3);
    let joined = world.anchor(2);
    let phrase = world.state().recovery_keys();
    for device in [2, 3] {
        let cutoffs = world.state().cutoffs();
        world.state().revoke(device, cutoffs);
    }

    // A reply does not stand for a device that was revoked since.
    let result = first_pull(&world, 2, Some(joined));
    assert!(
        matches!(
            result,
            Err(PullError::Anchor(AnchorError::Reply(
                VerifyError::JoinDeviceRevoked { .. }
            )))
        ),
        "{result:?}"
    );
    assert_eq!(world.store.appends(), 0);

    let anchor = Some(Anchor::recovered(&phrase));
    assert!(matches!(
        first_pull(&world, 3, anchor),
        Ok(Pulled::Revoked(_))
    ));
}
