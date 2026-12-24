//! Honest histories, replayed by a client that starts from nothing.

use dbflux_sync_protocol::KeyPurpose;

use super::current_envelopes;
use crate::{
    Feed, IdentityChain, Reader, SpaceChain,
    test_support::{
        By, LAPTOP, NEW_KEY, PHONE, RECORDS_KEY, RECOVERY_SEED, TABLET, World, account, add,
        append, envelope, genesis_entry, introduce, key_wrap, record_id, recovery_kem, retire,
        revoke, space_id,
    },
    verify_key_wrap,
};

/// A joining client: the commits in one batch, then the current envelopes. It
/// ends where the client that followed along is.
fn join(world: &World) {
    let space = SpaceChain::open(space_id(), &world.entries, &world.identity).unwrap();
    let mut feed = Feed::new(&space);
    feed.apply(&world.commits(), &space, &world.identity)
        .unwrap();

    for envelope in current_envelopes(world) {
        assert_eq!(
            feed.verify_envelope(&envelope, &space, &world.identity),
            Ok(())
        );
    }

    assert_eq!(feed.head(), world.feed.head());
    assert_eq!(feed.applied(), world.feed.applied());

    for envelope in current_envelopes(world) {
        let record_id = envelope.record_id;
        assert_eq!(feed.record(&record_id), world.feed.record(&record_id));
    }

    assert_eq!(feed.check_cutoffs(&world.identity), Ok(()));
}

#[test]
fn several_devices_write_one_feed() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    world.commit(PHONE, 1, 2);
    append(&mut world.identity, By::Device(PHONE), add(TABLET));
    world.commit(TABLET, 1, 3);
    world.commit(LAPTOP, 2, 1);

    assert_eq!(world.feed.head().seq, 4);
    assert_eq!(world.feed.record(&record_id(1)).unwrap().version, 3);
    join(&world);
}

#[test]
fn a_revocation_then_a_rotation_and_new_commits() {
    let mut world = World::new();
    world.commit(PHONE, 1, 1);
    world.revoke_phone();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    let rewrite = world.next(LAPTOP, vec![envelope(LAPTOP, 1, 2, NEW_KEY)]);
    world.apply(rewrite);
    world.space_op(LAPTOP, retire(RECORDS_KEY));
    let write = world.next(LAPTOP, vec![envelope(LAPTOP, 2, 1, NEW_KEY)]);
    world.apply(write);

    join(&world);
}

#[test]
fn joining_a_feed_with_a_cutoff_in_the_middle() {
    let mut world = World::new();
    world.commit(PHONE, 1, 1);
    world.commit(PHONE, 1, 2);
    world.revoke_phone();
    world.rotate();
    world.commit(LAPTOP, 1, 3);
    world.commit(LAPTOP, 2, 1);

    join(&world);
}

#[test]
fn a_device_joins_by_recovery() {
    let identity = IdentityChain::genesis(account(), &genesis_entry(account(), LAPTOP)).unwrap();
    let mut world = World::new();
    world.identity = identity;
    world.entries = crate::test_support::new_space_entries(&world.identity, LAPTOP);
    world.space = SpaceChain::open(space_id(), &world.entries, &world.identity).unwrap();
    world.feed = Feed::new(&world.space);
    world.commit(LAPTOP, 1, 1);

    append(
        &mut world.identity,
        By::Recovery(RECOVERY_SEED),
        add(TABLET),
    );
    let recovery_wrap = key_wrap(
        world.author(LAPTOP),
        LAPTOP,
        dbflux_sync_protocol::KeyRecipient::Recovery {
            account_id: account(),
            recovery_kem_public: recovery_kem(RECOVERY_SEED),
        },
        RECORDS_KEY,
        KeyPurpose::Records,
        world.space.head(),
    );
    verify_key_wrap(
        &recovery_wrap,
        &world.space,
        &world.identity,
        Reader::Recovery,
    )
    .unwrap();
    world.commit(TABLET, 1, 2);

    let cutoffs = vec![world.cutoff()];
    append(
        &mut world.identity,
        By::Device(TABLET),
        revoke(LAPTOP, true, cutoffs),
    );
    world.space_op(TABLET, introduce(NEW_KEY, KeyPurpose::Records));
    world.commit(TABLET, 2, 1);

    join(&world);
    assert!(
        !world
            .identity
            .is_active_at(&PHONE.id(), world.identity.head().seq)
    );
}
