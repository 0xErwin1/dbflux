#![allow(clippy::unwrap_used)]

use dbflux_sync_protocol::{Hash, IdentityEntry, SpaceCutoff, SpaceId};

use crate::{
    error::{Error, Subject},
    test_support::{
        By, LAPTOP, NEW_KEY, PHONE, TABLET, World, account, add, cutoff, empty_space,
        foreign_space, held, introduce, next_entry, revoke, space_id, uuid,
    },
};

/// The laptop creates the space and writes commit 1; the phone writes a space
/// entry (seq 4) and commit 2.
fn world() -> World {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    world.space_op(
        PHONE,
        introduce(NEW_KEY, dbflux_sync_protocol::KeyPurpose::Records),
    );
    world.commit(PHONE, 2, 1);
    world
}

fn revocation(world: &World, cutoffs: Vec<SpaceCutoff>) -> IdentityEntry {
    next_entry(
        &world.identity,
        By::Device(LAPTOP),
        revoke(PHONE, false, cutoffs),
    )
}

fn check(world: &World, cutoffs: Vec<SpaceCutoff>) -> Result<(), Error> {
    world
        .identity
        .check_server_entry(&revocation(world, cutoffs), &held(world))
}

#[test]
fn a_revocation_at_or_above_what_the_device_wrote_is_accepted() {
    let world = world();
    assert_eq!(check(&world, vec![world.cutoff()]), Ok(()));

    // Writes of other devices do not get in the way.
    let mut later = world.clone();
    let below = later.cutoff();
    later.commit(LAPTOP, 3, 1);
    assert_eq!(check(&later, vec![below]), Ok(()));
}

#[test]
fn a_space_the_device_wrote_to_is_not_left_out() {
    let world = world();

    assert_eq!(
        check(&world, Vec::new()),
        Err(Error::RevocationLeavesOutSpace {
            seq: 3,
            space_id: space_id(),
        })
    );

    // A device that wrote nothing needs no cutoff.
    let mut quiet = World::new();
    quiet.commit(LAPTOP, 1, 1);
    assert_eq!(check(&quiet, Vec::new()), Ok(()));
}

#[test]
fn a_space_or_a_feed_alone_counts_as_written() {
    let mut entry_only = World::new();
    entry_only.space_op(
        PHONE,
        introduce(NEW_KEY, dbflux_sync_protocol::KeyPurpose::Records),
    );
    let mut commit_only = World::new();
    commit_only.commit(PHONE, 1, 1);

    for world in [entry_only, commit_only] {
        assert_eq!(
            check(&world, Vec::new()),
            Err(Error::RevocationLeavesOutSpace {
                seq: 3,
                space_id: space_id(),
            })
        );
    }
}

#[test]
fn an_unreachable_or_forked_cutoff_is_rejected() {
    let world = world();
    let not_held = |subject, cutoff_seq| Error::CutoffNotHeld {
        seq: 3,
        space_id: space_id(),
        subject,
        cutoff_seq,
    };
    let with = |edit: fn(&mut SpaceCutoff)| {
        let mut cutoff = world.cutoff();
        edit(&mut cutoff);
        check(&world, vec![cutoff])
    };

    assert_eq!(
        with(|cutoff| cutoff.last_space_seq = 100),
        Err(not_held(Subject::SpaceEntry, 100))
    );
    assert_eq!(
        with(|cutoff| cutoff.last_space_head = Hash::new([9; 32])),
        Err(not_held(Subject::SpaceEntry, 4))
    );
    assert_eq!(
        with(|cutoff| cutoff.last_feed_seq = 100),
        Err(not_held(Subject::Commit, 100))
    );
    assert_eq!(
        with(|cutoff| cutoff.last_feed_head = Hash::new([9; 32])),
        Err(not_held(Subject::Commit, 2))
    );

    // A cutoff of a space the server does not have.
    let unknown = SpaceId::new(uuid(0x12));
    let mut other = world.cutoff();
    other.space_id = unknown;
    assert_eq!(
        check(&world, vec![world.cutoff(), other]),
        Err(Error::CutoffNotHeld {
            seq: 3,
            space_id: unknown,
            subject: Subject::SpaceEntry,
            cutoff_seq: 4,
        })
    );
}

#[test]
fn a_cutoff_below_a_write_of_the_device_is_rejected() {
    let mut world = World::new();
    let start = (world.space.head(), world.feed.head());
    world.space_op(
        PHONE,
        introduce(NEW_KEY, dbflux_sync_protocol::KeyPurpose::Records),
    );
    world.commit(PHONE, 1, 1);
    let above = |subject, written_seq| Error::WritesAboveCutoff {
        seq: 3,
        space_id: space_id(),
        subject,
        written_seq,
    };

    assert_eq!(
        check(&world, vec![cutoff(start.0, world.feed.head())]),
        Err(above(Subject::SpaceEntry, 4))
    );
    assert_eq!(
        check(&world, vec![cutoff(world.space.head(), start.1)]),
        Err(above(Subject::Commit, 1))
    );
}

#[test]
fn every_entry_is_checked_as_a_client_would() {
    let world = world();
    let honest = next_entry(&world.identity, By::Device(LAPTOP), add(TABLET));
    assert_eq!(
        world.identity.check_server_entry(&honest, &held(&world)),
        Ok(())
    );

    let forged = next_entry(
        &world.identity,
        By::Forged(LAPTOP),
        revoke(PHONE, true, vec![world.cutoff()]),
    );
    assert_eq!(
        world.identity.check_server_entry(&forged, &held(&world)),
        Err(Error::BadSignature {
            subject: Subject::IdentityEntry,
            seq: 3,
        })
    );
    assert_eq!(world.identity.head().seq, 2);
}

#[test]
fn chains_that_do_not_belong_together_are_refused() {
    let world = world();
    let other_space = SpaceId::new(uuid(0x12));
    let (_, other_feed) = empty_space(other_space, &world.identity, LAPTOP);
    let (other_account, their_space, their_feed) = foreign_space();
    let entry = revocation(&world, vec![world.cutoff()]);
    let check = |space, feed| {
        world
            .identity
            .check_server_entry(&entry, &[(&world.space, &world.feed), (space, feed)])
    };

    assert_eq!(
        check(&world.space, &other_feed),
        Err(Error::OtherSpace {
            expected: space_id(),
            found: other_space,
        })
    );
    assert_eq!(
        check(&world.space, &their_feed),
        Err(Error::OtherAccount {
            expected: account(),
            found: other_account,
        })
    );
    assert_eq!(
        check(&their_space, &their_feed),
        Err(Error::OtherAccount {
            expected: account(),
            found: other_account,
        })
    );
}
