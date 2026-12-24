#![allow(clippy::unwrap_used)]

use dbflux_sync_protocol::{
    AccountId, DeviceEntry, EnrollmentReply, Error as ProtocolError, Hash, Head, PublicKey,
    SpaceHeads, SpaceId,
};

use super::verify_join;
use crate::{
    error::{Error, Subject},
    test_support::{
        By, LAPTOP, PHONE, TABLET, World, account, add, append, empty_space, foreign_space, held,
        revoke, space_id, uuid,
    },
};

/// The laptop wrote a commit and then added the tablet.
fn world() -> World {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    append(&mut world.identity, By::Device(LAPTOP), add(TABLET));
    world
}

fn reply(world: &World) -> EnrollmentReply {
    EnrollmentReply {
        account_id: account(),
        identity_head: world.identity.head(),
        spaces: vec![SpaceHeads {
            space_id: space_id(),
            space_head: world.space.head(),
            feed_head: world.feed.head(),
        }],
    }
}

fn check(world: &World, reply: &EnrollmentReply, device: &DeviceEntry) -> Result<(), Error> {
    verify_join(reply, device, &world.identity, &held(world))
}

fn edited(world: &World, edit: impl FnOnce(&mut EnrollmentReply)) -> Result<(), Error> {
    let mut reply = reply(world);
    edit(&mut reply);
    check(world, &reply, &TABLET.entry())
}

#[test]
fn a_reply_that_matches_the_chains_is_accepted_also_when_they_moved_on() {
    let mut world = world();
    let told = reply(&world);
    assert_eq!(check(&world, &told, &TABLET.entry()), Ok(()));

    world.commit(LAPTOP, 1, 2);
    assert_eq!(check(&world, &told, &TABLET.entry()), Ok(()));
}

#[test]
fn the_chain_adds_the_device_with_exactly_the_generated_keys() {
    let world = world();
    let told = reply(&world);
    let mismatch = |device: DeviceEntry| {
        Err(Error::JoinDeviceMismatch {
            device_id: device.device_id,
        })
    };

    for device in [
        DeviceEntry {
            sign_public: PublicKey::new([9; 32]),
            ..TABLET.entry()
        },
        DeviceEntry {
            kem_public: PublicKey::new([9; 32]),
            ..TABLET.entry()
        },
        crate::test_support::Dev(4).entry(),
    ] {
        assert_eq!(check(&world, &told, &device), mismatch(device.clone()));
    }

    // A head from before the entry that adds it.
    let before = Head {
        seq: 2,
        hash: world.identity.hash_at(2).unwrap(),
    };
    assert_eq!(
        edited(&world, |reply| reply.identity_head = before),
        mismatch(TABLET.entry())
    );
}

#[test]
fn chains_behind_the_reply_are_told_apart_from_other_chains() {
    let world = world();
    let forged = Hash::new([9; 32]);

    for (subject, head) in [
        (Subject::IdentityEntry, world.identity.head().seq),
        (Subject::SpaceEntry, world.space.head().seq),
        (Subject::Commit, world.feed.head().seq),
    ] {
        let named = head + 1;
        let target = |reply: &mut EnrollmentReply, value: Head| match subject {
            Subject::IdentityEntry => reply.identity_head = value,
            Subject::SpaceEntry => reply.spaces[0].space_head = value,
            _ => reply.spaces[0].feed_head = value,
        };

        assert_eq!(
            edited(&world, |reply| target(
                reply,
                Head {
                    seq: named,
                    hash: forged
                }
            )),
            Err(Error::JoinHeadNotReached {
                subject,
                named,
                head
            })
        );
        assert_eq!(
            edited(&world, |reply| target(
                reply,
                Head {
                    seq: head,
                    hash: forged
                }
            )),
            Err(Error::JoinHeadMismatch { subject, seq: head })
        );
    }
}

#[test]
fn a_reply_for_another_account_or_space_or_with_a_bad_shape_is_rejected() {
    let world = world();
    let other = AccountId::new(uuid(0xbb));
    let unknown = SpaceId::new(uuid(0x12));

    assert_eq!(
        edited(&world, |reply| reply.account_id = other),
        Err(Error::OtherAccount {
            expected: other,
            found: account(),
        })
    );
    assert_eq!(
        edited(&world, |reply| reply.spaces[0].space_id = unknown),
        Err(Error::JoinSpaceMissing { space_id: unknown })
    );
    assert_eq!(
        edited(&world, |reply| reply.identity_head.seq = 0),
        Err(Error::MalformedReply {
            source: ProtocolError::HeadSeqZero {
                field: "identity_head"
            }
        })
    );
    assert_eq!(
        world.identity.device_entry(&PHONE.id()).unwrap(),
        &PHONE.entry()
    );
    assert_eq!(
        world.identity.device_entry(&LAPTOP.id()).unwrap(),
        &LAPTOP.entry()
    );
}

/// The chains a caller passes are checked against the reply's account and space,
/// also when the reply names no space at all.
#[test]
fn chains_of_another_account_or_space_are_refused() {
    let world = world();
    let other_space = SpaceId::new(uuid(0x12));
    let (_, other_feed) = empty_space(other_space, &world.identity, LAPTOP);
    let (other_account, their_space, their_feed) = foreign_space();
    let told = reply(&world);
    let check = |reply: &EnrollmentReply, space, feed| {
        verify_join(reply, &TABLET.entry(), &world.identity, &[(space, feed)])
    };

    let mut empty = told.clone();
    empty.account_id = other_account;
    empty.spaces.clear();
    assert_eq!(
        check(&empty, &world.space, &world.feed),
        Err(Error::OtherAccount {
            expected: other_account,
            found: account(),
        })
    );
    assert_eq!(
        check(&told, &their_space, &their_feed),
        Err(Error::OtherAccount {
            expected: account(),
            found: other_account,
        })
    );
    // Under the same space id, and both feeds are empty where the reply says so.
    let mut at_empty_feed = told.clone();
    at_empty_feed.spaces[0].feed_head = Head {
        seq: 0,
        hash: Hash::ZERO,
    };
    assert_eq!(
        check(&at_empty_feed, &world.space, &their_feed),
        Err(Error::OtherAccount {
            expected: account(),
            found: other_account,
        })
    );
    assert_eq!(
        check(&told, &world.space, &other_feed),
        Err(Error::OtherSpace {
            expected: space_id(),
            found: other_space,
        })
    );
}

#[test]
fn a_device_revoked_after_the_reply_does_not_join() {
    let mut world = world();
    let told = reply(&world);
    let cutoff = world.cutoff();
    append(
        &mut world.identity,
        By::Device(LAPTOP),
        revoke(TABLET, false, vec![cutoff]),
    );

    assert_eq!(
        check(&world, &told, &TABLET.entry()),
        Err(Error::JoinDeviceRevoked {
            device_id: TABLET.id()
        })
    );
}
