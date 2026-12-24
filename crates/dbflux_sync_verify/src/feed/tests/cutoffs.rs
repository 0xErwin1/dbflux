//! Check 4 for revoked devices and check 6.

use dbflux_sync_protocol::{Hash, Head, KeyPurpose, SpaceId};

use super::assert_rejected;
use crate::{
    error::{Error, Subject},
    test_support::{
        LAPTOP, NEW_KEY, PHONE, RECORDS_KEY, World, claiming, cutoff, envelope, head_of, introduce,
        push, uuid,
    },
};

const SUBJECT: Subject = Subject::Commit;

fn late_write(world: &World, at: Head, record: u8) -> dbflux_sync_protocol::CommitPush {
    push(
        at,
        claiming(&world.identity, PHONE, 2),
        PHONE,
        world.space.head(),
        vec![envelope(PHONE, record, 1, RECORDS_KEY)],
    )
}

#[test]
fn a2_a_revoked_device_cannot_commit_above_its_cutoff_with_an_older_identity_seq() {
    let mut world = World::new();
    world.commit(PHONE, 1, 1);
    world.revoke_phone();
    let commit = late_write(&world, world.feed.head(), 2);

    assert_rejected(
        &world,
        &[commit],
        Error::RevokedWriter {
            subject: SUBJECT,
            seq: 2,
            device_id: PHONE.id(),
            last_seq: Some(1),
        },
    );
}

#[test]
fn a2_a_revoked_device_commits_nothing_in_a_space_without_a_cutoff() {
    let mut world = World::new();
    world.revoke_phone_with(Vec::new());
    let commit = late_write(&world, world.feed.head(), 1);

    assert_rejected(
        &world,
        &[commit],
        Error::RevokedWriter {
            subject: SUBJECT,
            seq: 1,
            device_id: PHONE.id(),
            last_seq: None,
        },
    );
}

#[test]
fn a3_replaced_commits_below_the_cutoff_are_rejected() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    let base = world.clone();
    world.commit(PHONE, 2, 1);
    world.revoke_phone();

    let mut victim = base.clone();
    victim.identity = world.identity.clone();
    let replaced = late_write(&victim, victim.feed.head(), 3);

    assert_rejected(
        &victim,
        &[replaced],
        Error::CutoffHashMismatch {
            subject: SUBJECT,
            seq: 2,
        },
    );
}

#[test]
fn check6_a_batch_that_ends_below_a_known_cutoff_is_rejected() {
    let mut world = World::new();
    world.commit(PHONE, 1, 1);
    world.commit(PHONE, 2, 1);
    world.revoke_phone();

    let mut fresh = world.clone();
    fresh.feed = World::new().feed;

    for batch in [&world.log[..1], &[]] {
        assert_rejected(
            &fresh,
            batch,
            Error::CutoffNotReached {
                subject: SUBJECT,
                seq: 2,
                head: batch.len() as u64,
            },
        );
    }

    fresh
        .feed
        .apply(&world.commits(), &fresh.space, &fresh.identity)
        .unwrap();
    assert_eq!(fresh.feed.applied(), world.feed.applied());
}

#[test]
fn a5_commits_above_a_cutoff_learned_later_are_reported() {
    let mut world = World::new();
    world.commit(PHONE, 1, 1);
    let known = world.cutoff();
    world.commit(PHONE, 2, 1);
    world.revoke_phone_with(vec![known]);

    assert_eq!(
        world.feed.clone().check_cutoffs(&world.identity),
        Err(Error::RevokedWriter {
            subject: SUBJECT,
            seq: 2,
            device_id: PHONE.id(),
            last_seq: Some(1),
        })
    );
}

#[test]
fn a5_another_hash_at_a_cutoff_learned_later_is_reported() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    let mut other = world.cutoff();
    other.last_feed_head = Hash::new([9; 32]);
    world.revoke_phone_with(vec![other]);

    assert_eq!(
        world.feed.clone().check_cutoffs(&world.identity),
        Err(Error::CutoffHashMismatch {
            subject: SUBJECT,
            seq: 1,
        })
    );
}

#[test]
fn a_cutoff_not_yet_reached_is_not_a_violation_of_what_was_applied() {
    let mut world = World::new();
    world.commit(PHONE, 1, 1);
    let commit = world.next(PHONE, vec![envelope(PHONE, 2, 1, RECORDS_KEY)]);
    let ahead = cutoff(world.space.head(), head_of(&commit));
    world.revoke_phone_with(vec![ahead]);

    assert_eq!(world.feed.clone().check_cutoffs(&world.identity), Ok(()));
    // As a reader: a server would refuse it, under a key the revoked device holds.
    assert_eq!(
        world
            .feed
            .apply(&[commit.commit], &world.space, &world.identity),
        Ok(())
    );
}

/// A revocation naming only another space, with cutoffs that would allow
/// everything here.
fn revoked_elsewhere(world: &mut World) {
    let mut other = world.cutoff();
    other.space_id = SpaceId::new(uuid(0x12));
    other.last_space_seq = 100;
    other.last_feed_seq = 100;
    other.last_feed_head = Hash::new([9; 32]);
    world.revoke_phone_with(vec![other]);
}

#[test]
fn the_cutoff_of_another_space_allows_nothing_here() {
    let mut world = World::new();
    revoked_elsewhere(&mut world);
    let commit = late_write(&world, world.feed.head(), 1);

    assert_rejected(
        &world,
        &[commit],
        Error::RevokedWriter {
            subject: SUBJECT,
            seq: 1,
            device_id: PHONE.id(),
            last_seq: None,
        },
    );
}

#[test]
fn the_cutoff_of_another_space_demands_nothing_here() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    let here = world.cutoff();
    let mut other = here.clone();
    other.space_id = SpaceId::new(uuid(0x12));
    other.last_feed_seq = 100;
    other.last_feed_head = Hash::new([9; 32]);
    world.revoke_phone_with(vec![other, here]);

    assert_eq!(world.feed.check_cutoffs(&world.identity), Ok(()));
    world.rotate();
    world.commit(LAPTOP, 1, 2);
}

#[test]
fn a_batch_checks_the_history_against_a_revocation_it_has_not_seen() {
    let mut world = World::new();
    world.commit(PHONE, 1, 1);
    let known = world.cutoff();
    world.commit(PHONE, 2, 1);
    world.revoke_phone_with(vec![known]);

    assert_rejected(
        &world,
        &[],
        Error::RevokedWriter {
            subject: SUBJECT,
            seq: 2,
            device_id: PHONE.id(),
            last_seq: Some(1),
        },
    );
}

#[test]
fn a_batch_compares_the_history_with_a_cutoff_it_has_not_seen() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    let mut other = world.cutoff();
    other.last_feed_head = Hash::new([9; 32]);
    world.revoke_phone_with(vec![other]);
    let next = world.next(LAPTOP, vec![envelope(LAPTOP, 1, 2, RECORDS_KEY)]);

    assert_rejected(
        &world,
        &[next],
        Error::CutoffHashMismatch {
            subject: SUBJECT,
            seq: 1,
        },
    );
}

#[test]
fn a_known_cutoff_is_compared_when_the_feed_reaches_it() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    let mut behind = world.clone();
    world.commit(PHONE, 2, 1);
    world.revoke_phone();
    behind.identity = world.identity.clone();
    // Learned before the feed gets there, so no later batch sees it as new.
    behind.feed.check_cutoffs(&behind.identity).unwrap();
    let replaced = late_write(&behind, behind.feed.head(), 3);

    assert_rejected(
        &behind,
        &[replaced],
        Error::CutoffHashMismatch {
            subject: SUBJECT,
            seq: 2,
        },
    );
}

#[test]
fn a_batch_checks_the_space_chain_against_the_cutoffs() {
    let mut world = World::new();
    let before = world.cutoff();
    world.space_op(PHONE, introduce(NEW_KEY, KeyPurpose::Audit));
    world.revoke_phone_with(vec![before]);
    let commit = world.next(LAPTOP, vec![envelope(LAPTOP, 1, 1, RECORDS_KEY)]);

    assert_rejected(
        &world,
        &[commit],
        Error::RevokedWriter {
            subject: Subject::SpaceEntry,
            seq: 4,
            device_id: PHONE.id(),
            last_seq: Some(3),
        },
    );
}
