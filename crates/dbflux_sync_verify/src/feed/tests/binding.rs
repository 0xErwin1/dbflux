//! A state never goes back to a shorter or another identity or space chain.

use dbflux_sync_protocol::{AccountId, KeyPurpose, SpaceId};

use crate::{
    Feed, IdentityChain, SpaceChain,
    error::Error,
    test_support::{
        By, LAPTOP, NEW_KEY, PHONE, RECORDS_KEY, TABLET, World, account, add, append, envelope,
        genesis_entry, introduce, new_space_entries, retire, two_device_chain, uuid,
    },
};

fn other_chain() -> IdentityChain {
    let other = AccountId::new(uuid(0xbb));
    IdentityChain::genesis(other, &genesis_entry(other, TABLET)).unwrap()
}

/// Every method of the feed and of the space chain rejects `identity`.
fn assert_identity_rejected(world: &World, identity: &IdentityChain, expected: Error) {
    let mut feed = world.feed.clone();
    let mut space = world.space.clone();
    let push = world.next(LAPTOP, vec![envelope(LAPTOP, 3, 1, RECORDS_KEY)]);
    let entry = world.next_space(LAPTOP, retire(RECORDS_KEY));
    let held = world.log[0].records[0].clone();
    let commit = std::slice::from_ref(&push.commit);
    let rejected = Err(expected);

    assert_eq!(feed.apply(commit, &space, identity), rejected);
    assert_eq!(feed.apply(&[], &space, identity), rejected);
    assert_eq!(feed.apply_push(&push, &space, identity), rejected);
    assert_eq!(feed.check_cutoffs(identity), rejected);
    assert_eq!(feed.verify_envelope(&held, &space, identity), rejected);
    assert_eq!(space.extend(&[entry], identity), rejected);
    assert_eq!(space.extend(&[], identity), rejected);
    assert_eq!(space.check_cutoffs(identity), rejected);
    assert_eq!(feed, world.feed);
    assert_eq!(space, world.space);
}

/// Laptop, phone and tablet, relied on by a space entry and a commit.
fn world() -> World {
    let mut world = World::new();
    append(&mut world.identity, By::Device(LAPTOP), add(TABLET));
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    world.commit(LAPTOP, 1, 1);
    world
}

#[test]
fn a_shorter_identity_chain_is_rejected_everywhere() {
    assert_identity_rejected(
        &world(),
        &two_device_chain(),
        Error::StaleIdentityChain { seq: 3 },
    );
}

#[test]
fn a_forked_identity_chain_is_rejected_everywhere() {
    let mut fork = two_device_chain();
    append(
        &mut fork,
        By::Device(PHONE),
        add(crate::test_support::Dev(4)),
    );
    append(&mut fork, By::Device(PHONE), add(TABLET));

    assert_identity_rejected(&world(), &fork, Error::StaleIdentityChain { seq: 3 });
}

#[test]
fn the_chain_of_another_account_is_rejected_everywhere() {
    assert_identity_rejected(
        &world(),
        &other_chain(),
        Error::OtherAccount {
            expected: account(),
            found: AccountId::new(uuid(0xbb)),
        },
    );
}

#[test]
fn a_fresh_feed_rejects_the_chain_of_another_account() {
    let world = World::new();
    let mut feed = Feed::new(&world.space);
    let expected = Err(Error::OtherAccount {
        expected: account(),
        found: AccountId::new(uuid(0xbb)),
    });

    assert_eq!(feed.apply(&[], &world.space, &other_chain()), expected);
    assert_eq!(feed.check_cutoffs(&other_chain()), expected);
    assert_eq!(feed, world.feed);
}

#[test]
fn the_feed_relies_on_what_the_space_chain_relied_on() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    append(&mut world.identity, By::Device(LAPTOP), add(TABLET));
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));
    let mut feed = world.feed.clone();

    assert_eq!(
        feed.apply(&[], &world.space, &two_device_chain()),
        Err(Error::StaleIdentityChain { seq: 3 })
    );
}

#[test]
fn any_successful_use_of_a_longer_chain_is_remembered() {
    let mut longer = two_device_chain();
    append(&mut longer, By::Device(LAPTOP), add(TABLET));
    let stale = Err(Error::StaleIdentityChain { seq: 3 });
    let older = two_device_chain();
    let world = World::new();

    let mut feed = world.feed.clone();
    feed.apply(&[], &world.space, &longer).unwrap();
    assert_eq!(feed.apply(&[], &world.space, &older), stale);

    let mut feed = world.feed.clone();
    feed.check_cutoffs(&longer).unwrap();
    assert_eq!(feed.check_cutoffs(&older), stale);

    let mut written = world.clone();
    written.commit(LAPTOP, 1, 1);
    let mut feed = written.feed.clone();
    let held = &written.log[0].records[0];
    feed.verify_envelope(held, &world.space, &longer).unwrap();
    assert_eq!(feed.verify_envelope(held, &world.space, &older), stale);

    let mut space = world.space.clone();
    space.extend(&[], &longer).unwrap();
    assert_eq!(space.extend(&[], &older), stale);

    let mut space = world.space.clone();
    space.check_cutoffs(&longer).unwrap();
    assert_eq!(space.check_cutoffs(&older), stale);
}

#[test]
fn an_accepted_envelope_makes_the_feed_remember_the_space_chain() {
    let mut world = World::new();
    world.commit(LAPTOP, 1, 1);
    let held = world.log[0].records[0].clone();
    let shorter = world.space.clone();
    world.space_op(LAPTOP, introduce(NEW_KEY, KeyPurpose::Records));

    let mut feed = world.feed.clone();
    let mut other = held.clone();
    other.version = 2;
    feed.verify_envelope(&other, &world.space, &world.identity)
        .unwrap_err();
    assert_eq!(feed, world.feed);

    feed.verify_envelope(&held, &world.space, &world.identity)
        .unwrap();
    assert_eq!(
        feed.verify_envelope(&held, &shorter, &world.identity),
        Err(Error::StaleSpaceChain { seq: 4 })
    );
}

#[test]
fn a_shorter_space_chain_is_rejected() {
    let world = world();
    let identity = &world.identity;
    let short = SpaceChain::open(
        crate::test_support::space_id(),
        &world.entries[..3],
        identity,
    )
    .unwrap();
    let mut feed = world.feed.clone();
    let stale = Err(Error::StaleSpaceChain { seq: 4 });

    assert_eq!(feed.apply(&[], &short, identity), stale);
    assert_eq!(
        feed.verify_envelope(&world.log[0].records[0], &short, identity),
        stale
    );
    assert_eq!(feed, world.feed);
}

#[test]
fn the_chain_of_another_space_is_rejected() {
    let world = world();
    let other_id = SpaceId::new(uuid(0x12));
    let entries: Vec<_> = new_space_entries(&world.identity, LAPTOP)
        .into_iter()
        .take(1)
        .map(|mut entry| {
            let input = entry.signature_input(&other_id).unwrap();
            entry.signature = crate::test_support::sign(&LAPTOP.signing_key(), &input);
            entry
        })
        .collect();
    let other = SpaceChain::open(other_id, &entries, &world.identity).unwrap();
    let mut feed = world.feed.clone();
    let expected = Err(Error::OtherSpace {
        expected: crate::test_support::space_id(),
        found: other_id,
    });

    assert_eq!(feed.apply(&[], &other, &world.identity), expected);
    assert_eq!(
        feed.verify_envelope(&world.log[0].records[0], &other, &world.identity),
        expected
    );
    assert_eq!(feed, world.feed);
}
