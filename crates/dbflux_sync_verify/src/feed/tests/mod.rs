#![allow(clippy::unwrap_used, clippy::indexing_slicing)]

mod binding;
mod cutoffs;
mod envelopes;
mod flows;
mod reading;

use dbflux_sync_protocol::{CommitPush, RecordEnvelope};

use super::Feed;
use crate::{
    error::Error,
    test_support::{PHONE, World, commits},
};

/// The envelope of the current version of every record in the log.
fn current_envelopes(world: &World) -> Vec<RecordEnvelope> {
    let mut current: Vec<RecordEnvelope> = Vec::new();

    for envelope in world.log.iter().flat_map(|push| &push.records) {
        current.retain(|older| older.record_id != envelope.record_id);
        current.push(envelope.clone());
    }

    current
}

/// The commits of `batch` are rejected with `expected` and the feed keeps its
/// state.
fn assert_rejected(world: &World, batch: &[CommitPush], expected: Error) {
    let mut feed: Feed = world.feed.clone();

    assert_eq!(
        feed.apply(&commits(batch), &world.space, &world.identity),
        Err(expected)
    );
    assert_eq!(feed, world.feed);
}

#[test]
fn a_page_of_commits_may_end_below_a_cutoff_and_the_whole_feed_may_not() {
    let mut world = World::new();
    for record in 1..=3 {
        world.commit(PHONE, record, 1);
    }
    world.revoke_phone();
    let commits = world.commits();
    let mut feed = Feed::new(&world.space);

    assert!(
        feed.apply(&commits[..1], &world.space, &world.identity)
            .is_err()
    );
    feed.apply_page(&commits[..1], &world.space, &world.identity)
        .unwrap();
    assert!(matches!(
        feed.apply(&[], &world.space, &world.identity),
        Err(Error::CutoffNotReached { .. })
    ));

    feed.apply_page(&commits[1..], &world.space, &world.identity)
        .unwrap();
    feed.apply(&[], &world.space, &world.identity).unwrap();
    assert_eq!(feed.head(), world.feed.head());
}

#[test]
fn a_page_of_commits_still_breaks_no_cutoff() {
    let mut world = World::new();
    let cut = world.cutoff();
    world.commit(PHONE, 1, 1);
    world.revoke_phone_with(vec![cut]);
    let mut feed = Feed::new(&world.space);

    let result = feed.apply_page(&world.commits(), &world.space, &world.identity);

    assert!(
        matches!(result, Err(Error::RevokedWriter { .. })),
        "{result:?}"
    );
    assert_eq!(feed.head().seq, 0);
}
