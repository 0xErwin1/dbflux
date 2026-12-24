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
    test_support::{World, commits},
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
