mod anchor;
mod budget;
mod envelopes;
mod history;
mod pages;
mod revocation;

use dbflux_sync_protocol::{AccountId, Head, IdentityOp, KeyPurpose, SpaceId};
use dbflux_sync_verify::Error as VerifyError;
use serde_json::{Value, json};

use super::{Anchor, AnchorError, Bound, Budget, OpenError, PullError, Pulled, Replica, Unusable};
use crate::{
    ApiError, Chain, Messages, Refusal, ServerFault, Session, StoreError,
    test_support::{MemoryStore, Reply, Request, State, World, device_id, record_id},
};

pub(super) type Device = (Replica<MemoryStore>, Session);
pub(super) type Damage<'a> = (&'a dyn Fn(&mut Messages), Chain);

/// A laptop that has pulled a space with `commits` commits.
pub(super) fn pulled(commits: u32) -> (World, Device) {
    let world = World::new();
    for record in 0..commits {
        world.commit(2, record);
    }
    let (mut replica, mut session) = world.laptop();
    assert_eq!(replica.pull(&mut session), Ok(Pulled::Synced));

    (world, (replica, session))
}

pub(super) fn feed_seq(replica: &Replica<MemoryStore>, space: SpaceId) -> u64 {
    replica.space(&space).map_or(0, |(_, feed)| feed.head().seq)
}

pub(super) fn assert_matches_server(world: &World, replica: &Replica<MemoryStore>) {
    let state = world.state();

    assert_eq!(replica.identity().unwrap().head(), state.identity.head());
    assert_eq!(replica.space_ids().count(), state.spaces.len());
    for (space_id, server) in &state.spaces {
        let (chain, feed) = replica.space(space_id).unwrap();
        assert_eq!(chain.head(), server.chain.head());
        assert_eq!(feed.head(), server.feed.head());
    }
}

type LiveHeads = (Option<Head>, Vec<(SpaceId, Head, Head)>);

/// The heads of everything a replica holds in memory.
pub(super) fn live_heads(replica: &Replica<MemoryStore>) -> LiveHeads {
    let spaces = replica
        .space_ids()
        .map(|space_id| {
            let (chain, feed) = replica.space(&space_id).unwrap();
            (space_id, chain.head(), feed.head())
        })
        .collect();

    (replica.identity().map(|identity| identity.head()), spaces)
}

/// The pull fails with `expected` and neither the store nor the copy changes,
/// also for a client that started again.
pub(super) fn assert_refused(
    world: &World,
    device: &mut Device,
    expected: impl Fn(&PullError) -> bool,
) {
    let before = world.store.messages();
    let appends = world.store.appends();
    let live = live_heads(&device.0);

    for _ in 0..2 {
        let error = device.0.pull(&mut device.1).unwrap_err();

        assert!(expected(&error), "{error:?}");
        assert_eq!(world.store.messages(), before);
        assert_eq!(world.store.appends(), appends);
        assert_eq!(live_heads(&device.0), live);
        device.0 = world.open(1).unwrap();
    }
}

/// Changes the JSON of the answers to `path`.
pub(super) fn rewrite(
    world: &World,
    path: &str,
    change: impl Fn(&Request, &mut Value) + Send + 'static,
) {
    let path = path.to_owned();
    world.tamper(move |_, request, reply| {
        if request.path != path {
            return reply;
        }
        let mut body: Value = serde_json::from_slice(&reply.body).unwrap();
        change(request, &mut body);
        Reply::json(body)
    });
}

pub(super) fn commits_path(world: &World) -> String {
    format!("/v1/spaces/{}/commits", world.space)
}

pub(super) fn list<'a>(body: &'a mut Value, name: &str) -> &'a mut Vec<Value> {
    body[name].as_array_mut().unwrap()
}
