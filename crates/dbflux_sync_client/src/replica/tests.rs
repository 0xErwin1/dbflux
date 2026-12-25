use dbflux_sync_protocol::{AccountId, IdentityOp, KeyPurpose, SpaceId};
use dbflux_sync_verify::Error as VerifyError;
use serde_json::{Value, json};

use super::{Anchor, AnchorError, OpenError, PullError, Pulled, Replica, Unusable};
use crate::{
    ApiError, Chain, Messages, Refusal, ServerFault, Session, StoreError,
    test_support::{MemoryStore, Reply, Request, State, World, device_id, record_id},
};

type Device = (Replica<MemoryStore>, Session);
type Damage<'a> = (&'a dyn Fn(&mut Messages), Chain);

/// A laptop that has pulled a space with `commits` commits.
fn pulled(commits: u32) -> (World, Device) {
    let world = World::new();
    for record in 0..commits {
        world.commit(2, record);
    }
    let (mut replica, mut session) = world.laptop();
    assert_eq!(replica.pull(&mut session), Ok(Pulled::Synced));

    (world, (replica, session))
}

fn feed_seq(replica: &Replica<MemoryStore>, space: SpaceId) -> u64 {
    replica.space(&space).map_or(0, |(_, feed)| feed.head().seq)
}

fn assert_matches_server(world: &World, replica: &Replica<MemoryStore>) {
    let state = world.state();

    assert_eq!(replica.identity().unwrap().head(), state.identity.head());
    assert_eq!(replica.space_ids().count(), state.spaces.len());
    for (space_id, server) in &state.spaces {
        let (chain, feed) = replica.space(space_id).unwrap();
        assert_eq!(chain.head(), server.chain.head());
        assert_eq!(feed.head(), server.feed.head());
    }
}

/// The pull fails with `expected` and neither the store nor the copy changes,
/// also for a client that started again.
fn assert_refused(world: &World, device: &mut Device, expected: impl Fn(&PullError) -> bool) {
    let before = world.store.messages();
    let appends = world.store.appends();
    let head = device.0.identity().map(|identity| identity.head());

    for _ in 0..2 {
        let error = device.0.pull(&mut device.1).unwrap_err();

        assert!(expected(&error), "{error:?}");
        assert_eq!(world.store.messages(), before);
        assert_eq!(world.store.appends(), appends);
        assert_eq!(device.0.identity().map(|identity| identity.head()), head);
        device.0 = world.open(1).unwrap();
    }
}

/// Changes the JSON of the answers to `path`.
fn rewrite(world: &World, path: &str, change: impl Fn(&Request, &mut Value) + Send + 'static) {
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

fn commits_path(world: &World) -> String {
    format!("/v1/spaces/{}/commits", world.space)
}

fn list<'a>(body: &'a mut Value, name: &str) -> &'a mut Vec<Value> {
    body[name].as_array_mut().unwrap()
}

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

/// More than a page of commits, then the phone is revoked at the last one.
fn revoked_past_a_page() -> (World, Device) {
    let (world, device) = pulled(1);
    for record in 1..130 {
        world.commit(2, record);
    }
    let cutoffs = world.state().cutoffs();
    world.state().revoke(2, cutoffs);

    (world, device)
}

#[test]
fn a_cutoff_on_a_later_page_is_reached_before_anything_is_judged() {
    let (world, mut device) = revoked_past_a_page();
    let before = world.server.count("GET", &commits_path(&world));

    assert_eq!(device.0.pull(&mut device.1), Ok(Pulled::Synced));

    assert_eq!(world.server.count("GET", &commits_path(&world)) - before, 2);
    assert_matches_server(&world, &world.open(1).unwrap());
}

#[test]
fn a_withheld_page_with_the_cutoff_applies_nothing() {
    let (world, mut device) = revoked_past_a_page();
    let space = world.space;
    rewrite(&world, &commits_path(&world), |request, body| {
        if request.after() > 1 {
            list(body, "commits").clear();
        }
    });

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Behind(Chain::Feed(space))
    });
}

fn revoked_writer(space: SpaceId) -> impl Fn(&PullError) -> bool {
    move |error| {
        matches!(error, PullError::Refused(broken)
            if broken.chain == Chain::Feed(space)
                && matches!(broken.cause, VerifyError::RevokedWriter { .. }))
    }
}

#[test]
fn a_commit_of_a_revoked_device_above_its_cutoff_applies_nothing() {
    // Unseen, and already applied before the revocation was seen.
    for applied in [false, true] {
        let (world, mut device) = pulled(1);
        let space = world.space;
        let cutoffs = world.state().cutoffs();
        world.commit(2, 5);
        if applied {
            device.0.pull(&mut device.1).unwrap();
        }
        world.state().revoke(2, cutoffs);

        assert_refused(&world, &mut device, revoked_writer(space));
    }
}

#[test]
fn a_cutoff_of_a_space_the_server_leaves_out_is_behind() {
    let (world, mut device) = pulled(0);
    let second = world.state().create_space(0x22);
    let cutoffs = world.state().cutoffs();
    world.state().revoke(2, cutoffs);
    world.state().spaces.remove(&second);

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Behind(Chain::Space(second))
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
fn a_page_out_of_order_or_repeated_applies_nothing() {
    for change in [
        (|commits: &mut Vec<Value>| commits.swap(0, 1)) as fn(&mut Vec<Value>),
        |commits| commits.insert(0, commits[0].clone()),
        |commits| drop(commits.remove(0)),
    ] {
        let (world, mut device) = pulled(1);
        let space = world.space;
        world.commit(2, 1);
        world.commit(2, 2);
        rewrite(&world, &commits_path(&world), move |_, body| {
            change(list(body, "commits"));
        });

        assert_refused(&world, &mut device, |error| {
            *error == PullError::Contradiction(Chain::Feed(space))
        });
    }
}

#[test]
fn a_page_over_its_size_is_a_fault() {
    let (world, mut device) = pulled(0);
    world.commit(2, 1);
    rewrite(&world, &commits_path(&world), |_, body| {
        let commits = list(body, "commits");
        *commits = vec![commits[0].clone(); 101];
    });

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Api(ApiError::Server(ServerFault::Unexpected))
    });
}

#[test]
fn heads_beyond_what_a_server_holds_are_not_followed() {
    for (field, seq) in [("feed_head", 50_001), ("space_head", 1_001)] {
        let (world, mut device) = pulled(1);
        rewrite(&world, "/v1/heads", move |_, body| {
            body["spaces"][0][field]["seq"] = json!(seq);
        });
        let asked = world.server.seen().len();

        assert_refused(&world, &mut device, |error| {
            *error == PullError::Api(ApiError::Server(ServerFault::Unexpected))
        });
        assert!(world.server.seen().len() - asked <= 8);
    }

    let (world, mut device) = pulled(1);
    rewrite(&world, "/v1/heads", |_, body| {
        body["identity_head"]["seq"] = json!(2_001);
    });
    assert_refused(&world, &mut device, |error| {
        *error == PullError::Api(ApiError::Server(ServerFault::Unexpected))
    });
}

#[test]
fn a_space_listed_twice_is_a_fault() {
    let (world, mut device) = pulled(1);
    rewrite(&world, "/v1/heads", |_, body| {
        let spaces = list(body, "spaces");
        spaces.push(spaces[0].clone());
    });

    assert_refused(&world, &mut device, |error| {
        *error == PullError::Api(ApiError::Server(ServerFault::Unexpected))
    });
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
fn a_bad_signature_applies_nothing_of_any_chain() {
    let (world, mut device) = pulled(1);
    let space = world.space;
    world.state().add_device(3);
    world.commit(2, 1);
    rewrite(&world, &commits_path(&world), |_, body| {
        if let Some(commit) = list(body, "commits").first_mut() {
            commit["created_at_ms"] = json!(1);
        }
    });

    assert_refused(
        &world,
        &mut device,
        |error| matches!(error, PullError::Refused(broken) if broken.chain == Chain::Feed(space)),
    );
}

#[test]
fn a_failure_of_the_network_in_between_applies_nothing() {
    let (world, mut device) = pulled(1);
    world.state().add_device(3);
    world.commit(2, 1);
    let path = commits_path(&world);
    world.tamper(move |_, request, reply| {
        if request.path == path {
            Reply::error(503, "busy")
        } else {
            reply
        }
    });

    assert_refused(&world, &mut device, |error| {
        matches!(error, PullError::Api(ApiError::Wait { .. }))
    });
}

#[test]
fn a_store_that_fails_leaves_the_copy_as_it_was() {
    let (world, mut device) = pulled(1);
    world.commit(2, 1);
    world.store.fail_appends(true);
    let space = world.space;

    assert_refused(&world, &mut device, |error| {
        matches!(error, PullError::Store(StoreError::Failed(_)))
    });
    assert_eq!(feed_seq(&device.0, space), 1);

    world.store.fail_appends(false);
    assert_eq!(device.0.pull(&mut device.1), Ok(Pulled::Synced));
    assert_eq!(feed_seq(&device.0, space), 2);
}

#[test]
fn two_pulls_that_race_on_one_store_append_once() {
    let (world, (mut first, mut session)) = pulled(1);
    let mut second = world.open(1).unwrap();
    let space = world.space;
    world.commit(2, 1);

    assert_eq!(first.pull(&mut session), Ok(Pulled::Synced));
    assert_eq!(
        second.pull(&mut session),
        Err(PullError::Store(StoreError::Changed))
    );

    assert_eq!(world.store.messages().spaces[&space].commits.len(), 2);
    assert_matches_server(&world, &world.open(1).unwrap());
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

#[test]
fn a_chain_without_this_device_as_it_is_refused() {
    let world = World::new();
    let account_id = world.state().account_id;
    let mut entry = world.state().device_entry(1);
    entry.kem_public = dbflux_sync_protocol::PublicKey::new([1; 32]);
    let anchor = Some(world.anchor(1));
    let mut replica = Replica::open(account_id, entry, anchor, world.store.clone()).unwrap();

    let error = replica.pull(&mut world.session(1)).unwrap_err();

    assert!(
        matches!(&error, PullError::Refused(broken)
            if matches!(broken.cause, VerifyError::JoinDeviceMismatch { .. })),
        "{error:?}"
    );
    assert_eq!(world.store.appends(), 0);
}

/// The phone has a copy; the laptop revokes it after more was written.
fn revoked_phone() -> (World, Device) {
    let world = World::new();
    world.commit(2, 1);
    let (mut replica, mut session) = (world.open(2).unwrap(), world.session(2));
    replica.pull(&mut session).unwrap();
    // Another revocation whose cutoff the phone's copy does not reach.
    world.state().add_device(3);
    world.commit(3, 2);
    let cutoffs = world.state().cutoffs();
    world.state().revoke(3, cutoffs);
    let cutoffs = world.state().cutoffs();
    world.state().revoke(2, cutoffs);

    (world, (replica, session))
}

#[test]
fn a_revoked_device_learns_it_from_the_chain_and_keeps_it() {
    let (world, (mut replica, mut session)) = revoked_phone();
    let space = world.space;

    let Ok(Pulled::Revoked(revocation)) = replica.pull(&mut session) else {
        panic!("not revoked");
    };

    assert_eq!(revocation.seq, world.state().identity.head().seq);
    assert_eq!(feed_seq(&replica, space), 1);
    let asked = world.server.seen().len();
    let mut again = world.open(2).unwrap();
    assert_eq!(again.revocation(), Some(&revocation));
    assert_eq!(
        again.pull(&mut session),
        Ok(Pulled::Revoked(revocation.clone()))
    );
    assert_eq!(world.server.seen().len(), asked);
    assert_eq!(feed_seq(&again, space), 1);
}

#[test]
fn a_revocation_in_the_identity_pages_stops_the_pull_of_a_device_given_heads() {
    let (world, (mut replica, mut session)) = revoked_phone();
    // The heads as an active device would get them.
    let heads = {
        let state = world.state();
        let spaces: Vec<_> = state
            .spaces
            .iter()
            .map(|(space_id, space)| {
                json!({
                    "space_id": space_id,
                    "space_head": space.chain.head(),
                    "feed_head": space.feed.head(),
                })
            })
            .collect();
        json!({"identity_head": state.identity.head(), "spaces": spaces})
    };
    world.tamper(move |_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::json(heads.clone()),
        _ => reply,
    });

    assert!(matches!(replica.pull(&mut session), Ok(Pulled::Revoked(_))));
}

#[test]
fn only_a_verified_revocation_says_that_a_device_is_revoked() {
    let world = World::new();
    let (mut replica, mut session) = world.laptop();
    replica.pull(&mut session).unwrap();
    let before = world.store.messages();

    // The server only says so.
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(403, "not_allowed"),
        _ => reply,
    });
    assert_eq!(
        replica.pull(&mut session),
        Err(ApiError::Refused(Refusal::NotAllowed).into())
    );

    // It refuses the login.
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(401, "session_required"),
        "/v1/sessions" => Reply::error(401, "login_failed"),
        _ => reply,
    });
    assert_eq!(
        replica.pull(&mut session),
        Err(ApiError::LoginFailed.into())
    );

    // It makes up a revocation that no device of the account signed.
    let forged = {
        let state = world.state();
        let op = IdentityOp::RevokeDevice {
            device_id: device_id(1),
            wipe: true,
            cutoffs: Vec::new(),
        };
        let mut entry = state.identity_entry(2, op);
        entry.created_at_ms = 1;
        entry
    };
    world.tamper(move |_, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(403, "not_allowed"),
        "/v1/identity" if request.after() == 2 => Reply::json(json!({"entries": [forged]})),
        _ => reply,
    });
    let error = replica.pull(&mut session).unwrap_err();
    assert!(
        matches!(&error, PullError::Refused(broken) if broken.chain == Chain::Identity),
        "{error:?}"
    );

    assert_eq!(replica.revocation(), None);
    assert_eq!(world.store.messages(), before);
}

#[test]
fn a_server_that_never_runs_out_of_identity_pages_does_not_keep_a_revoked_check_going() {
    let world = World::new();
    let (mut replica, mut session) = world.laptop();
    replica.pull(&mut session).unwrap();
    world.tamper(|state, request, reply| match request.path.as_str() {
        "/v1/heads" => Reply::error(403, "not_allowed"),
        "/v1/identity" => Reply::json(json!({"entries": [state.entries[0]]})),
        _ => reply,
    });
    let asked = world.server.seen().len();

    assert_eq!(
        replica.pull(&mut session),
        Err(PullError::Contradiction(Chain::Identity))
    );
    assert!(world.server.seen().len() - asked <= 3);
}

#[test]
fn envelopes_are_checked_and_one_bad_one_does_not_stop_the_rest() {
    let (world, (mut replica, mut session)) = pulled(4);
    let space = world.space;
    // Changed, taken away, and written again since the pull.
    let newer = {
        let mut state = world.state();
        let held = state.spaces.get_mut(&space).unwrap();
        held.envelopes.get_mut(&record_id(1)).unwrap().deleted = true;
        held.envelopes.remove(&record_id(2));
        state.commit(space, 2, 3);
        state.spaces[&space].envelopes[&record_id(3)].clone()
    };
    let ids: Vec<_> = [0, 1, 2, 3, 9].map(record_id).to_vec();

    let envelopes = replica.envelopes(&mut session, space, &ids).unwrap();

    assert_eq!(envelopes.accepted.len(), 1);
    assert_eq!(envelopes.accepted[0].record_id, record_id(0));
    let unusable: Vec<_> = envelopes.unusable;
    assert_eq!(unusable.len(), 4);
    let of = |number| {
        let found = unusable.iter().find(|(id, _)| *id == record_id(number));
        found.unwrap().1.clone()
    };
    assert!(matches!(
        of(1),
        Unusable::Refused(VerifyError::EnvelopeHashMismatch { .. })
    ));
    assert_eq!(of(2), Unusable::Withheld);
    assert_eq!(of(3), Unusable::Newer);
    assert_eq!(of(9), Unusable::Withheld);
    assert_eq!(newer.version, 2);
}

#[test]
fn envelopes_are_asked_for_until_an_answer_brings_nothing_new() {
    let (world, (mut replica, mut session)) = pulled(300);
    let space = world.space;
    let path = format!("/v1/spaces/{space}/envelopes/read");
    // One per answer, and the same one again and again for a record it keeps.
    rewrite(&world, &path, |_, body| {
        let records = list(body, "records");
        records.truncate(1);
        if records.is_empty() {
            return;
        }
        records.push(records[0].clone());
    });
    let ids: Vec<_> = (0..300).map(record_id).collect();

    let envelopes = replica.envelopes(&mut session, space, &ids).unwrap();

    assert_eq!(envelopes.accepted.len(), 300);
    assert!(envelopes.unusable.is_empty());
    let asked = world.server.seen();
    let largest = asked
        .iter()
        .filter(|request| request.path == path)
        .map(|request| request.json()["record_ids"].as_array().unwrap().len())
        .max();
    assert_eq!(largest, Some(256));
}

#[test]
fn a_space_the_copy_does_not_hold_has_no_usable_envelope() {
    let (_world, (mut replica, mut session)) = pulled(1);
    let unknown = SpaceId::new(uuid::Uuid::from_u128(1));

    let envelopes = replica
        .envelopes(&mut session, unknown, &[record_id(0)])
        .unwrap();

    assert!(envelopes.accepted.is_empty());
    assert_eq!(envelopes.unusable.len(), 1);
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
