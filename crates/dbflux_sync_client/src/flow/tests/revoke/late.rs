//! What happens between the wraps of a revocation, its entry and its answer.

use std::collections::BTreeSet;

use dbflux_sync_crypto::{SpaceKey, WrapRecipient};
use dbflux_sync_protocol::KeyId;
use uuid::Uuid;

use super::{acting::lone_key, *};
use crate::{
    flow::{
        build::{Wrapper, author},
        keys::{Opener, open_keys},
        tests::rotate::rotate,
    },
    test_support::Reply,
};

/// The keys that `target` holds, or only one of them.
fn held_by(
    state: &State,
    target: DeviceId,
    keys: &DeviceKeys,
    only: Option<KeyId>,
) -> Vec<SpaceKey> {
    let wraps: Vec<KeyWrap> = wraps_of(state)
        .iter()
        .filter(|wrap| to_device(wrap, target) && only.is_none_or(|key| key == wrap.key_id))
        .cloned()
        .collect();
    let chain = &state.spaces[&space_of(state)].chain;
    let opener = Opener::Device(target, keys);

    open_keys(&wraps, chain, &state.identity, &opener, &BTreeSet::new()).0
}

#[test]
fn a_key_the_target_introduces_after_the_wraps_is_not_lost() {
    let (world, laptop, phone, words) = with_phone();
    let (target, mine) = (id_of(&world, &phone), id_of(&world, &laptop));
    let keys = phone.keys(&world);
    let planted = DeviceKeys::generate().unwrap();
    let planted_id = DeviceId::new(Uuid::new_v4());
    let device = planted.entry(planted_id);
    let add = IdentityOp::AddDevice { device };
    append_by(&mut world.state(), &keys, target, add);
    let laptop_entry = laptop.keys(&world).entry(mine);
    let recovery = recovery_of(&words);
    let mut revoking = deciding(&world, &laptop, target);
    let mut done = false;
    world.tamper(move |state, request, reply| {
        if !done && request.method == "POST" && request.path.ends_with("/key-wraps") {
            done = true;
            let key_id = introduce_behind(state, &keys, target, &recovery, None);
            let key = &held_by(state, target, &keys, Some(key_id))[0];
            let space_id = space_of(state);
            let chain = state.spaces[&space_id].chain.clone();
            let account_id = state.account_id;
            let wrap = |keys, sender, recipient| {
                let sender = author(&state.identity, sender);
                Wrapper { keys, sender }.wrap(&chain, key, recipient)
            };
            // The laptop gets it from the target alone, and recovery has it.
            let to_laptop = WrapRecipient::Device {
                account_id,
                device: &laptop_entry,
            };
            let to_recovery = WrapRecipient::Recovery {
                account_id,
                kem_public: recovery.kem_public(),
            };
            let wraps = [
                wrap(&keys, target, to_laptop).unwrap(),
                wrap(&planted, planted_id, to_recovery).unwrap(),
            ];
            for wrap in wraps {
                state.store_wraps(space_id, vec![wrap]);
            }
        }
        reply
    });

    let revoked = run(&world, &laptop, &mut revoking).unwrap();

    assert_eq!(revoked.unopened, Vec::new());
    assert_eq!(laptop.open_all(&world).1, 0);
}

#[test]
fn a_key_given_up_that_got_a_wrap_meanwhile_does_not_stop_a_revocation() {
    let (world, laptop, phone, words) = with_phone();
    let tablet = join(&world, &laptop);
    let (target, third) = (id_of(&world, &phone), id_of(&world, &tablet));
    lone_key(&world, &phone, &words);
    let mut revoking = deciding(&world, &laptop, target);
    let error = run(&world, &laptop, &mut revoking).unwrap_err();
    assert!(matches!(error, FlowError::KeysNotHeld(_)));
    revoking.give_up();
    let (keys, theirs) = (phone.keys(&world), tablet.keys(&world));
    {
        let mut state = world.state();
        let space_id = space_of(&state);
        let chain = state.spaces[&space_id].chain.clone();
        let opened = held_by(&state, target, &keys, None);
        let writer = Wrapper {
            keys: &theirs,
            sender: author(&state.identity, third),
        };
        let to_recovery = WrapRecipient::Recovery {
            account_id: state.account_id,
            kem_public: recovery_of(&words).kem_public(),
        };
        let wraps = writer.wrap_all(&chain, &opened, to_recovery).unwrap();
        state.store_wraps(space_id, wraps);
    }

    let done = run(&world, &laptop, &mut revoking).map(|done| done.device_id);

    assert_eq!(done, Ok(target));
}

#[test]
fn an_entry_that_was_never_sent_does_not_keep_a_revocation() {
    let (world, laptop, phone, _) = with_phone();
    let mut revoking = deciding(&world, &laptop, id_of(&world, &phone));
    laptop.flows.fail_saves_after(Some(0));
    run(&world, &laptop, &mut revoking).unwrap_err();
    laptop.flows.fail_saves_after(None);
    let before = world.state().clone();
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            let sessions = state.clone();
            *state = before.clone();
            state.keep_sessions_of(sessions);
            return Reply::error(422, "rejected");
        }
        reply
    });
    run(&world, &laptop, &mut revoking).unwrap_err();
    world.honest_again();

    assert_eq!(close(&world, &laptop, revoking), Ok(true));
}

/// Runs `decide`, which saves a revocation, and takes it back. What it saved is
/// saved again when the server answers the next request.
fn decided_at_the_next_request(world: &World, laptop: &Machine, target: DeviceId) {
    let before = laptop.flows.load().unwrap();
    drop(deciding(world, laptop, target));
    let decided = laptop.flows.load().unwrap();
    laptop.flows.save(&decided, &before).unwrap();
    let flows = laptop.flows.clone();
    let mut next = Some(decided);

    world.tamper(move |_, _, reply| {
        if let Some(decided) = next.take() {
            flows.save(&before, &decided).unwrap();
        }
        reply
    });
}

#[test]
fn a_decision_while_the_missing_keys_are_wrapped_stops_those_to_the_target() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let (mut replica, mut session) = (laptop.replica(&world), laptop.session(&world));
    decided_at_the_next_request(&world, &laptop, target);
    let before = world.server.seen().len();

    wrap_missing(&laptop.host(&world), &mut replica, &mut session).unwrap();

    let seen = world.server.seen();
    let mut sent = seen[before..]
        .iter()
        .filter(|request| request.method == "POST" && request.path.ends_with("/key-wraps"))
        .flat_map(wraps_in)
        .peekable();
    assert!(sent.peek().is_some());
    assert!(sent.all(|wrap| !to_device(&wrap, target)));
}

#[test]
fn a_decision_while_an_approval_runs_stops_it() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    let first = devices(&world);
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true if request.method == "POST" => Reply::dropped(),
            _ => reply,
        },
    );
    let mut approve =
        |world: &World| adding.run(&mut laptop.replica(world), &mut laptop.session(world));
    approve(&world).unwrap_err();
    world.honest_again();
    let target = devices(&world)
        .into_iter()
        .find(|device| !first.contains(device))
        .unwrap();
    let posts = world.server.seen().len();
    decided_at_the_next_request(&world, &laptop, target);

    let error = approve(&world).unwrap_err();

    assert_eq!(error, FlowError::RevocationPending);
    let seen = world.server.seen();
    let sent = seen[posts..]
        .iter()
        .filter(|request| request.method == "POST" && request.path.ends_with("/key-wraps"));
    assert_eq!(sent.count(), 0);
}

#[test]
fn a_space_that_appears_after_the_wraps_sends_no_entry() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    let new = super::super::rotate::second_space(&world, &phone, &words);
    let (space, wraps) = {
        let mut state = world.state();
        let space = state.spaces.remove(&new).unwrap();
        (space, state.enrolling.wraps.remove(&new).unwrap())
    };
    let mut revoking = deciding(&world, &laptop, target);
    let sent = world.server.count("POST", "/v1/identity");
    let mut appears = Some((space, wraps));
    world.tamper(move |state, request, reply| {
        if request.method == "POST"
            && request.path.ends_with("/key-wraps")
            && let Some((space, wraps)) = appears.take()
        {
            state.spaces.insert(new, space);
            state.enrolling.wraps.insert(new, wraps);
        }
        reply
    });

    let error = run(&world, &laptop, &mut revoking).unwrap_err();

    assert_eq!(error, FlowError::StillChanging);
    assert_eq!(world.server.count("POST", "/v1/identity"), sent);
    // Only the target holds its keys, which is for the person to decide.
    let error = run(&world, &laptop, &mut revoking).unwrap_err();
    assert!(matches!(error, FlowError::KeysNotHeld(_)), "{error:?}");
}

#[test]
fn a_cancelled_revocation_gives_the_target_the_keys_it_missed() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let revoking = deciding(&world, &laptop, target);
    rotate(&world, &laptop).unwrap();
    let (_, missed) = phone.open_all(&world);
    assert!(missed > 0);

    // A cancel that is cut keeps the decision, so that it is done again.
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true if request.method == "POST" => Reply::error(503, "busy"),
            _ => reply,
        },
    );
    close(&world, &laptop, revoking).unwrap_err();
    world.honest_again();
    assert!(pending(&world, &laptop));
    let closed = close(&world, &laptop, saved_revocation(&world, &laptop));

    assert_eq!(closed, Ok(true));
    assert!(!pending(&world, &laptop));
    assert_eq!(phone.open_all(&world).1, 0);
}

#[test]
fn a_target_that_the_chain_revokes_gets_nothing_from_a_cancel() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let revoking = deciding(&world, &laptop, target);
    rotate(&world, &laptop).unwrap();
    let cutoffs = world.state().cutoffs();
    append_by(
        &mut world.state(),
        &laptop.keys(&world),
        id_of(&world, &laptop),
        IdentityOp::RevokeDevice {
            device_id: target,
            wipe: false,
            cutoffs,
        },
    );
    let sent = sent_wraps(&world);

    let closed = close(&world, &laptop, revoking);

    assert_eq!(closed, Ok(false));
    assert!(sent.lock().unwrap().iter().all(|w| !to_device(w, target)));
}

#[test]
fn a_cancel_reads_only_what_its_own_member_read() {
    let (world, laptop, phone, _) = with_phone();
    let (elsewhere, other, _) = account();
    let revoking = deciding(&world, &laptop, id_of(&world, &phone));

    let closed = revoking.close(
        &mut other.replica(&elsewhere),
        &mut other.session(&elsewhere),
    );

    assert_eq!(closed, Err(FlowError::NotMember));
    assert!(pending(&world, &laptop));
}

/// Another device revokes the target while the cancel passes it the keys: the
/// server then refuses the wraps, or had taken them just before.
#[test]
fn a_cancel_overtaken_by_a_revocation_keeps_the_decision() {
    for refused in [true, false] {
        let (world, laptop, phone, _) = with_phone();
        let tablet = join(&world, &laptop);
        let target = id_of(&world, &phone);
        let revoking = deciding(&world, &laptop, target);
        let (keys, signer) = (tablet.keys(&world), id_of(&world, &tablet));
        let mut done = false;
        world.tamper(move |state, request, reply| {
            if done || request.method != "POST" || !request.path.ends_with("/key-wraps") {
                return reply;
            }
            done = true;
            let cutoffs = state.cutoffs();
            let op = IdentityOp::RevokeDevice {
                device_id: target,
                wipe: true,
                cutoffs,
            };
            append_by(state, &keys, signer, op);
            match refused {
                true => Reply::error(422, "rejected"),
                false => reply,
            }
        });

        let closed = close(&world, &laptop, revoking);

        assert_eq!(closed, Ok(false), "refused: {refused}");
        assert!(pending(&world, &laptop), "refused: {refused}");
    }
}

/// The last save of a cancel reads what was sent from what is saved then.
#[test]
fn a_cancel_keeps_a_decision_that_was_sent_meanwhile() {
    let (world, laptop, phone, _) = with_phone();
    let revoking = deciding(&world, &laptop, id_of(&world, &phone));
    let flows = laptop.flows.clone();
    let next = world.state().identity.head().seq + 1;
    world.tamper(move |_, request, reply| {
        if request.method == "POST" && request.path.ends_with("/key-wraps") {
            let base = flows.load().unwrap();
            let mut saved = base.clone();
            saved.revocation.as_mut().unwrap().sent = Some(next);
            flows.save(&base, &saved).unwrap();
        }
        reply
    });

    let closed = close(&world, &laptop, revoking);

    assert_eq!(closed, Ok(false));
    assert!(pending(&world, &laptop));
}

/// The decision ends the approval of the target, which counts as ended: a value
/// of it does not take it up again once the decision is cancelled.
#[test]
fn an_approval_ended_by_a_decision_is_not_taken_up_after_its_cancel() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true if request.method == "POST" => Reply::error(503, "busy"),
            _ => reply,
        },
    );
    adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();
    world.honest_again();
    let target = laptop.host(&world).saved().unwrap().approval().unwrap().1;
    let revoking = deciding(&world, &laptop, target);
    assert_eq!(close(&world, &laptop, revoking), Ok(true));

    let again = adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .map(drop);

    assert_eq!(again, Err(FlowError::ApprovalStopped));
}
