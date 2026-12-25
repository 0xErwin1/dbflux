//! What happens between the wraps of a revocation, its entry and its answer.

use std::collections::BTreeSet;

use dbflux_sync_crypto::{SpaceKey, WrapRecipient};
use dbflux_sync_protocol::KeyId;
use uuid::Uuid;

use super::{acting::lone_key, *};
use crate::flow::{
    build::{Wrapper, author},
    keys::{Opener, open_keys},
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

    assert_eq!(revoking.close(&laptop.pulled(&world)), Ok(true));
}
