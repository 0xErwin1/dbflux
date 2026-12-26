//! A target that keeps acting while it is revoked, and who keeps the keys.

use std::collections::BTreeSet;

use dbflux_sync_protocol::{KeyId, SpaceOp};

use super::*;
use crate::{
    ApiError, Refusal,
    flow::{
        build::{Wrapper, author, space_entry},
        keys::{Opener, open_keys},
    },
};

/// The target holds a key of its own, which the laptop cannot open.
pub(super) fn lone_key(world: &World, phone: &Machine, words: &str) {
    let device = id_of(world, phone);
    introduce_behind(
        &mut world.state(),
        &phone.keys(world),
        device,
        &recovery_of(words),
        None,
    );
}

/// The target writes whenever a request of the laptop for `path` is answered,
/// unless the server holds its writes.
fn keeps_writing(world: &World, phone: &Machine, target: DeviceId, path: &'static str) {
    let writer = Writer::of(world, phone);
    let space = world.space_of();
    let mut number = 0;
    world.tamper(move |state, request, reply| {
        let stopped = state.held.contains(&target) || state.identity.revocation(&target).is_some();
        if request.path.ends_with(path) && !stopped {
            number += 1;
            let record = format!("late{number}");
            writer.push(state, space, &[(&record, Write::Body(b"late"))]);
        }
        reply
    });
}

#[test]
fn a_target_with_a_key_of_its_own_that_keeps_writing_is_held_and_asked_about() {
    for path in ["/key-wraps", "/v1/heads"] {
        let (world, laptop, phone, words) = with_phone();
        let target = id_of(&world, &phone);
        lone_key(&world, &phone, &words);
        keeps_writing(&world, &phone, target, path);
        let mut revoking = deciding(&world, &laptop, target);

        let error = run(&world, &laptop, &mut revoking).unwrap_err();

        assert_ne!(error.remedy(), Remedy::Stop, "{path}: {error:?}");
        if path == "/key-wraps" {
            assert!(matches!(error, FlowError::KeysNotHeld(_)), "{error:?}");
            assert!(world.state().held.contains(&target));
            revoking.give_up();
            run(&world, &laptop, &mut revoking).unwrap();
            assert!(revoked(&world, target));
        } else {
            assert_eq!(error, FlowError::StillChanging);
            assert!(revoking.close(&laptop.pulled(&world)).unwrap());
        }
    }
}

/// The keys of the target are retired and replaced before each wrap.
#[test]
fn a_target_that_retires_a_key_before_every_wrap_ends_in_run_it_again() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    let keys = phone.keys(&world);
    let recovery = recovery_of(&words);
    let mine = id_of(&world, &laptop);
    let laptop_entry = laptop.keys(&world).entry(mine);
    let plant = move |state: &mut State, keys: &DeviceKeys| {
        let key_id = introduce_behind(state, keys, target, &recovery, None);
        let space_id = space_of(state);
        let wraps: Vec<KeyWrap> = wraps_of(state)
            .iter()
            .filter(|wrap| wrap.key_id == key_id && to_device(wrap, target))
            .cloned()
            .collect();
        let (opened, _) = open_keys(
            &wraps,
            &state.spaces[&space_id].chain,
            &state.identity,
            &Opener::Device(target, keys),
            &BTreeSet::new(),
        );
        let writer = Wrapper {
            keys,
            sender: author(&state.identity, target),
        };
        let to = dbflux_sync_crypto::WrapRecipient::Device {
            account_id: state.account_id,
            device: &laptop_entry,
        };
        let wrap = writer
            .wrap(&state.spaces[&space_id].chain, &opened[0], to)
            .unwrap();
        state.store_wraps(space_id, vec![wrap]);
        key_id
    };
    let mut current = plant(&mut world.state(), &keys);
    let mut armed = false;
    let mut revoking = deciding(&world, &laptop, target);
    world.tamper(move |state, request, reply| {
        armed |= request.path == "/v1/heads";
        let reads = request.method == "GET" && request.path.ends_with("/key-wraps");
        if armed && reads && !state.held.contains(&target) {
            armed = false;
            retire_behind(state, &keys, target, current);
            current = plant(state, &keys);
        }
        reply
    });

    let error = run(&world, &laptop, &mut revoking).unwrap_err();

    assert_eq!(error, FlowError::StillChanging);
    assert_eq!(error.remedy(), Remedy::TryAgain);
}

fn retire_behind(state: &mut State, keys: &DeviceKeys, device: DeviceId, key_id: KeyId) {
    let space_id = space_of(state);
    let head = state.spaces[&space_id].chain.head();
    let op = SpaceOp::RetireKey { key_id };
    let entry = space_entry(keys, &space_id, author(&state.identity, device), head, op).unwrap();
    let identity = state.identity.clone();
    let space = state.spaces.get_mut(&space_id).unwrap();
    space
        .chain
        .extend(std::slice::from_ref(&entry), &identity)
        .unwrap();
    space.entries.push(entry);
}

#[test]
fn a_revocation_the_server_refused_for_nothing_can_be_cancelled() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let mut revoking = deciding(&world, &laptop, target);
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

    let error = run(&world, &laptop, &mut revoking).unwrap_err();

    world.honest_again();
    assert_eq!(error, FlowError::Api(ApiError::Refused(Refusal::Rejected)));
    assert!(revoking.close(&laptop.pulled(&world)).unwrap());
}

#[test]
fn the_first_entry_names_the_keys_the_person_gave_up() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    lone_key(&world, &phone, &words);
    let mut revoking = deciding(&world, &laptop, target);
    run(&world, &laptop, &mut revoking).unwrap_err();
    revoking.give_up();
    let lists = Arc::new(Mutex::new(Vec::new()));
    let log = lists.clone();
    world.tamper(move |_, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            log.lock()
                .unwrap()
                .push(request.json()["abandoned_keys"].clone());
        }
        reply
    });

    run(&world, &laptop, &mut revoking).unwrap();

    let lists = lists.lock().unwrap();
    assert_eq!(lists.len(), 1, "{lists:?}");
    assert_eq!(lists[0][0]["key_ids"].as_array().unwrap().len(), 1);
}

/// Of the devices only the tablet has the key, from the target, and the quota
/// keeps it from passing it on to the laptop.
#[test]
fn a_device_keeps_the_keys_it_only_had_from_the_target_of_another() {
    let (world, laptop, phone, words) = with_phone();
    let tablet = join(&world, &laptop);
    let (target, third) = (id_of(&world, &phone), id_of(&world, &tablet));
    let keys = phone.keys(&world);
    {
        let mut state = world.state();
        let key_id = introduce_behind(&mut state, &keys, target, &recovery_of(&words), None);
        let space_id = space_of(&state);
        let wraps: Vec<KeyWrap> = wraps_of(&state)
            .iter()
            .filter(|wrap| wrap.key_id == key_id && to_device(wrap, target))
            .cloned()
            .collect();
        let (opened, _) = open_keys(
            &wraps,
            &state.spaces[&space_id].chain,
            &state.identity,
            &Opener::Device(target, &keys),
            &BTreeSet::new(),
        );
        let entry = state.identity.device_entry(&third).unwrap().clone();
        let to = dbflux_sync_crypto::WrapRecipient::Device {
            account_id: state.account_id,
            device: &entry,
        };
        let wrap = Wrapper {
            keys: &keys,
            sender: author(&state.identity, target),
        }
        .wrap(&state.spaces[&space_id].chain, &opened[0], to)
        .unwrap();
        state.store_wraps(space_id, vec![wrap]);
        state.limits.wraps_spent = true;
    }
    assert_eq!(tablet.open_all(&world).1, 0);
    let _spent = wrap_missing(
        &tablet.host(&world),
        &mut tablet.replica(&world),
        &mut tablet.session(&world),
    );

    run(&world, &laptop, &mut deciding(&world, &laptop, target)).unwrap();

    assert_eq!(tablet.open_all(&world).1, 0);
}
