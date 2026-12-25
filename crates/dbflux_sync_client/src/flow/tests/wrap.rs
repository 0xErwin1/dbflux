use dbflux_sync_protocol::{DeviceId, IdentityOp, KeyCommitment, KeyRecipient, KeyWrap};

use super::*;
use crate::{
    ApiError, Refusal, Remedy,
    flow::{KeyFault, LostKey, wrap::wrap_missing},
    test_support::Reply,
};

fn run(world: &World, machine: &Machine) -> Result<Vec<LostKey>, FlowError> {
    wrap_missing(
        &machine.host(world),
        &mut machine.replica(world),
        &mut machine.session(world),
    )
}

/// The keys of the account that no device and no recovery got a wrap of but its
/// own, as a key introduced while a device was added leaves them.
fn keep_only_wraps_to(world: &World, device: DeviceId) {
    let mut state = world.state();
    let space_id = space_of(&state);
    let held = state.enrolling.wraps.get_mut(&space_id).unwrap();
    held.retain(|wrap| {
        matches!(wrap.recipient, KeyRecipient::Device { device_id, .. } if device_id == device)
    });
}

fn wraps_to_recovery(world: &World) -> usize {
    let state = world.state();
    let kem = state.identity.recovery_kem_public();

    wraps_of(&state)
        .iter()
        .filter(|wrap| {
            matches!(wrap.recipient, KeyRecipient::Recovery { recovery_kem_public, .. }
                if recovery_kem_public == kem)
        })
        .count()
}

#[test]
fn every_device_and_recovery_get_the_keys_they_lack() {
    let (world, laptop, words) = account();
    let phone = join(&world, &laptop);
    keep_only_wraps_to(&world, laptop.member(&world).device_id);
    assert_eq!(phone.open_all(&world), (0, 3));

    let lost = run(&world, &laptop).unwrap();

    assert_eq!(lost, Vec::new());
    assert_eq!(phone.open_all(&world), (3, 0));
    assert_eq!(wraps_to_recovery(&world), 3);
    let recovered = Machine::default();
    let done = crate::flow::recover::start(recovered.host(&world), EMAIL, &words)
        .unwrap()
        .run(&recovered.copy)
        .unwrap();
    assert!(done.unopened.is_empty());
}

#[test]
fn a_second_run_stores_nothing_more() {
    let (world, laptop, _) = account();
    let _phone = join(&world, &laptop);
    run(&world, &laptop).unwrap();
    let held = world.state().enrolling.wraps.clone();

    run(&world, &laptop).unwrap();

    assert_eq!(world.state().enrolling.wraps, held);
}

#[test]
fn a_key_this_device_cannot_open_is_reported_and_the_rest_is_wrapped() {
    let (world, laptop, words) = account();
    let phone = join(&world, &laptop);
    let bad = introduce_behind(
        &mut world.state(),
        &laptop.keys(&world),
        laptop.member(&world).device_id,
        &recovery_of(&words),
        Some(KeyCommitment::new([9; 32])),
    );
    keep_only_wraps_to(&world, laptop.member(&world).device_id);

    let lost = run(&world, &laptop).unwrap();

    assert_eq!(lost.len(), 1);
    assert_eq!((lost[0].key_id, lost[0].fault), (bad, KeyFault::Commitment));
    assert_eq!(phone.open_all(&world), (3, 1));
    assert_eq!(wraps_to_recovery(&world), 3);
}

#[test]
fn a_key_retired_meanwhile_does_not_stop_the_rest() {
    let (world, laptop, words) = account();
    let phone = join(&world, &laptop);
    let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
    introduce_behind(&mut world.state(), &keys, me, &recovery_of(&words), None);
    keep_only_wraps_to(&world, me);
    let mut once = true;
    world.tamper(move |state, request, reply| {
        // Between the pull and the first wraps.
        if once && request.method == "GET" && request.path.ends_with("/key-wraps") {
            once = false;
            retire_records_behind(state, &keys, me);
        }
        reply
    });

    let lost = run(&world, &laptop).unwrap();

    assert_eq!(lost, Vec::new());
    assert_eq!(phone.open_all(&world), (3, 0));
    assert_eq!(wraps_to_recovery(&world), 3);
}

#[test]
fn a_device_revoked_meanwhile_does_not_stop_the_rest() {
    let (world, laptop, _) = account();
    let phone = join(&world, &laptop);
    let tablet = join(&world, &laptop);
    let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
    let gone = phone.member(&world).device_id;
    keep_only_wraps_to(&world, me);
    let mut once = true;
    world.tamper(move |state, request, reply| {
        if once && request.method == "GET" && request.path.ends_with("/key-wraps") {
            once = false;
            let cutoffs = state.cutoffs();
            let op = IdentityOp::RevokeDevice {
                device_id: gone,
                wipe: false,
                cutoffs,
            };
            append_by(state, &keys, me, op);
        }
        reply
    });

    let lost = run(&world, &laptop).unwrap();

    assert_eq!(lost, Vec::new());
    assert_eq!(tablet.open_all(&world), (3, 0));
    assert_eq!(wraps_to_recovery(&world), 3);
}

#[test]
fn a_run_that_the_server_keeps_refusing_ends() {
    let (world, laptop, _) = account();
    let _phone = join(&world, &laptop);
    world.tamper(|_, request, reply| {
        match request.method == "POST" && request.path.ends_with("/key-wraps") {
            true => Reply::error(422, "rejected"),
            false => reply,
        }
    });

    let error = run(&world, &laptop).unwrap_err();

    assert_eq!(error, FlowError::Api(ApiError::Refused(Refusal::Rejected)));
    assert_eq!(error.remedy(), Remedy::Stop);
}

#[test]
fn a_copy_with_no_member_wraps_nothing() {
    let (world, laptop, _) = account();
    let other = Machine::default();

    let ran = wrap_missing(
        &other.host(&world),
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    );

    assert_eq!(ran, Err(FlowError::NotMember));
}

#[test]
fn a_list_the_server_refuses_does_not_keep_back_the_others() {
    let (world, laptop, _) = account();
    let phone = join(&world, &laptop);
    keep_only_wraps_to(&world, laptop.member(&world).device_id);
    let refused = phone.member(&world).device_id;
    world.tamper(move |state, request, reply| {
        if !(request.method == "POST" && request.path.ends_with("/key-wraps")) {
            return reply;
        }
        let wraps: Vec<KeyWrap> =
            serde_json::from_value(request.json()["key_wraps"].clone()).unwrap();
        let to_refused = |wrap: &KeyWrap| {
            matches!(wrap.recipient, KeyRecipient::Device { device_id, .. }
                if device_id == refused)
        };
        if !wraps.iter().any(to_refused) {
            return reply;
        }
        let space_id = space_of(state);
        let held = state.enrolling.wraps.get_mut(&space_id).unwrap();
        held.retain(|wrap| !to_refused(wrap));
        Reply::error(422, "rejected")
    });

    let error = run(&world, &laptop).unwrap_err();

    assert_eq!(error, FlowError::Api(ApiError::Refused(Refusal::Rejected)));
    assert_eq!(wraps_to_recovery(&world), 3);
}
