//! The saved state knows the server it is on.

use std::time::Instant;

use dbflux_sync_protocol::{DeviceName, DeviceSystem};

use super::*;
use crate::flow::{
    Saved, join,
    leave::{forget, turn_off},
    recover,
    resume::{Resumed, resume},
};

/// What `machine` keeps, with another server than the one it was set up with.
fn elsewhere(machine: &Machine) -> (World, Host) {
    let other = World::empty();
    let host = Host::new(
        other.client.clone(),
        "stable",
        machine.keyring.clone(),
        machine.flows.clone(),
    );

    (other, host)
}

fn assert_on(world: &World, machine: &Machine) {
    let saved = machine.host(world).saved().unwrap();
    assert_eq!(saved.origin(), Some(world.client.origin()));
}

fn assert_refused_elsewhere(machine: &Machine) {
    let (other, host) = elsewhere(machine);

    assert_eq!(host.saved(), Err(FlowError::OtherServer));
    assert_eq!(
        resume(host.clone(), &machine.copy).map(drop),
        Err(FlowError::OtherServer)
    );
    assert_eq!(
        recover::start(host.clone(), EMAIL, "words").map(drop),
        Err(FlowError::OtherServer)
    );
    assert_eq!(
        join::start(
            host,
            DeviceName::new("thinkpad").unwrap(),
            DeviceSystem::Linux,
            Instant::now(),
            &machine.copy,
        )
        .map(drop),
        Err(FlowError::OtherServer)
    );
    assert_eq!(other.requests(), 0);
}

#[test]
fn a_member_and_a_restart_keep_the_server() {
    let (world, machine, _words) = account();

    assert_on(&world, &machine);
    assert!(matches!(
        resume(machine.host(&world), &machine.copy),
        Ok(Resumed::Member(_))
    ));
    assert_on(&world, &machine);
    assert_refused_elsewhere(&machine);
}

#[test]
fn a_cut_creation_keeps_the_server() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _words) = confirmed(machine.host(&world)).unwrap();
    world.cut_after(0, false);
    creating.run(&machine.copy).map(drop).unwrap_err();

    assert_on(&world, &machine);
    assert_refused_elsewhere(&machine);
}

#[test]
fn a_join_keeps_the_server_before_and_after_it_ends() {
    let (world, active, _words) = account();
    let new = Machine::default();
    let (request, _code) = requesting(&world, &new);

    assert_on(&world, &new);
    drop(request);
    let joined = crate::test_support::join(&world, &active);

    assert_on(&world, &joined);
    assert_refused_elsewhere(&joined);
}

#[test]
fn a_recovery_keeps_the_server() {
    let (world, _first, words) = account();
    let machine = Machine::default();
    let mut recovering = recover::start(machine.host(&world), EMAIL, &words).unwrap();
    recovering.run(&machine.copy).unwrap();

    assert_on(&world, &machine);
    assert_refused_elsewhere(&machine);
}

#[test]
fn turning_off_and_forgetting_the_account_forget_the_server() {
    for orderly in [true, false] {
        let (world, machine, _words) = account();
        let host = machine.host(&world);
        let leaving = match orderly {
            true => turn_off(
                host,
                &mut machine.replica(&world),
                &mut machine.session(&world),
            ),
            false => forget(host, &machine.copy),
        };
        leaving.unwrap().finish(&machine.copy).unwrap();

        let (_other, host) = elsewhere(&machine);
        assert_eq!(host.saved(), Ok(Saved::default()), "orderly {orderly}");
    }
}

#[test]
fn leaving_after_a_revocation_forgets_the_server() {
    let (world, active, _words) = account();
    let revoked = crate::test_support::join(&world, &active);
    let target = revoked.member(&world).device_id;
    crate::flow::revoke::start(
        active.host(&world),
        target,
        &mut active.replica(&world),
        &mut active.session(&world),
    )
    .unwrap()
    .revoke(false)
    .unwrap()
    .run(&mut active.replica(&world), &mut active.session(&world))
    .unwrap();
    let mut replica = revoked.replica(&world);
    replica.pull(&mut revoked.session(&world)).unwrap();

    crate::flow::leave::revoked(revoked.host(&world), &replica)
        .unwrap()
        .finish(&revoked.copy)
        .unwrap();

    let (_other, host) = elsewhere(&revoked);
    assert_eq!(host.saved(), Ok(Saved::default()));
}

#[test]
fn an_account_without_a_server_is_refused_as_unreadable() {
    let (world, machine, _words) = account();
    let saved = machine.flows.load().unwrap();
    let mut without = saved.clone();
    without.origin = None;
    machine.flows.save(&saved, &without).unwrap();

    let refused = machine.host(&world).saved();

    assert!(
        matches!(refused, Err(FlowError::Store(StoreError::Unreadable(_)))),
        "{refused:?}"
    );
}
