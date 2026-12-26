use dbflux_sync_protocol::KeyPurpose;
use serde_json::{Value, json};

use super::*;
use crate::{
    Remedy,
    flow::{
        rotate::{self, Scope},
        tests::deciding_revocation,
    },
    test_support::{Reply, Request},
};

fn commits(world: &World) -> usize {
    let space = world.space_of();
    world.state().spaces[&space].log.len()
}

fn refusal(world: &World, machine: &Machine) -> FlowError {
    let before = commits(world);
    let refused = push(world, machine, vec![put("blocked", b"b", 0)]).unwrap_err();

    assert_eq!(commits(world), before);
    refused
}

/// Does what the remedy of a due rotation says.
fn start_rotation(world: &World, machine: &Machine, remedy: Remedy) {
    let Remedy::StartRotation(space_id) = remedy else {
        panic!("{remedy:?}");
    };
    rotate::start(
        machine.host(world),
        Scope::Space(space_id),
        &mut machine.replica(world),
        &mut machine.session(world),
    )
    .unwrap()
    .run(
        &mut machine.replica(world),
        &mut machine.session(world),
        |_| {},
    )
    .unwrap();
}

fn finish_rotation(world: &World, machine: &Machine) {
    rotate::resumed(machine.host(world))
        .unwrap()
        .expect("a rotation is saved")
        .run(
            &mut machine.replica(world),
            &mut machine.session(world),
            |_| {},
        )
        .unwrap();
}

/// A laptop, and two more devices of which one is to be revoked.
fn three() -> (World, Machine, Machine, Machine) {
    let (world, laptop, phone) = two();
    let tablet = join(&world, &laptop);

    (world, laptop, phone, tablet)
}

#[test]
fn a_key_that_does_not_know_the_newest_revocation_takes_no_push() {
    let (world, laptop, phone, tablet) = three();
    deciding_revocation(&world, &phone, &tablet);

    let refused = refusal(&world, &laptop);

    assert_eq!(refused, FlowError::RotationDue(world.space_of()));
    start_rotation(&world, &laptop, refused.remedy());
    pushed(&world, &laptop, vec![put("blocked", b"b", 0)]);
}

#[test]
fn a_records_key_introduced_just_before_the_revocation_takes_no_push() {
    let (world, laptop, phone, tablet) = three();
    rotate::start(
        laptop.host(&world),
        Scope::Account,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    finish_rotation(&world, &laptop);
    deciding_revocation(&world, &phone, &tablet);
    {
        let space = world.space_of();
        let state = world.state();
        let chain = &state.spaces[&space].chain;
        let key = chain.newest_records_key(chain.head().seq).unwrap();
        // Its writer knew the chain up to the entry before the revocation.
        assert_eq!(
            chain.introducing_identity_seq(&key),
            state.identity.newest_revocation_seq().map(|seq| seq - 1)
        );
    }

    let refused = refusal(&world, &laptop);

    assert_eq!(refused, FlowError::RotationDue(world.space_of()));
}

#[test]
fn the_revoking_device_is_told_to_finish_its_rotation() {
    let (world, laptop, _, tablet) = three();
    deciding_revocation(&world, &laptop, &tablet);

    let refused = refusal(&world, &laptop);

    assert_eq!(refused, FlowError::RotationPending);
    assert_eq!(refused.remedy(), Remedy::FinishRotation);
    finish_rotation(&world, &laptop);
    pushed(&world, &laptop, vec![put("blocked", b"b", 0)]);
}

#[test]
fn a_rotation_that_was_asked_for_takes_no_push_under_the_old_key() {
    let (world, laptop, phone) = two();
    rotate::start(
        laptop.host(&world),
        Scope::Account,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();

    let refused = refusal(&world, &laptop);

    assert_eq!(refused, FlowError::RotationPending);
    // Another device is not told: nothing of this is in the chain.
    pushed(&world, &phone, vec![put("theirs", b"t", 0)]);
    finish_rotation(&world, &laptop);
    pushed(&world, &laptop, vec![put("blocked", b"b", 0)]);
}

#[test]
fn a_revocation_between_the_commit_and_its_push_is_told() {
    let (world, laptop, phone, tablet) = three();
    let mut records = records(&world, &laptop);
    let mut replica = laptop.replica(&world);
    let mut session = laptop.session(&world);
    let prepared = records
        .prepare(&mut replica, &mut session, &[put("one", b"1", 0)])
        .unwrap();
    deciding_revocation(&world, &phone, &tablet);

    let refused = records.send(prepared.commit.unwrap(), &mut replica, &mut session);

    assert_eq!(refused, Err(FlowError::RotationDue(world.space_of())));
    assert_eq!(commits(&world), 0);
}

#[test]
fn a_device_revoked_between_the_commit_and_its_push_is_told() {
    let (world, laptop, phone) = two();
    let mut records = records(&world, &phone);
    let mut replica = phone.replica(&world);
    let mut session = phone.session(&world);
    let prepared = records
        .prepare(&mut replica, &mut session, &[put("one", b"1", 0)])
        .unwrap();
    deciding_revocation(&world, &laptop, &phone);

    let refused = records.send(prepared.commit.unwrap(), &mut replica, &mut session);

    assert_eq!(refused, Err(FlowError::Revoked));
    assert_eq!(commits(&world), 0);
    let refused = refusal(&world, &phone);
    assert_eq!(
        (refused.clone(), refused.remedy()),
        (FlowError::Revoked, Remedy::LeaveRevoked)
    );
}

#[test]
fn a_device_without_the_newest_key_is_told_to_get_it() {
    let (world, laptop, _) = two();
    world.tamper(|state, request: &Request, reply| {
        if request.method != "GET" || !request.path.ends_with("/key-wraps") {
            return reply;
        }
        let space = state.spaces.values().next().unwrap();
        let newest = space
            .chain
            .newest_records_key(space.chain.head().seq)
            .unwrap();
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        let wraps: Vec<&Value> = body["key_wraps"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|wrap| request.query.is_empty() && wrap["key_id"] != json!(newest))
            .collect();
        Reply::json(json!({ "key_wraps": wraps }))
    });

    let refused = refusal(&world, &laptop);

    let FlowError::KeysNotHeld(lost) = &refused else {
        panic!("{refused:?}");
    };
    let space = world.space_of();
    let state = world.state();
    let records = state.spaces[&space]
        .chain
        .unretired_keys()
        .into_iter()
        .find(|(_, purpose)| *purpose == KeyPurpose::Records)
        .unwrap();
    assert_eq!(lost.len(), 1);
    assert_eq!(lost[0].key_id, records.0);
    assert_eq!(refused.remedy(), Remedy::DecideAboutKeys);
}
