//! The id of a record, told before any record has its header.

use dbflux_sync_protocol::KeyPurpose;
use serde_json::{Value, json};

use super::*;
use crate::{
    Remedy,
    flow::tests::deciding_revocation,
    test_support::{Reply, Request},
};

fn id_of(world: &World, machine: &Machine, local: &str) -> Result<RecordId, FlowError> {
    records(world, machine).record_id(
        &mut machine.replica(world),
        &mut machine.session(world),
        &header(local),
    )
}

#[test]
fn the_id_of_a_header_is_the_one_its_record_gets() {
    let (world, laptop, phone) = two();
    let before = id_of(&world, &laptop, "one").unwrap();

    pushed(&world, &phone, vec![put("one", b"1", 0)]);

    assert_eq!(record_id_of(&world, world.space_of(), 0), [before]);
    assert_eq!(read(&world, &laptop).records["one"].record_id, before);
    assert_eq!(id_of(&world, &phone, "one"), Ok(before));
    assert_ne!(id_of(&world, &laptop, "two"), Ok(before));
}

#[test]
fn a_device_without_the_record_ids_key_is_told_to_get_it() {
    let (world, laptop, _) = two();
    world.tamper(|state, request: &Request, reply| {
        if request.method != "GET" || !request.path.ends_with("/key-wraps") {
            return reply;
        }
        let space = state.spaces.values().next().unwrap();
        let ids = space
            .chain
            .unretired_keys()
            .into_iter()
            .find(|(_, purpose)| *purpose == KeyPurpose::RecordIds)
            .unwrap()
            .0;
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        let wraps: Vec<&Value> = body["key_wraps"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|wrap| wrap["key_id"] != json!(ids))
            .collect();
        Reply::json(json!({ "key_wraps": wraps }))
    });

    let refused = id_of(&world, &laptop, "one").unwrap_err();

    let FlowError::KeysNotHeld(lost) = &refused else {
        panic!("{refused:?}");
    };
    assert_eq!(lost.len(), 1);
    assert_eq!(refused.remedy(), Remedy::DecideAboutKeys);
}

/// The copy of the phone is from before its revocation: the call pulls.
#[test]
fn a_device_revoked_since_its_last_pull_is_told_as_by_the_other_calls() {
    let (world, laptop, phone) = two();
    deciding_revocation(&world, &laptop, &phone);
    let mut behind = phone.replica(&world);

    let told =
        records(&world, &phone).record_id(&mut behind, &mut phone.session(&world), &header("one"));

    assert_eq!(told, Err(FlowError::Revoked));
    let read = read_from(&world, &phone, 0).map(drop);
    assert_eq!(read, Err(FlowError::Revoked));
}
