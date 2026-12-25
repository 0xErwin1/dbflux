use super::*;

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
