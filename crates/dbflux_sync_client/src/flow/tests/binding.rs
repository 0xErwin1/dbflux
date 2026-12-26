//! A flow believes only what belongs to the member of its store.

use super::*;
use crate::{
    flow::{
        change,
        rotate::{Scope, resumed, start},
        wrap::wrap_missing,
    },
    test_support::Reply,
};

#[test]
fn a_rotation_ends_only_on_what_the_member_of_its_store_read() {
    let (world, laptop, _) = account();
    let (elsewhere, other, _) = account();
    let space = world.space_of();
    let mut rotating = start(
        laptop.host(&world),
        Scope::Space(space),
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    let saved = laptop.flows.json();
    let replicas = [
        (other.replica(&elsewhere), other.session(&elsewhere)),
        (laptop.replica(&world), other.session(&elsewhere)),
        (other.replica(&elsewhere), laptop.session(&world)),
    ];

    for (mut replica, mut session) in replicas {
        let ran = rotating.run(&mut replica, &mut session, |_| {});
        let wrapped = wrap_missing(&laptop.host(&world), &mut replica, &mut session);

        assert_eq!(ran, Err(FlowError::NotMember));
        assert_eq!(wrapped, Err(FlowError::NotMember));
        assert_eq!(laptop.flows.json(), saved);
    }
    assert!(resumed(laptop.host(&world)).unwrap().is_some());
}

#[test]
fn a_rotation_is_not_saved_from_the_spaces_of_another_account() {
    let (world, laptop, _) = account();
    let (elsewhere, other, _) = account();
    let saved = laptop.flows.json();

    let started = start(
        laptop.host(&world),
        Scope::Account,
        &mut other.replica(&elsewhere),
        &mut other.session(&elsewhere),
    )
    .map(|_| ());

    assert_eq!(started, Err(FlowError::NotMember));
    assert_eq!(laptop.flows.json(), saved);
}

/// The store gets another member between the two reads of `resumed`.
#[test]
fn a_change_is_resumed_only_for_the_member_it_was_looked_up_for() {
    let (world, laptop, words) = account();
    let shown = match change::start(
        laptop.host(&world),
        &words,
        false,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap()
    {
        change::Start::Ready(shown) => shown,
        other => panic!("{other:?}"),
    };
    let new = shown.words().unwrap().to_string();
    let check = shown.written();
    let answer = asked(&new, check.positions());
    let mut changing = check.answer([&answer[0], &answer[1], &answer[2]]).unwrap();
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/identity" if request.method == "POST" => Reply::dropped(),
        _ => reply,
    });
    changing
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();
    world.honest_again();
    drop(changing);
    assert!(laptop.host(&world).saved().unwrap().change.is_some());

    let flows = laptop.flows.clone();
    let host = stale_host(&world, &laptop, 0, move || {
        let base = flows.load().unwrap();
        let mut saved = base.clone();
        saved.member.as_mut().unwrap().device_id = DeviceId::new(uuid::Uuid::new_v4());
        flows.save(&base, &saved).unwrap();
    });

    let found = change::resumed(host).map(|_| ());

    assert_eq!(found, Err(FlowError::NotMember));
}
