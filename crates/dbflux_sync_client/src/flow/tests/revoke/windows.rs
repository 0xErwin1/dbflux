//! Two windows, and a value that outlives its account.

use dbflux_sync_protocol::IdentityEntry;

use super::*;
use crate::flow::tests::moved_to;
use crate::flow::{
    change,
    leave::{forget, turn_off},
};

#[test]
fn a_second_window_gets_no_second_value_of_a_revocation() {
    let (world, laptop, phone, _) = with_phone();
    let first = deciding(&world, &laptop, id_of(&world, &phone));

    let second = resumed(laptop.host(&world)).unwrap();

    assert!(matches!(second, Pending::Running), "{second:?}");
    drop(first);
    saved_revocation(&world, &laptop);
}

/// Another process on the same store is the only way for a value to remember
/// less than what is saved.
#[test]
fn closing_goes_by_what_is_saved_and_not_by_what_the_value_remembers() {
    let (world, laptop, phone, _) = with_phone();
    let revoking = deciding(&world, &laptop, id_of(&world, &phone));
    let base = laptop.flows.load().unwrap();
    let mut sent = base.clone();
    sent.revocation.as_mut().unwrap().sent = Some(world.state().identity.head().seq + 1);
    laptop.flows.save(&base, &sent).unwrap();

    let forgot = close(&world, &laptop, revoking).unwrap();

    assert!(!forgot, "a sent revocation was forgotten");
    assert!(pending(&world, &laptop));
}

/// The server stores an entry late: the refusal of a later one does not say
/// that the earlier one cannot be stored.
#[test]
fn a_refused_entry_does_not_hide_an_earlier_one_that_got_no_answer() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let mut revoking = deciding(&world, &laptop, target);
    let late: Arc<Mutex<Option<IdentityEntry>>> = Arc::default();
    let log = late.clone();
    let before = world.state().clone();
    world.tamper(move |state, request, reply| {
        if request.method != "POST" || request.path != "/v1/identity" {
            return reply;
        }
        let sessions = state.clone();
        *state = before.clone();
        state.keep_sessions_of(sessions);
        let mut held = log.lock().unwrap();
        match *held {
            Some(_) => Reply::error(422, "rejected"),
            None => {
                *held = Some(serde_json::from_value(request.json()["entry"].clone()).unwrap());
                Reply::dropped()
            }
        }
    });
    run(&world, &laptop, &mut revoking).unwrap_err();
    run(&world, &laptop, &mut revoking).unwrap_err();
    world.honest_again();

    assert!(!close(&world, &laptop, revoking).unwrap());

    let entry = late.lock().unwrap().take().unwrap();
    world.state().apply_identity(entry);
    run(&world, &laptop, &mut saved_revocation(&world, &laptop)).unwrap();
    assert!(rotate::resumed(laptop.host(&world)).unwrap().is_some());
}

#[test]
fn a_decision_after_the_account_was_forgotten_saves_nothing() {
    let (world, laptop, phone, _) = with_phone();
    let asking = start(
        laptop.host(&world),
        id_of(&world, &phone),
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    forget(laptop.host(&world), &laptop.copy)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();

    let before = laptop.host(&world).saved().unwrap();

    let error = asking.revoke(true).map(drop).unwrap_err();

    assert_eq!(error, FlowError::NotMember);
    assert_eq!(laptop.host(&world).saved().unwrap(), before);
}

#[test]
fn a_change_closed_after_forgetting_leaves_no_rotation() {
    let (world, laptop, words) = account();
    let change::Start::Ready(shown) = change::start(
        laptop.host(&world),
        &words,
        true,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap() else {
        panic!("expected the new words");
    };
    let new = shown.words().unwrap().to_string();
    let check = shown.written();
    let answer = asked(&new, check.positions());
    let mut changing = check.answer([&answer[0], &answer[1], &answer[2]]).unwrap();
    let done = changing
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();
    assert!(done.rotation_due);
    forget(laptop.host(&world), &laptop.copy)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();

    let before = laptop.host(&world).saved().unwrap();

    let error = changing.close().unwrap_err();

    assert_eq!(error, FlowError::NotMember);
    assert_eq!(laptop.host(&world).saved().unwrap(), before);
    let other = World::empty();
    create(&other, &laptop);
    turn_off(
        laptop.host(&other),
        &mut laptop.replica(&other),
        &mut laptop.session(&other),
    )
    .unwrap();
}

#[test]
fn values_of_a_forgotten_account_write_nothing_into_the_next_one() {
    let (world, laptop, _) = account();
    let phone = join(&world, &laptop);
    let mut rotating = rotate::start(
        laptop.host(&world),
        rotate::Scope::Account,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    let mut revoking = deciding(&world, &laptop, id_of(&world, &phone));
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    forget(laptop.host(&world), &laptop.copy)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();
    let other = World::empty();
    create(&other, &laptop);
    let requests = other.server.seen().len();
    let mut replica = laptop.replica(&other);
    let mut session = laptop.session(&other);
    moved_to(&world, &laptop);
    let saved = laptop.flows.json();

    let refused = [
        rotating.run(&mut replica, &mut session, |_| {}).map(drop),
        rotating.close().map(drop),
        revoking.run(&mut replica, &mut session).map(drop),
        revoking
            .close(&mut replica, &mut laptop.session(&world))
            .map(drop),
        adding.run(&mut replica, &mut session).map(drop),
    ];

    for (at, result) in refused.into_iter().enumerate() {
        assert_eq!(result, Err(FlowError::NotMember), "{at}");
    }
    assert_eq!(laptop.flows.json(), saved);
    assert_eq!(other.server.seen().len(), requests);
}

/// A target that takes every place: 32 devices and an identity chain of 900
/// entries. Its revocation is never refused for room.
#[test]
fn a_target_that_filled_the_account_and_its_chain_is_still_revoked() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let keys = phone.keys(&world);
    {
        let mut state = world.state();
        let mut active = Vec::new();
        while state.entries.len() < 900 {
            if state.identity.active_devices().count() == 32 {
                let cutoffs = state.cutoffs();
                let op = IdentityOp::RevokeDevice {
                    device_id: active.pop().unwrap(),
                    wipe: false,
                    cutoffs,
                };
                append_by(&mut state, &keys, target, op);
            }
            if state.entries.len() < 900 {
                let device = DeviceId::new(uuid::Uuid::new_v4());
                let op = IdentityOp::AddDevice {
                    device: DeviceKeys::generate().unwrap().entry(device),
                };
                append_by(&mut state, &keys, target, op);
                active.push(device);
            }
        }
    }

    let done = run(&world, &laptop, &mut deciding(&world, &laptop, target)).unwrap();

    assert!(revoked(&world, target));
    assert!(done.left.added.len() >= 29, "{}", done.left.added.len());
    rotate_all(&world, &laptop);
}
