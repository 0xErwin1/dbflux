//! More devices revoked after the first, by one decision.

use dbflux_sync_protocol::DeviceId;

use super::*;
use crate::Saved;

/// The laptop with two devices it approved.
fn three() -> (World, Machine, Machine, Machine) {
    let (world, laptop, _) = account();
    let phone = join(&world, &laptop);
    let tablet = join(&world, &laptop);

    (world, laptop, phone, tablet)
}

fn deciding_then(world: &World, by: &Machine, target: DeviceId, then: &[DeviceId]) -> Revoking {
    start(
        by.host(world),
        target,
        &mut by.replica(world),
        &mut by.session(world),
    )
    .unwrap()
    .revoke_then(false, then.to_vec())
    .unwrap()
}

/// As the application does: the value, then what is saved after it.
fn finish(world: &World, by: &Machine, mut revoking: Revoking) -> Vec<DeviceId> {
    let mut done = Vec::new();
    loop {
        done.push(run(world, by, &mut revoking).unwrap().device_id);
        match resumed(by.host(world)).unwrap() {
            Pending::Revocation(next) => revoking = *next,
            Pending::Nothing => return done,
            Pending::Running => panic!("no value is left"),
        }
    }
}

#[test]
fn each_device_of_the_decision_is_revoked_after_the_one_before_it() {
    let (world, laptop, phone, tablet) = three();
    let (first, second) = (id_of(&world, &phone), id_of(&world, &tablet));
    let revoking = deciding_then(&world, &laptop, first, &[second, first, second]);

    assert_eq!(finish(&world, &laptop, revoking), [first, second]);

    assert!(revoked(&world, first) && revoked(&world, second));
    assert!(!pending(&world, &laptop));
}

#[test]
fn one_that_is_revoked_already_counts_as_done() {
    let (world, laptop, phone, tablet) = three();
    let (first, second) = (id_of(&world, &phone), id_of(&world, &tablet));
    // Revoked by another between the question and the decision.
    let asking = start(
        laptop.host(&world),
        first,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    run(&world, &phone, &mut deciding(&world, &phone, second)).unwrap();
    let revoking = asking.revoke_then(false, vec![second]).unwrap();

    assert_eq!(finish(&world, &laptop, revoking), [first, second]);
    assert!(!pending(&world, &laptop));
}

#[test]
fn a_cut_at_any_request_keeps_the_rest_of_the_decision() {
    for done in [false, true] {
        for before in 0.. {
            let (world, laptop, phone, tablet) = three();
            let (first, second) = (id_of(&world, &phone), id_of(&world, &tablet));
            let mut revoking = deciding_then(&world, &laptop, first, &[second]);
            let mut replica = laptop.replica(&world);
            let mut session = laptop.session(&world);
            world.cut_after(before, done);
            let ran = revoking.run(&mut replica, &mut session);
            let reached = !world.cut_pending();
            assert!(ran.is_ok() || reached, "{ran:?}");
            drop(revoking);
            // Taken up as the next start does it.
            if let Pending::Revocation(again) = resumed(laptop.host(&world)).unwrap() {
                finish(&world, &laptop, *again);
            }

            assert!(
                revoked(&world, first) && revoked(&world, second),
                "{done} {before}"
            );
            if !reached {
                break;
            }
        }
    }
}

#[test]
fn closing_drops_the_devices_that_did_not_begin() {
    // Nothing of the first was sent: both are kept.
    let (world, laptop, phone, tablet) = three();
    let (first, second) = (id_of(&world, &phone), id_of(&world, &tablet));
    let revoking = deciding_then(&world, &laptop, first, &[second]);
    let closed = revoking
        .close(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();
    assert!(closed && !pending(&world, &laptop));

    // The first was sent and may be stored: it stays, without the second.
    let mut revoking = deciding_then(&world, &laptop, first, &[second]);
    world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    run(&world, &laptop, &mut revoking).unwrap_err();
    world.honest_again();
    let closed = revoking
        .close(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();
    assert!(!closed);
    let Pending::Revocation(again) = resumed(laptop.host(&world)).unwrap() else {
        panic!("the first stays");
    };

    assert_eq!(finish(&world, &laptop, *again), [first]);
    assert!(!revoked(&world, second));
}

#[test]
fn a_device_the_target_added_after_the_question_is_named() {
    let (world, laptop, phone, tablet) = three();
    let target = id_of(&world, &phone);
    let before = id_of(&world, &join(&world, &phone));
    let mut revoking = deciding_then(&world, &laptop, target, &[id_of(&world, &tablet)]);
    let after = id_of(&world, &join(&world, &phone));

    let first = run(&world, &laptop, &mut revoking).unwrap();
    assert_eq!(first.added_since, [after]);
    assert!(first.left.added.contains(&before));
}

#[test]
fn a_decision_saved_without_the_new_fields_is_still_read() {
    let (world, laptop, phone, _) = three();
    let target = id_of(&world, &phone);
    drop(deciding_then(&world, &laptop, target, &[]));
    let saved = laptop.host(&world).saved().unwrap();
    let mut text = serde_json::to_value(&saved).unwrap();
    let record = text["revocation"].as_object_mut().unwrap();
    record.remove("then");
    record.remove("known");

    let read: Saved = serde_json::from_value(text).unwrap();

    assert!(read.revocation.is_some());
}

fn added_meanwhile(world: &World, by: &Machine) -> Vec<DeviceId> {
    let saved = by.host(world).saved().unwrap();

    saved
        .notices()
        .iter()
        .filter_map(|notice| match notice {
            Notice::AddedMeanwhile { device_id, .. } => Some(*device_id),
            _ => None,
        })
        .collect()
}

#[test]
fn a_device_added_meanwhile_is_saved_with_the_end_and_once_for_the_decision() {
    let (world, laptop, phone, _) = three();
    let first = id_of(&world, &phone);
    let second = join(&world, &phone);
    let mut revoking = deciding_then(&world, &laptop, first, &[id_of(&world, &second)]);
    // Added by the second, so it descends from the first too.
    let after = id_of(&world, &join(&world, &second));

    run(&world, &laptop, &mut revoking).unwrap();
    assert_eq!(added_meanwhile(&world, &laptop), [after]);
    // Shown before the second device of the decision is revoked.
    let told = laptop.host(&world).saved().unwrap().notices().to_vec();
    for notice in &told {
        laptop.host(&world).notice_shown(notice).unwrap();
    }
    let Pending::Revocation(next) = resumed(laptop.host(&world)).unwrap() else {
        panic!("the second is saved");
    };
    finish(&world, &laptop, *next);

    assert_eq!(added_meanwhile(&world, &laptop), Vec::new());
}

#[test]
fn what_the_account_does_not_have_is_not_part_of_the_decision() {
    let (world, laptop, phone, tablet) = three();
    let (first, gone) = (id_of(&world, &phone), id_of(&world, &tablet));
    run(&world, &laptop, &mut deciding(&world, &laptop, gone)).unwrap();
    let unknown = DeviceId::new(uuid::Uuid::new_v4());
    let revoking = deciding_then(&world, &laptop, first, &[unknown, gone]);

    assert_eq!(finish(&world, &laptop, revoking), [first]);
    assert!(!pending(&world, &laptop));
}
