//! A cut at every request and every save of a revocation.

use super::*;

/// Runs a revocation of the laptop by the phone, broken once by `break_it`, and
/// then to its end: with the same value, or as the next start would. `false`
/// if the cut was not reached.
fn broken_then_finished(restart: bool, break_it: impl FnOnce(&World, &Machine)) -> bool {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &laptop);
    let mut revoking = deciding(&world, &phone, target);
    let mut replica = phone.replica(&world);
    let mut session = phone.session(&world);
    break_it(&world, &phone);
    let first = revoking.run(&mut replica, &mut session);
    let reached = !world.cut_pending();
    phone.flows.fail_saves_after(None);

    if first.is_err() {
        if restart {
            drop(revoking);
            match resumed(phone.host(&world)).unwrap() {
                Pending::Revocation(mut again) => {
                    run(&world, &phone, &mut again).unwrap();
                }
                Pending::Nothing => assert!(revoked(&world, target)),
                Pending::Running => panic!("no value is left"),
            }
        } else {
            run(&world, &phone, &mut revoking).unwrap();
        }
    }

    assert!(revoked(&world, target));
    assert_eq!(world.state().entries.len(), 3, "it is appended once");
    assert!(!pending(&world, &phone));
    assert!(rotate::resumed(phone.host(&world)).unwrap().is_some());
    assert_eq!(phone.open_all(&world).1, 0);

    reached
}

#[test]
fn a_cut_at_any_request_ends_in_the_same_revocation() {
    for done in [false, true] {
        for restart in [false, true] {
            let requests = (0..)
                .take_while(|&before| {
                    broken_then_finished(restart, |world, _| {
                        world.cut_after(before, done);
                    })
                })
                .count();
            assert!(requests > 10, "{requests}");
        }
    }
}

#[test]
fn a_save_that_fails_ends_in_the_same_revocation() {
    for restart in [false, true] {
        for saves in 0..3 {
            broken_then_finished(restart, |_, phone| {
                phone.flows.fail_saves_after(Some(saves));
            });
        }
    }
}
