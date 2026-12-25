use super::*;

/// Cuts the connection at the request after `left` of a rotation, and goes on
/// with the same value or after a restart. `true` once no request is left.
fn under_a_cut(left: usize, done: bool, restart: bool) -> bool {
    let (world, laptop, _, _) = filled();
    let context = format!("cut {left}, done {done}, restart {restart}");
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let held = read(&world, &laptop);
    world.cut_after(left, done);

    match begin(&world, &laptop, Scope::Account) {
        Err(_) => {
            assert!(pending(&world, &laptop).is_none(), "{context}");
            assert_eq!(rotate(&world, &laptop), Ok(Rotated::default()), "{context}");
        }
        Ok(mut rotating) => {
            if run(&world, &laptop, &mut rotating).is_err() {
                assert!(pending(&world, &laptop).is_some(), "{context}");
                if restart {
                    rotating = pending(&world, &laptop).unwrap();
                }
                assert_eq!(
                    run(&world, &laptop, &mut rotating),
                    Ok(Rotated::default()),
                    "{context}"
                );
            }
        }
    }

    let unreached = world.cut_pending();
    assert_rotated(&world, &laptop, &before, &held, &context);
    assert!(pending(&world, &laptop).is_none(), "{context}");

    unreached
}

fn every_cut(done: bool, restart: bool) {
    for left in 0.. {
        if under_a_cut(left, done, restart) {
            break;
        }
    }
}

#[test]
fn a_rotation_goes_on_after_any_request_was_done_and_its_answer_lost() {
    every_cut(true, false);
}

#[test]
fn a_rotation_goes_on_after_any_request_was_lost() {
    every_cut(false, false);
}

#[test]
fn a_restart_after_any_done_request_ends_the_rotation() {
    every_cut(true, true);
}

#[test]
fn a_restart_after_any_lost_request_ends_the_rotation() {
    every_cut(false, true);
}

#[test]
fn a_rotation_goes_on_after_a_cut_at_any_save() {
    for wrote in [false, true] {
        for at in 0..2 {
            let (world, laptop, _, _) = filled();
            let context = format!("save {at}, wrote {wrote}");
            let space = world.space_of();
            let before = rotated_keys(&world.state(), space);
            let held = read(&world, &laptop);
            let posted = entry_posts(&world);
            let host = Host::new(
                world.client.clone(),
                "stable",
                laptop.keyring.clone(),
                Arc::new(Flaky {
                    inner: laptop.flows.clone(),
                    saves: AtomicUsize::new(0),
                    at,
                    wrote,
                }),
            );

            let ran = start(
                host,
                Scope::Account,
                &mut laptop.replica(&world),
                &mut laptop.session(&world),
            )
            .and_then(|mut rotating| {
                run(&world, &laptop, &mut rotating).or_else(|_| run(&world, &laptop, &mut rotating))
            });

            if ran.is_err() {
                match pending(&world, &laptop) {
                    Some(mut again) => {
                        run(&world, &laptop, &mut again).unwrap();
                    }
                    // Nothing was saved, so nothing was sent.
                    None => {
                        assert_eq!(entry_posts(&world), posted, "{context}");
                        continue;
                    }
                }
            }
            assert_rotated(&world, &laptop, &before, &held, &context);
            assert!(pending(&world, &laptop).is_none(), "{context}");
        }
    }
}
