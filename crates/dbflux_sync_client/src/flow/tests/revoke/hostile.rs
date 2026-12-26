//! A server that hides a revocation, or takes it back.

use super::*;
use crate::{ApiError, PullError, error::ServerFault};

#[test]
fn a_revocation_the_server_takes_and_hides_is_not_believed() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let mut revoking = deciding(&world, &laptop, target);
    let before = world.state().clone();
    let sends = Arc::new(Mutex::new(0));
    let counted = sends.clone();
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            *counted.lock().unwrap() += 1;
            let sessions = state.clone();
            *state = before.clone();
            state.keep_sessions_of(sessions);
        }
        reply
    });

    let error = run(&world, &laptop, &mut revoking).unwrap_err();

    assert_eq!(
        error,
        FlowError::Api(ApiError::Server(ServerFault::Unexpected))
    );
    assert_eq!(*sends.lock().unwrap(), 1, "and not sent again");
    assert!(pending(&world, &laptop));
    assert!(rotate::resumed(laptop.host(&world)).unwrap().is_none());
}

#[test]
fn a_server_that_takes_the_revocation_back_leaves_the_rotation_due() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let mut revoking = deciding(&world, &laptop, target);
    let before = world.state().clone();
    run(&world, &laptop, &mut revoking).unwrap();
    let after = world.state().clone();
    *world.state() = before;
    world.state().keep_sessions_of(after);

    let error = rotate::resumed(laptop.host(&world))
        .unwrap()
        .unwrap()
        .run(
            &mut laptop.replica(&world),
            &mut laptop.session(&world),
            |_| {},
        )
        .unwrap_err();

    assert!(
        matches!(error, FlowError::Pull(PullError::Behind(_))),
        "{error:?}"
    );
    assert!(rotate::resumed(laptop.host(&world)).unwrap().is_some());
}
