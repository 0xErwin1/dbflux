use dbflux_sync_crypto::RecoveryPhrase;

use super::*;
use crate::{
    Remedy,
    flow::resume::{Resumed, resume},
};

#[test]
fn resume_leaves_a_join_that_is_still_running() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();

    let while_waiting = resume(new.host(&world), &new.copy).unwrap();
    let reply = answered(&mut request);
    drop(request);
    let while_comparing = resume(new.host(&world), &new.copy).unwrap();
    let mut finishing = reply.codes_match();
    let while_finishing = resume(new.host(&world), &new.copy).unwrap();

    for resumed in [while_waiting, while_comparing, while_finishing] {
        assert!(matches!(resumed, Resumed::Running), "{resumed:?}");
    }
    finishing.run(&new.copy).unwrap();
    assert_eq!(new.open_all(&world), (3, 0));
}

#[test]
fn resume_leaves_a_creation_and_a_recovery_that_are_still_running() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, words) = confirmed(machine.host(&world)).unwrap();
    world.cut_after(0, false);
    creating.run(&machine.copy).unwrap_err();
    assert!(matches!(
        resume(machine.host(&world), &machine.copy).unwrap(),
        Resumed::Running
    ));
    creating.run(&machine.copy).unwrap();

    let new = Machine::default();
    let mut recovering = crate::flow::recover::start(new.host(&world), EMAIL, &words).unwrap();
    world.cut_after(0, false);
    recovering.run(&new.copy).map(|_| ()).unwrap_err();
    assert!(matches!(
        resume(new.host(&world), &new.copy).unwrap(),
        Resumed::Running
    ));
    drop(recovering);

    let resumed = resume(new.host(&world), &new.copy).unwrap();
    assert!(matches!(resumed, Resumed::Recover(_)));
    assert!(matches!(
        resume(new.host(&world), &new.copy).unwrap(),
        Resumed::Running
    ));
}

#[test]
fn another_release_channel_neither_drops_nor_resumes() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let phrase = RecoveryPhrase::generate().unwrap().words().to_string();
    drop(requesting(&world, &new));
    for machine in [&laptop, &new] {
        let nightly = Host::new(
            world.client.clone(),
            "nightly",
            machine.keyring.clone(),
            machine.flows.clone(),
        );
        let (saved, keys) = (machine.flows.json(), machine.keyring.names());
        let copy = machine.copy.messages();

        let resumed = resume(nightly.clone(), &machine.copy).unwrap_err();
        let recovering = crate::flow::recover::start(nightly.clone(), EMAIL, &phrase).unwrap_err();
        let closed = crate::flow::approve::close(&nightly).unwrap_err();

        assert_eq!(resumed, FlowError::OtherChannel);
        assert_eq!(recovering, FlowError::OtherChannel);
        assert_eq!(closed, FlowError::OtherChannel);
        assert_eq!(resumed.remedy(), Remedy::Stop);
        assert_eq!(machine.flows.json(), saved);
        assert_eq!(machine.keyring.names(), keys);
        assert_eq!(machine.copy.messages(), copy);
    }
}

#[test]
fn a_store_that_this_build_cannot_read_is_not_tried_again() {
    use crate::{
        flow::Remedy,
        replica::{OpenError, PullError},
    };

    let of_a_store = |error: StoreError| {
        [
            FlowError::Store(error.clone()),
            FlowError::Pull(PullError::Store(error.clone())),
            FlowError::Open(OpenError::Store(error)),
        ]
    };

    for error in of_a_store(StoreError::Unreadable("newer".to_owned())) {
        assert_eq!(error.remedy(), Remedy::Stop, "{error:?}");
    }
    for store in [StoreError::Changed, StoreError::Failed("disk".to_owned())] {
        for error in of_a_store(store) {
            assert_eq!(error.remedy(), Remedy::TryAgain, "{error:?}");
        }
    }
}
