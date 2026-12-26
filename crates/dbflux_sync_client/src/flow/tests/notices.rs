//! What the person has to act on is still there at the next start.

use dbflux_sync_protocol::KeyCommitment;

use super::*;
use crate::{
    flow::{
        Notice, approve, join, leave, recover,
        resume::{Resumed, resume},
    },
    test_support::Reply,
};

/// Read as the next start reads it.
fn notices(world: &World, machine: &Machine) -> Vec<Notice> {
    machine.host(world).saved().unwrap().notices().to_vec()
}

fn shown(world: &World, machine: &Machine, notice: &Notice) {
    machine.host(world).notice_shown(notice).unwrap();
}

fn name() -> DeviceName {
    DeviceName::new("thinkpad").unwrap()
}

#[test]
fn a_join_that_was_dropped_at_a_start_is_told_until_it_was_shown() {
    let (world, _, _) = account();
    let new = Machine::default();
    drop(requesting(&world, &new));
    new.flows.fail_saves_after(Some(0));
    resume(new.host(&world), &new.copy).unwrap_err();
    new.flows.fail_saves_after(None);
    assert_eq!(notices(&world, &new), []);

    let Resumed::JoinDropped { device_id } = resume(new.host(&world), &new.copy).unwrap() else {
        panic!("expected the join to be dropped");
    };

    let told = Notice::JoinDropped { device_id };
    assert_eq!(notices(&world, &new), std::slice::from_ref(&told));
    assert!(matches!(
        resume(new.host(&world), &new.copy).unwrap(),
        Resumed::Nothing
    ));
    // It blocks no other flow, and stays beside it.
    drop(requesting(&world, &new));
    assert_eq!(notices(&world, &new), std::slice::from_ref(&told));
    new.flows.fail_saves_after(Some(0));
    new.host(&world).notice_shown(&told).unwrap_err();
    new.flows.fail_saves_after(None);
    assert_eq!(notices(&world, &new), std::slice::from_ref(&told));
    shown(&world, &new, &told);
    assert_eq!(notices(&world, &new), []);
}

#[test]
fn a_join_that_another_one_drops_is_told() {
    let (world, _, _) = account();
    let new = Machine::default();
    drop(requesting(&world, &new));
    let Some(crate::flow::Enrolling::Joining { device_id }) =
        new.host(&world).saved().unwrap().enrolling
    else {
        panic!("expected a join");
    };

    let second = join::start(
        new.host(&world),
        name(),
        DeviceSystem::Linux,
        Instant::now(),
        &new.copy,
    )
    .unwrap();

    assert_eq!(notices(&world, &new), [Notice::JoinDropped { device_id }]);
    // The person who stops a join is told nothing that is not on the screen.
    second.cancel(&new.copy).unwrap();
    assert_eq!(notices(&world, &new).len(), 1);
}

#[test]
fn an_abandoned_recovery_names_its_device_until_it_was_shown() {
    let (world, _, words) = account();
    let new = Machine::default();
    let unsent = recover::start(new.host(&world), EMAIL, &words).unwrap();
    assert_eq!(unsent.abandon(&new.copy), Ok(None));
    let mut flow = recover::start(new.host(&world), EMAIL, &words).unwrap();
    world.cut_after(6, true);
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    world.honest_again();

    let added = flow.abandon(&new.copy).unwrap().unwrap();

    let told = Notice::RecoveryAbandoned { device_id: added };
    assert_eq!(notices(&world, &new), std::slice::from_ref(&told));
    shown(&world, &new, &told);
    assert_eq!(notices(&world, &new), []);
}

#[test]
fn keys_a_recovery_could_not_open_are_told_until_they_were_shown() {
    let (world, laptop, words) = account();
    introduce_behind(
        &mut world.state(),
        &laptop.keys(&world),
        laptop.member(&world).device_id,
        &recovery_of(&words),
        Some(KeyCommitment::new([9; 32])),
    );
    let new = Machine::default();
    let mut flow = recover::start(new.host(&world), EMAIL, &words).unwrap();

    let done = flow.run(&new.copy).unwrap();

    let told = Notice::KeysNotRecovered {
        keys: done.unopened.clone(),
    };
    assert_eq!(done.unopened.len(), 1);
    assert!(matches!(
        resume(new.host(&world), &new.copy).unwrap(),
        Resumed::Member(_)
    ));
    assert_eq!(notices(&world, &new), std::slice::from_ref(&told));
    shown(&world, &new, &told);
    assert_eq!(notices(&world, &new), []);
}

/// An approval whose device was added and whose reply was not kept, or not sent.
fn stopped(world: &World, laptop: &Machine, path_end: &'static str) -> (String, approve::Adding) {
    let (_request, code) = requesting(world, &Machine::default());
    let mut adding = comparing(world, laptop, &code).codes_match();
    world.tamper(
        move |_, request, reply| match request.path.ends_with(path_end) {
            true if request.method != "GET" => Reply::error(503, "busy"),
            _ => reply,
        },
    );
    adding
        .run(&mut laptop.replica(world), &mut laptop.session(world))
        .unwrap_err();
    world.honest_again();

    (code, adding)
}

#[test]
fn an_expired_approval_names_its_device_until_it_was_shown() {
    for path_end in ["/key-wraps", "/reply"] {
        let (world, laptop, _) = account();
        let (code, mut adding) = stopped(&world, &laptop, path_end);
        let added = laptop.host(&world).saved().unwrap().approval().unwrap().1;
        world.state().enrolling.requests.clear();

        let error = match path_end {
            "/reply" => adding
                .run(&mut laptop.replica(&world), &mut laptop.session(&world))
                .map(|_| ())
                .unwrap_err(),
            _ => approve::start(laptop.host(&world), &mut laptop.session(&world), &code)
                .map(|_| ())
                .unwrap_err(),
        };

        assert_eq!(error, FlowError::Expired { added: Some(added) });
        let told = Notice::ApprovalExpired { device_id: added };
        assert_eq!(
            notices(&world, &laptop),
            std::slice::from_ref(&told),
            "{path_end}"
        );
        shown(&world, &laptop, &told);
        assert_eq!(notices(&world, &laptop), []);
    }
}

#[test]
fn an_approval_that_another_device_answered_names_the_devices() {
    let (world, laptop, _) = account();
    let (_, mut adding) = stopped(&world, &laptop, "/reply");
    let added = laptop.host(&world).saved().unwrap().approval().unwrap().1;
    world.tamper(move |state, request, reply| {
        if request.method != "PUT" || !request.path.ends_with("/reply") {
            return reply;
        }
        let theirs = state.enrolling.requests.values().next().unwrap().clone();
        state
            .enrolling
            .replies
            .insert(theirs.request_id, theirs.clone());
        Reply::error(409, "already_exists")
    });

    adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();

    let told = Notice::AnsweredByOther {
        device_id: added,
        also: None,
    };
    assert_eq!(notices(&world, &laptop), [told]);
}

#[test]
fn leaving_the_account_keeps_what_was_not_shown() {
    let (world, laptop, _) = account();
    let (code, _) = stopped(&world, &laptop, "/key-wraps");
    world.state().enrolling.requests.clear();
    approve::start(laptop.host(&world), &mut laptop.session(&world), &code)
        .map(|_| ())
        .unwrap_err();
    let told = notices(&world, &laptop);

    leave::forget(laptop.host(&world), &laptop.copy)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();

    assert_eq!(notices(&world, &laptop), told);
    // What was not shown belongs to no release channel and keeps none out.
    let nightly = Host::new(
        world.client.clone(),
        "nightly",
        laptop.keyring.clone(),
        laptop.flows.clone(),
    );
    assert_eq!(nightly.saved().unwrap().notices(), told);
    assert_eq!(nightly.require_free(), Ok(()));
}
