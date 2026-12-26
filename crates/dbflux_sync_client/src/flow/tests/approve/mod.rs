use std::time::Instant;

use dbflux_sync_crypto::{CheckCode, DeviceKeys, EnrollmentKeys};
use dbflux_sync_protocol::{
    DeviceId, DeviceName, DeviceSystem, EnrollmentCode, EnrollmentRequest, IdentityOp,
    KeyCommitment,
};
use uuid::Uuid;

use super::*;
use crate::{
    ApiError, Refusal, Remedy,
    flow::{
        KeyFault,
        approve::{Added, Adding, close, start},
        join::{POLL_EVERY, Poll},
    },
    test_support::Reply,
};

mod closed;
mod reply;

fn run(world: &World, active: &Machine, adding: &mut Adding) -> Result<Added, FlowError> {
    adding.run(&mut active.replica(world), &mut active.session(world))
}

fn begin(world: &World, active: &Machine, code: &str) -> Result<Approve, FlowError> {
    start(active.host(world), &mut active.session(world), code)
}

fn posts(world: &World, path: &str) -> usize {
    world.server.count("POST", path)
}

/// A request under `code` for keys that are not the new device's.
fn other_request(world: &World, code: &str) -> (CheckCode, DeviceId) {
    let keys = EnrollmentKeys::from_code(&EnrollmentCode::parse(code).unwrap()).unwrap();
    let device_id = DeviceId::new(Uuid::new_v4());
    let request = EnrollmentRequest {
        device: DeviceKeys::generate().unwrap().entry(device_id),
        name: DeviceName::new("thinkpad").unwrap(),
        system: DeviceSystem::Linux,
    };
    let sealed = keys.seal_request(&request).unwrap();
    world
        .state()
        .enrolling
        .requests
        .insert(sealed.request_id, sealed);

    (CheckCode::of_request(&request).unwrap(), device_id)
}

#[test]
fn nothing_is_added_before_the_device_codes_are_confirmed() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());

    let compare = comparing(&world, &laptop, &code);

    assert_eq!(posts(&world, "/v1/identity"), 0);
    assert_eq!(compare.codes_differ(), Ok(None));
    assert_eq!(posts(&world, "/v1/identity"), 0);
    assert_eq!(devices(&world).len(), 1);
    assert_eq!(world.state().enrolling.replies.len(), 0);
}

#[test]
fn a_replaced_request_shows_another_code_and_only_the_confirmed_one_is_added() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (request, code) = requesting(&world, &new);
    let real = request.codes().unwrap().1.to_string();
    let compare = comparing(&world, &laptop, &code);
    // Swapped after the code was shown.
    let (swapped, swapped_id) = other_request(&world, &code);
    assert_ne!(swapped.to_string(), real);

    let added = run(&world, &laptop, &mut compare.codes_match()).unwrap();

    assert_ne!(added.device_id, swapped_id);
    assert!(!devices(&world).contains(&swapped_id));
}

#[test]
fn a_repeat_before_a_reply_was_kept_compares_the_request_it_fetched() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let shown = comparing(&world, &laptop, &code).check_code().to_string();
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true => Reply::error(503, "busy"),
            false => reply,
        },
    );
    run(&world, &laptop, &mut adding).unwrap_err();
    world.honest_again();
    let (_, swapped_id) = other_request(&world, &code);
    let first = devices(&world)
        .into_iter()
        .find(|id| *id != laptop.member(&world).device_id)
        .unwrap();

    let again = comparing(&world, &laptop, &code);

    assert_ne!(again.check_code().to_string(), shown);
    // The person says they differ: the device added before is named, to revoke.
    assert_eq!(again.codes_differ(), Ok(Some(first)));
    assert!(!devices(&world).contains(&swapped_id));
}

#[test]
fn a_request_that_does_not_open_adds_nothing() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let missing = start(
        laptop.host(&world),
        &mut laptop.session(&world),
        "0000000000000000000000000G",
    );
    assert_eq!(missing.unwrap_err(), FlowError::NoRequest);
    world
        .state()
        .enrolling
        .requests
        .values_mut()
        .for_each(|request| {
            request.nonce = dbflux_sync_protocol::Nonce::new([1; 24]);
        });

    let error = begin(&world, &laptop, &code).unwrap_err();

    assert_eq!(error, FlowError::NotThisCode);
    assert_eq!(error.remedy(), Remedy::EnterAgain);
    assert_eq!(posts(&world, "/v1/identity"), 0);
}

#[test]
fn a_key_introduced_meanwhile_is_passed_on_too() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    let keys = laptop.keys(&world);
    let me = laptop.member(&world).device_id;
    let recovery = recovery_of(&words);
    let mut once = true;
    world.tamper(move |state, request, reply| {
        if once && request.method == "POST" && request.path.ends_with("/key-wraps") {
            once = false;
            introduce_behind(state, &keys, me, &recovery, None);
        }
        reply
    });

    let added = run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &code).codes_match(),
    )
    .unwrap();

    assert_eq!(wraps_to_device(&world.state(), added.device_id), 4);
    world.honest_again();
    answered(&mut request).codes_match().run(&new.copy).unwrap();
    assert_eq!(new.open_all(&world), (4, 0));
    assert_same_state(&world, &laptop, &new);
}

#[test]
fn a_key_this_device_cannot_open_is_reported_and_the_rest_passed_on() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let (_request, code) = requesting(&world, &new);
    let keys = laptop.keys(&world);
    let me = laptop.member(&world).device_id;
    let bad = introduce_behind(
        &mut world.state(),
        &keys,
        me,
        &recovery_of(&words),
        Some(KeyCommitment::new([9; 32])),
    );

    let added = run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &code).codes_match(),
    )
    .unwrap();

    assert_eq!(added.unopened.len(), 1);
    assert_eq!(added.unopened[0].key_id, bad);
    assert_eq!(added.unopened[0].fault, KeyFault::Commitment);
    assert_eq!(wraps_to_device(&world.state(), added.device_id), 3);
}

/// The whole of a join and its approval with the connection lost once. A step
/// that fails runs again: the same value, or the approval started over.
fn join_under_a_cut(left: usize, done: bool, restart: bool) -> bool {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let mut session = laptop.session(&world);
    let mut replica = laptop.replica(&world);
    let now = Instant::now();
    let name = DeviceName::new("thinkpad").unwrap();
    let mut request =
        crate::flow::join::start(new.host(&world), name, DeviceSystem::Linux, now, &new.copy)
            .unwrap();
    world.cut_after(left, done);

    request.send(now).or_else(|_| request.send(now)).unwrap();
    let code = request.codes().unwrap().0.to_string();
    let begin = |session: &mut Session| start(laptop.host(&world), session, &code);
    let adding = |approve: Approve| match approve {
        Approve::Compare(compare) => compare.codes_match(),
        Approve::Resend(adding) => adding,
    };
    let mut flow = adding(
        begin(&mut session)
            .or_else(|_| begin(&mut session))
            .unwrap(),
    );
    let added = flow.run(&mut replica, &mut session).or_else(|_| {
        if restart {
            flow = adding(begin(&mut session).unwrap());
            replica = laptop.replica(&world);
        }
        flow.run(&mut replica, &mut session)
    });
    let added = added.unwrap();

    let poll = match request.poll(now) {
        Ok(poll) => poll,
        Err(_) => request.poll(now + POLL_EVERY).unwrap(),
    };
    let Poll::Answered(reply) = poll else {
        panic!("expected a reply");
    };
    assert_eq!(reply.check_code().to_string(), added.check_code.to_string());
    let mut finishing = reply.codes_match();
    finishing
        .run(&new.copy)
        .or_else(|_| finishing.run(&new.copy))
        .unwrap();

    let unreached = world.cut_pending();
    let context = format!("cut {left}, done {done}, restart {restart}");
    assert_eq!(devices(&world).len(), 2, "{context}");
    assert_eq!(new.open_all(&world), (3, 0), "{context}");
    assert_same_state(&world, &laptop, &new);

    unreached
}

#[test]
fn a_cut_after_any_request_of_a_join_and_its_approval_ends_in_the_same_state() {
    for done in [true, false] {
        for left in 0.. {
            if join_under_a_cut(left, done, false) {
                break;
            }
        }
    }
}

#[test]
fn an_approval_started_over_after_any_cut_ends_in_the_same_state() {
    for done in [true, false] {
        for left in 0.. {
            if join_under_a_cut(left, done, true) {
                break;
            }
        }
    }
}
