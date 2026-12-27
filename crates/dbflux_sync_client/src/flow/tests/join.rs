use std::time::{Duration, Instant};

use dbflux_sync_crypto::{CheckCode, EnrollmentKeys, generate_enrollment_code};
use dbflux_sync_protocol::{
    DeviceName, DeviceSystem, EnrollmentCode, IdentityOp, SealedEnrollment,
};

use super::*;
use crate::{
    Keyring, KeyringError, Remedy,
    flow::{
        approve::close,
        join::{CODE_LIFETIME, POLL_EVERY, start},
        resume::{Resumed, resume},
    },
    test_support::{Fault, Reply},
};

fn new_request(world: &World, machine: &Machine, now: Instant) -> JoinRequest {
    let name = DeviceName::new("thinkpad").unwrap();
    start(
        machine.host(world),
        name,
        DeviceSystem::Linux,
        now,
        &machine.copy,
    )
    .unwrap()
}

fn approve_code(world: &World, active: &Machine, code: &str) -> String {
    let added = comparing(world, active, code)
        .codes_match()
        .run(&mut active.replica(world), &mut active.session(world))
        .unwrap();
    close(&active.host(world)).unwrap();
    added.check_code.to_string()
}

fn replies(world: &World) -> String {
    format!("{:?}", world.state().enrolling.replies.keys())
}

#[test]
fn two_devices_join_and_hold_the_same_account() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    let device_code = request.codes().unwrap().1.to_string();

    let compare = comparing(&world, &laptop, &code);
    assert_eq!(compare.check_code().to_string(), device_code);
    assert_eq!(compare.name().as_str(), "thinkpad");
    assert_eq!(compare.system(), DeviceSystem::Linux);
    let added = compare
        .codes_match()
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();
    let reply = answered(&mut request);
    assert_eq!(reply.check_code().to_string(), added.check_code.to_string());
    let (member, _) = reply.codes_match().run(&new.copy).unwrap();

    assert_eq!(member.device_id, added.device_id);
    assert_eq!(added.unopened, []);
    assert_eq!(new.member(&world), member);
    assert_eq!(new.open_all(&world), (3, 0));
    assert_eq!(new.keyring.names().len(), 1);
    assert!(new.keyring.names()[0].contains(&member.account_id.to_string()));
    assert_same_state(&world, &laptop, &new);
}

#[test]
fn nothing_is_fetched_or_used_before_the_account_codes_are_confirmed() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let before = world.server.seen().len();

    let reply = answered(&mut request);

    let asked = &world.server.seen()[before..];
    assert_eq!(asked.len(), 1);
    assert!(asked[0].path.ends_with("/reply"));
    assert_eq!(new.copy.appends(), 0);
    assert!(new.keyring.names()[0].contains(":joining:"));

    reply.codes_differ(&new.copy).unwrap();
    assert!(new.keyring.names().is_empty());
    assert!(!new.flows.json().contains("Joining"));
    assert_eq!(world.server.seen().len(), before + 1);
}

#[test]
fn codes_appear_only_once_the_server_has_the_request() {
    let world = World::empty();
    let new = Machine::default();
    let now = Instant::now();
    let mut request = new_request(&world, &new, now);
    assert!(request.codes().is_none());
    assert_eq!(request.poll(now).unwrap_err(), FlowError::NoRequest);
    world.cut_after(0, true);

    request.send(now).unwrap_err();
    assert!(request.codes().is_none());
    request.send(now).unwrap();

    assert!(request.codes().is_some());
    let bodies: Vec<_> = world.server.seen().into_iter().map(|r| r.body).collect();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0], bodies[1]);
}

#[test]
fn a_request_the_server_refuses_because_one_exists_shows_no_code() {
    let world = World::empty();
    let new = Machine::default();
    let now = Instant::now();
    let mut request = new_request(&world, &new, now);
    world.tamper(|_, _, _| Reply::error(409, "already_exists"));

    let error = request.send(now).unwrap_err();

    assert_eq!(error, FlowError::CodeTaken);
    assert_eq!(error.remedy(), Remedy::StartOver);
    assert!(request.codes().is_none());
    request.cancel(&new.copy).unwrap();
    assert!(new.keyring.names().is_empty());
}

#[test]
fn polling_keeps_its_interval_and_ends_with_the_code() {
    let world = World::empty();
    let new = Machine::default();
    let now = Instant::now();
    let mut request = new_request(&world, &new, now);
    request.send(now).unwrap();
    let polls = || {
        world
            .server
            .seen()
            .iter()
            .filter(|r| r.method == "GET")
            .count()
    };
    let waiting = |poll: Poll| match poll {
        Poll::Waiting {
            retry_in,
            expires_in,
        } => (retry_in, expires_in),
        Poll::Answered(_) => panic!("nobody answered"),
    };

    let first = waiting(request.poll(now).unwrap());
    assert_eq!(first, (POLL_EVERY, CODE_LIFETIME));
    let early = waiting(request.poll(now + Duration::from_millis(500)).unwrap());
    assert_eq!(early.0, Duration::from_millis(1500));
    assert_eq!(polls(), 1);

    world.tamper(|_, _, _| Reply::error(429, "too_many_requests").header("Retry-After", "30"));
    let asked = waiting(request.poll(now + POLL_EVERY).unwrap());
    assert_eq!(asked.0, Duration::from_secs(30));
    waiting(request.poll(now + Duration::from_secs(31)).unwrap());
    assert_eq!(polls(), 2);
    world.honest_again();
    waiting(request.poll(now + Duration::from_secs(32)).unwrap());
    assert_eq!(polls(), 3);

    let late = request.poll(now + CODE_LIFETIME).unwrap_err();
    assert_eq!(late, FlowError::Expired { added: None });
    assert_eq!(polls(), 3);
    assert_eq!(
        request.send(now + CODE_LIFETIME),
        Err(FlowError::Expired { added: None })
    );
}

/// A reply sealed by someone who has the code: it opens, so only the person can
/// tell, by the account code.
fn forged(state: &State, code: &str, change: bool) -> SealedEnrollment {
    let code = EnrollmentCode::parse(code).unwrap();
    let code = if change {
        generate_enrollment_code().unwrap()
    } else {
        code
    };
    let keys = EnrollmentKeys::from_code(&code).unwrap();
    let mut head = state.identity.head();
    head.seq += 1;
    keys.seal_reply(&dbflux_sync_protocol::EnrollmentReply {
        account_id: state.account_id,
        identity_head: head,
        spaces: Vec::new(),
    })
    .unwrap()
}

#[test]
fn a_replaced_reply_is_refused_or_has_another_code() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    let shown = approve_code(&world, &laptop, &code);
    let real = world.state().enrolling.replies.clone();
    let id = *real.keys().next().unwrap();

    let mut other = forged(&world.state(), &code, true);
    other.request_id = id;
    world.state().enrolling.replies.insert(id, other);
    let refused = request.poll(Instant::now()).unwrap_err();
    assert_eq!(refused, FlowError::ReplyRefused);
    assert_eq!(refused.remedy(), Remedy::StartOver);

    let invented = forged(&world.state(), &code, false);
    world.state().enrolling.replies.insert(id, invented);
    let reply = request.poll(Instant::now() + POLL_EVERY).unwrap();
    let Poll::Answered(reply) = reply else {
        panic!("expected a reply");
    };
    assert_ne!(reply.check_code().to_string(), shown);
    // Confirmed all the same, the chains do not reach what it names.
    let mut finishing = reply.codes_match();
    let error = finishing.run(&new.copy).unwrap_err();
    assert_eq!(error, FlowError::ReplyRefused);
    assert_eq!(error.remedy(), Remedy::StartOver);
    assert_eq!(new.copy.appends(), 0, "{}", replies(&world));
    assert!(new.keyring.names().is_empty());
}

#[test]
fn a_reply_of_another_account_stores_nothing_and_drops_the_keys() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let reply = answered(&mut request);
    // The server now shows a chain that does not add this device.
    {
        let mut state = world.state();
        state.entries.truncate(1);
        let account_id = state.account_id;
        state.identity =
            dbflux_sync_verify::IdentityChain::genesis(account_id, &state.entries[0]).unwrap();
    }

    let error = reply.codes_match().run(&new.copy).unwrap_err();

    assert_eq!(error, FlowError::ReplyRefused);
    assert_eq!(error.remedy(), Remedy::StartOver);
    assert_eq!(new.copy.appends(), 0);
    assert!(new.keyring.names().is_empty());
    assert!(!new.flows.json().contains("Joined"));
}

#[test]
fn a_device_revoked_before_its_first_pull_is_told_and_drops_everything() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let reply = answered(&mut request);
    let keys = laptop.keys(&world);
    let signer = laptop.member(&world).device_id;
    let target = *devices(&world).iter().find(|id| **id != signer).unwrap();
    {
        let mut state = world.state();
        let cutoffs = state.cutoffs();
        let op = IdentityOp::RevokeDevice {
            device_id: target,
            wipe: false,
            cutoffs,
        };
        append_by(&mut state, &keys, signer, op);
    }

    let error = reply.codes_match().run(&new.copy).unwrap_err();

    assert_eq!(error, FlowError::RevokedWhileJoining);
    assert!(new.keyring.names().is_empty());
    assert!(!new.flows.json().contains("Joined"));
    assert!(new.host(&world).saved().unwrap().member().is_none());
}

#[test]
fn a_restart_before_the_confirmation_drops_the_join() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    drop(request);

    let Resumed::JoinDropped { device_id } = resume(new.host(&world), &new.copy).unwrap() else {
        panic!("expected the join to be dropped");
    };

    assert!(devices(&world).contains(&device_id));
    assert!(new.keyring.names().is_empty());
    assert!(matches!(
        resume(new.host(&world), &new.copy).unwrap(),
        Resumed::Nothing
    ));
}

#[test]
fn a_cut_after_the_confirmation_is_resumed_with_the_reply_as_anchor() {
    for done in [true, false] {
        for left in 0.. {
            let (world, laptop, _) = account();
            let new = Machine::default();
            let (mut request, code) = requesting(&world, &new);
            approve_code(&world, &laptop, &code);
            let mut finishing = answered(&mut request).codes_match();
            world.cut_after(left, done);
            let first = finishing.run(&new.copy);
            drop((request, finishing));

            if first.is_err() {
                let Resumed::Join(mut finishing) = resume(new.host(&world), &new.copy).unwrap()
                else {
                    panic!("expected the join to resume");
                };
                finishing.run(&new.copy).unwrap();
            }

            let unreached = world.cut_pending();
            assert_same_state(&world, &laptop, &new);
            assert_eq!(new.keyring.names().len(), 1);
            if unreached {
                break;
            }
        }
    }
}

#[test]
fn a_keyring_that_fails_stops_a_join_before_anything_is_sent() {
    for (fault, expected) in [
        (
            Fault::Missing,
            FlowError::Keyring(KeyringError::Unavailable),
        ),
        (Fault::LosesWrites, FlowError::KeyringNotKept),
    ] {
        let world = World::empty();
        let new = Machine::default();
        new.keyring.fail_after(0, fault);
        let name = DeviceName::new("thinkpad").unwrap();

        let error = start(
            new.host(&world),
            name,
            DeviceSystem::Linux,
            Instant::now(),
            &new.copy,
        )
        .unwrap_err();

        assert_eq!(error, expected);
        assert!(world.server.seen().is_empty());
    }
}

#[test]
fn a_keyring_that_fails_while_filing_the_keys_is_tried_again() {
    for fault in [Fault::Locked, Fault::LosesWrites] {
        for left in 0..4 {
            let (world, laptop, _) = account();
            let new = Machine::default();
            let (mut request, code) = requesting(&world, &new);
            approve_code(&world, &laptop, &code);
            let mut finishing = answered(&mut request).codes_match();
            new.keyring.fail_after(left, fault);
            let before = world.server.seen().len();

            let first = finishing.run(&new.copy);
            drop((request, finishing));
            if first.is_err() {
                assert_eq!(world.server.seen().len(), before, "{fault:?} at {left}");
                new.keyring.heal();
                let Resumed::Join(mut finishing) = resume(new.host(&world), &new.copy).unwrap()
                else {
                    panic!("expected the join to resume");
                };
                finishing.run(&new.copy).unwrap();
            }
            new.keyring.heal();

            assert_eq!(new.open_all(&world), (3, 0), "{fault:?} at {left}");
        }
    }
}

#[test]
fn the_code_and_the_keys_stay_out_of_debug_and_of_the_saved_state() {
    let world = World::empty();
    let new = Machine::default();
    let (request, code) = requesting(&world, &new);

    let text = format!("{request:?}{}", new.flows.json());

    assert!(!text.contains(&code));
    for secret in new.keyring.values() {
        assert!(!text.contains(&secret));
    }
    // The device code is not the enrollment code.
    let shown: CheckCode = request.codes().unwrap().1;
    assert_ne!(shown.to_string(), code);
}

#[test]
fn a_confirmed_join_that_cannot_finish_can_be_dropped() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let mut finishing = answered(&mut request).codes_match();
    world.tamper(|_, _, _| Reply::error(503, "busy"));
    finishing.run(&new.copy).unwrap_err();

    finishing.cancel(&new.copy).unwrap();

    assert!(new.keyring.names().is_empty());
    assert!(matches!(
        resume(new.host(&world), &new.copy).unwrap(),
        Resumed::Nothing
    ));
}

#[test]
fn a_join_can_start_again_once_the_keyring_is_fixed() {
    for fault in [Fault::Locked, Fault::LosesWrites] {
        for left in 0..2 {
            let world = World::empty();
            let new = Machine::default();
            new.keyring.fail_after(left, fault);
            let now = Instant::now();
            let name = || DeviceName::new("thinkpad").unwrap();
            let host = || new.host(&world);
            if start(host(), name(), DeviceSystem::Linux, now, &new.copy).is_ok() {
                continue;
            }
            new.keyring.heal();

            start(host(), name(), DeviceSystem::Linux, now, &new.copy).unwrap();

            assert_eq!(new.keyring.names().len(), 1, "{fault:?} at {left}");
        }
    }
}

/// A join that was approved and whose first pull was stored, and then could not
/// be finished.
fn joined_and_pulled(world: &World, laptop: &Machine) -> (Machine, crate::flow::join::Finishing) {
    let new = Machine::default();
    let (mut request, code) = requesting(world, &new);
    approve_code(world, laptop, &code);
    let mut finishing = answered(&mut request).codes_match();
    new.flows.fail_saves_after(Some(1));
    finishing.run(&new.copy).unwrap_err();
    new.flows.fail_saves_after(None);
    assert!(new.copy.appends() > 0);

    (new, finishing)
}

#[test]
fn a_join_cancelled_after_its_pull_leaves_an_empty_copy() {
    let (world, laptop, _) = account();
    let (new, finishing) = joined_and_pulled(&world, &laptop);

    finishing.cancel(&new.copy).unwrap();

    assert_eq!(new.copy.messages(), crate::Messages::default());
    assert!(new.keyring.names().is_empty());
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    answered(&mut request).codes_match().run(&new.copy).unwrap();
    assert_eq!(new.open_all(&world), (3, 0));
}

#[test]
fn a_copy_that_cannot_be_cleared_keeps_the_record() {
    let (world, laptop, _) = account();
    let (new, finishing) = joined_and_pulled(&world, &laptop);
    new.copy.fail_clears(true);

    let error = finishing.cancel(&new.copy).unwrap_err();

    assert!(matches!(error, FlowError::Store(_)));
    assert!(new.keyring.names().is_empty());
    assert!(new.flows.json().contains("Joined"));
    new.copy.fail_clears(false);
    let Resumed::Join(finishing) = resume(new.host(&world), &new.copy).unwrap() else {
        panic!("expected the join to resume");
    };
    finishing.cancel(&new.copy).unwrap();
    assert!(!new.flows.json().contains("Joined"));
}

#[test]
fn a_member_is_never_dropped() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let mut finishing = answered(&mut request).codes_match();
    finishing.run(&new.copy).unwrap();
    let (keys, copy) = (new.keyring.names(), new.copy.messages());

    let error = finishing.cancel(&new.copy).unwrap_err();

    assert_eq!(error, FlowError::InProgress);
    assert_eq!(new.keyring.names(), keys);
    assert_eq!(new.copy.messages(), copy);
}

#[test]
fn a_refused_join_run_again_does_not_take_the_copy() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let keys = laptop.keys(&world);
    let signer = laptop.member(&world).device_id;
    let target = *devices(&world).iter().find(|id| **id != signer).unwrap();
    {
        let mut state = world.state();
        let cutoffs = state.cutoffs();
        let op = IdentityOp::RevokeDevice {
            device_id: target,
            wipe: false,
            cutoffs,
        };
        append_by(&mut state, &keys, signer, op);
    }
    let mut finishing = answered(&mut request).codes_match();
    finishing.run(&new.copy).unwrap_err();

    let again = finishing.run(&new.copy).map(|_| ()).unwrap_err();

    assert_eq!(again, FlowError::InProgress);
    assert!(!new.flows.json().contains("Joined"));
    requesting(&world, &new);
}

#[test]
fn a_request_is_not_sent_without_the_keys_it_names() {
    let world = World::empty();
    let now = Instant::now();
    let gone = Machine::default();
    let mut without = new_request(&world, &gone, now);
    gone.keyring
        .delete(&gone.host(&world).joining_key(joining_device(&gone)))
        .unwrap();
    let other = Machine::default();
    let mut replaced = new_request(&world, &other, now);
    other
        .keyring
        .replace_all(&DeviceKeys::generate().unwrap().export());

    for request in [&mut without, &mut replaced] {
        assert_eq!(request.send(now), Err(FlowError::KeysGone));
        assert!(request.codes().is_none());
    }
    assert!(world.server.seen().is_empty());
}

fn joining_device(machine: &Machine) -> DeviceId {
    match crate::FlowStore::load(&*machine.flows).unwrap().enrolling {
        Some(crate::flow::Enrolling::Joining { device_id, .. }) => device_id,
        other => panic!("{other:?}"),
    }
}

/// A join whose codes matched, approved, and cut in the first pull. The request
/// that started it still lives.
fn cut_join(
    world: &World,
    laptop: &Machine,
    new: &Machine,
) -> (JoinRequest, crate::flow::join::Finishing) {
    let (mut request, code) = requesting(world, new);
    approve_code(world, laptop, &code);
    let mut finishing = answered(&mut request).codes_match();
    world.cut_after(0, false);
    finishing.run(&new.copy).unwrap_err();

    (request, finishing)
}

#[test]
fn an_old_request_cancelled_after_the_join_went_on_drops_nothing() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (request, mut finishing) = cut_join(&world, &laptop, &new);
    let (saved, keys) = (new.flows.json(), new.keyring.names());

    let error = request.cancel(&new.copy).unwrap_err();

    assert_eq!(error, FlowError::InProgress);
    assert_eq!(error.remedy(), Remedy::Resume);
    assert_eq!((new.flows.json(), new.keyring.names()), (saved, keys));
    finishing.run(&new.copy).unwrap();
    assert_eq!(new.open_all(&world), (3, 0));
}

#[test]
fn an_old_reply_that_differs_after_the_join_went_on_drops_nothing() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let old = answered(&mut request);
    let mut finishing = answered(&mut request).codes_match();
    world.cut_after(0, false);
    finishing.run(&new.copy).unwrap_err();
    let (saved, keys) = (new.flows.json(), new.keyring.names());

    let error = old.codes_differ(&new.copy).unwrap_err();

    assert_eq!(error, FlowError::InProgress);
    assert_eq!((new.flows.json(), new.keyring.names()), (saved, keys));
    finishing.run(&new.copy).unwrap();
    assert_eq!(new.open_all(&world), (3, 0));
}

#[test]
fn a_join_cannot_finish_while_it_is_being_dropped() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let mut finishing = answered(&mut request).codes_match();
    let ran = std::sync::Arc::new(std::sync::Mutex::new(None));
    let (out, copy) = (ran.clone(), new.copy.clone());
    let dropping = HookedCopy::new(new.copy.clone(), At::Clear, move || {
        *out.lock().unwrap() = Some(finishing.run(&copy).map(|_| ()));
    });

    request.cancel(&dropping).unwrap();

    assert_eq!(*ran.lock().unwrap(), Some(Err(FlowError::InProgress)));
    assert!(new.host(&world).saved().unwrap().member().is_none());
    assert!(new.keyring.names().is_empty());
    assert_eq!(new.copy.messages(), crate::Messages::default());
}

#[test]
fn a_cancel_while_the_join_is_finishing_answers_at_once() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let differs = answered(&mut request);
    let cancelled = answered(&mut request).codes_match();
    let mut second = answered(&mut request).codes_match();
    let mut finishing = answered(&mut request).codes_match();
    let (at_append, appending) = std::sync::mpsc::channel();
    let (go_on, may_go_on) = std::sync::mpsc::channel::<()>();
    let copy = HookedCopy::new(new.copy.clone(), At::Append(0), move || {
        at_append.send(()).unwrap();
        // A bound, so that a call that waits for this run fails the test.
        may_go_on.recv_timeout(Duration::from_secs(60)).ok();
    });

    std::thread::scope(|scope| {
        let running = scope.spawn(|| finishing.run(&copy).map(|(member, _)| member));
        appending.recv_timeout(Duration::from_secs(60)).unwrap();

        assert_eq!(request.cancel(&new.copy), Err(FlowError::InProgress));
        assert_eq!(differs.codes_differ(&new.copy), Err(FlowError::InProgress));
        assert_eq!(cancelled.cancel(&new.copy), Err(FlowError::InProgress));
        assert_eq!(
            second.run(&new.copy).map(|_| ()),
            Err(FlowError::InProgress)
        );
        assert!(!running.is_finished());

        go_on.send(()).unwrap();
        running.join().unwrap().unwrap();
    });

    assert_eq!(new.keyring.names().len(), 1);
    assert_eq!(new.open_all(&world), (3, 0));
}

/// Moves a join past `Joining` and lets go of it.
fn moving_on(world: &World, laptop: &Machine, new: &Machine) -> impl FnOnce() + Send + use<> {
    let (mut request, code) = requesting(world, new);
    approve_code(world, laptop, &code);
    let mut finishing = answered(&mut request).codes_match();
    let (copy, flows) = (new.copy.clone(), new.flows.clone());

    move || {
        flows.fail_saves_after(Some(1));
        finishing.run(&copy).map(|_| ()).unwrap_err();
        flows.fail_saves_after(None);
        drop(request);
    }
}

#[test]
fn a_join_that_moved_on_before_it_was_claimed_is_not_dropped() {
    for by_resume in [true, false] {
        let (world, laptop, _) = account();
        let new = Machine::default();
        let host = stale_host(&world, &new, 0, moving_on(&world, &laptop, &new));

        if by_resume {
            let resumed = resume(host, &new.copy).unwrap();
            assert!(matches!(resumed, Resumed::Join(_)), "{resumed:?}");
        } else {
            let name = DeviceName::new("thinkpad").unwrap();
            let error =
                start(host, name, DeviceSystem::Linux, Instant::now(), &new.copy).unwrap_err();
            assert_eq!(error, FlowError::InProgress);
        }

        assert_eq!(new.keyring.names().len(), 1);
        assert!(new.flows.json().contains("Joined"));
        assert!(!new.copy.messages().identity.is_empty());
        let Resumed::Join(mut finishing) = resume(new.host(&world), &new.copy).unwrap() else {
            panic!("expected the join to resume");
        };
        finishing.run(&new.copy).unwrap();
    }
}

#[test]
fn a_first_pull_behind_the_reply_is_fetched_again() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (mut request, code) = requesting(&world, &new);
    approve_code(&world, &laptop, &code);
    let mut finishing = answered(&mut request).codes_match();
    let mut stale = true;
    world.tamper(move |state, request, reply| {
        if !stale || request.path != "/v1/heads" {
            return reply;
        }
        stale = false;
        let space_id = space_of(state);
        let chain = &state.spaces[&space_id].chain;
        let earlier = chain.head().seq - 1;
        let space_head = dbflux_sync_protocol::Head {
            seq: earlier,
            hash: chain.hash_at(earlier).unwrap(),
        };
        Reply::json(serde_json::json!({
            "identity_head": state.identity.head(),
            "spaces": [{
                "space_id": space_id,
                "space_head": space_head,
                "feed_head": state.spaces[&space_id].feed.head(),
            }],
        }))
    });

    finishing.run(&new.copy).unwrap();

    assert_eq!(new.open_all(&world), (3, 0));
}

/// The name typed for the device is saved with the flow and not printed, and a
/// state written before it was saved still opens.
#[test]
fn a_saved_join_keeps_the_typed_name_until_it_ends() {
    let (world, ..) = account();
    let new = Machine::default();
    let name = || DeviceName::new("thinkpad").unwrap();
    let mut request = start(
        new.host(&world).with_device_name(name()),
        name(),
        DeviceSystem::Linux,
        Instant::now(),
        &new.copy,
    )
    .unwrap();
    let saved = new.flows.load().unwrap();
    assert_eq!(saved.device_name(), Some(&name()));
    assert!(!format!("{saved:?}").contains("thinkpad"));

    let mut before = serde_json::to_value(&saved).unwrap();
    before.as_object_mut().unwrap().remove("device_name");
    let before: Saved = serde_json::from_value(before).unwrap();
    assert_eq!(before.device_name(), None);
    assert_eq!(before.enrolment(), saved.enrolment());

    request.send(Instant::now()).unwrap();
    request.cancel(&new.copy).unwrap();
    assert_eq!(new.flows.load().unwrap().device_name(), None);
}

#[test]
fn a_request_that_was_sent_and_is_cancelled_says_that_it_may_have_been_added() {
    let (world, ..) = account();
    for sent in [false, true] {
        let new = Machine::default();
        let mut request = new_request(&world, &new, Instant::now());
        if sent {
            request.send(Instant::now()).unwrap();
        }

        let device_id = request.cancel(&new.copy).unwrap();

        let told: Vec<crate::Notice> = sent
            .then_some(crate::Notice::JoinDropped {
                account_id: None,
                device_id,
            })
            .into_iter()
            .collect();
        assert_eq!(new.flows.load().unwrap().notices(), told, "{sent}");
    }
}

/// A state saved before it said whether the code was shown: it may have been.
#[test]
fn a_saved_join_that_does_not_say_whether_its_code_was_shown_is_told_as_shown() {
    let (world, ..) = account();
    let new = Machine::default();
    drop(requesting(&world, &new));
    let base = new.flows.load().unwrap();
    let mut json = serde_json::to_value(&base).unwrap();
    let joining = json["enrolling"]["Joining"].as_object_mut().unwrap();
    assert!(joining.remove("shown").is_some());
    let old: Saved = serde_json::from_value(json).unwrap();
    new.flows.save(&base, &old).unwrap();

    resume(new.host(&world), &new.copy).unwrap();

    let notices = new.flows.load().unwrap().notices().to_vec();
    assert!(
        matches!(notices[..], [crate::Notice::JoinDropped { .. }]),
        "{notices:?}"
    );
}

/// The entry it writes to ask the keyring has one name, so that a keyring that
/// does not take it away again holds one and not one for each time.
#[test]
fn the_keyring_is_asked_under_one_name() {
    let (world, ..) = account();
    let new = Machine::default();

    for _ in 0..3 {
        // Stored and read back, and then not deleted.
        new.keyring.fail_after(2, Fault::Locked);
        new.host(&world).check_keyring().unwrap_err();
        new.keyring.heal();
    }

    assert_eq!(new.keyring.names().len(), 1, "{:?}", new.keyring.names());
}

#[test]
fn a_keyring_that_gives_back_another_text_keeps_nothing_of_the_question() {
    let (world, ..) = account();
    let new = Machine::default();
    new.keyring.fail_after(0, Fault::Garbles);

    let refused = new.host(&world).check_keyring().unwrap_err();

    assert!(matches!(refused, FlowError::KeyringNotKept), "{refused:?}");
    assert_eq!(new.keyring.names(), Vec::<String>::new());
}
