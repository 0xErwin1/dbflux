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

    let told = Notice::JoinDropped {
        account_id: None,
        device_id,
    };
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
    let Some(crate::flow::Enrolling::Joining { device_id, .. }) =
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

    let told = Notice::JoinDropped {
        account_id: None,
        device_id,
    };
    assert_eq!(notices(&world, &new), [told]);
    // The person who stops a join is told nothing that is not on the screen.
    second.cancel(&new.copy).unwrap();
    assert_eq!(notices(&world, &new).len(), 1);
}

#[test]
fn an_abandoned_recovery_names_its_device_until_it_was_shown() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let unsent = recover::start(new.host(&world), EMAIL, &words).unwrap();
    assert_eq!(unsent.abandon(&new.copy), Ok(None));
    let mut flow = recover::start(new.host(&world), EMAIL, &words).unwrap();
    world.cut_after(6, true);
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    world.honest_again();

    let added = flow.abandon(&new.copy).unwrap().unwrap();

    let told = Notice::RecoveryAbandoned {
        account_id: laptop.member(&world).account_id,
        device_id: added,
    };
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

    let told = Notice::KeysNotOpened {
        account_id: done.member.account_id,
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

    // The same value again finds the flow over: nothing new is told.
    flow.run(&new.copy).unwrap();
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
        let told = Notice::ApprovalExpired {
            account_id: laptop.member(&world).account_id,
            device_id: added,
        };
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
        account_id: laptop.member(&world).account_id,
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
    let mut told = notices(&world, &laptop);
    let member = laptop.member(&world);

    leave::forget(laptop.host(&world), &laptop.copy)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();

    told.push(Notice::LeftListed {
        account_id: member.account_id,
        device_id: member.device_id,
    });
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

/// A new device whose request was approved: the reply is there to be compared.
fn approved(world: &World, laptop: &Machine) -> (Machine, join::CompareReply, DeviceId) {
    let new = Machine::default();
    let before = devices(world);
    let (mut request, code) = requesting(world, &new);
    comparing(world, laptop, &code)
        .codes_match()
        .run(&mut laptop.replica(world), &mut laptop.session(world))
        .unwrap();
    let added = devices(world)
        .into_iter()
        .find(|device| !before.contains(device))
        .unwrap();

    (new, answered(&mut request), added)
}

#[test]
fn a_join_ended_by_hand_after_the_reply_names_this_device() {
    for confirmed in [false, true] {
        let (world, laptop, _) = account();
        let (new, reply, device_id) = approved(&world, &laptop);
        let end = |copy: &MemoryStore| match confirmed {
            true => reply.codes_match().cancel(copy),
            false => reply.codes_differ(copy),
        };

        end(&new.copy).unwrap();

        // Only a confirmed reply says which account it was.
        let told = Notice::JoinDropped {
            account_id: confirmed.then(|| laptop.member(&world).account_id),
            device_id,
        };
        assert_eq!(
            notices(&world, &new),
            std::slice::from_ref(&told),
            "confirmed: {confirmed}"
        );
        assert!(new.keyring.names().is_empty());
        assert!(matches!(
            resume(new.host(&world), &new.copy).unwrap(),
            Resumed::Nothing
        ));
        assert_eq!(notices(&world, &new), std::slice::from_ref(&told));
    }
}

/// The join that the person cancels after its first pull failed.
#[test]
fn a_confirmed_join_cancelled_after_a_failed_run_names_this_device() {
    let (world, laptop, _) = account();
    let (new, reply, device_id) = approved(&world, &laptop);
    let mut finishing = reply.codes_match();
    world.cut_after(0, false);
    finishing.run(&new.copy).map(|_| ()).unwrap_err();
    world.honest_again();

    finishing.cancel(&new.copy).unwrap();

    let told = Notice::JoinDropped {
        account_id: Some(laptop.member(&world).account_id),
        device_id,
    };
    assert_eq!(notices(&world, &new), [told]);
}

/// A request that was sent may have been approved. The caller of the others
/// gets the device back.
#[test]
fn of_the_other_manual_endings_only_a_sent_request_leaves_a_notice() {
    let (world, laptop, _) = account();
    let new = Machine::default();
    let (request, code) = requesting(&world, &new);
    let Some(crate::flow::Enrolling::Joining { device_id, .. }) =
        new.flows.load().unwrap().enrolling
    else {
        panic!("no join is saved");
    };
    assert_eq!(request.cancel(&new.copy), Ok(device_id));
    let told = Notice::JoinDropped {
        account_id: None,
        device_id,
    };
    assert_eq!(notices(&world, &new), [told]);

    let compare = comparing(&world, &laptop, &code);
    assert_eq!(compare.codes_differ(), Ok(None));
    comparing(&world, &laptop, &code)
        .codes_match()
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();
    assert!(approve::close(&laptop.host(&world)).unwrap().is_some());
    assert_eq!(notices(&world, &laptop), []);
}

/// Keys that a member could not open are nothing to act on once it has left.
/// A device that may be left in the account is.
#[test]
fn leaving_drops_what_only_mattered_to_a_member() {
    let (world, laptop, words) = account();
    introduce_behind(
        &mut world.state(),
        &laptop.keys(&world),
        laptop.member(&world).device_id,
        &recovery_of(&words),
        Some(KeyCommitment::new([9; 32])),
    );
    let new = Machine::default();
    drop(requesting(&world, &new));
    resume(new.host(&world), &new.copy).unwrap();
    let done = recover::start(new.host(&world), EMAIL, &words)
        .unwrap()
        .run(&new.copy)
        .unwrap();
    let account_id = done.member.account_id;
    let dropped = notices(&world, &new)[0].clone();
    assert_eq!(
        notices(&world, &new),
        [
            dropped.clone(),
            Notice::KeysNotOpened {
                account_id,
                keys: done.unopened
            }
        ]
    );

    leave::forget(new.host(&world), &new.copy)
        .unwrap()
        .finish(&new.copy)
        .unwrap();

    let listed = Notice::LeftListed {
        account_id,
        device_id: done.member.device_id,
    };
    assert_eq!(notices(&world, &new), [dropped, listed]);
}

/// The record is replaced while this window adds its device.
#[test]
fn an_approval_that_two_devices_used_names_both() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let before = devices(&world);
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    let flows = laptop.flows.clone();
    let other = DeviceKeys::generate()
        .unwrap()
        .entry(DeviceId::new(uuid::Uuid::new_v4()));
    let other_id = other.device_id;
    world.tamper(move |_, request, reply| {
        if request.method == "POST" && request.path.ends_with("/key-wraps") {
            let base = flows.load().unwrap();
            let mut saved = base.clone();
            saved.approval.as_mut().unwrap().device = other.clone();
            flows.save(&base, &saved).unwrap();
        }
        reply
    });

    adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();

    let mine = devices(&world)
        .into_iter()
        .find(|device| !before.contains(device))
        .unwrap();
    let told = Notice::AnsweredByOther {
        account_id: laptop.member(&world).account_id,
        device_id: other_id,
        also: Some(mine),
    };
    assert_eq!(notices(&world, &laptop), [told]);
}

/// A reply that this device did not write, after an earlier run added.
#[test]
fn a_foreign_reply_is_told_with_the_device_that_was_added() {
    let (world, laptop, _) = account();
    let (code, mut adding) = stopped(&world, &laptop, "/key-wraps");
    let added = laptop.host(&world).saved().unwrap().approval().unwrap().1;
    let theirs = world
        .state()
        .enrolling
        .requests
        .values()
        .next()
        .unwrap()
        .clone();
    world
        .state()
        .enrolling
        .replies
        .insert(theirs.request_id, theirs);

    let error = adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();

    assert!(
        matches!(error, FlowError::AnsweredByOther { .. }),
        "{code}: {error:?}"
    );
    let told = Notice::AnsweredByOther {
        account_id: laptop.member(&world).account_id,
        device_id: added,
        also: None,
    };
    assert_eq!(notices(&world, &laptop), [told]);
}

#[test]
fn a_notice_is_forgotten_without_a_host_and_nothing_else_is() {
    let (world, machine, _words) = account();
    let host = machine.host(&world);
    let member = machine.member(&world);
    let notice = |number| Notice::ApprovalExpired {
        account_id: member.account_id,
        device_id: DeviceId::new(uuid::Uuid::from_u128(number)),
    };
    host.update(|saved| {
        saved.tell(notice(1));
        saved.tell(notice(2));
        Ok(())
    })
    .unwrap();
    let mut expected = host.saved().unwrap();
    expected.notices.remove(0);

    crate::flow::notice_shown(&*machine.flows, &notice(1)).unwrap();

    assert_eq!(host.saved(), Ok(expected));
}

#[test]
fn a_member_keeps_no_notice_of_a_join_or_a_recovery_that_the_account_does_not_list() {
    let (world, laptop, _) = account();
    let account_id = laptop.member(&world).account_id;
    let active = laptop.member(&world).device_id;
    let never = |number: u128| DeviceId::new(uuid::Uuid::from_u128(number));
    let other = dbflux_sync_protocol::AccountId::new(uuid::Uuid::from_u128(7));
    let gone = [
        Notice::JoinDropped {
            account_id: None,
            device_id: never(1),
        },
        Notice::JoinDropped {
            account_id: Some(account_id),
            device_id: never(2),
        },
        Notice::RecoveryAbandoned {
            account_id,
            device_id: never(3),
        },
    ];
    let stay = [
        Notice::JoinDropped {
            account_id: Some(account_id),
            device_id: active,
        },
        Notice::RecoveryAbandoned {
            account_id: other,
            device_id: never(4),
        },
        Notice::ApprovalExpired {
            account_id,
            device_id: never(5),
        },
    ];
    let base = laptop.flows.load().unwrap();
    let mut saved = base.clone();
    for notice in gone.iter().chain(&stay) {
        saved.tell(notice.clone());
    }
    laptop.flows.save(&base, &saved).unwrap();
    let mut replica = laptop.replica(&world);
    replica.pull(&mut laptop.session(&world)).unwrap();

    let dropped = laptop.host(&world).drop_settled_notices(&replica).unwrap();

    assert_eq!(dropped, gone);
    assert_eq!(notices(&world, &laptop), stay);
}

/// A code that was never shown cannot have been approved.
#[test]
fn a_join_cut_before_its_code_was_shown_leaves_no_notice() {
    let (world, ..) = account();
    for again in [false, true] {
        let new = Machine::default();
        drop(
            crate::flow::join::start(
                new.host(&world),
                name(),
                DeviceSystem::Linux,
                Instant::now(),
                &new.copy,
            )
            .unwrap(),
        );

        if again {
            drop(requesting(&world, &new));
        } else {
            resume(new.host(&world), &new.copy).unwrap();
        }

        assert_eq!(notices(&world, &new), [], "{again}");
    }
}

/// The list of devices of the account shows the entry that was left.
#[test]
fn a_member_again_is_not_told_that_an_old_entry_stays_listed() {
    let (world, laptop, _) = account();
    let account_id = laptop.member(&world).account_id;
    let old = DeviceId::new(uuid::Uuid::from_u128(1));
    let same = Notice::LeftListed {
        account_id,
        device_id: old,
    };
    let other = Notice::LeftListed {
        account_id: dbflux_sync_protocol::AccountId::new(uuid::Uuid::from_u128(7)),
        device_id: old,
    };
    let base = laptop.flows.load().unwrap();
    let mut saved = base.clone();
    saved.tell(same.clone());
    saved.tell(other.clone());
    laptop.flows.save(&base, &saved).unwrap();
    let mut replica = laptop.replica(&world);
    replica.pull(&mut laptop.session(&world)).unwrap();

    let dropped = laptop.host(&world).drop_settled_notices(&replica).unwrap();

    assert_eq!(dropped, [same]);
    assert_eq!(notices(&world, &laptop), [other]);
}
