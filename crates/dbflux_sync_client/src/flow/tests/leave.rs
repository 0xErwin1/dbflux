use super::{
    revoke::{assert_recovery_opens_all, deciding, id_of, run, with_phone},
    *,
};
use crate::Notice;
use crate::flow::tests::moved_to;
use crate::{
    ApiError, KeyRef, Keyring, KeyringError, Remedy,
    flow::{
        change,
        leave::{Leaving, cancel, forget, revoked, turn_off},
        resume::{Resumed, resume},
        rotate,
    },
    test_support::{Fault, MemoryKeyring, Reply},
};
use dbflux_sync_protocol::CollectionName;
use std::collections::BTreeMap;

fn turning_off(world: &World, machine: &Machine) -> Result<Leaving, FlowError> {
    turn_off(
        machine.host(world),
        &mut machine.replica(world),
        &mut machine.session(world),
    )
}

fn assert_nothing_left(world: &World, machine: &Machine) {
    assert_eq!(machine.keyring.names(), Vec::<String>::new());
    assert_eq!(machine.copy.messages(), Messages::default());
    assert_eq!(forgotten(&machine.host(world)), Saved::default());
}

/// Keys that of the devices only `machine` holds.
fn key_held_alone(world: &World, machine: &Machine, words: &str) {
    let device = id_of(world, machine);
    introduce_behind(
        &mut world.state(),
        &machine.keys(world),
        device,
        &recovery_of(words),
        None,
    );
}

#[test]
fn turning_off_passes_the_keys_on_and_leaves_nothing_of_sync() {
    let (world, laptop, phone, words) = with_phone();
    key_held_alone(&world, &phone, &words);
    let head = world.state().identity.head();

    let leaving = turning_off(&world, &phone).unwrap();

    assert!(leaving.listed == Some(true) && !leaving.wipe && !leaving.only_words_left);
    assert_eq!(leaving.unopened, Vec::new());
    assert!(!phone.keyring.names().is_empty(), "nothing is deleted yet");
    leaving.finish(&phone.copy).unwrap();
    assert_nothing_left(&world, &phone);
    assert_eq!(laptop.open_all(&world).1, 0);
    assert_eq!(world.state().identity.head(), head);
}

#[test]
fn the_last_device_is_told_that_only_the_words_are_left_and_they_open_all() {
    let (world, laptop, words) = account();

    let leaving = turning_off(&world, &laptop).unwrap();

    assert!(leaving.only_words_left);
    leaving.finish(&laptop.copy).unwrap();
    assert_nothing_left(&world, &laptop);
    assert_recovery_opens_all(&world, &words);
}

/// Why turning off does not revoke: nobody can send the wraps again.
#[test]
fn a_device_that_revoked_itself_would_take_the_keys_of_the_other() {
    let (world, laptop, phone, _) = with_phone();
    let device = id_of(&world, &laptop);
    {
        let mut state = world.state();
        let op = dbflux_sync_protocol::IdentityOp::RevokeDevice {
            device_id: device,
            wipe: false,
            cutoffs: state.cutoffs(),
        };
        append_by(&mut state, &laptop.keys(&world), device, op);
    }

    assert_eq!(phone.open_all(&world).0, 0);
}

#[test]
fn what_is_pending_stops_turning_off() {
    let (world, laptop, phone, _) = with_phone();
    let stops = |error: FlowError, remedy: Remedy| {
        let saved = laptop.flows.json();
        let found = turning_off(&world, &laptop).map(drop).unwrap_err();
        assert_eq!(found, error);
        assert_eq!(found.remedy(), remedy);
        assert_eq!(laptop.flows.json(), saved);
        assert!(!laptop.keyring.names().is_empty());
    };

    rotate::start(
        laptop.host(&world),
        rotate::Scope::Account,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    stops(FlowError::RotationPending, Remedy::FinishRotation);

    deciding(&world, &laptop, id_of(&world, &phone));
    stops(FlowError::RevocationPending, Remedy::FinishRevocation);

    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();
    stops(FlowError::ApprovalPending, Remedy::CloseApproval);
}

/// A change of the words that was saved and whose answer did not arrive.
fn pending_change(world: &World, machine: &Machine, words: &str) {
    let change::Start::Ready(shown) = change::start(
        machine.host(world),
        words,
        false,
        &mut machine.replica(world),
        &mut machine.session(world),
    )
    .unwrap() else {
        panic!("expected the new words");
    };
    let new = shown.words().unwrap().to_string();
    let check = shown.written();
    let answer = asked(&new, check.positions());
    let mut changing = check.answer([&answer[0], &answer[1], &answer[2]]).unwrap();
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/identity" if request.method == "POST" => Reply::dropped(),
        _ => reply,
    });
    changing
        .run(&mut machine.replica(world), &mut machine.session(world))
        .unwrap_err();
    world.honest_again();
}

#[test]
fn a_change_of_the_words_without_an_outcome_stops_turning_off() {
    let (world, laptop, words) = account();
    pending_change(&world, &laptop, &words);

    let error = turning_off(&world, &laptop).map(drop).unwrap_err();

    assert_eq!(error, FlowError::ChangePending);
}

#[test]
fn forgetting_needs_no_server_and_says_what_goes_with_it() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    pending_change(&world, &laptop, &words);
    deciding(&world, &laptop, target);
    rotate::start(
        laptop.host(&world),
        rotate::Scope::Account,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    world.tamper(|_, _, _| Reply::dropped());
    let error = turning_off_offline(&world, &laptop);
    assert_eq!(error.remedy(), Remedy::TryAgain);
    let requests = world.server.seen().len();

    let leaving = forget(laptop.host(&world), &laptop.copy).unwrap();

    assert!(leaving.listed == Some(true) && !leaving.wipe);
    assert!(leaving.unfinished.change && leaving.unfinished.rotation);
    assert_eq!(leaving.unfinished.revocation, Some(target));
    assert_eq!(leaving.unfinished.approval, None);
    leaving.finish(&laptop.copy).unwrap();
    assert_nothing_left(&world, &laptop);
    assert_eq!(world.server.seen().len(), requests);
}

/// A replica opened before the server went away.
fn turning_off_offline(world: &World, machine: &Machine) -> FlowError {
    let mut replica = machine.replica(world);
    // The other saved flows are asked about first, so take them out of the way.
    let base = machine.flows.load().unwrap();
    let mut clean = base.clone();
    (clean.change, clean.rotation, clean.revocation) = (None, None, None);
    machine.flows.save(&base, &clean).unwrap();

    let error = turn_off(
        machine.host(world),
        &mut replica,
        &mut machine.session(world),
    )
    .map(drop)
    .unwrap_err();
    machine.flows.save(&clean, &base).unwrap();
    assert!(matches!(
        error,
        FlowError::Api(ApiError::Network(_)) | FlowError::Pull(_)
    ));

    error
}

#[test]
fn keys_that_are_gone_leave_only_forgetting() {
    let (world, laptop, _) = account();
    let mut replica = laptop.replica(&world);
    let mut session = laptop.session(&world);
    let member = laptop.member(&world);
    let host = laptop.host(&world);
    host.drop_keys(&host.key_of(member)).unwrap();

    let error = turn_off(laptop.host(&world), &mut replica, &mut session)
        .map(drop)
        .unwrap_err();

    assert_eq!(error, FlowError::MemberKeysGone);
    assert_eq!(error.remedy(), Remedy::ForgetAccount);
    forget(laptop.host(&world), &laptop.copy)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();
    assert_nothing_left(&world, &laptop);
}

#[test]
fn a_cut_while_deleting_is_finished_at_the_next_start() {
    let cuts: [fn(&Machine); 3] = [
        |machine| machine.keyring.fail_after(0, Fault::Locked),
        |machine| machine.copy.fail_clears(true),
        |machine| machine.flows.fail_saves_after(Some(1)),
    ];

    for (at, cut) in cuts.into_iter().enumerate() {
        let (world, laptop, _) = account();
        let leaving = turning_off(&world, &laptop).unwrap();
        cut(&laptop);

        leaving.finish(&laptop.copy).unwrap_err();

        laptop.keyring.heal();
        laptop.copy.fail_clears(false);
        laptop.flows.fail_saves_after(None);
        let resumed = resume(laptop.host(&world), &laptop.copy).unwrap();
        assert!(matches!(resumed, Resumed::Nothing), "{at}: {resumed:?}");
        assert_nothing_left(&world, &laptop);
    }
}

#[test]
fn what_cannot_be_saved_deletes_nothing() {
    let (world, laptop, _) = account();
    let leaving = turning_off(&world, &laptop).unwrap();
    laptop.flows.fail_saves_after(Some(0));

    leaving.finish(&laptop.copy).unwrap_err();

    laptop.flows.fail_saves_after(None);
    assert!(!laptop.keyring.names().is_empty());
    let resumed = resume(laptop.host(&world), &laptop.copy).unwrap();
    assert!(matches!(resumed, Resumed::Member(_)), "{resumed:?}");
}

#[test]
fn a_cut_while_passing_the_keys_deletes_nothing_and_is_run_again() {
    for done in [false, true] {
        let cut = (0..)
            .take_while(|&before| {
                let (world, laptop, phone, words) = with_phone();
                key_held_alone(&world, &phone, &words);
                let mut replica = phone.replica(&world);
                let mut session = phone.session(&world);
                world.cut_after(before, done);

                let first = turn_off(phone.host(&world), &mut replica, &mut session).map(drop);

                let reached = !world.cut_pending();
                assert!(!phone.keyring.names().is_empty());
                if first.is_err() {
                    turning_off(&world, &phone).unwrap();
                }
                assert_eq!(laptop.open_all(&world).1, 0);
                reached
            })
            .count();
        assert!(cut > 5, "{cut}");
    }
}

#[test]
fn a_revoked_device_deletes_what_is_its_own_and_is_told_about_the_data() {
    for wipe in [false, true] {
        let (world, laptop, phone, _) = with_phone();
        let target = id_of(&world, &phone);
        let mut revoking = crate::flow::revoke::start(
            laptop.host(&world),
            target,
            &mut laptop.replica(&world),
            &mut laptop.session(&world),
        )
        .unwrap()
        .revoke(wipe)
        .unwrap();
        run(&world, &laptop, &mut revoking).unwrap();
        let replica = phone.pulled(&world);

        let leaving = revoked(phone.host(&world), &replica).unwrap();

        assert_eq!((leaving.wipe, leaving.listed), (wipe, Some(false)));
        let by = leaving.revoked_by.clone().unwrap();
        let entry = world.state().entries.last().unwrap().clone();
        assert_eq!(
            by.signer,
            Signer::Device {
                device_id: id_of(&world, &laptop)
            }
        );
        assert_eq!(by.at_ms, entry.created_at_ms);
        leaving.finish(&phone.copy).unwrap();
        assert_nothing_left(&world, &phone);
    }
}

#[test]
fn an_answer_of_the_server_alone_deletes_nothing() {
    let (world, _, phone, _) = with_phone();
    let mut replica = phone.replica(&world);
    let mut session = phone.session(&world);
    world.tamper(|_, _, _| Reply::error(403, "not_allowed"));
    replica.pull(&mut session).unwrap_err();

    let error = revoked(phone.host(&world), &replica).map(drop).unwrap_err();

    assert_eq!(error, FlowError::NotRevoked);
    assert!(!phone.keyring.names().is_empty());
}

/// What leaving takes with it changed between the dialog and `finish`.
#[test]
fn finish_refuses_what_was_started_since_it_was_told() {
    let (world, laptop, words) = account();
    let leaving = turning_off(&world, &laptop).unwrap();
    pending_change(&world, &laptop, &words);

    let error = leaving.finish(&laptop.copy).unwrap_err();

    assert_eq!(error, FlowError::LeavingChanged);
    assert_eq!(error.remedy(), Remedy::TryAgain);
    assert!(!laptop.keyring.names().is_empty());
    assert!(!laptop.host(&world).saved().unwrap().leaving);
}

#[test]
fn finish_refuses_an_approval_started_since_it_was_told() {
    let (world, laptop, _) = account();
    let leaving = turning_off(&world, &laptop).unwrap();
    let (_request, code) = requesting(&world, &Machine::default());
    comparing(&world, &laptop, &code)
        .codes_match()
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();

    leaving.finish(&laptop.copy).unwrap_err();

    assert!(!laptop.keyring.names().is_empty());
}

#[test]
fn a_device_that_is_leaving_starts_nothing_else() {
    let (world, laptop, words) = account();
    let leaving = turning_off(&world, &laptop).unwrap();
    laptop.keyring.fail_after(0, Fault::Locked);
    leaving.finish(&laptop.copy).unwrap_err();
    laptop.keyring.heal();

    let started = change::start(
        laptop.host(&world),
        &words,
        false,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .map(drop);

    assert!(started.is_err(), "{started:?}");
}

#[test]
fn forgetting_a_device_the_chain_revoked_does_not_say_it_is_listed() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    run(&world, &laptop, &mut deciding(&world, &laptop, target)).unwrap();
    phone.pulled(&world);

    let leaving = forget(phone.host(&world), &phone.copy).unwrap();

    assert_eq!(leaving.listed, None);
}

#[test]
fn a_leaving_that_failed_can_be_cancelled_while_the_keys_are_there() {
    let (world, laptop, words) = account();
    let leaving = turning_off(&world, &laptop).unwrap();
    laptop.keyring.fail_after(0, Fault::Locked);
    leaving.finish(&laptop.copy).unwrap_err();
    laptop.keyring.heal();
    let started = change::start(
        laptop.host(&world),
        &words,
        false,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .map(drop)
    .unwrap_err();
    assert_eq!(started, FlowError::Leaving);
    assert_eq!(started.remedy(), Remedy::FinishLeaving);

    assert!(cancel(&laptop.host(&world)).unwrap());

    let resumed = resume(laptop.host(&world), &laptop.copy).unwrap();
    assert!(matches!(resumed, Resumed::Member(_)), "{resumed:?}");
    turning_off(&world, &laptop).unwrap();
}

#[test]
fn a_leaving_without_keys_cannot_be_cancelled_and_is_finished() {
    let (world, laptop, _) = account();
    let leaving = turning_off(&world, &laptop).unwrap();
    laptop.copy.fail_clears(true);
    leaving.finish(&laptop.copy).unwrap_err();

    // The keys go first: nothing that opens the account outlives the decision.
    assert_eq!(laptop.keyring.names(), Vec::<String>::new());
    assert_ne!(laptop.copy.messages(), Messages::default());
    assert!(!cancel(&laptop.host(&world)).unwrap());
    laptop.copy.fail_clears(false);
    resume(laptop.host(&world), &laptop.copy).unwrap();
    assert_nothing_left(&world, &laptop);
}

/// Every flow of a member, on a device that is leaving.
#[test]
fn no_flow_of_the_account_goes_on_while_leaving() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let asking = crate::flow::revoke::start(
        laptop.host(&world),
        target,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    let mut replica = laptop.replica(&world);
    let mut session = laptop.session(&world);
    let leaving = forget(laptop.host(&world), &laptop.copy).unwrap();
    laptop.keyring.fail_after(0, Fault::Locked);
    leaving.finish(&laptop.copy).unwrap_err();
    laptop.keyring.heal();
    let saved = laptop.flows.json();
    let host = || laptop.host(&world);
    let requests = world.server.seen().len();

    let refused = [
        asking.revoke(false).map(drop),
        crate::flow::revoke::resumed(host()).map(drop),
        rotate::resumed(host()).map(drop),
        change::resumed(host()).map(drop),
        rotate::start(host(), rotate::Scope::Account, &mut replica, &mut session).map(drop),
        crate::flow::wrap::wrap_missing(&host(), &mut replica, &mut session).map(drop),
        turn_off(host(), &mut replica, &mut session).map(drop),
        crate::flow::approve::start(host(), &mut session, "").map(drop),
    ];

    for (at, result) in refused.into_iter().enumerate() {
        assert_eq!(result, Err(FlowError::Leaving), "{at}");
    }
    assert_eq!(laptop.flows.json(), saved);
    assert_eq!(world.server.seen().len(), requests);
    forget(host(), &laptop.copy)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();
    assert_nothing_left(&world, &laptop);
}

#[test]
fn a_leaving_of_another_account_deletes_nothing() {
    let (world, laptop, _) = account();
    let old = turning_off(&world, &laptop).unwrap();
    forget(laptop.host(&world), &laptop.copy)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();
    let other = World::empty();
    create(&other, &laptop);
    moved_to(&world, &laptop);

    let error = old.finish(&laptop.copy).unwrap_err();

    assert_eq!(error, FlowError::NotMember);
    assert!(!laptop.keyring.names().is_empty());
    assert_ne!(laptop.copy.messages(), Messages::default());
    assert!(!laptop.host(&world).saved().unwrap().leaving);
}

#[test]
fn a_stopped_change_is_part_of_what_the_person_is_told() {
    let (world, laptop, words) = account();
    let told = turning_off(&world, &laptop).unwrap();
    assert!(!told.unfinished.stopped_change);
    pending_change(&world, &laptop, &words);
    match change::resumed(laptop.host(&world)).unwrap() {
        change::Pending::Change(changing) => changing.close().unwrap(),
        found => panic!("expected the change: {found:?}"),
    }

    assert_eq!(
        told.finish(&laptop.copy).unwrap_err(),
        FlowError::LeavingChanged
    );
    let again = forget(laptop.host(&world), &laptop.copy).unwrap();
    assert!(again.unfinished.stopped_change);
    again.finish(&laptop.copy).unwrap();
    assert_nothing_left(&world, &laptop);
}

/// A keyring that acts before it deletes, as one that waits to be unlocked.
struct SlowKeyring {
    inner: Arc<MemoryKeyring>,
    meanwhile: Box<dyn Fn() + Send + Sync>,
}

impl Keyring for SlowKeyring {
    fn store(&self, key: &KeyRef, secret: &str) -> Result<(), KeyringError> {
        self.inner.store(key, secret)
    }

    fn load(&self, key: &KeyRef) -> Result<zeroize::Zeroizing<String>, KeyringError> {
        self.inner.load(key)
    }

    fn delete(&self, key: &KeyRef) -> Result<(), KeyringError> {
        (self.meanwhile)();
        self.inner.delete(key)
    }
}

#[test]
fn another_window_cannot_cancel_while_the_account_is_being_deleted() {
    let (world, laptop, _) = account();
    let (other, said) = (laptop.host(&world), Arc::new(Mutex::new(None)));
    let heard = said.clone();
    let keyring = SlowKeyring {
        inner: laptop.keyring.clone(),
        meanwhile: Box::new(move || *heard.lock().unwrap() = Some(cancel(&other))),
    };
    let host = Host::new(
        world.client.clone(),
        "stable",
        Arc::new(keyring),
        laptop.flows.clone(),
    );

    let ended = forget(host, &laptop.copy).unwrap().finish(&laptop.copy);

    assert_eq!(
        said.lock().unwrap().take(),
        Some(Err(FlowError::InProgress))
    );
    assert_eq!(ended, Ok(()));
    assert_nothing_left(&world, &laptop);
}

#[test]
fn who_revoked_this_device_is_read_in_the_chain_that_says_so() {
    let (world, laptop, phone, _) = with_phone();
    let mut revoking = deciding(&world, &laptop, id_of(&world, &phone));
    run(&world, &laptop, &mut revoking).unwrap();
    let mut replica = phone.replica(&world);
    replica.pull(&mut phone.session(&world)).unwrap();
    // Another window put another account into the copy, as long as this one.
    let (_, other, _) = {
        let (world, laptop, words) = account();
        join(&world, &laptop);
        join(&world, &laptop);
        laptop.pulled(&world);
        (world, laptop, words)
    };
    phone.copy.set(other.copy.messages());

    let leaving = revoked(phone.host(&world), &replica).unwrap();

    assert_eq!(leaving.revoked_by, None);
}

#[test]
fn a_revocation_is_saved_once_and_kept_until_the_device_is_in_an_account_again() {
    let (world, active, words) = account();
    let revoked = crate::test_support::join(&world, &active);
    let member = revoked.member(&world);
    crate::flow::revoke::start(
        active.host(&world),
        member.device_id,
        &mut active.replica(&world),
        &mut active.session(&world),
    )
    .unwrap()
    .revoke(true)
    .unwrap()
    .run(&mut active.replica(&world), &mut active.session(&world))
    .unwrap();
    let mut replica = revoked.replica(&world);
    replica.pull(&mut revoked.session(&world)).unwrap();
    let leaving = crate::flow::leave::revoked(revoked.host(&world), &replica).unwrap();
    let counts = |count| {
        let kind = CollectionName::new("snippet").unwrap();
        BTreeMap::from([(kind, count)])
    };

    assert_eq!(leaving.tell_revoked(counts(5)), Ok(true));
    // The deletion failed, and there is another number to delete by now.
    assert_eq!(leaving.tell_revoked(counts(2)), Ok(false));
    // It was done, and only the rest is tried again.
    assert_eq!(leaving.tell_revoked(counts(0)), Ok(false));
    let told = Notice::Revoked {
        by_name: None,
        account_id: member.account_id,
        device_id: member.device_id,
        by: leaving.revoked_by.clone(),
        deleted: counts(2),
    };
    leaving.finish(&revoked.copy).unwrap();
    assert_eq!(revoked.host(&world).saved().unwrap().notices(), [told]);

    let mut recovering = crate::flow::recover::start(revoked.host(&world), EMAIL, &words).unwrap();
    recovering.run(&revoked.copy).unwrap();

    assert_eq!(revoked.host(&world).saved().unwrap().notices(), []);
}

fn listed_notice(world: &World, machine: &Machine) -> Vec<Notice> {
    let saved = machine.host(world).saved().unwrap();
    let mut notices = saved.notices().to_vec();
    notices.retain(|notice| matches!(notice, Notice::LeftListed { .. }));

    notices
}

#[test]
fn forgetting_says_that_the_device_stays_listed_until_another_revokes_it() {
    let (world, laptop, phone, words) = with_phone();
    let member = phone.member(&world);
    let leaving = forget(phone.host(&world), &phone.copy).unwrap();
    assert!(
        listed_notice(&world, &phone).is_empty(),
        "nothing was left yet"
    );

    leaving.finish(&phone.copy).unwrap();

    assert_eq!(
        listed_notice(&world, &phone),
        [Notice::LeftListed {
            account_id: member.account_id,
            device_id: member.device_id,
        }]
    );
    // The other device and the words go on as before.
    laptop.pulled(&world);
    assert_recovery_opens_all(&world, &words);
}

#[test]
fn a_cut_while_forgetting_keeps_the_notice_and_a_cancel_takes_it_back() {
    let (world, laptop, _) = account();
    let leaving = forget(laptop.host(&world), &laptop.copy).unwrap();
    laptop.keyring.fail_after(0, Fault::Locked);
    leaving.finish(&laptop.copy).unwrap_err();
    assert_eq!(listed_notice(&world, &laptop).len(), 1);
    laptop.keyring.heal();

    assert!(cancel(&laptop.host(&world)).unwrap());

    assert!(listed_notice(&world, &laptop).is_empty());
    let leaving = forget(laptop.host(&world), &laptop.copy).unwrap();
    laptop.keyring.fail_after(0, Fault::Locked);
    leaving.finish(&laptop.copy).unwrap_err();
    laptop.keyring.heal();
    resume(laptop.host(&world), &laptop.copy).unwrap();
    assert_eq!(listed_notice(&world, &laptop).len(), 1);
}

#[test]
fn leaving_in_order_says_the_device_stays_listed_and_after_a_revocation_does_not() {
    let (world, laptop, phone, _) = with_phone();
    turning_off(&world, &laptop)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();
    assert_eq!(listed_notice(&world, &laptop).len(), 1);
    drop(phone);

    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    run(&world, &laptop, &mut deciding(&world, &laptop, target)).unwrap();
    phone.pulled(&world);
    forget(phone.host(&world), &phone.copy)
        .unwrap()
        .finish(&phone.copy)
        .unwrap();
    assert!(listed_notice(&world, &phone).is_empty());
}

#[test]
fn the_store_says_which_flow_that_joins_an_account_is_unfinished() {
    let (world, laptop, _) = account();
    assert_eq!(laptop.host(&world).saved().unwrap().enrolment(), None);
    let new = Machine::default();
    assert_eq!(new.host(&world).saved().unwrap().enrolment(), None);
    let mut request = crate::flow::join::start(
        new.host(&world),
        DeviceName::new("tablet").unwrap(),
        DeviceSystem::Linux,
        Instant::now(),
        &new.copy,
    )
    .unwrap();
    request.send(Instant::now()).unwrap();

    assert_eq!(
        new.host(&world).saved().unwrap().enrolment(),
        Some(crate::flow::Enrolment::Joining)
    );
}

fn left_undone(world: &World, machine: &Machine) -> Vec<Notice> {
    let saved = machine.host(world).saved().unwrap();
    let mut notices = saved.notices().to_vec();
    notices.retain(|notice| {
        matches!(
            notice,
            Notice::RevocationLeft { .. } | Notice::ApprovalLeft { .. }
        )
    });

    notices
}

/// A revocation of two devices that did not begin, and an approval that added
/// one and never got its reply to the server.
fn with_work_left(world: &World, laptop: &Machine) -> [DeviceId; 3] {
    let first = id_of(world, &join(world, laptop));
    let second = id_of(world, &join(world, laptop));
    let new = Machine::default();
    let (_request, code) = requesting(world, &new);
    let compare = comparing(world, laptop, &code);
    world.answer_instead(|request| {
        (request.method == "PUT" && request.path.ends_with("/reply")).then(Reply::dropped)
    });
    compare
        .codes_match()
        .run(&mut laptop.replica(world), &mut laptop.session(world))
        .map(drop)
        .unwrap_err();
    world.honest_again();
    let (_, third) = laptop.host(world).saved().unwrap().approval().unwrap();
    crate::flow::revoke::start(
        laptop.host(world),
        first,
        &mut laptop.replica(world),
        &mut laptop.session(world),
    )
    .unwrap()
    .revoke_then(false, vec![second])
    .unwrap();

    [first, second, third]
}

#[test]
fn forgetting_names_the_devices_it_leaves_undone() {
    let (world, laptop, _) = account();
    let [first, second, third] = with_work_left(&world, &laptop);
    let account_id = laptop.member(&world).account_id;
    let leaving = forget(laptop.host(&world), &laptop.copy).unwrap();
    assert!(left_undone(&world, &laptop).is_empty());
    // A cut and a cancel take back what nothing was done about.
    laptop.keyring.fail_after(0, Fault::Locked);
    leaving.finish(&laptop.copy).unwrap_err();
    laptop.keyring.heal();
    assert_eq!(left_undone(&world, &laptop).len(), 3);
    assert!(cancel(&laptop.host(&world)).unwrap());
    assert!(left_undone(&world, &laptop).is_empty());

    forget(laptop.host(&world), &laptop.copy)
        .unwrap()
        .finish(&laptop.copy)
        .unwrap();

    let revocation = |device_id| Notice::RevocationLeft {
        account_id,
        device_id,
    };
    assert_eq!(
        left_undone(&world, &laptop),
        [
            revocation(first),
            revocation(second),
            Notice::ApprovalLeft {
                account_id,
                device_id: third,
            },
        ]
    );
}

#[test]
fn a_cancel_of_a_leave_takes_back_only_what_that_leave_told() {
    let (world, laptop, _) = account();
    let earlier = Notice::RevocationLeft {
        account_id: laptop.member(&world).account_id,
        device_id: DeviceId::new(uuid::Uuid::new_v4()),
    };
    let base = laptop.flows.load().unwrap();
    let mut saved = base.clone();
    saved.tell(earlier.clone());
    laptop.flows.save(&base, &saved).unwrap();
    let leaving = forget(laptop.host(&world), &laptop.copy).unwrap();
    laptop.keyring.fail_after(0, Fault::Locked);
    leaving.finish(&laptop.copy).unwrap_err();
    laptop.keyring.heal();

    assert!(cancel(&laptop.host(&world)).unwrap());

    assert_eq!(laptop.host(&world).saved().unwrap().notices(), [earlier]);
}

#[test]
fn being_told_of_the_revocation_takes_the_other_notices_about_this_device_away() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let account_id = phone.member(&world).account_id;
    let other = Notice::AddedMeanwhile {
        account_id,
        device_id: id_of(&world, &laptop),
    };
    let base = phone.flows.load().unwrap();
    let mut saved = base.clone();
    saved.tell(Notice::AddedMeanwhile {
        account_id,
        device_id: target,
    });
    saved.tell(other.clone());
    phone.flows.save(&base, &saved).unwrap();
    run(&world, &laptop, &mut deciding(&world, &laptop, target)).unwrap();
    let mut replica = phone.replica(&world);
    replica.pull(&mut phone.session(&world)).unwrap();
    let leaving = revoked(phone.host(&world), &replica).unwrap();

    leaving.tell_revoked(Default::default()).unwrap();

    let notices = phone.host(&world).saved().unwrap().notices().to_vec();
    assert!(
        matches!(&notices[..], [first, Notice::Revoked { .. }] if *first == other),
        "{notices:?}"
    );
}
