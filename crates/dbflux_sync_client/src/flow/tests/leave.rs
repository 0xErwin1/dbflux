use super::{
    revoke::{assert_recovery_opens_all, deciding, id_of, run, with_phone},
    *,
};
use crate::{
    ApiError, Remedy,
    flow::{
        change,
        leave::{Leaving, forget, revoked, turn_off},
        resume::{Resumed, resume},
        rotate,
    },
    test_support::{Fault, Reply},
};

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
    assert_eq!(machine.host(world).saved().unwrap(), Saved::default());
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

    assert!(leaving.listed && !leaving.wipe && !leaving.only_words_left);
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

    let leaving = forget(laptop.host(&world)).unwrap();

    assert!(leaving.listed && !leaving.wipe);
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
    forget(laptop.host(&world))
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

        assert_eq!((leaving.wipe, leaving.listed), (wipe, false));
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
