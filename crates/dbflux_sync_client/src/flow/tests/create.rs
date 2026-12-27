use std::collections::BTreeSet;

use dbflux_sync_protocol::{KeyCommitment, KeyPurpose, SpaceOp};
use dbflux_sync_verify::IdentityChain;

use super::*;
use crate::{
    ApiError, KeyringError, Refusal, Remedy,
    flow::{
        create::{check_recovery_wraps, start},
        resume::{Resumed, resume},
    },
    test_support::{Fault, Reply},
};

fn refused(refusal: Refusal) -> FlowError {
    FlowError::Api(ApiError::Refused(refusal))
}

/// One account, three keys, each wrapped to recovery and to the one device.
fn assert_created(world: &World, machine: &Machine) {
    let member = machine.member(world);
    {
        let state = world.state();
        assert_eq!(state.account_id, member.account_id);
        assert_eq!(state.entries.len(), 1);
        let space = &state.spaces[&space_of(&state)];
        assert_eq!(space.entries.len(), 4);
        assert_eq!(wraps_of(&state).len(), 6);
        assert_eq!(wraps_to_device(&state, member.device_id), 3);
    }
    assert_eq!(machine.open_all(world), (3, 0));
    assert_eq!(machine.keyring.names().len(), 1);
}

#[test]
fn create_makes_the_account_and_files_the_keys_under_it() {
    let (world, machine, words) = account();

    assert_created(&world, &machine);
    let member = machine.member(&world);
    assert_eq!(
        machine.keyring.names(),
        [format!(
            "dbflux:sync:stable:{}:{}",
            member.account_id, member.device_id
        )]
    );
    let state = world.state();
    let chain = &state.spaces[&space_of(&state)].chain;
    let mut purposes: Vec<_> = chain
        .unretired_keys()
        .iter()
        .map(|key| key.1.id())
        .collect();
    purposes.sort_unstable();
    assert_eq!(
        purposes,
        [
            KeyPurpose::Records,
            KeyPurpose::Audit,
            KeyPurpose::RecordIds
        ]
        .map(|p| p.id())
    );
    assert!(state.identity.has_recovery_keys(
        &recovery_of(&words).sign_public(),
        &recovery_of(&words).kem_public()
    ));
}

#[test]
fn a_refused_invite_or_email_makes_nothing() {
    let (world, _, _) = account();
    let machine = Machine::default();

    let invite = start(machine.host(&world), EMAIL, "DBF-wrong").unwrap_err();
    let email = start(machine.host(&world), EMAIL, INVITE).unwrap_err();

    assert_eq!(invite, refused(Refusal::InviteInvalid));
    assert_eq!(email, refused(Refusal::AlreadyExists));
    assert_eq!(email.remedy(), Remedy::EnterAgain);
    assert!(machine.keyring.names().is_empty());
    assert!(machine.flows.json().is_empty());
}

#[test]
fn a_wrong_word_is_named_and_nothing_is_sent_before_the_words_are_confirmed() {
    let world = World::empty();
    let machine = Machine::default();
    let shown = start(machine.host(&world), EMAIL, INVITE).unwrap();
    let words = shown.words().unwrap().to_string();
    assert_eq!(words.split(' ').count(), 24);
    let check = shown.written();
    let positions = check.positions();
    assert!(positions[0] >= 1 && positions[2] <= 24);
    assert!(positions[0] < positions[1] && positions[1] < positions[2]);

    let answer = asked(&words, positions);
    let wrong = check
        .answer([&answer[0], "nonsense", &answer[2]])
        .unwrap_err();

    assert_eq!(wrong.wrong, [positions[1]]);
    assert_eq!(wrong.check.positions(), positions);
    let shout = format!(" {} ", answer[1].to_uppercase());
    let _creating = wrong
        .check
        .answer([&answer[0], &shout, &answer[2]])
        .unwrap();
    assert_eq!(world.server.seen().len(), 1);
    assert_eq!(world.server.count("POST", "/v1/invites/check"), 1);
    assert!(machine.keyring.names().is_empty());
}

#[test]
fn a_cut_after_any_request_of_create_ends_in_the_same_account() {
    for done in [true, false] {
        for left in 0.. {
            let world = World::empty();
            let machine = Machine::default();
            world.cut_after(left, done);

            let (mut creating, _) = confirmed(machine.host(&world))
                .or_else(|_| confirmed(machine.host(&world)))
                .unwrap();
            creating
                .run(&machine.copy)
                .or_else(|_| creating.run(&machine.copy))
                .unwrap();

            let unreached = world.cut_pending();
            assert_created(&world, &machine);
            if unreached {
                break;
            }
        }
    }
}

#[test]
fn a_restart_after_any_cut_of_create_ends_in_the_same_account() {
    for done in [true, false] {
        for left in 1.. {
            let world = World::empty();
            let machine = Machine::default();
            world.cut_after(left, done);
            let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
            let first = creating.run(&machine.copy);
            drop(creating);

            if first.is_err() {
                let exists = !world.state().enrolling.unborn;
                let Resumed::Create(mut creating) =
                    resume(machine.host(&world), &machine.copy).unwrap()
                else {
                    panic!("expected a create to resume");
                };
                let resumed = creating.run(&machine.copy).map(|_| ());

                if exists {
                    resumed.unwrap();
                } else {
                    assert_eq!(resumed.unwrap_err(), FlowError::NeedsInvite);
                    creating.set_invite(EMAIL, INVITE);
                    creating.run(&machine.copy).unwrap();
                }
            }

            let unreached = world.cut_pending();
            assert_created(&world, &machine);
            assert!(matches!(
                resume(machine.host(&world), &machine.copy).unwrap(),
                Resumed::Member(_)
            ));
            if unreached {
                break;
            }
        }
    }
}

#[test]
fn the_account_is_asked_for_again_with_the_same_bytes() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    // The answer is lost and the login denied, so the account is asked for
    // again.
    let mut asked = 0;
    world.tamper(move |_, request, reply| match request.path.as_str() {
        "/v1/accounts" => {
            asked += 1;
            match asked {
                1 => Reply::error(503, "busy"),
                _ => reply,
            }
        }
        "/v1/sessions" if asked == 1 => Reply::error(401, "login_failed"),
        _ => reply,
    });
    creating.run(&machine.copy).unwrap_err();
    creating.run(&machine.copy).unwrap();

    let bodies: Vec<_> = world
        .server
        .seen()
        .into_iter()
        .filter(|request| request.path == "/v1/accounts")
        .map(|request| request.body)
        .collect();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0], bodies[1]);
}

#[test]
fn an_invite_refused_after_the_words_can_be_replaced() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    creating.set_invite(EMAIL, "DBF-used");

    let error = creating.run(&machine.copy).unwrap_err();
    assert_eq!(error, refused(Refusal::InviteInvalid));
    creating.set_invite(EMAIL, INVITE);
    creating.run(&machine.copy).unwrap();

    assert_created(&world, &machine);
}

#[test]
fn a_keyring_that_fails_stops_create_before_anything_is_sent() {
    let cases = [
        (
            0,
            Fault::Missing,
            FlowError::Keyring(KeyringError::Unavailable),
        ),
        (0, Fault::Locked, FlowError::Keyring(KeyringError::Locked)),
        (0, Fault::LosesWrites, FlowError::KeyringNotKept),
        (0, Fault::Garbles, FlowError::KeyringNotKept),
        (1, Fault::Locked, FlowError::Keyring(KeyringError::Locked)),
        (2, Fault::Locked, FlowError::Keyring(KeyringError::Locked)),
    ];

    for (left, fault, expected) in cases {
        let world = World::empty();
        let machine = Machine::default();
        let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
        machine.keyring.fail_after(left, fault);

        let error = creating.run(&machine.copy).unwrap_err();

        assert_eq!(error, expected, "{fault:?} at {left}");
        assert_eq!(error.remedy(), Remedy::FixKeyring);
        assert_eq!(world.server.seen().len(), 1, "{fault:?} at {left}");
        machine.keyring.heal();
        creating.run(&machine.copy).unwrap();
        assert_eq!(world.state().entries.len(), 1);
    }
}

#[test]
fn a_store_that_cannot_save_stops_create_before_anything_is_sent() {
    for left in 0..2 {
        let world = World::empty();
        let machine = Machine::default();
        let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
        machine.flows.fail_saves_after(Some(left));

        let error = creating.run(&machine.copy).unwrap_err();
        drop(creating);

        assert!(matches!(error, FlowError::Store(_)));
        assert_eq!(world.server.seen().len(), 1);
        machine.flows.fail_saves_after(None);
        match resume(machine.host(&world), &machine.copy).unwrap() {
            // Nothing was saved, so nothing is resumed.
            Resumed::Nothing => assert_eq!(left, 0),
            // The keys and the messages were, and the account never asked for.
            Resumed::Create(mut creating) => {
                assert_eq!(
                    creating.run(&machine.copy).unwrap_err(),
                    FlowError::NeedsInvite
                );
                creating.set_invite(EMAIL, INVITE);
                creating.run(&machine.copy).unwrap();
                assert_created(&world, &machine);
            }
            other => panic!("{other:?}"),
        }
    }
}

#[test]
fn a_create_cut_before_its_keys_were_stored_is_dropped() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    machine.keyring.fail_after(0, Fault::Locked);
    creating.run(&machine.copy).unwrap_err();

    drop(creating);
    // The keyring stayed locked, so the flow could not clean up either.
    assert!(machine.flows.json().contains("Creating"));
    let locked = resume(machine.host(&world), &machine.copy).unwrap_err();
    assert_eq!(locked, FlowError::Keyring(KeyringError::Locked));
    machine.keyring.heal();

    assert!(matches!(
        resume(machine.host(&world), &machine.copy).unwrap(),
        Resumed::Nothing
    ));
    assert!(!machine.flows.json().contains("Creating"));
}

#[test]
fn a_recovery_wrap_that_does_not_match_its_commitment_is_found() {
    let (world, machine, words) = account();
    let keys = machine.keys(&world);
    let device_id = machine.member(&world).device_id;
    let recovery = recovery_of(&words);
    let mut state = world.state();
    introduce_behind(
        &mut state,
        &keys,
        device_id,
        &recovery,
        Some(KeyCommitment::new([9; 32])),
    );
    let chain = &state.spaces[&space_of(&state)].chain;
    let identity: &IdentityChain = &state.identity;
    let to_recovery = wraps_of(&state)
        .iter()
        .filter(|wrap| matches!(wrap.recipient, KeyRecipient::Recovery { .. }));

    let good = to_recovery.clone().take(3);
    check_recovery_wraps(good, chain, identity, &recovery).unwrap();
    let error = check_recovery_wraps(to_recovery, chain, identity, &recovery).unwrap_err();

    assert_eq!(
        error,
        FlowError::Crypto(dbflux_sync_crypto::Error::CommitmentMismatch)
    );
}

#[test]
fn neither_what_is_saved_nor_debug_shows_a_secret() {
    let world = World::empty();
    let machine = Machine::default();
    let shown = start(machine.host(&world), EMAIL, INVITE).unwrap();
    let words = shown.words().unwrap().to_string();
    let debug_shown = format!("{shown:?}");
    let check = shown.written();
    let answer = asked(&words, check.positions());
    let debug_check = format!("{check:?}");
    let mut creating = check.answer([&answer[0], &answer[1], &answer[2]]).unwrap();
    world.cut_after(1, true);
    creating.run(&machine.copy).unwrap_err();

    let saved = machine.flows.json();
    let debug = format!("{debug_shown}{debug_check}{creating:?}");
    for text in [&saved, &debug] {
        for secret in machine.keyring.values() {
            assert!(!text.contains(&secret));
        }
        assert!(!text.contains(&words));
        assert!(!text.contains(INVITE));
        assert!(!text.contains(EMAIL));
    }
    assert!(!debug.contains(&answer[0]));
}

#[test]
fn an_abandoned_create_leaves_nothing_and_says_if_the_account_may_exist() {
    let world = World::empty();
    let machine = Machine::default();
    let (creating, _) = confirmed(machine.host(&world)).unwrap();
    assert_eq!(creating.abandon(&machine.copy), Ok(false));

    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    world.cut_after(0, true);
    creating.run(&machine.copy).unwrap_err();

    assert_eq!(creating.abandon(&machine.copy), Ok(true));
    assert!(machine.keyring.names().is_empty());
    assert!(!machine.flows.json().contains("Creating"));
}

#[test]
fn a_new_flow_is_refused_on_a_copy_that_has_one() {
    let (world, machine, _) = account();

    let error = start(machine.host(&world), "other@example.com", INVITE).unwrap_err();

    assert_eq!(error, FlowError::InProgress);
}

#[test]
fn a_keyring_locked_during_the_start_leaves_no_keys_behind_after_the_retry() {
    for left in 0..3 {
        let world = World::empty();
        let machine = Machine::default();
        let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
        machine.keyring.fail_after(left, Fault::Locked);
        creating.run(&machine.copy).unwrap_err();
        machine.keyring.heal();

        creating.run(&machine.copy).unwrap();

        assert_created(&world, &machine);
    }
}

#[test]
fn abandon_after_a_failed_start_frees_the_copy() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    machine.keyring.fail_after(1, Fault::Locked);
    creating.run(&machine.copy).unwrap_err();
    // The record stays while the keys could not be deleted.
    assert!(machine.flows.json().contains("Creating"));
    machine.keyring.heal();

    assert_eq!(creating.abandon(&machine.copy), Ok(false));

    assert!(machine.keyring.names().is_empty());
    assert!(!machine.flows.json().contains("Creating"));
    start(machine.host(&world), EMAIL, INVITE).unwrap();
}

#[test]
fn a_second_creation_does_not_take_the_place_of_the_first() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut first, _) = confirmed(machine.host(&world)).unwrap();
    let (mut second, _) = confirmed(machine.host(&world)).unwrap();
    world.cut_after(0, false);
    first.run(&machine.copy).unwrap_err();

    let refused = second.run(&machine.copy).map(|_| ()).unwrap_err();

    assert_eq!(refused, FlowError::InProgress);
    assert_eq!(refused.remedy(), Remedy::Resume);
    assert_eq!(machine.keyring.names().len(), 1);
    first.run(&machine.copy).unwrap();
    assert_created(&world, &machine);
}

#[test]
fn a_new_flow_is_refused_while_another_is_pending() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, words) = confirmed(machine.host(&world)).unwrap();
    let _request = requesting(&world, &machine);
    let keys = machine.keyring.names();

    let ran = creating.run(&machine.copy).map(|_| ()).unwrap_err();
    let create = start(machine.host(&world), EMAIL, INVITE).unwrap_err();
    let recover = crate::flow::recover::start(machine.host(&world), EMAIL, &words).unwrap_err();

    assert_eq!(
        [ran, create, recover],
        [
            FlowError::InProgress,
            FlowError::InProgress,
            FlowError::InProgress
        ]
    );
    assert_eq!(machine.keyring.names(), keys);
    assert!(machine.flows.json().contains("Joining"));
}

/// The account exists and the wraps to this device do not.
fn cut_after_the_account(world: &World) -> (Machine, Machine, String) {
    let machine = Machine::default();
    let (mut creating, words) = confirmed(machine.host(world)).unwrap();
    world.cut_after(1, false);
    creating.run(&machine.copy).unwrap_err();
    let other = Machine::default();
    crate::flow::recover::start(other.host(world), EMAIL, &words)
        .unwrap()
        .run(&other.copy)
        .unwrap();

    (machine, other, words)
}

fn resumed_create(world: &World, machine: &Machine) -> Creating {
    let Resumed::Create(creating) = resume(machine.host(world), &machine.copy).unwrap() else {
        panic!("expected a create to resume");
    };

    *creating
}

#[test]
fn a_cut_creation_goes_on_after_another_device_introduced_the_audit_key() {
    let world = World::empty();
    let (machine, other, words) = cut_after_the_account(&world);
    introduce_behind(
        &mut world.state(),
        &other.keys(&world),
        other.member(&world).device_id,
        &recovery_of(&words),
        None,
    );

    resumed_create(&world, &machine).run(&machine.copy).unwrap();

    let state = world.state();
    let chain = &state.spaces[&space_of(&state)].chain;
    assert_eq!(chain.unretired_keys().len(), 3);
}

#[test]
fn a_cut_creation_introduces_its_audit_key_after_what_another_device_wrote() {
    let world = World::empty();
    let (machine, other, _) = cut_after_the_account(&world);
    {
        let mut state = world.state();
        let space_id = space_of(&state);
        let keys = other.keys(&world);
        let sender = author(&state.identity, other.member(&world).device_id);
        let key = dbflux_sync_crypto::SpaceKey::Records(
            dbflux_sync_crypto::RecordsKey::generate().unwrap(),
        );
        let op = SpaceOp::IntroduceKey {
            key_id: key.key_id(),
            purpose: key.purpose(),
            commitment: key.commitment(&space_id).unwrap(),
        };
        let head = state.spaces[&space_id].chain.head();
        let entry = space_entry(&keys, &space_id, sender, head, op).unwrap();
        let identity = state.identity.clone();
        let space = state.spaces.get_mut(&space_id).unwrap();
        space
            .chain
            .extend(std::slice::from_ref(&entry), &identity)
            .unwrap();
        space.entries.push(entry);
    }

    resumed_create(&world, &machine).run(&machine.copy).unwrap();

    let state = world.state();
    let chain = &state.spaces[&space_of(&state)].chain;
    let audit = chain
        .unretired_keys()
        .iter()
        .filter(|key| key.1.id() == KeyPurpose::Audit.id())
        .count();
    assert_eq!(audit, 1);
}

#[test]
fn a_creator_revoked_before_it_finished_is_told() {
    let world = World::empty();
    let (machine, other, _) = cut_after_the_account(&world);
    {
        let mut state = world.state();
        let me = other.member(&world).device_id;
        let device_id = state
            .identity
            .active_devices()
            .map(|device| device.device_id)
            .find(|id| *id != me)
            .unwrap();
        let cutoffs = state.cutoffs();
        let op = dbflux_sync_protocol::IdentityOp::RevokeDevice {
            device_id,
            wipe: false,
            cutoffs,
        };
        append_by(&mut state, &other.keys(&world), me, op);
    }
    let mut creating = resumed_create(&world, &machine);

    let error = creating.run(&machine.copy).map(|_| ()).unwrap_err();

    assert_eq!(error, FlowError::Revoked);
    creating.abandon(&machine.copy).unwrap();
    assert!(machine.keyring.names().is_empty());
    assert_eq!(machine.copy.messages(), crate::Messages::default());
}

#[test]
fn a_cut_creation_ends_as_a_member_after_its_records_key_was_retired_elsewhere() {
    let world = World::empty();
    let (machine, other, words) = cut_after_the_account(&world);
    {
        let mut state = world.state();
        let (keys, me) = (other.keys(&world), other.member(&world).device_id);
        introduce_behind(&mut state, &keys, me, &recovery_of(&words), None);
        retire_records_behind(&mut state, &keys, me);
    }
    let mut creating = resumed_create(&world, &machine);

    let ran = creating.run(&machine.copy).map(|_| ());

    assert_eq!(ran, Ok(()));
    let member = machine.member(&world);
    assert!(devices(&world).contains(&member.device_id));
    // It holds the record ids key. The audit key of the other device waits for
    // that device to wrap it.
    assert_eq!(machine.open_all(&world), (1, 1));
    crate::flow::wrap::wrap_missing(
        &other.host(&world),
        &mut other.replica(&world),
        &mut other.session(&world),
    )
    .unwrap();
    assert_eq!(machine.open_all(&world), (2, 0));
}

#[test]
fn a_cut_creation_ends_as_a_member_after_the_words_were_changed_elsewhere() {
    let world = World::empty();
    let (machine, other, words) = cut_after_the_account(&world);
    change_words_behind(
        &mut world.state(),
        &other.keys(&world),
        other.member(&world).device_id,
        &words,
    );
    let mut creating = resumed_create(&world, &machine);

    let ran = creating.run(&machine.copy).map(|_| ());

    assert_eq!(ran, Ok(()));
    let state = world.state();
    let chain = &state.spaces[&space_of(&state)].chain;
    let audit = chain
        .unretired_keys()
        .iter()
        .filter(|key| key.1.id() == KeyPurpose::Audit.id())
        .count();
    assert_eq!(audit, 1);
}

/// Something another device does between the pull of a resumed creation and its
/// writes. The creation pulls again and ends.
fn publish_is_overtaken(words_change: bool) {
    let world = World::empty();
    let (machine, other, words) = cut_after_the_account(&world);
    let (keys, me) = (other.keys(&world), other.member(&world).device_id);
    let mut once = true;
    world.tamper(move |state, request, reply| {
        // Behind the pull of the creation: at its last read.
        if once && request.method == "GET" && request.path.ends_with("/entries") {
            once = false;
            if words_change {
                change_words_behind(state, &keys, me, &words);
            } else {
                introduce_behind(state, &keys, me, &recovery_of(&words), None);
                retire_records_behind(state, &keys, me);
            }
        }
        reply
    });
    let mut creating = resumed_create(&world, &machine);

    let ran = creating.run(&machine.copy).map(|_| ());

    assert_eq!(ran, Ok(()));
    assert!(devices(&world).contains(&machine.member(&world).device_id));
}

#[test]
fn words_changed_between_the_pull_and_the_writes_of_a_creation_do_not_stop_it() {
    publish_is_overtaken(true);
}

#[test]
fn a_key_retired_between_the_pull_and_the_writes_of_a_creation_does_not_stop_it() {
    publish_is_overtaken(false);
}

#[test]
fn another_email_after_a_lost_answer_is_told() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    world.cut_after(0, true);
    creating.run(&machine.copy).unwrap_err();
    creating.set_invite("other@example.com", INVITE);

    let error = creating.run(&machine.copy).map(|_| ()).unwrap_err();

    assert_eq!(error, FlowError::OtherEmail);
    assert_eq!(error.remedy(), Remedy::EnterAgain);
    assert!(machine.host(&world).saved().unwrap().member().is_none());
    creating.set_invite(EMAIL, INVITE);
    creating.run(&machine.copy).unwrap();
    assert_created(&world, &machine);
}

#[test]
fn the_positions_asked_back_are_drawn_anew() {
    let world = World::empty();
    let machine = Machine::default();

    let drawn: BTreeSet<[usize; 3]> = (0..4)
        .map(|_| {
            let shown = start(machine.host(&world), EMAIL, INVITE).unwrap();
            shown.written().positions()
        })
        .collect();

    assert!(drawn.len() > 1, "{drawn:?}");
}

#[test]
fn the_phrase_is_dropped_once_the_account_exists() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    world.cut_after(1, false);

    creating.run(&machine.copy).unwrap_err();

    assert!(!world.state().enrolling.unborn);
    assert!(!creating.holds_phrase());
}

#[test]
fn a_login_that_fails_otherwise_does_not_ask_for_the_account_again() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    world.cut_after(0, true);
    creating.run(&machine.copy).unwrap_err();
    world.tamper(|_, request, reply| match request.path.as_str() {
        "/v1/sessions" => Reply::error(503, "busy"),
        _ => reply,
    });

    let error = creating.run(&machine.copy).map(|_| ()).unwrap_err();

    assert_eq!(
        error,
        FlowError::Api(ApiError::Wait {
            retry_after: None,
            status: 503
        })
    );
    assert_eq!(world.server.count("POST", "/v1/accounts"), 1);
}

#[test]
fn an_account_is_not_asked_for_with_keys_that_are_not_its_device() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    machine.flows.fail_saves_after(Some(1));
    creating.run(&machine.copy).unwrap_err();
    machine.flows.fail_saves_after(None);
    machine
        .keyring
        .replace_all(&DeviceKeys::generate().unwrap().export());

    let error = creating.run(&machine.copy).map(|_| ()).unwrap_err();

    assert_eq!(error, FlowError::KeysGone);
    assert_eq!(error.remedy(), Remedy::StartOver);
    assert_eq!(world.server.count("POST", "/v1/accounts"), 0);
}

/// A creation whose keys were stored and whose account was never asked for.
fn cut_before_the_account(world: &World, machine: &Machine) {
    let (mut creating, _) = confirmed(machine.host(world)).unwrap();
    machine.flows.fail_saves_after(Some(1));
    creating.run(&machine.copy).map(|_| ()).unwrap_err();
    machine.flows.fail_saves_after(None);
}

#[test]
fn an_entry_that_does_not_import_counts_as_gone() {
    let world = World::empty();
    let machine = Machine::default();
    cut_before_the_account(&world, &machine);
    machine.keyring.replace_all("damaged");

    let blocked = start(machine.host(&world), EMAIL, INVITE).unwrap_err();
    assert_eq!(blocked.remedy(), Remedy::Resume);
    let resumed = resume(machine.host(&world), &machine.copy).unwrap();

    assert!(matches!(resumed, Resumed::Nothing), "{resumed:?}");
    assert!(machine.keyring.names().is_empty());
    create(&world, &machine);
}

#[test]
fn a_member_with_an_entry_that_does_not_import_has_no_keys() {
    let (world, machine, _) = account();
    let member = machine.member(&world);
    machine.keyring.replace_all("damaged");

    let error = machine
        .host(&world)
        .session(member)
        .map(|_| ())
        .unwrap_err();

    assert_eq!(error, FlowError::MemberKeysGone);
}

#[test]
fn a_resumed_creation_whose_keys_are_gone_says_so() {
    let world = World::empty();
    let machine = Machine::default();
    cut_before_the_account(&world, &machine);
    let Resumed::Create(mut creating) = resume(machine.host(&world), &machine.copy).unwrap() else {
        panic!("expected the creation to resume");
    };
    let host = machine.host(&world);
    let Some(crate::flow::Enrolling::Creating(record)) = host.saved().unwrap().enrolling else {
        panic!("expected a saved creation");
    };
    host.drop_keys(&host.key_of(record.member())).unwrap();
    creating.set_invite(EMAIL, INVITE);

    for _ in 0..2 {
        let error = creating.run(&machine.copy).map(|_| ()).unwrap_err();

        assert_eq!(error, FlowError::KeysGone);
        assert_eq!(error.remedy(), Remedy::StartOver);
    }
    assert_eq!(creating.abandon(&machine.copy), Ok(false));
    create(&world, &machine);
}

#[test]
fn a_step_computed_from_a_state_that_changed_is_not_saved() {
    let world = World::empty();
    let machine = std::sync::Arc::new(Machine::default());
    let (other, shared) = (world.client.clone(), machine.clone());
    // `start` reads once: the next read is the one `run` saves from.
    let host = stale_host(&world, &machine, 1, move || {
        let host = Host::new(
            other,
            "stable",
            shared.keyring.clone(),
            shared.flows.clone(),
        );
        host.begin(crate::flow::Enrolling::Joining {
            device_id: DeviceId::new(uuid::Uuid::new_v4()),
            shown: false,
        })
        .unwrap();
    });
    let (mut creating, _) = confirmed(host).unwrap();

    let error = creating.run(&machine.copy).map(|_| ()).unwrap_err();

    assert_eq!(error, FlowError::Store(crate::StoreError::Changed));
    assert_eq!(error.remedy(), Remedy::TryAgain);
    assert!(machine.flows.json().contains("Joining"));
    assert!(machine.keyring.names().is_empty());
}

#[test]
fn a_creation_that_lost_its_record_does_not_make_a_member() {
    let world = World::empty();
    let machine = std::sync::Arc::new(Machine::default());
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    let (client, shared) = (world.client.clone(), machine.clone());
    let copy = HookedCopy::new(machine.copy.clone(), At::Append(0), move || {
        let host = Host::new(
            client,
            "stable",
            shared.keyring.clone(),
            shared.flows.clone(),
        );
        host.update(|saved| {
            saved.enrolling = None;
            Ok(())
        })
        .unwrap();
    });

    let error = creating.run(&copy).map(|_| ()).unwrap_err();

    assert_eq!(error, FlowError::InProgress);
    assert!(machine.host(&world).saved().unwrap().member().is_none());
}

#[test]
fn a_cut_creation_says_whether_the_account_may_exist() {
    let world = World::empty();
    let machine = Machine::default();
    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    assert!(!creating.may_exist());

    world.cut_after(0, true);
    creating.run(&machine.copy).map(drop).unwrap_err();
    drop(creating);

    assert!(resumed_create(&world, &machine).may_exist());
}
