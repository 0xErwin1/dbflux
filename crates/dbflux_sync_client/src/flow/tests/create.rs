use dbflux_sync_protocol::{KeyCommitment, KeyPurpose};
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
                let Resumed::Create(mut creating) = resume(machine.host(&world)).unwrap() else {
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
                resume(machine.host(&world)).unwrap(),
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
        match resume(machine.host(&world)).unwrap() {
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

    // The keyring stayed locked, so the flow could not clean up either.
    assert!(machine.flows.json().contains("Creating"));
    let locked = resume(machine.host(&world)).unwrap_err();
    assert_eq!(locked, FlowError::Keyring(KeyringError::Locked));
    machine.keyring.heal();

    assert!(matches!(
        resume(machine.host(&world)).unwrap(),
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
    assert_eq!(creating.abandon(), Ok(false));

    let (mut creating, _) = confirmed(machine.host(&world)).unwrap();
    world.cut_after(0, true);
    creating.run(&machine.copy).unwrap_err();

    assert_eq!(creating.abandon(), Ok(true));
    assert!(machine.keyring.names().is_empty());
    assert!(!machine.flows.json().contains("Creating"));
}

#[test]
fn a_new_flow_is_refused_on_a_copy_that_has_one() {
    let (world, machine, _) = account();

    let error = start(machine.host(&world), "other@example.com", INVITE).unwrap_err();

    assert_eq!(error, FlowError::InProgress);
}
