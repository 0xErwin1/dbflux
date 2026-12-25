use dbflux_sync_crypto::RecoveryPhrase;
use dbflux_sync_protocol::{
    Hash, IdentityOp, KeyCommitment, Signer, UnacceptedIdentityEntry, UnacceptedOp,
};

use super::*;
use crate::{
    KeyringError, Remedy,
    flow::{
        KeyFault,
        recover::{Recovering, Undetected, start},
        resume::{Resumed, resume},
    },
    test_support::{Fault, Reply},
};

fn begin(world: &World, machine: &Machine, words: &str) -> Result<Recovering, FlowError> {
    start(machine.host(world), EMAIL, words)
}

/// The account has the recovered device, with every key.
fn assert_recovered(world: &World, machine: &Machine, context: &str) {
    assert_eq!(devices(world).len(), 2, "{context}");
    assert_eq!(machine.open_all(world), (3, 0), "{context}");
    assert_eq!(machine.keyring.names().len(), 1, "{context}");
}

#[test]
fn the_words_bring_back_an_account_whose_device_is_gone() {
    let (world, laptop, words) = account();
    drop(laptop);
    let new = Machine::default();

    let done = begin(&world, &new, &words).unwrap().run(&new.copy).unwrap();

    assert_eq!(done.unopened, []);
    assert_eq!(
        done.undetected,
        [
            Undetected::ShorterIdentityHistory,
            Undetected::MissingSpaces
        ]
    );
    assert_eq!(done.replica.space_ids().count(), 1);
    assert_recovered(&world, &new, "");
}

#[test]
fn words_that_do_not_open_the_account_add_nothing() {
    let (world, _, words) = account();
    let new = Machine::default();
    let other = RecoveryPhrase::generate().unwrap().words().to_string();

    let wrong = begin(&world, &new, &other).unwrap_err();
    let unknown = start(new.host(&world), "who@example.com", &words).unwrap_err();
    let typo = begin(&world, &new, &words.replacen(' ', " zzz ", 1)).unwrap_err();

    assert_eq!(wrong, FlowError::WordsRefused);
    assert_eq!(unknown, FlowError::WordsRefused);
    assert!(matches!(typo, FlowError::Crypto(_)));
    assert_eq!(wrong.remedy(), Remedy::EnterAgain);
    assert_eq!(devices(&world).len(), 1);
    assert!(new.keyring.names().is_empty());
}

#[test]
fn a_cut_after_any_request_of_a_recovery_adds_one_device() {
    for done in [true, false] {
        for left in 0.. {
            let (world, _, words) = account();
            let new = Machine::default();
            world.cut_after(left, done);

            let mut flow = begin(&world, &new, &words)
                .or_else(|_| begin(&world, &new, &words))
                .unwrap();
            flow.run(&new.copy)
                .or_else(|_| flow.run(&new.copy))
                .unwrap();

            let unreached = world.cut_pending();
            assert_recovered(&world, &new, &format!("cut {left}, done {done}"));
            if unreached {
                break;
            }
        }
    }
}

#[test]
fn a_restarted_recovery_asks_for_the_words_again_and_adds_one_device() {
    for done in [true, false] {
        for left in 0.. {
            let (world, _, words) = account();
            let new = Machine::default();
            let mut flow = begin(&world, &new, &words).unwrap();
            world.cut_after(left, done);
            let first = flow.run(&new.copy).map(|_| ());
            drop(flow);

            if first.is_err() {
                let Resumed::Recover(mut flow) = resume(new.host(&world)).unwrap() else {
                    panic!("expected a recovery to resume");
                };
                assert!(flow.needs_phrase());
                assert_eq!(
                    flow.run(&new.copy).map(|_| ()).unwrap_err(),
                    FlowError::NeedsPhrase
                );
                let other = RecoveryPhrase::generate().unwrap().words().to_string();
                assert_eq!(flow.give_phrase(&other), Err(FlowError::WordsRefused));
                flow.give_phrase(&words).unwrap();
                flow.run(&new.copy).unwrap();
            }

            let unreached = world.cut_pending();
            assert_recovered(&world, &new, &format!("cut {left}, done {done}"));
            if unreached {
                break;
            }
        }
    }
}

#[test]
fn a_chain_that_moved_is_read_again_before_the_device_is_added() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    let keys = laptop.keys(&world);
    let me = laptop.member(&world).device_id;
    let mut once = true;
    world.tamper(move |state, request, reply| {
        // After the last, empty page: what the flow read is now behind.
        if once && request.path == "/v1/identity" && request.query == "after=1" {
            once = false;
            let other = DeviceKeys::generate()
                .unwrap()
                .entry(DeviceId::new(uuid::Uuid::new_v4()));
            append_by(state, &keys, me, IdentityOp::AddDevice { device: other });
        }
        reply
    });

    let done = flow.run(&new.copy).unwrap();

    assert_eq!(world.server.count("POST", "/v1/identity"), 2);
    assert!(devices(&world).contains(&done.member.device_id));
    assert_eq!(devices(&world).len(), 3);
}

#[test]
fn a_recovery_whose_wraps_are_stored_needs_no_words() {
    let (world, _, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    // The save that ends the flow fails: the three before it succeed.
    new.flows.fail_saves_after(Some(3));
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    drop(flow);
    new.flows.fail_saves_after(None);
    let before = world.server.count("POST", "/v1/identity");

    let Resumed::Recover(mut flow) = resume(new.host(&world)).unwrap() else {
        panic!("expected a recovery to resume");
    };
    assert!(!flow.needs_phrase());
    flow.run(&new.copy).unwrap();

    assert_eq!(world.server.count("POST", "/v1/identity"), before);
    assert_recovered(&world, &new, "");
}

/// The laptop sets another phrase, authorized by the words in force.
fn change_words(state: &mut State, keys: &DeviceKeys, device: DeviceId, words: &str) {
    let next = RecoveryPhrase::generate().unwrap().recovery_keys().unwrap();
    let head = state.identity.head();
    let account_id = state.account_id;
    let entry = UnacceptedIdentityEntry {
        seq: head.seq + 1,
        prev: head.hash,
        signer: Signer::Device { device_id: device },
        created_at_ms: 0,
        op: UnacceptedOp::SetRecovery {
            recovery_sign_public: next.sign_public(),
            recovery_kem_public: next.kem_public(),
            recovery_authorization: recovery_of(words)
                .authorize_replacement(&account_id, head, &next)
                .unwrap(),
        },
    };
    let acceptance = next.sign(&entry.acceptance_input(&account_id).unwrap());
    let unsigned = entry.with_acceptance(acceptance);
    let signature = keys.sign(&unsigned.signature_input(&account_id).unwrap());
    assert_ne!(head.hash, Hash::ZERO);
    state.apply_identity(unsigned.with_signature(signature));
}

#[test]
fn words_that_changed_meanwhile_add_nothing() {
    for during in [false, true] {
        let (world, laptop, words) = account();
        let new = Machine::default();
        let mut flow = begin(&world, &new, &words).unwrap();
        let keys = laptop.keys(&world);
        let me = laptop.member(&world).device_id;
        if during {
            let mut once = true;
            let words = words.clone();
            world.tamper(move |state, request, reply| {
                if once && request.method == "GET" && request.path == "/v1/identity" {
                    once = false;
                    change_words(state, &keys, me, &words);
                }
                reply
            });
        } else {
            change_words(&mut world.state(), &keys, me, &words);
        }

        let error = flow.run(&new.copy).map(|_| ()).unwrap_err();

        assert_eq!(error, FlowError::WordsChanged, "during: {during}");
        assert_eq!(devices(&world).len(), 1, "during: {during}");
        flow.abandon().unwrap();
        assert!(new.keyring.names().is_empty());
    }
}

#[test]
fn a_wrap_that_does_not_match_its_commitment_is_reported_and_the_rest_opened() {
    let (world, laptop, words) = account();
    let keys = laptop.keys(&world);
    let me = laptop.member(&world).device_id;
    let bad = introduce_behind(
        &mut world.state(),
        &keys,
        me,
        &recovery_of(&words),
        Some(KeyCommitment::new([9; 32])),
    );
    let new = Machine::default();

    let done = begin(&world, &new, &words).unwrap().run(&new.copy).unwrap();

    assert_eq!(done.unopened.len(), 1);
    assert_eq!(done.unopened[0].key_id, bad);
    assert_eq!(done.unopened[0].fault, KeyFault::Commitment);
    assert_eq!(new.open_all(&world), (3, 1));
}

#[test]
fn keys_wrapped_by_a_revoked_device_are_reported() {
    let (world, laptop, words) = account();
    let keys = laptop.keys(&world);
    let me = laptop.member(&world).device_id;
    {
        let mut state = world.state();
        let cutoffs = state.cutoffs();
        let op = IdentityOp::RevokeDevice {
            device_id: me,
            wipe: false,
            cutoffs,
        };
        append_by(&mut state, &keys, me, op);
    }
    let new = Machine::default();

    let done = begin(&world, &new, &words).unwrap().run(&new.copy).unwrap();

    assert_eq!(done.unopened.len(), 3);
    assert!(
        done.unopened
            .iter()
            .all(|lost| lost.fault == KeyFault::NoWrap)
    );
    assert_eq!(devices(&world), [done.member.device_id]);
}

#[test]
fn a_keyring_that_fails_stops_a_recovery_before_the_device_is_added() {
    for (fault, expected) in [
        (Fault::Locked, FlowError::Keyring(KeyringError::Locked)),
        (Fault::LosesWrites, FlowError::KeyringNotKept),
    ] {
        let (world, _, words) = account();
        let new = Machine::default();
        let mut flow = begin(&world, &new, &words).unwrap();
        new.keyring.fail_after(0, fault);
        let before = world.server.seen().len();

        let error = flow.run(&new.copy).map(|_| ()).unwrap_err();

        assert_eq!(error, expected);
        assert_eq!(world.server.seen().len(), before);
        new.keyring.heal();
        flow.run(&new.copy).unwrap();
        assert_recovered(&world, &new, "after the keyring healed");
    }
}

#[test]
fn a_recovery_cut_before_its_keys_were_stored_is_dropped() {
    let (world, _, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    new.keyring.fail_after(0, Fault::Locked);
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    new.keyring.heal();

    assert!(matches!(
        resume(new.host(&world)).unwrap(),
        Resumed::Nothing
    ));
    assert_eq!(devices(&world).len(), 1);
}

#[test]
fn the_words_stay_out_of_debug_and_of_the_saved_state() {
    let (world, _, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    world.cut_after(3, true);
    flow.run(&new.copy).map(|_| ()).unwrap_err();

    let text = format!("{flow:?}{}", new.flows.json());

    assert!(!text.contains(&words));
    assert!(!text.contains(EMAIL));
    for secret in new.keyring.values() {
        assert!(!text.contains(&secret));
    }
}

#[test]
fn a_lost_add_device_is_sent_again_with_the_same_bytes() {
    let (world, _, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    // The challenge, the login and two pages of the chain come first.
    world.cut_after(4, false);

    flow.run(&new.copy).map(|_| ()).unwrap_err();
    flow.run(&new.copy).unwrap();

    let sent: Vec<_> = world
        .server
        .seen()
        .into_iter()
        .filter(|request| request.method == "POST" && request.path == "/v1/identity")
        .map(|request| request.body)
        .collect();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
}

#[test]
fn a_wrap_the_verifier_refuses_is_not_opened() {
    let (world, _, words) = account();
    let mut forged = None;
    {
        let mut state = world.state();
        let space_id = space_of(&state);
        let wraps = state.enrolling.wraps.get_mut(&space_id).unwrap();
        for wrap in wraps.iter_mut() {
            if forged.is_none() && matches!(wrap.recipient, KeyRecipient::Recovery { .. }) {
                // The key inside is the right one: only the signature is not.
                wrap.signature = dbflux_sync_protocol::Signature::new([1; 64]);
                forged = Some(wrap.key_id);
            }
        }
    }
    let new = Machine::default();

    let done = begin(&world, &new, &words).unwrap().run(&new.copy).unwrap();

    assert_eq!(done.unopened.len(), 1);
    assert_eq!(Some(done.unopened[0].key_id), forged);
    assert_eq!(done.unopened[0].fault, KeyFault::Refused);
}

#[test]
fn a_server_that_still_takes_the_old_words_gets_no_device_added() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    // The chain it shows has another phrase, and it keeps the session open.
    let mut moved = world.state().clone();
    let me = laptop.member(&world).device_id;
    change_words(&mut moved, &laptop.keys(&world), me, &words);
    world.tamper(move |_, request, reply| {
        if request.path != "/v1/identity" || request.method != "GET" {
            return reply;
        }
        let entries = moved
            .entries
            .get(request.after() as usize..)
            .unwrap_or_default();
        Reply::json(serde_json::json!({ "entries": entries }))
    });

    let error = flow.run(&new.copy).map(|_| ()).unwrap_err();

    assert_eq!(error, FlowError::WordsChanged);
    assert_eq!(world.server.count("POST", "/v1/identity"), 0);
}
