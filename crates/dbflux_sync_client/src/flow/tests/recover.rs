use dbflux_sync_crypto::RecoveryPhrase;
use dbflux_sync_protocol::{
    Hash, IdentityOp, KeyCommitment, KeyPurpose, Signer, SpaceOp, UnacceptedIdentityEntry,
    UnacceptedOp,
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
                let Resumed::Recover(mut flow) = resume(new.host(&world), &new.copy).unwrap()
                else {
                    panic!("expected a recovery to resume");
                };
                assert!(flow.needs_phrase());
                assert_eq!(
                    flow.run(&new.copy).map(|_| ()).unwrap_err(),
                    FlowError::NeedsPhrase
                );
                let other = RecoveryPhrase::generate().unwrap().words().to_string();
                assert_eq!(flow.give_phrase(&other), Err(FlowError::OtherWords));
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

    let Resumed::Recover(mut flow) = resume(new.host(&world), &new.copy).unwrap() else {
        panic!("expected a recovery to resume");
    };
    assert!(!flow.needs_phrase());
    flow.run(&new.copy).unwrap();

    assert_eq!(world.server.count("POST", "/v1/identity"), before);
    assert_recovered(&world, &new, "");
}

/// The laptop sets another phrase, authorized by the words in force.
fn change_words(state: &mut State, keys: &DeviceKeys, device: DeviceId, words: &str) {
    let next = RecoveryPhrase::generate().unwrap();
    change_words_to(state, keys, device, words, &next);
}

fn change_words_to(
    state: &mut State,
    keys: &DeviceKeys,
    device: DeviceId,
    words: &str,
    next: &RecoveryPhrase,
) {
    let next = next.recovery_keys().unwrap();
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
        flow.abandon(&new.copy).unwrap();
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
    drop(flow);
    new.keyring.heal();

    assert!(matches!(
        resume(new.host(&world), &new.copy).unwrap(),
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

#[test]
fn a_keyring_locked_during_a_recovery_start_leaves_one_set_of_keys() {
    for left in 0..2 {
        let (world, _, words) = account();
        let new = Machine::default();
        let mut flow = begin(&world, &new, &words).unwrap();
        new.keyring.fail_after(left, Fault::Locked);
        flow.run(&new.copy).map(|_| ()).unwrap_err();
        new.keyring.heal();

        flow.run(&new.copy).unwrap();

        assert_recovered(&world, &new, &format!("left {left}"));
    }
}

/// A recovery cut after its first pull.
fn pulled_and_cut(world: &World, machine: &Machine, words: &str) -> Recovering {
    let mut flow = begin(world, machine, words).unwrap();
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true => Reply::error(503, "busy"),
            false => reply,
        },
    );
    flow.run(&machine.copy).map(|_| ()).unwrap_err();
    world.honest_again();
    assert!(machine.copy.appends() > 0);

    flow
}

#[test]
fn a_recovery_abandoned_after_its_first_pull_can_start_again() {
    let (world, _, words) = account();
    let new = Machine::default();
    let flow = pulled_and_cut(&world, &new, &words);

    let added = flow.abandon(&new.copy).unwrap();

    assert!(added.is_some());
    assert_eq!(new.copy.messages(), crate::Messages::default());
    begin(&world, &new, &words).unwrap().run(&new.copy).unwrap();
    assert_eq!(new.open_all(&world), (3, 0));
}

#[test]
fn another_account_can_be_created_after_an_abandoned_recovery() {
    let (world, _, words) = account();
    let new = Machine::default();
    pulled_and_cut(&world, &new, &words)
        .abandon(&new.copy)
        .unwrap();

    let other = World::empty();
    create(&other, &new);

    assert_eq!(new.open_all(&other), (3, 0));
}

#[test]
fn words_that_changed_lead_to_a_new_start_at_any_cut() {
    for cut in [0, 5, 6, 9] {
        let (world, laptop, words) = account();
        let new = Machine::default();
        let mut flow = begin(&world, &new, &words).unwrap();
        world.cut_after(cut, true);
        flow.run(&new.copy).map(|_| ()).unwrap_err();
        let keys = laptop.keys(&world);
        let me = laptop.member(&world).device_id;
        change_words(&mut world.state(), &keys, me, &words);

        let error = flow.run(&new.copy).map(|_| ()).unwrap_err();

        assert_eq!(error, FlowError::WordsChanged, "cut {cut}");
        assert_eq!(error.remedy(), Remedy::StartOver, "cut {cut}");
        let added = flow.abandon(&new.copy).unwrap();
        assert_eq!(
            added.is_some_and(|added| devices(&world).contains(&added)),
            devices(&world).len() == 2,
            "cut {cut}"
        );
    }
}

#[test]
fn a_mistyped_input_is_asked_for_again() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let mut list: Vec<&str> = words.split(' ').collect();
    list[10] = "harbro";
    let unknown = begin(&world, &new, &list.join(" ")).unwrap_err();
    let short = begin(&world, &new, "orbit velvet").unwrap_err();
    let code = |code: &str| {
        crate::flow::approve::start(laptop.host(&world), &mut laptop.session(&world), code)
            .unwrap_err()
    };

    for error in [
        unknown,
        short,
        code("7KQ4 M9XT"),
        code("!!!!!!!!!!!!!!!!!!!!!!!!!!"),
        code("0000000000000000000000000Z"),
    ] {
        assert_eq!(error.remedy(), Remedy::EnterAgain, "{error:?}");
    }
}

#[test]
fn a_key_retired_during_a_recovery_is_passed_over() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
    let mut once = true;
    world.tamper(move |state, request, reply| {
        if once && request.method == "GET" && request.path.ends_with("/key-wraps") {
            once = false;
            let space_id = space_of(state);
            let sender = author(&state.identity, me);
            let chain = &state.spaces[&space_id].chain;
            let audit = chain
                .unretired_keys()
                .iter()
                .find(|key| key.1.id() == KeyPurpose::Audit.id())
                .unwrap()
                .0;
            let op = SpaceOp::RetireKey { key_id: audit };
            let entry = space_entry(&keys, &space_id, sender, chain.head(), op).unwrap();
            let identity = state.identity.clone();
            let space = state.spaces.get_mut(&space_id).unwrap();
            space
                .chain
                .extend(std::slice::from_ref(&entry), &identity)
                .unwrap();
            space.entries.push(entry);
        }
        reply
    });

    let done = flow.run(&new.copy).unwrap();

    assert_eq!(done.unopened, []);
    assert_eq!(new.open_all(&world), (2, 0));
}

#[test]
fn keys_that_were_lost_are_told_after_a_restart() {
    let (world, laptop, words) = account();
    let bad = introduce_behind(
        &mut world.state(),
        &laptop.keys(&world),
        laptop.member(&world).device_id,
        &recovery_of(&words),
        Some(KeyCommitment::new([9; 32])),
    );
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    new.flows.fail_saves_after(Some(3));
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    assert!(!flow.holds_phrase());
    drop(flow);
    new.flows.fail_saves_after(None);
    let Resumed::Recover(mut flow) = resume(new.host(&world), &new.copy).unwrap() else {
        panic!("expected a recovery to resume");
    };

    let done = flow.run(&new.copy).unwrap();

    assert_eq!(done.unopened.len(), 1);
    assert_eq!(done.unopened[0].key_id, bad);
}

#[test]
fn another_key_under_the_id_of_this_device_is_refused() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    world.cut_after(0, false);
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    let device_id = match new.host(&world).saved().unwrap().enrolling {
        Some(crate::flow::Enrolling::Recovering(record)) => record.member().device_id,
        other => panic!("{other:?}"),
    };
    let device = DeviceKeys::generate().unwrap().entry(device_id);
    append_by(
        &mut world.state(),
        &laptop.keys(&world),
        laptop.member(&world).device_id,
        IdentityOp::AddDevice { device },
    );

    let error = flow.run(&new.copy).map(|_| ()).unwrap_err();

    assert_eq!(error, FlowError::DeviceRefused);
    assert_eq!(world.server.count("POST", "/v1/identity"), 0);
}

#[test]
fn a_server_that_logs_in_words_of_another_account_is_not_believed() {
    let (world, laptop, words) = account();
    let new = Machine::default();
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

    let error = begin(&world, &new, &words).unwrap_err();

    assert_eq!(error, FlowError::WordsRefused);
}

/// The words change after the first pull, and the server goes on taking the old
/// ones and giving their wraps.
#[test]
fn words_that_changed_after_the_first_pull_wrap_nothing() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let mut flow = pulled_and_cut(&world, &new, &words);
    let old = {
        let state = world.state();
        wraps_of(&state)
            .iter()
            .filter(|wrap| matches!(wrap.recipient, KeyRecipient::Recovery { .. }))
            .cloned()
            .collect::<Vec<_>>()
    };
    let me = laptop.member(&world).device_id;
    change_words(&mut world.state(), &laptop.keys(&world), me, &words);
    world.tamper(move |state, request, reply| {
        if request.path == "/v1/sessions" && reply.status == 401 {
            return Reply::json(serde_json::json!({"token": "old-words", "expires_at_ms": 1}));
        }
        if request.bearer.as_deref() != Some("old-words") {
            return reply;
        }
        if request.path == "/v1/identity" {
            let entries = state
                .entries
                .get(request.after() as usize..)
                .unwrap_or_default();
            return Reply::json(serde_json::json!({ "entries": entries }));
        }
        let page = match request.query.is_empty() {
            true => old.clone(),
            false => Vec::new(),
        };
        Reply::json(serde_json::json!({ "key_wraps": page }))
    });
    let before = world.server.count("POST", &wraps_path(&world));

    let error = flow.run(&new.copy).map(|_| ()).unwrap_err();

    assert_eq!(error, FlowError::WordsChanged);
    assert_eq!(world.server.count("POST", &wraps_path(&world)), before);
}

fn wraps_path(world: &World) -> String {
    format!("/v1/spaces/{}/key-wraps", space_of(&world.state()))
}

#[test]
fn a_wrap_that_does_not_open_does_not_hide_one_that_does() {
    let (world, _, words) = account();
    {
        let mut state = world.state();
        let space_id = space_of(&state);
        let wraps = state.enrolling.wraps.get_mut(&space_id).unwrap();
        let mut forged = wraps
            .iter()
            .find(|wrap| matches!(wrap.recipient, KeyRecipient::Recovery { .. }))
            .unwrap()
            .clone();
        forged.signature = dbflux_sync_protocol::Signature::new([1; 64]);
        wraps.insert(0, forged);
    }
    let new = Machine::default();

    let done = begin(&world, &new, &words).unwrap().run(&new.copy).unwrap();

    assert_eq!(done.unopened, []);
}

#[test]
fn keys_that_are_not_the_ones_of_the_recovery_add_no_device() {
    let (world, _, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    world.cut_after(0, false);
    flow.run(&new.copy).unwrap_err();
    new.keyring
        .replace_all(&DeviceKeys::generate().unwrap().export());

    let error = flow.run(&new.copy).map(|_| ()).unwrap_err();

    assert_eq!(error, FlowError::KeysGone);
    assert_eq!(devices(&world).len(), 1);
}

#[test]
fn a_resumed_recovery_given_other_words_can_start_over() {
    let (world, laptop, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    world.cut_after(6, true);
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    drop(flow);
    let next = RecoveryPhrase::generate().unwrap();
    let keys = laptop.keys(&world);
    let me = laptop.member(&world).device_id;
    change_words_to(&mut world.state(), &keys, me, &words, &next);
    let Resumed::Recover(mut flow) =
        crate::flow::resume::resume(new.host(&world), &new.copy).unwrap()
    else {
        panic!("expected the recovery to resume");
    };

    let error = flow.give_phrase(&next.words()).unwrap_err();

    assert_eq!(error, FlowError::OtherWords);
    assert_eq!(error.remedy(), Remedy::EnterAgainOrStartOver);
    flow.abandon(&new.copy).unwrap();
    begin(&world, &new, &next.words())
        .unwrap()
        .run(&new.copy)
        .unwrap();
    assert_eq!(new.keyring.names().len(), 1);
}

#[test]
fn a_cut_recovery_says_whether_the_device_may_be_added() {
    let (world, _, words) = account();
    let new = Machine::default();
    let mut flow = begin(&world, &new, &words).unwrap();
    assert!(!flow.may_be_added());

    // The challenge, the login and two pages of the chain come first.
    world.cut_after(4, false);
    flow.run(&new.copy).map(|_| ()).unwrap_err();
    drop(flow);

    let Resumed::Recover(flow) = resume(new.host(&world), &new.copy).unwrap() else {
        panic!("expected a recovery to resume");
    };
    assert!(flow.may_be_added());
}
