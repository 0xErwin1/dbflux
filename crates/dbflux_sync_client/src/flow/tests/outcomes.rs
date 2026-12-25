//! What a change of the words says stays true: with two values of it, after one
//! that was closed, and about each key by itself.

use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use dbflux_sync_protocol::{
    DeviceId, IdentityEntry, IdentityOp, KeyCommitment, KeyId, KeyRecipient,
};
use uuid::Uuid;

use super::*;
use crate::{
    flow::{
        change::{Changed, Changing, Pending, Start, Words, resumed, start},
        create::ShowWords,
    },
    test_support::Reply,
};

fn begin(world: &World, machine: &Machine, old: &str) -> Start {
    start(
        machine.host(world),
        old,
        false,
        &mut machine.replica(world),
        &mut machine.session(world),
    )
    .unwrap()
}

fn answered_words(shown: ShowWords<Changing>) -> (Changing, String) {
    let words = shown.words().unwrap().to_string();
    let check = shown.written();
    let answer = asked(&words, check.positions());
    let changing = check.answer([&answer[0], &answer[1], &answer[2]]).unwrap();

    (changing, words)
}

fn changing(world: &World, machine: &Machine, old: &str) -> (Changing, String) {
    let Start::Ready(shown) = begin(world, machine, old) else {
        panic!("expected new words");
    };

    answered_words(shown)
}

fn changed(words: Words) -> Result<Changed, FlowError> {
    Ok(Changed {
        words,
        rotation_due: false,
    })
}

fn run(world: &World, machine: &Machine, changing: &mut Changing) -> Result<Changed, FlowError> {
    changing.run(&mut machine.replica(world), &mut machine.session(world))
}

/// What a restart finds: no value of the change may live.
fn pending(world: &World, machine: &Machine) -> Option<Changing> {
    match resumed(machine.host(world)).unwrap() {
        Pending::Nothing => None,
        Pending::Change(changing) => Some(*changing),
        Pending::Running => panic!("a value of the change lives"),
    }
}

fn in_force(world: &World, words: &str) -> bool {
    let keys = recovery_of(words);

    world
        .state()
        .identity
        .has_recovery_keys(&keys.sign_public(), &keys.kem_public())
}

fn appends(world: &World) -> Vec<serde_json::Value> {
    world
        .server
        .seen()
        .into_iter()
        .filter(|request| request.method == "POST" && request.path == "/v1/identity")
        .map(|request| request.json())
        .collect()
}

/// Runs the change while the server stores no append and answers `reply`.
fn run_denied(world: &World, machine: &Machine, changing: &mut Changing, reply: Reply) {
    let mut before = None;
    world.tamper(move |state, request, answer| {
        if request.method == "POST" && request.path == "/v1/identity" {
            *state = before.clone().unwrap();
            return reply.clone();
        }
        before = Some(state.clone());
        answer
    });
    run(world, machine, changing).unwrap_err();
    world.honest_again();
}

/// The append of this number is stored now, if the chain still takes it.
fn deliver(world: &World, number: usize) {
    let entry: IdentityEntry =
        serde_json::from_value(appends(world)[number]["entry"].clone()).unwrap();
    let mut state = world.state();
    if state.identity.clone().extend(&entry).is_ok() {
        state.apply_identity(entry);
    }
}

fn add_behind(world: &World, machine: &Machine) {
    let device = DeviceKeys::generate()
        .unwrap()
        .entry(DeviceId::new(Uuid::new_v4()));
    append_by(
        &mut world.state(),
        &machine.keys(world),
        machine.member(world).device_id,
        IdentityOp::AddDevice { device },
    );
}

fn unopenable_key(world: &World, machine: &Machine, old: &str) -> KeyId {
    introduce_behind(
        &mut world.state(),
        &machine.keys(world),
        machine.member(world).device_id,
        &recovery_of(old),
        Some(KeyCommitment::new([9; 32])),
    )
}

#[test]
fn a_change_that_was_closed_unsettled_is_not_forgotten_by_the_next() {
    let (world, laptop, old) = account();
    let (mut first, first_words) = changing(&world, &laptop, &old);
    run_denied(
        &world,
        &laptop,
        &mut first,
        Reply::error(422, "account_full"),
    );
    first.close().unwrap();

    let (mut second, second_words) = changing(&world, &laptop, &old);
    run_denied(&world, &laptop, &mut second, Reply::error(503, "busy"));

    let first_kem = serde_json::to_string(&recovery_of(&first_words).kem_public()).unwrap();
    assert!(laptop.flows.json().contains(&first_kem));
    assert!(second.earlier_words_may_work());
    deliver(&world, 0);
    assert!(!in_force(&world, &old) && !in_force(&world, &second_words));
    assert_eq!(run(&world, &laptop, &mut second), changed(Words::Earlier));
    assert!(second.earlier_words_may_work() && !second.both_must_be_kept());
    // The same after a restart, before and after the value is closed.
    drop(second);
    let mut again = pending(&world, &laptop).unwrap();
    assert_eq!(run(&world, &laptop, &mut again), changed(Words::Earlier));
    again.close().unwrap();
    assert!(pending(&world, &laptop).is_none());
    assert!(matches!(
        begin(&world, &laptop, &first_words),
        Start::Ready(_)
    ));
    assert!(!laptop.flows.json().contains(&first_kem));
}

fn assert_running(world: &World, machine: &Machine, old: &str) {
    assert!(matches!(resumed(machine.host(world)), Ok(Pending::Running)));
    assert!(matches!(begin(world, machine, old), Start::Running));
}

/// S20, L32 c: no second value says anything while one lives.
#[test]
fn a_second_window_is_told_that_the_change_runs() {
    let (world, laptop, old) = account();
    let Start::Ready(shown) = begin(&world, &laptop, &old) else {
        panic!("expected new words");
    };
    assert_running(&world, &laptop, &old);
    let (mut first, new) = answered_words(shown);
    assert_running(&world, &laptop, &old);
    run_denied(&world, &laptop, &mut first, Reply::dropped());
    assert_running(&world, &laptop, &old);
    add_behind(&world, &laptop);
    run_denied(&world, &laptop, &mut first, Reply::error(503, "busy"));
    assert_running(&world, &laptop, &old);

    deliver(&world, appends(&world).len() - 1);

    assert_eq!(run(&world, &laptop, &mut first), changed(Words::New));
    assert!(in_force(&world, &new));
    assert_running(&world, &laptop, &old);
    first.close().unwrap();
    assert!(pending(&world, &laptop).is_none());
}

/// A value that is gone, whatever took it, holds the change no longer.
#[test]
fn a_value_that_was_dropped_or_lost_in_a_panic_leaves_the_change_free() {
    let (world, laptop, old) = account();
    drop(begin(&world, &laptop, &old));
    let (mut first, _) = changing(&world, &laptop, &old);
    run_denied(&world, &laptop, &mut first, Reply::dropped());

    let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _held = first;
        panic!("the dialog fails");
    }));

    assert!(unwound.is_err());
    let again = pending(&world, &laptop).unwrap();
    assert!(again.both_must_be_kept());
}

/// S20: an earlier change that is stored before the new one is signed.
#[test]
fn an_earlier_change_stored_before_the_new_one_is_signed_wins() {
    let (world, laptop, old) = account();
    let Start::Ready(shown) = start(
        laptop.host(&world),
        &old,
        true,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap() else {
        panic!("expected new words");
    };
    let (mut first, first_words) = answered_words(shown);
    run_denied(&world, &laptop, &mut first, Reply::error(503, "busy"));
    first.close().unwrap();
    let (mut second, _) = changing(&world, &laptop, &old);
    assert!(second.earlier_words_may_work() && !second.both_must_be_kept());

    deliver(&world, 0);
    let done = run(&world, &laptop, &mut second);

    assert_eq!(
        done,
        Ok(Changed {
            words: Words::Earlier,
            // The one that was stopped said the old words may have been seen.
            rotation_due: true,
        })
    );
    assert!(in_force(&world, &first_words));
    assert_eq!(appends(&world).len(), 1);
    assert!(!second.holds_phrase());
}

/// S20: a stopped change that the chain is past cannot work any more.
#[test]
fn a_stopped_change_is_forgotten_once_the_chain_is_past_it() {
    for settled_by_the_next in [true, false] {
        let (world, laptop, old) = account();
        let (mut first, first_words) = changing(&world, &laptop, &old);
        run_denied(&world, &laptop, &mut first, Reply::dropped());
        first.close().unwrap();
        let first_kem = serde_json::to_string(&recovery_of(&first_words).kem_public()).unwrap();

        if settled_by_the_next {
            let (mut second, _) = changing(&world, &laptop, &old);
            assert_eq!(run(&world, &laptop, &mut second), changed(Words::New));
            assert!(!second.earlier_words_may_work());
            second.close().unwrap();
        } else {
            add_behind(&world, &laptop);
            let (second, _) = changing(&world, &laptop, &old);
            assert!(!second.earlier_words_may_work());
            assert!(!laptop.flows.json().contains(&first_kem));
        }
    }
}

/// S20: closing after an outcome lists nothing as stopped.
#[test]
fn a_change_closed_after_its_outcome_is_not_listed_as_stopped() {
    let (world, laptop, old) = account();
    let (mut first, _) = changing(&world, &laptop, &old);
    run(&world, &laptop, &mut first).unwrap();

    first.close().unwrap();

    assert!(laptop.flows.load().unwrap().stopped.is_empty());
}

/// A flow store whose next save fails without writing, once armed.
#[derive(Default)]
struct Failing {
    inner: Arc<MemoryFlows>,
    armed: AtomicBool,
}

impl FlowStore for Failing {
    fn load(&self) -> Result<Saved, StoreError> {
        self.inner.load()
    }

    fn save(&self, base: &Saved, saved: &Saved) -> Result<(), StoreError> {
        if self.armed.swap(false, Ordering::SeqCst) {
            return Err(StoreError::Failed("io".to_owned()));
        }

        self.inner.save(base, saved)
    }
}

/// S20: an entry signed again that could not be saved leaves the one the store
/// holds, and closing forgets that one.
#[test]
fn closing_after_a_new_entry_was_not_saved_forgets_the_saved_one() {
    let (world, laptop, old) = account();
    let store = Arc::new(Failing {
        inner: laptop.flows.clone(),
        ..Failing::default()
    });
    let host = Host::new(
        world.client.clone(),
        "stable",
        laptop.keyring.clone(),
        store.clone(),
    );
    let Start::Ready(shown) = start(
        host,
        &old,
        false,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap() else {
        panic!("expected new words");
    };
    let (mut first, _) = answered_words(shown);
    run_denied(&world, &laptop, &mut first, Reply::dropped());
    add_behind(&world, &laptop);
    store.armed.store(true, Ordering::SeqCst);
    let error = run(&world, &laptop, &mut first).unwrap_err();
    assert!(matches!(error, FlowError::Store(_)), "{error:?}");

    first.close().unwrap();

    assert!(pending(&world, &laptop).is_none());
    assert!(matches!(begin(&world, &laptop, &old), Start::Ready(_)));
}

/// What one request of a change ends in: whether the server stored it, and what
/// it said.
const ANSWERS: [&str; 6] = [
    "stored, lost",
    "stored, refused",
    "lost",
    "busy",
    "success",
    "moved",
];

fn answer_the_next_append(world: &World, answer: &'static str) {
    let mut before: Option<State> = None;
    world.tamper(move |state, request, reply| {
        if !(request.method == "POST" && request.path == "/v1/identity") {
            before = Some(state.clone());
            return reply;
        }
        if !answer.starts_with("stored") {
            state.clone_from(before.as_ref().unwrap());
        }
        match answer {
            "stored, refused" => Reply::error(422, "rejected"),
            "busy" => Reply::error(503, "busy"),
            "success" => Reply::new(204, ""),
            "moved" => {
                let body =
                    serde_json::json!({"error": "head_moved", "head": state.identity.head()});
                Reply::new(409, serde_json::to_vec(&body).unwrap())
            }
            _ => Reply::dropped(),
        }
    });
}

/// S20: after a change that was stopped, whatever the server does with the next
/// one, and whatever it stores late, what was said holds.
#[test]
fn what_is_said_after_a_stopped_change_holds_whatever_is_stored_late() {
    for first_answer in ["lost", "busy", "success"] {
        for second_answer in ANSWERS {
            for late in [0, 1] {
                let context = format!("{first_answer}, {second_answer}, late {late}");
                let (world, laptop, old) = account();
                let (mut first, first_words) = changing(&world, &laptop, &old);
                answer_the_next_append(&world, first_answer);
                run(&world, &laptop, &mut first).unwrap_err();
                world.honest_again();
                first.close().unwrap();
                let (mut second, second_words) = changing(&world, &laptop, &old);
                answer_the_next_append(&world, second_answer);
                let ran = run(&world, &laptop, &mut second);
                world.honest_again();
                assert!(second.earlier_words_may_work() || ran.is_ok(), "{context}");

                if ran.is_err() {
                    // The server stores one of the two now, if it still can.
                    deliver(&world, late);
                }
                let done = ran.or_else(|_| run(&world, &laptop, &mut second)).unwrap();

                let expected = match done.words {
                    Words::New => &second_words,
                    Words::Earlier => &first_words,
                    _ => panic!("{context}: {done:?}"),
                };
                assert!(in_force(&world, expected), "{context}");
            }
        }
    }
}

/// S20: only what the person gave up is given up, also after a restart.
#[test]
fn a_second_key_is_asked_about_and_the_first_not_again() {
    for restart in [false, true] {
        let (world, laptop, old) = account();
        let first = unopenable_key(&world, &laptop, &old);
        let Start::KeysNotHeld(lose) = begin(&world, &laptop, &old) else {
            panic!("expected to be told of the key");
        };
        let (mut changing, _) = answered_words(lose.give_up());
        run_denied(&world, &laptop, &mut changing, Reply::dropped());
        if restart {
            drop(changing);
            changing = pending(&world, &laptop).unwrap();
        }
        let second = unopenable_key(&world, &laptop, &old);

        let error = run(&world, &laptop, &mut changing).unwrap_err();

        let FlowError::KeysNotHeld(keys) = error else {
            panic!("expected to be told of the second key");
        };
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].key_id, second);
        changing.give_up();
        assert_eq!(
            run(&world, &laptop, &mut changing).unwrap().words,
            Words::New
        );
        let named: Vec<KeyId> = serde_json::from_value(
            appends(&world).last().unwrap()["abandoned_keys"][0]["key_ids"].clone(),
        )
        .unwrap();
        assert_eq!(BTreeSet::from_iter(named), BTreeSet::from([first, second]));
    }
}

/// S20: a saved record names no recovery key that the present words did not
/// authorize.
#[test]
fn a_record_that_was_tampered_with_sends_no_key() {
    let (world, laptop, old) = account();
    let (mut first, _) = changing(&world, &laptop, &old);
    run_denied(&world, &laptop, &mut first, Reply::dropped());
    let thief = RecoveryPhrase::generate().unwrap().recovery_keys().unwrap();
    let base = laptop.flows.load().unwrap();
    let mut json = serde_json::to_value(&base).unwrap();
    json["change"]["entry"]["op"]["recovery_kem_public"] =
        serde_json::to_value(thief.kem_public()).unwrap();
    let tampered: Saved = serde_json::from_value(json).unwrap();
    laptop.flows.save(&base, &tampered).unwrap();
    let sent = appends(&world).len();
    drop(first);

    let ran = run(&world, &laptop, &mut pending(&world, &laptop).unwrap());

    assert!(matches!(ran, Err(FlowError::Verify(_))), "{ran:?}");
    assert_eq!(appends(&world).len(), sent);
}

/// S20, S24: a space of which nothing opens is told, not left out.
#[test]
fn keys_of_a_space_that_opens_none_are_all_told() {
    let (world, laptop, old) = account();
    let me = laptop.member(&world).device_id;
    {
        let mut state = world.state();
        let space_id = space_of(&state);
        state.enrolling.wraps.get_mut(&space_id).unwrap().retain(
            |wrap| !matches!(wrap.recipient, KeyRecipient::Device { device_id, .. } if device_id == me),
        );
    }

    let Start::KeysNotHeld(lose) = begin(&world, &laptop, &old) else {
        panic!("expected to be told of the keys");
    };

    assert_eq!(lose.keys().len(), 3);
}

/// S20: a revocation is what is said, before anything is signed.
#[test]
fn a_revoked_device_signs_no_change() {
    let (world, laptop, old) = account();
    let phone = join(&world, &laptop);
    let (mut changing, _) = changing(&world, &laptop, &old);
    {
        let mut state = world.state();
        let op = IdentityOp::RevokeDevice {
            device_id: laptop.member(&world).device_id,
            wipe: false,
            cutoffs: state.cutoffs(),
        };
        let signer = phone.member(&world).device_id;
        append_by(&mut state, &phone.keys(&world), signer, op);
    }

    let error = run(&world, &laptop, &mut changing).unwrap_err();

    assert_eq!(error, FlowError::Revoked);
    assert!(!changing.both_must_be_kept());
}
