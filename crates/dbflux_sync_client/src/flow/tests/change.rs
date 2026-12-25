use std::sync::Arc;

use dbflux_sync_crypto::RecoveryPhrase;
use dbflux_sync_protocol::{DeviceId, IdentityEntry, IdentityOp, KeyCommitment, KeyWrap, SpaceId};
use uuid::Uuid;

use super::*;
use crate::{
    ApiError, Refusal, Remedy,
    flow::{
        KeyFault,
        change::{Changed, Changing, Pending, Start, Words, resumed, start},
    },
    test_support::Reply,
};

fn begin(world: &World, machine: &Machine, words: &str, seen: bool) -> Result<Start, FlowError> {
    start(
        machine.host(world),
        words,
        seen,
        &mut machine.replica(world),
        &mut machine.session(world),
    )
}

/// Past the new words: what runs next, and the words.
fn answered_words(shown: crate::flow::create::ShowWords<Changing>) -> (Changing, String) {
    let words = shown.words().unwrap().to_string();
    let check = shown.written();
    let answer = asked(&words, check.positions());
    let changing = check.answer([&answer[0], &answer[1], &answer[2]]).unwrap();

    (changing, words)
}

fn changing(world: &World, machine: &Machine, old: &str) -> (Changing, String) {
    let Start::Ready(shown) = begin(world, machine, old, false).unwrap() else {
        panic!("expected new words");
    };

    answered_words(shown)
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

fn posts(world: &World) -> usize {
    world.server.count("POST", "/v1/identity")
}

fn changed(words: Words) -> Result<Changed, FlowError> {
    Ok(Changed {
        words,
        rotation_due: false,
    })
}

/// A recovery with `words` opens every key of the account.
fn assert_recovers(world: &World, words: &str) {
    let other = Machine::default();
    let done = crate::flow::recover::start(other.host(world), EMAIL, words)
        .unwrap()
        .run(&other.copy)
        .unwrap();

    assert_eq!(done.unopened, Vec::new());
}

/// The server answers `reply` to the next append of the identity chain and
/// stores nothing of it.
fn not_stored(world: &World, reply: Reply) {
    let mut before = None;
    let mut once = Some(reply);
    world.tamper(move |state, request, answer| {
        if request.method == "POST" && request.path == "/v1/identity" {
            if let Some(reply) = once.take() {
                *state = before.clone().unwrap();
                return reply;
            }
        } else {
            before = Some(state.clone());
        }
        answer
    });
}

/// What the server never stored arrives now.
fn deliver_late(world: &World) {
    let body = world
        .server
        .seen()
        .into_iter()
        .find(|request| request.method == "POST" && request.path == "/v1/identity")
        .unwrap()
        .json();
    let entry: IdentityEntry = serde_json::from_value(body["entry"].clone()).unwrap();
    let mut state = world.state();
    state.apply_identity(entry);
    for list in body["key_wraps"].as_array().unwrap() {
        let space_id: SpaceId = serde_json::from_value(list["space_id"].clone()).unwrap();
        let wraps: Vec<KeyWrap> = serde_json::from_value(list["key_wraps"].clone()).unwrap();
        state.store_wraps(space_id, wraps);
    }
}

/// `hook` runs on the server between the pull of a run and its append, after
/// the last page of wraps.
fn in_the_middle(world: &World, hook: impl FnOnce(&mut State) + Send + 'static) {
    let mut hook = Some(hook);
    world.tamper(move |state, request, reply| {
        if request.method == "GET"
            && request.path.ends_with("/key-wraps")
            && !request.query.is_empty()
            && let Some(hook) = hook.take()
        {
            hook(state);
        }
        reply
    });
}

fn add_behind(state: &mut State, laptop_keys: &DeviceKeys, me: DeviceId) {
    let device = DeviceKeys::generate()
        .unwrap()
        .entry(DeviceId::new(Uuid::new_v4()));
    append_by(state, laptop_keys, me, IdentityOp::AddDevice { device });
}

#[test]
fn the_new_words_take_the_place_of_the_present_ones() {
    let (world, laptop, old) = account();
    let keyring = laptop.keyring.values();
    let (mut changing, new) = changing(&world, &laptop, &old);
    assert_eq!(posts(&world), 0);
    assert!(!changing.both_must_be_kept());

    let done = run(&world, &laptop, &mut changing);

    assert_eq!(done, changed(Words::New));
    assert!(!changing.both_must_be_kept());
    assert!(in_force(&world, &new));
    assert!(!in_force(&world, &old));
    assert_eq!(posts(&world), 1);
    assert_eq!(laptop.keyring.values(), keyring);
    changing.close().unwrap();
    assert!(pending(&world, &laptop).is_none());
    assert_recovers(&world, &new);
    let other = Machine::default();
    let refused = crate::flow::recover::start(other.host(&world), EMAIL, &old).unwrap_err();
    assert_eq!(refused, FlowError::WordsRefused);
}

#[test]
fn words_that_may_have_been_seen_ask_for_a_rotation_also_after_a_restart() {
    let (world, laptop, old) = account();
    let Start::Ready(shown) = begin(&world, &laptop, &old, true).unwrap() else {
        panic!("expected new words");
    };
    let (mut changing, _) = answered_words(shown);

    let done = run(&world, &laptop, &mut changing).unwrap();
    drop(changing);
    let again = run(&world, &laptop, &mut pending(&world, &laptop).unwrap()).unwrap();

    assert!(done.rotation_due);
    assert_eq!(again, done);
}

#[test]
fn a_change_that_was_not_made_asks_for_no_rotation() {
    let (world, laptop, old) = account();
    let Start::Ready(shown) = begin(&world, &laptop, &old, true).unwrap() else {
        panic!("expected new words");
    };
    let (mut first, _) = answered_words(shown);
    not_stored(&world, Reply::dropped());
    run(&world, &laptop, &mut first).unwrap_err();
    world.honest_again();
    drop(first);
    add_behind(
        &mut world.state(),
        &laptop.keys(&world),
        laptop.member(&world).device_id,
    );

    let done = run(&world, &laptop, &mut pending(&world, &laptop).unwrap());

    assert_eq!(done, changed(Words::Old));
}

#[test]
fn present_words_that_do_not_open_the_account_change_nothing() {
    let (world, laptop, old) = account();
    let saved = laptop.flows.json();
    let other = RecoveryPhrase::generate().unwrap().words().to_string();
    let mistyped = old.replacen(' ', " qzx ", 1);

    let typo = begin(&world, &laptop, &mistyped, false).unwrap_err();
    let another = begin(&world, &laptop, &other, false).unwrap_err();
    let (mut first, new) = changing(&world, &laptop, &old);
    run(&world, &laptop, &mut first).unwrap();
    first.close().unwrap();
    let outdated = begin(&world, &laptop, &old, false).unwrap_err();

    assert_eq!(typo.remedy(), Remedy::EnterAgain);
    assert_eq!(another, FlowError::WordsRefused);
    assert_eq!(outdated, FlowError::WordsRefused);
    assert_eq!(posts(&world), 1);
    assert_eq!(laptop.flows.json(), saved);
    assert!(in_force(&world, &new));
}

#[test]
fn stopping_before_the_words_are_confirmed_leaves_nothing() {
    let (world, laptop, old) = account();
    let saved = laptop.flows.json();
    let Start::Ready(shown) = begin(&world, &laptop, &old, false).unwrap() else {
        panic!("expected new words");
    };
    drop(shown);
    let Start::Ready(shown) = begin(&world, &laptop, &old, false).unwrap() else {
        panic!("expected new words");
    };
    let check = shown.written();
    let positions = check.positions();
    let wrong = check.answer(["no", "no", "no"]).unwrap_err();
    assert_eq!(wrong.wrong, positions.to_vec());
    drop(wrong);

    let (confirmed, _) = changing(&world, &laptop, &old);
    drop(confirmed);

    assert_eq!(posts(&world), 0);
    assert_eq!(laptop.flows.json(), saved);
    assert!(pending(&world, &laptop).is_none());
    assert!(in_force(&world, &old));
}

/// What a person may believe, whatever happened: unless told to keep both,
/// the old words are the ones in force.
fn assert_told(world: &World, changing: &Changing, old: &str, context: &str) {
    assert!(
        changing.both_must_be_kept() || in_force(world, old),
        "{context}"
    );
}

/// The whole change with the connection lost once.
fn change_under_a_cut(left: usize, done: bool, restart: bool) -> bool {
    let (world, laptop, old) = account();
    let context = format!("cut {left}, done {done}, restart {restart}");
    let mut replica = laptop.replica(&world);
    let mut session = laptop.session(&world);
    world.cut_after(left, done);

    let mut begin = || start(laptop.host(&world), &old, false, &mut replica, &mut session);
    let Start::Ready(shown) = begin().or_else(|_| begin()).unwrap() else {
        panic!("expected new words");
    };
    let (mut changing, new) = answered_words(shown);
    let mut ran = run(&world, &laptop, &mut changing);
    if ran.is_err() {
        assert_told(&world, &changing, &old, &context);
        if restart {
            drop(changing);
            changing = pending(&world, &laptop).expect(&context);
            assert!(changing.both_must_be_kept(), "{context}");
        }
        ran = run(&world, &laptop, &mut changing);
    }

    let unreached = world.cut_pending();
    assert_eq!(ran, changed(Words::New), "{context}");
    assert!(in_force(&world, &new), "{context}");
    changing.close().unwrap();
    assert!(pending(&world, &laptop).is_none(), "{context}");
    assert_recovers(&world, &new);

    unreached
}

#[test]
fn a_cut_after_any_request_of_a_change_ends_with_the_new_words() {
    for done in [true, false] {
        for left in 0.. {
            if change_under_a_cut(left, done, false) {
                break;
            }
        }
    }
}

#[test]
fn a_restart_after_any_cut_of_a_change_ends_with_the_new_words() {
    for done in [true, false] {
        for left in 0.. {
            // A cut before anything is signed leaves nothing to restart from.
            if change_under_a_restart(left, done) {
                break;
            }
        }
    }
}

fn change_under_a_restart(left: usize, done: bool) -> bool {
    let (world, laptop, old) = account();
    let context = format!("cut {left}, done {done}");
    let (mut changing, new) = changing(&world, &laptop, &old);
    world.cut_after(left, done);

    if run(&world, &laptop, &mut changing).is_err() {
        assert_told(&world, &changing, &old, &context);
        drop(changing);
        match pending(&world, &laptop) {
            Some(mut again) => {
                assert!(again.both_must_be_kept(), "{context}");
                assert_eq!(
                    run(&world, &laptop, &mut again),
                    changed(Words::New),
                    "{context}"
                );
                assert!(in_force(&world, &new), "{context}");
            }
            // Cut before the entry was signed: nothing left this device.
            None => {
                assert!(in_force(&world, &old), "{context}");
                assert_eq!(posts(&world), 0, "{context}");
            }
        }
    }

    world.cut_pending()
}

/// A flow store whose save number `at` fails, before or after it wrote.
struct Flaky {
    inner: Arc<MemoryFlows>,
    saves: AtomicUsize,
    at: usize,
    wrote: bool,
}

impl FlowStore for Flaky {
    fn load(&self) -> Result<Saved, StoreError> {
        self.inner.load()
    }

    fn save(&self, base: &Saved, saved: &Saved) -> Result<(), StoreError> {
        if self.saves.fetch_add(1, Ordering::SeqCst) != self.at {
            return self.inner.save(base, saved);
        }
        if self.wrote {
            self.inner.save(base, saved)?;
        }

        Err(StoreError::Failed("io".to_owned()))
    }
}

/// Like [`changing`], with a store whose save number `at` fails.
fn changing_on_a_flaky_store(
    world: &World,
    machine: &Machine,
    old: &str,
    at: usize,
    wrote: bool,
) -> (Changing, String) {
    let store = Arc::new(Flaky {
        inner: machine.flows.clone(),
        saves: AtomicUsize::new(0),
        at,
        wrote,
    });
    let host = Host::new(
        world.client.clone(),
        "stable",
        machine.keyring.clone(),
        store,
    );
    let (mut replica, mut session) = (machine.replica(world), machine.session(world));
    let Start::Ready(shown) = start(host, old, false, &mut replica, &mut session).unwrap() else {
        panic!("expected new words");
    };

    answered_words(shown)
}

#[test]
fn a_change_knows_its_own_entry_after_a_save_that_wrote_and_failed() {
    let (world, laptop, old) = account();
    let (mut changing, new) = changing_on_a_flaky_store(&world, &laptop, &old, 0, true);
    run(&world, &laptop, &mut changing).unwrap_err();
    let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
    add_behind(&mut world.state(), &keys, me);

    assert_eq!(run(&world, &laptop, &mut changing), changed(Words::New));
    assert_recovers(&world, &new);
}

#[test]
fn a_change_knows_its_own_entry_after_two_saves_that_failed() {
    for close in [false, true] {
        let (world, laptop, old) = account();
        let (mut changing, _) = changing_on_a_flaky_store(&world, &laptop, &old, 0, true);
        run(&world, &laptop, &mut changing).unwrap_err();
        let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
        add_behind(&mut world.state(), &keys, me);
        // The entry after the other device's, which never reaches the store.
        laptop.flows.fail_saves_after(Some(0));
        run(&world, &laptop, &mut changing).unwrap_err();
        laptop.flows.fail_saves_after(None);

        if close {
            changing.close().unwrap();
            assert!(pending(&world, &laptop).is_none());
        } else {
            assert_eq!(run(&world, &laptop, &mut changing), changed(Words::New));
        }
    }
}

#[test]
fn a_cut_at_any_save_of_a_change_is_told_and_gone_on_with() {
    for wrote in [false, true] {
        for at in 0..2 {
            for restart in [false, true] {
                let (world, laptop, old) = account();
                let context = format!("save {at}, wrote {wrote}, restart {restart}");
                let (mut changing, new) =
                    changing_on_a_flaky_store(&world, &laptop, &old, at, wrote);

                let ran = run(&world, &laptop, &mut changing);

                if ran.is_err() {
                    assert_told(&world, &changing, &old, &context);
                    if restart {
                        drop(changing);
                        match pending(&world, &laptop) {
                            Some(again) => changing = again,
                            None => {
                                assert!(in_force(&world, &old), "{context}");
                                continue;
                            }
                        }
                    }
                    assert_eq!(
                        run(&world, &laptop, &mut changing),
                        changed(Words::New),
                        "{context}"
                    );
                }
                assert!(in_force(&world, &new), "{context}");
                if changing.close().is_err()
                    && let Some(again) = pending(&world, &laptop)
                {
                    again.close().unwrap();
                }
                assert!(pending(&world, &laptop).is_none(), "{context}");
            }
        }
    }
}

#[test]
fn an_entry_stored_long_after_the_failure_is_found() {
    let (world, laptop, old) = account();
    let (mut changing, new) = changing(&world, &laptop, &old);
    not_stored(&world, Reply::error(503, "busy"));
    let failed = run(&world, &laptop, &mut changing).unwrap_err();
    world.honest_again();
    assert!(matches!(failed, FlowError::Api(ApiError::Wait { .. })));
    assert!(changing.both_must_be_kept());
    drop(changing);
    assert!(in_force(&world, &old));

    deliver_late(&world);
    let done = run(&world, &laptop, &mut pending(&world, &laptop).unwrap());

    assert_eq!(done, changed(Words::New));
    assert!(in_force(&world, &new));
    assert_eq!(posts(&world), 1);
}

#[test]
fn a_success_the_server_did_not_store_is_not_believed() {
    let (world, laptop, old) = account();
    let (mut changing, _) = changing(&world, &laptop, &old);
    let mut before = None;
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            *state = before.clone().unwrap();
            return Reply::new(204, "");
        }
        before = Some(state.clone());
        reply
    });

    let ran = run(&world, &laptop, &mut changing);

    assert!(ran.is_err(), "{ran:?}");
    assert!(changing.both_must_be_kept());
    drop(changing);
    assert!(pending(&world, &laptop).is_some());
}

#[test]
fn a_device_added_in_the_middle_does_not_stop_the_change() {
    let (world, laptop, old) = account();
    let (mut changing, new) = changing(&world, &laptop, &old);
    let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
    in_the_middle(&world, move |state| add_behind(state, &keys, me));

    let done = run(&world, &laptop, &mut changing);

    assert_eq!(done, changed(Words::New));
    assert!(in_force(&world, &new));
    assert_eq!(posts(&world), 2);
}

#[test]
fn after_a_restart_a_chain_that_moved_leaves_the_present_words() {
    let (world, laptop, old) = account();
    let (mut changing, new) = changing(&world, &laptop, &old);
    not_stored(&world, Reply::dropped());
    run(&world, &laptop, &mut changing).unwrap_err();
    world.honest_again();
    drop(changing);
    add_behind(
        &mut world.state(),
        &laptop.keys(&world),
        laptop.member(&world).device_id,
    );
    let mut again = pending(&world, &laptop).unwrap();

    let done = run(&world, &laptop, &mut again);

    assert_eq!(done, changed(Words::Old));
    assert!(!again.both_must_be_kept());
    assert!(in_force(&world, &old));
    assert!(!in_force(&world, &new));
    assert_eq!(posts(&world), 1);
    again.close().unwrap();
    assert!(pending(&world, &laptop).is_none());
}

#[test]
fn words_changed_by_another_device_before_signing_stop_the_change() {
    let (world, laptop, old) = account();
    let (mut changing, _) = changing(&world, &laptop, &old);
    change_words_behind(
        &mut world.state(),
        &laptop.keys(&world),
        laptop.member(&world).device_id,
        &old,
    );

    let error = run(&world, &laptop, &mut changing).unwrap_err();

    assert_eq!(error, FlowError::WordsChanged);
    assert_eq!(error.remedy(), Remedy::StartOver);
    assert_eq!(posts(&world), 0);
    drop(changing);
    assert!(pending(&world, &laptop).is_none());
}

#[test]
fn words_changed_by_another_device_in_the_middle_end_with_neither() {
    let (world, laptop, old) = account();
    let (mut changing, new) = changing(&world, &laptop, &old);
    let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
    let present = old.clone();
    in_the_middle(&world, move |state| {
        change_words_behind(state, &keys, me, &present);
    });

    let done = run(&world, &laptop, &mut changing);

    assert_eq!(done, changed(Words::Neither));
    assert!(!in_force(&world, &old));
    assert!(!in_force(&world, &new));
}

#[test]
fn a_key_introduced_in_the_middle_is_wrapped_to_the_new_words_too() {
    let (world, laptop, old) = account();
    let (mut changing, new) = changing(&world, &laptop, &old);
    let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
    let recovery = recovery_of(&old);
    in_the_middle(&world, move |state| {
        introduce_behind(state, &keys, me, &recovery, None);
    });

    let done = run(&world, &laptop, &mut changing);

    assert_eq!(done, changed(Words::New));
    assert_recovers(&world, &new);
}

fn unopenable_key(world: &World, laptop: &Machine, old: &str) -> dbflux_sync_protocol::KeyId {
    introduce_behind(
        &mut world.state(),
        &laptop.keys(world),
        laptop.member(world).device_id,
        &recovery_of(old),
        Some(KeyCommitment::new([9; 32])),
    )
}

fn appended(world: &World) -> serde_json::Value {
    world
        .server
        .seen()
        .into_iter()
        .rfind(|request| request.method == "POST" && request.path == "/v1/identity")
        .unwrap()
        .json()
}

#[test]
fn a_key_this_device_cannot_open_is_told_before_anything_and_given_up_only_by_the_person() {
    let (world, laptop, old) = account();
    let bad = unopenable_key(&world, &laptop, &old);
    let saved = laptop.flows.json();

    let Start::KeysNotHeld(lose) = begin(&world, &laptop, &old, false).unwrap() else {
        panic!("expected to be told of the key");
    };
    assert_eq!(lose.keys().len(), 1);
    assert_eq!(
        (lose.keys()[0].key_id, lose.keys()[0].fault),
        (bad, KeyFault::Commitment)
    );
    assert_eq!(posts(&world), 0);
    assert_eq!(laptop.flows.json(), saved);
    let (mut changing, new) = answered_words(lose.give_up());

    let done = run(&world, &laptop, &mut changing);

    assert_eq!(done, changed(Words::New));
    assert_eq!(
        appended(&world)["abandoned_keys"][0]["key_ids"],
        serde_json::json!([bad])
    );
    assert!(in_force(&world, &new));
}

#[test]
fn an_unopenable_key_that_appears_later_is_asked_about_before_anything_is_signed() {
    let (world, laptop, old) = account();
    let (mut changing, new) = changing(&world, &laptop, &old);
    let bad = unopenable_key(&world, &laptop, &old);

    let error = run(&world, &laptop, &mut changing).unwrap_err();

    assert!(
        matches!(&error, FlowError::KeysNotHeld(keys) if keys[0].key_id == bad),
        "{error:?}"
    );
    assert_eq!(error.remedy(), Remedy::DecideAboutKeys);
    assert_eq!(posts(&world), 0);
    assert!(!changing.both_must_be_kept());
    assert!(laptop.flows.load().unwrap().change.is_none());
    changing.give_up();
    assert_eq!(run(&world, &laptop, &mut changing), changed(Words::New));
    assert!(in_force(&world, &new));
}

#[test]
fn a_refusal_for_good_leaves_a_way_out() {
    let (world, laptop, old) = account();
    let (mut changing, _) = changing(&world, &laptop, &old);
    not_stored(&world, Reply::error(422, "account_full"));

    let error = run(&world, &laptop, &mut changing).unwrap_err();
    world.honest_again();

    assert_eq!(
        error,
        FlowError::Api(ApiError::Refused(Refusal::AccountFull))
    );
    assert!(changing.both_must_be_kept());
    drop(changing);
    let pending_error = begin(&world, &laptop, &old, false).unwrap_err();
    assert_eq!(pending_error, FlowError::ChangePending);
    assert_eq!(pending_error.remedy(), Remedy::FinishChange);
    pending(&world, &laptop).unwrap().close().unwrap();
    assert!(pending(&world, &laptop).is_none());
    assert!(matches!(
        begin(&world, &laptop, &old, false),
        Ok(Start::Ready(_))
    ));
}

/// Stands for another process, which the claim of a value does not hold back.
fn save_behind(machine: &Machine, saved: &Saved) {
    machine
        .flows
        .save(&machine.flows.load().unwrap(), saved)
        .unwrap();
}

#[test]
fn a_value_of_a_dropped_change_neither_sends_nor_drops_a_newer_one() {
    let (world, laptop, old) = account();
    let leave_one = || {
        let (mut left, _) = changing(&world, &laptop, &old);
        not_stored(&world, Reply::dropped());
        run(&world, &laptop, &mut left).unwrap_err();
        world.honest_again();
        laptop.flows.load().unwrap()
    };
    let first_saved = leave_one();
    pending(&world, &laptop).unwrap().close().unwrap();
    let dropped = laptop.flows.load().unwrap();
    let second_saved = leave_one();
    save_behind(&laptop, &first_saved);
    let mut first = pending(&world, &laptop).unwrap();

    save_behind(&laptop, &dropped);
    let sent = posts(&world);
    let stale = run(&world, &laptop, &mut first).unwrap_err();
    assert_eq!(stale, FlowError::InProgress);

    save_behind(&laptop, &second_saved);
    let held = laptop.flows.json();
    assert_eq!(
        run(&world, &laptop, &mut first).unwrap_err(),
        FlowError::ChangePending
    );
    first.close().unwrap();

    assert_eq!(posts(&world), sent);
    assert_eq!(laptop.flows.json(), held);
    assert!(in_force(&world, &old));
}

#[test]
fn a_change_waits_for_an_approval() {
    let (world, laptop, old) = account();
    let (mut early, _) = changing(&world, &laptop, &old);
    let (_request, code) = requesting(&world, &Machine::default());
    comparing(&world, &laptop, &code)
        .codes_match()
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();
    let sent = posts(&world);

    let ran = run(&world, &laptop, &mut early).unwrap_err();
    drop(early);
    let started = begin(&world, &laptop, &old, false).unwrap_err();

    assert_eq!(started, FlowError::ApprovalPending);
    assert_eq!(ran, FlowError::ApprovalPending);
    assert_eq!(posts(&world), sent);
}

#[test]
fn a_device_revoked_with_a_change_pending_ends_it() {
    let (world, laptop, old) = account();
    let phone = join(&world, &laptop);
    let (mut changing, _) = changing(&world, &laptop, &old);
    not_stored(&world, Reply::dropped());
    run(&world, &laptop, &mut changing).unwrap_err();
    world.honest_again();
    {
        let mut state = world.state();
        let cutoffs = state.cutoffs();
        let op = IdentityOp::RevokeDevice {
            device_id: laptop.member(&world).device_id,
            wipe: false,
            cutoffs,
        };
        append_by(
            &mut state,
            &phone.keys(&world),
            phone.member(&world).device_id,
            op,
        );
    }

    let done = run(&world, &laptop, &mut changing);

    assert_eq!(done, changed(Words::Old));
}

#[test]
fn a_device_revoked_in_the_middle_of_a_change_is_told_so() {
    let (world, laptop, old) = account();
    let phone = join(&world, &laptop);
    let (mut changing, _) = changing(&world, &laptop, &old);
    let (keys, me) = (phone.keys(&world), phone.member(&world).device_id);
    let gone = laptop.member(&world).device_id;
    in_the_middle(&world, move |state| {
        let cutoffs = state.cutoffs();
        let op = IdentityOp::RevokeDevice {
            device_id: gone,
            wipe: false,
            cutoffs,
        };
        append_by(state, &keys, me, op);
    });

    let error = run(&world, &laptop, &mut changing).unwrap_err();

    assert_eq!(error, FlowError::Revoked);
    assert_eq!(run(&world, &laptop, &mut changing), changed(Words::Old));
}

#[test]
fn neither_what_is_saved_nor_debug_shows_the_words_of_a_change() {
    let (world, laptop, old) = account();
    let (mut changing, new) = changing(&world, &laptop, &old);
    not_stored(&world, Reply::dropped());
    run(&world, &laptop, &mut changing).unwrap_err();

    let shown = format!("{}{changing:?}", laptop.flows.json());
    drop(changing);

    assert!(pending(&world, &laptop).is_some());
    for words in [&old, &new] {
        let pair: Vec<_> = words.split(' ').take(2).collect();
        assert!(!shown.contains(&pair.join(" ")));
    }
}

#[test]
fn a_given_up_key_that_can_be_opened_again_is_wrapped_and_not_given_up() {
    let (world, laptop, old) = account();
    let me = laptop.member(&world).device_id;
    let key = introduce_behind(
        &mut world.state(),
        &laptop.keys(&world),
        me,
        &recovery_of(&old),
        None,
    );
    // The server holds the wrap of this device back.
    let held = {
        let mut state = world.state();
        let space_id = space_of(&state);
        let wraps = state.enrolling.wraps.get_mut(&space_id).unwrap();
        let held: Vec<_> = wraps
            .iter()
            .filter(|wrap| wrap.key_id == key)
            .cloned()
            .collect();
        wraps.retain(|wrap| wrap.key_id != key);
        held
    };
    let Start::KeysNotHeld(lose) = begin(&world, &laptop, &old, false).unwrap() else {
        panic!("expected to be told of the key");
    };
    let (mut changing, new) = answered_words(lose.give_up());
    {
        let mut state = world.state();
        let space_id = space_of(&state);
        state.store_wraps(space_id, held);
    }

    let done = run(&world, &laptop, &mut changing);

    assert_eq!(done, changed(Words::New));
    assert!(appended(&world).get("abandoned_keys").is_none());
    assert_recovers(&world, &new);
}

#[test]
fn the_server_saying_that_keys_are_missing_gives_none_up() {
    let (world, laptop, old) = account();
    let (mut changing, _) = changing(&world, &laptop, &old);
    let mut before = None;
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            let space_id = space_of(state);
            let key_id = state.spaces[&space_id].chain.unretired_keys()[0].0;
            *state = before.clone().unwrap();
            let body = serde_json::json!({
                "error": "recovery_keys_missing",
                "missing_keys": [{"space_id": space_id, "key_ids": [key_id]}],
            });
            return Reply::new(422, serde_json::to_vec(&body).unwrap());
        }
        before = Some(state.clone());
        reply
    });

    let error = run(&world, &laptop, &mut changing).unwrap_err();

    assert!(
        matches!(
            error,
            FlowError::Api(ApiError::Refused(Refusal::RecoveryKeysMissing(_)))
        ),
        "{error:?}"
    );
    assert_eq!(posts(&world), 3);
    assert!(
        world
            .server
            .seen()
            .iter()
            .filter(|request| request.path == "/v1/identity" && request.method == "POST")
            .all(|request| request.json().get("abandoned_keys").is_none())
    );
}

#[test]
fn the_words_are_dropped_once_the_chain_settles_the_change() {
    let (world, laptop, old) = account();
    let (mut changing, _) = changing(&world, &laptop, &old);
    not_stored(&world, Reply::dropped());
    run(&world, &laptop, &mut changing).unwrap_err();
    world.honest_again();
    assert!(changing.holds_phrase());

    run(&world, &laptop, &mut changing).unwrap();

    assert!(!changing.holds_phrase());
}
