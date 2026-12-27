mod acting;
mod cuts;
mod hostile;
mod late;
mod left;
mod several;
mod windows;

use std::sync::{Arc, Mutex};

use dbflux_sync_crypto::DeviceKeys;
use dbflux_sync_protocol::{DeviceId, IdentityOp, KeyPurpose, KeyRecipient, KeyWrap};

use super::{
    rotate::{Write, Writer},
    *,
};
use crate::{
    Remedy,
    flow::{
        Notice, recover,
        revoke::{Left, Pending, Revoked, Revoking, resumed, start},
        rotate,
        wrap::wrap_missing,
    },
    test_support::Reply,
};

pub(super) fn id_of(world: &World, machine: &Machine) -> DeviceId {
    machine.member(world).device_id
}

/// The person decided to revoke `target`, keeping its data.
pub(super) fn deciding(world: &World, by: &Machine, target: DeviceId) -> Revoking {
    start(
        by.host(world),
        target,
        &mut by.replica(world),
        &mut by.session(world),
    )
    .unwrap()
    .revoke(false)
    .unwrap()
}

pub(super) fn run(
    world: &World,
    by: &Machine,
    revoking: &mut Revoking,
) -> Result<Revoked, FlowError> {
    revoking.run(&mut by.replica(world), &mut by.session(world))
}

/// Cancels, on the copy as it is.
pub(super) fn close(world: &World, by: &Machine, revoking: Revoking) -> Result<bool, FlowError> {
    let mut replica = by.replica(world);
    revoking.close(&mut replica, &mut by.session(world))
}

pub(super) fn rotate_all(world: &World, by: &Machine) -> rotate::Rotated {
    rotate::resumed(by.host(world))
        .unwrap()
        .expect("a rotation is due")
        .run(&mut by.replica(world), &mut by.session(world), |_| {})
        .unwrap()
}

/// The revocation that is saved, which no value holds now.
pub(super) fn saved_revocation(world: &World, machine: &Machine) -> Revoking {
    match resumed(machine.host(world)).unwrap() {
        Pending::Revocation(revoking) => *revoking,
        found => panic!("expected a saved revocation: {found:?}"),
    }
}

pub(super) fn pending(world: &World, machine: &Machine) -> bool {
    !matches!(resumed(machine.host(world)).unwrap(), Pending::Nothing)
}

pub(super) fn revoked(world: &World, device: DeviceId) -> bool {
    world.state().identity.revocation(&device).is_some()
}

/// Every wrap the server was sent from now on.
pub(super) fn sent_wraps(world: &World) -> Arc<Mutex<Vec<KeyWrap>>> {
    let sent = Arc::new(Mutex::new(Vec::new()));
    let log = sent.clone();
    world.tamper(move |_, request, reply| {
        if request.method == "POST" && request.path.starts_with("/v1/spaces/") {
            log.lock().unwrap().extend(wraps_in(request));
        }
        reply
    });

    sent
}

pub(super) fn wraps_in(request: &crate::test_support::Request) -> Vec<KeyWrap> {
    if !request.path.ends_with("/key-wraps") && !request.path.ends_with("/entries") {
        return Vec::new();
    }

    request
        .json()
        .get("key_wraps")
        .map(|wraps| serde_json::from_value(wraps.clone()).unwrap())
        .unwrap_or_default()
}

pub(super) fn to_device(wrap: &KeyWrap, device: DeviceId) -> bool {
    matches!(wrap.recipient, KeyRecipient::Device { device_id, .. } if device_id == device)
}

/// Another device recovers the account: every key still opens with the words.
pub(super) fn assert_recovery_opens_all(world: &World, words: &str) {
    let new = Machine::default();
    let mut flow = recover::start(new.host(world), EMAIL, words).unwrap();
    let recovered = flow.run(&new.copy).unwrap();

    assert_eq!(recovered.unopened, Vec::new());
}

/// The laptop made the account and approved a phone.
pub(super) fn with_phone() -> (World, Machine, Machine, String) {
    let (world, laptop, words) = account();
    let phone = join(&world, &laptop);

    (world, laptop, phone, words)
}

#[test]
fn a_revocation_is_in_the_chain_and_makes_a_rotation_due() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let asking = start(
        laptop.host(&world),
        target,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    assert_eq!(*asking.left(), Left::default());

    let done = run(&world, &laptop, &mut asking.revoke(true).unwrap()).unwrap();

    assert_eq!(
        done,
        Revoked {
            device_id: target,
            wipe: true,
            left: Left::default(),
            added_since: Vec::new(),
            unopened: Vec::new(),
        }
    );
    assert!(world.state().identity.revocation(&target).unwrap().wipe);
    assert!(!pending(&world, &laptop));
    assert!(laptop.host(&world).saved().unwrap().notices().is_empty());
    assert_eq!(rotate_all(&world, &laptop), rotate::Rotated::default());
    assert_eq!(laptop.open_all(&world).1, 0);
}

#[test]
fn the_revoking_device_keeps_the_keys_it_only_had_from_the_target() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &laptop);

    run(&world, &phone, &mut deciding(&world, &phone, target)).unwrap();

    let (opened, lost) = phone.open_all(&world);
    assert_eq!((opened > 0, lost), (true, 0));
    assert_recovery_opens_all(&world, &words);
}

#[test]
fn another_device_keeps_the_keys_it_only_had_from_the_target() {
    let (world, laptop, phone, _) = with_phone();
    let tablet = join(&world, &laptop);
    let target = id_of(&world, &laptop);

    run(&world, &phone, &mut deciding(&world, &phone, target)).unwrap();

    assert_eq!(tablet.open_all(&world).1, 0);
}

#[test]
fn nothing_is_wrapped_to_the_target_once_the_person_decided() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let sent = sent_wraps(&world);
    let mut revoking = deciding(&world, &laptop, target);

    wrap_missing(
        &laptop.host(&world),
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    rotate::start(
        laptop.host(&world),
        rotate::Scope::Account,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap()
    .run(
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
        |_| {},
    )
    .unwrap();
    run(&world, &laptop, &mut revoking).unwrap();

    let sent = sent.lock().unwrap();
    assert!(!sent.is_empty());
    assert!(sent.iter().all(|wrap| !to_device(wrap, target)));
}

#[test]
fn an_approval_that_is_still_running_passes_the_target_nothing() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    // The device is added, and the wraps to it are not sent yet.
    world.tamper(|_, request, reply| {
        if request.path.ends_with("/key-wraps") && request.method == "POST" {
            return Reply::dropped();
        }
        reply
    });
    let first = devices(&world);
    adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();
    world.honest_again();
    let target = devices(&world)
        .into_iter()
        .find(|device| !first.contains(device))
        .unwrap();
    deciding(&world, &laptop, target);
    assert_eq!(laptop.host(&world).saved().unwrap().approval(), None);
    let sent = sent_wraps(&world);

    let error = adding
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap_err();

    assert_eq!(error, FlowError::RevocationPending);
    assert!(sent.lock().unwrap().is_empty());
}

#[test]
fn a_target_that_cannot_be_revoked_changes_nothing() {
    let (world, laptop, phone, _) = with_phone();
    let tablet = join(&world, &laptop);
    let gone = id_of(&world, &tablet);
    run(&world, &laptop, &mut deciding(&world, &laptop, gone)).unwrap();
    let saved = laptop.flows.json();
    let chain = world.state().identity.head();
    let tried = |target| {
        start(
            laptop.host(&world),
            target,
            &mut laptop.replica(&world),
            &mut laptop.session(&world),
        )
        .map(drop)
        .unwrap_err()
    };

    assert_eq!(tried(id_of(&world, &laptop)), FlowError::OwnDevice);
    assert_eq!(tried(gone), FlowError::AlreadyRevoked);
    assert_eq!(
        tried(DeviceId::new(uuid::Uuid::new_v4())),
        FlowError::UnknownDevice
    );
    assert_eq!(laptop.flows.json(), saved);
    assert_eq!(world.state().identity.head(), chain);
    assert!(!revoked(&world, id_of(&world, &phone)));
}

#[test]
fn one_revocation_is_saved_at_a_time() {
    let (world, laptop, phone, _) = with_phone();
    let tablet = join(&world, &laptop);
    deciding(&world, &laptop, id_of(&world, &phone));

    let error = start(
        laptop.host(&world),
        id_of(&world, &tablet),
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .map(drop)
    .unwrap_err();

    assert_eq!(error, FlowError::RevocationPending);
    assert_eq!(error.remedy(), Remedy::FinishRevocation);
    assert_eq!(
        saved_revocation(&world, &laptop).target(),
        id_of(&world, &phone)
    );
}

#[test]
fn what_the_target_left_is_said_before_the_decision_and_after() {
    let (world, laptop, phone, words) = with_phone();
    let tablet = join(&world, &phone);
    let target = id_of(&world, &phone);
    change_words_behind(&mut world.state(), &phone.keys(&world), target, &words);
    let left = Left {
        added: vec![id_of(&world, &tablet)],
        set_words: true,
    };
    let asking = start(
        laptop.host(&world),
        target,
        &mut laptop.replica(&world),
        &mut laptop.session(&world),
    )
    .unwrap();
    assert_eq!(*asking.left(), left);

    let done = run(&world, &laptop, &mut asking.revoke(false).unwrap()).unwrap();

    assert_eq!(done.left, left);
    assert!(!revoked(&world, id_of(&world, &tablet)));
}

#[test]
fn a_target_that_writes_meanwhile_is_held_and_revoked() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let writer = Writer::of(&world, &phone);
    let space = world.space_of();
    let sends = Arc::new(Mutex::new(0));
    let counted = sends.clone();
    let (mut wrapped, mut wrote) = (false, false);
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            *counted.lock().unwrap() += 1;
        }
        wrapped |= request.method == "POST" && request.path.ends_with("/key-wraps");
        // The heads the laptop signs over are read, and the target writes then.
        if wrapped && !wrote && request.path == "/v1/heads" {
            writer.push(state, space, &[("late", Write::Body(b"late"))]);
            wrote = true;
        }
        reply
    });
    let mut revoking = deciding(&world, &laptop, target);

    run(&world, &laptop, &mut revoking).unwrap();

    assert_eq!(*sends.lock().unwrap(), 2);
    let state = world.state();
    let cutoff = &state.identity.revocation(&target).unwrap().cutoffs[0];
    assert_eq!(cutoff.last_feed_seq, state.spaces[&space].feed.head().seq);
}

#[test]
fn a_target_that_adds_a_device_meanwhile_is_revoked_and_the_device_named() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let keys = phone.keys(&world);
    let added = DeviceKeys::generate()
        .unwrap()
        .entry(DeviceId::new(uuid::Uuid::new_v4()));
    let planted = added.device_id;
    let mut revoking = deciding(&world, &laptop, target);
    let mut done = false;
    world.tamper(move |state, request, reply| {
        if !done && request.method == "POST" && request.path.ends_with("/key-wraps") {
            let op = IdentityOp::AddDevice {
                device: added.clone(),
            };
            append_by(state, &keys, target, op);
            done = true;
        }
        reply
    });

    let done = run(&world, &laptop, &mut revoking).unwrap();

    assert_eq!(done.left.added, vec![planted]);
}

#[test]
fn a_target_that_revokes_this_device_first_stops_it() {
    let (world, laptop, phone, _) = with_phone();
    let (mine, target) = (id_of(&world, &laptop), id_of(&world, &phone));
    let keys = phone.keys(&world);
    let mut revoking = deciding(&world, &laptop, target);
    let mut done = false;
    world.tamper(move |state, request, reply| {
        if !done && request.method == "POST" && request.path.ends_with("/key-wraps") {
            let op = IdentityOp::RevokeDevice {
                device_id: mine,
                wipe: false,
                cutoffs: state.cutoffs(),
            };
            append_by(state, &keys, target, op);
            done = true;
        }
        reply
    });

    let error = run(&world, &laptop, &mut revoking).unwrap_err();

    assert_eq!(error, FlowError::Revoked);
    assert!(!revoked(&world, target));
    assert!(rotate::resumed(laptop.host(&world)).unwrap().is_none());
}

#[test]
fn a_revocation_of_the_same_device_by_another_ends_it_well() {
    let (world, laptop, phone, _) = with_phone();
    let tablet = join(&world, &laptop);
    let target = id_of(&world, &phone);
    let mut revoking = deciding(&world, &laptop, target);
    let theirs = start(
        tablet.host(&world),
        target,
        &mut tablet.replica(&world),
        &mut tablet.session(&world),
    )
    .unwrap();
    run(&world, &tablet, &mut theirs.revoke(true).unwrap()).unwrap();
    let head = world.state().identity.head();

    let done = run(&world, &laptop, &mut revoking).unwrap();

    assert!(done.wipe, "the chain says what was ordered");
    assert_eq!(world.state().identity.head(), head);
    assert!(!pending(&world, &laptop));
    assert!(rotate::resumed(laptop.host(&world)).unwrap().is_some());
}

/// The phone introduces an audit key that only it and recovery hold.
fn key_of_the_target_alone(world: &World, phone: &Machine, words: &str) {
    let device = id_of(world, phone);
    introduce_behind(
        &mut world.state(),
        &phone.keys(world),
        device,
        &recovery_of(words),
        None,
    );
}

#[test]
fn a_key_that_recovery_would_lose_is_given_up_only_by_the_person() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    key_of_the_target_alone(&world, &phone, &words);
    let abandoned = Arc::new(Mutex::new(Vec::new()));
    let log = abandoned.clone();
    world.tamper(move |_, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            log.lock()
                .unwrap()
                .push(request.json()["abandoned_keys"].clone());
        }
        reply
    });
    let mut revoking = deciding(&world, &laptop, target);

    let error = run(&world, &laptop, &mut revoking).unwrap_err();
    let FlowError::KeysNotHeld(told) = &error else {
        panic!("expected the key to be told: {error:?}");
    };
    assert_eq!(told.len(), 1);
    assert_eq!(error.remedy(), Remedy::DecideAboutKeys);
    assert!(!revoked(&world, target));
    assert!(world.state().held.contains(&target));
    // Running it again while the person is asked changes nothing.
    assert_eq!(run(&world, &laptop, &mut revoking).unwrap_err(), error);
    assert!(
        abandoned
            .lock()
            .unwrap()
            .iter()
            .all(|list| list.as_array().is_none_or(Vec::is_empty))
    );

    revoking.give_up();
    run(&world, &laptop, &mut revoking).unwrap();

    assert!(revoked(&world, target));
    let last = abandoned.lock().unwrap().last().unwrap().clone();
    assert_eq!(last[0]["key_ids"].as_array().unwrap().len(), 1);
}

#[test]
fn keys_a_revocation_could_not_open_are_told_until_they_were_shown() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    key_of_the_target_alone(&world, &phone, &words);
    let told = |world: &World| laptop.host(world).saved().unwrap().notices().to_vec();
    let mut revoking = deciding(&world, &laptop, target);
    run(&world, &laptop, &mut revoking).unwrap_err();
    revoking.give_up();
    // The save that forgets the revocation does not arrive: nothing is told,
    // and nothing is forgotten.
    let flows = laptop.flows.clone();
    world.tamper(move |_, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            // The one save left says that the entry is on its way.
            flows.fail_saves_after(Some(0));
        }
        reply
    });
    run(&world, &laptop, &mut revoking).unwrap_err();
    laptop.flows.fail_saves_after(None);
    world.honest_again();
    assert!(revoked(&world, target));
    assert_eq!(told(&world), []);
    assert!(pending(&world, &laptop));

    let done = run(&world, &laptop, &mut revoking).unwrap();

    assert_eq!(done.unopened.len(), 1);
    let notice = Notice::KeysNotOpened {
        account_id: laptop.member(&world).account_id,
        keys: done.unopened,
    };
    assert!(!pending(&world, &laptop));
    assert_eq!(told(&world), std::slice::from_ref(&notice));
    laptop.host(&world).notice_shown(&notice).unwrap();
    assert_eq!(told(&world), []);
}

/// Two revocations that leave the same key closed say it once.
#[test]
fn the_same_notice_is_not_told_twice() {
    let (world, laptop, phone, words) = with_phone();
    let tablet = join(&world, &laptop);
    let (first, second) = (id_of(&world, &phone), id_of(&world, &tablet));
    key_of_the_target_alone(&world, &phone, &words);
    let mut revoking = deciding(&world, &laptop, first);
    run(&world, &laptop, &mut revoking).unwrap_err();
    revoking.give_up();
    let one = run(&world, &laptop, &mut revoking).unwrap();

    let mut revoking = deciding(&world, &laptop, second);
    run(&world, &laptop, &mut revoking).unwrap_err();
    revoking.give_up();
    let two = run(&world, &laptop, &mut revoking).unwrap();

    assert_eq!(one.unopened, two.unopened);
    assert_eq!(laptop.host(&world).saved().unwrap().notices().len(), 1);
}

#[test]
fn a_revocation_that_ended_is_not_run_again() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    key_of_the_target_alone(&world, &phone, &words);
    let mut revoking = deciding(&world, &laptop, target);
    run(&world, &laptop, &mut revoking).unwrap_err();
    revoking.give_up();
    run(&world, &laptop, &mut revoking).unwrap();
    for notice in laptop.host(&world).saved().unwrap().notices() {
        laptop.host(&world).notice_shown(notice).unwrap();
    }
    let mut rotating = rotate::resumed(laptop.host(&world)).unwrap().unwrap();
    rotating
        .run(
            &mut laptop.replica(&world),
            &mut laptop.session(&world),
            |_| {},
        )
        .unwrap();
    rotating.close().unwrap();
    let saved = laptop.flows.json();

    let again = run(&world, &laptop, &mut revoking).unwrap_err();

    assert_eq!(again, FlowError::AlreadyRevoked);
    assert_eq!(laptop.flows.json(), saved);
}

#[test]
fn a_key_that_another_device_keeps_for_recovery_is_not_asked_about() {
    let (world, laptop, phone, words) = with_phone();
    let tablet = join(&world, &laptop);
    let third = id_of(&world, &tablet);
    introduce_behind(
        &mut world.state(),
        &tablet.keys(&world),
        third,
        &recovery_of(&words),
        None,
    );
    let target = id_of(&world, &phone);

    run(&world, &laptop, &mut deciding(&world, &laptop, target)).unwrap();

    assert!(revoked(&world, target));
}

#[test]
fn a_spent_quota_stops_no_revocation_and_the_others_get_their_keys_later() {
    let (world, laptop, phone, _) = with_phone();
    let tablet = join(&world, &laptop);
    world.state().limits.wraps_spent = true;

    // The phone and the tablet have their keys from the laptop alone.
    let target = id_of(&world, &laptop);
    run(&world, &phone, &mut deciding(&world, &phone, target)).unwrap();

    assert!(revoked(&world, target));
    assert_eq!(phone.open_all(&world).1, 0);
    assert!(tablet.open_all(&world).1 > 0);
    world.state().limits.wraps_spent = false;
    wrap_missing(
        &phone.host(&world),
        &mut phone.replica(&world),
        &mut phone.session(&world),
    )
    .unwrap();
    assert_eq!(tablet.open_all(&world).1, 0);
}

#[test]
fn an_approval_of_another_device_stays_when_one_is_revoked() {
    let (world, laptop, phone, _) = with_phone();
    let (_request, code) = requesting(&world, &Machine::default());
    comparing(&world, &laptop, &code)
        .codes_match()
        .run(&mut laptop.replica(&world), &mut laptop.session(&world))
        .unwrap();
    let approval = laptop.host(&world).saved().unwrap().approval();
    assert!(approval.is_some());

    deciding(&world, &laptop, id_of(&world, &phone));

    assert_eq!(laptop.host(&world).saved().unwrap().approval(), approval);
}

/// Sends the revocation and loses the answer, the server not having stored it.
fn unanswered(world: &World, laptop: &Machine, target: DeviceId) -> Revoking {
    let mut revoking = deciding(world, laptop, target);
    let before = world.state().clone();
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            let sessions = state.clone();
            *state = before.clone();
            state.keep_sessions_of(sessions);
            return Reply::dropped();
        }
        reply
    });
    run(world, laptop, &mut revoking).unwrap_err();
    world.honest_again();

    revoking
}

#[test]
fn a_revocation_is_forgotten_only_once_it_cannot_happen() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    let close = |revoking: Revoking| close(&world, &laptop, revoking).unwrap();

    // Nothing was sent.
    assert!(close(deciding(&world, &laptop, target)));
    assert!(!pending(&world, &laptop));

    // The server refused it, and the person cancels over the keys.
    key_of_the_target_alone(&world, &phone, &words);
    let mut revoking = deciding(&world, &laptop, target);
    run(&world, &laptop, &mut revoking).unwrap_err();
    assert!(close(revoking));
    assert!(!pending(&world, &laptop));

    // No answer came: the server may still store it.
    let revoking = unanswered(&world, &laptop, target);
    assert!(!close(revoking));
    assert!(pending(&world, &laptop));

    // The chain is past its place.
    change_words_behind(
        &mut world.state(),
        &laptop.keys(&world),
        id_of(&world, &laptop),
        &words,
    );
    assert!(close(saved_revocation(&world, &laptop)));
    assert!(!pending(&world, &laptop));
}

#[test]
fn the_target_opens_nothing_sealed_after_the_rotation() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let writer = Writer::of(&world, &laptop);
    writer.write(&world, &[("before", Write::Body(b"old"))]);
    let held = wraps_of(&world.state()).to_vec();
    let sent = sent_wraps(&world);

    run(&world, &laptop, &mut deciding(&world, &laptop, target)).unwrap();
    rotate_all(&world, &laptop);
    let writer = Writer::of(&world, &laptop);
    writer.write(&world, &[("after", Write::Body(b"new"))]);

    let ever: Vec<KeyWrap> = held
        .into_iter()
        .chain(sent.lock().unwrap().clone())
        .filter(|wrap| to_device(wrap, target))
        .collect();
    assert!(!ever.is_empty());
    let state = world.state();
    let space = &state.spaces[&space_of(&state)];
    for envelope in space.envelopes.values() {
        assert!(ever.iter().all(|wrap| wrap.key_id != envelope.key_id));
    }
    let audit = space
        .chain
        .unretired_keys()
        .into_iter()
        .filter(|(_, purpose)| purpose.id() == KeyPurpose::Audit.id());
    for (key_id, _) in audit {
        assert!(ever.iter().all(|wrap| wrap.key_id != key_id));
    }
}
