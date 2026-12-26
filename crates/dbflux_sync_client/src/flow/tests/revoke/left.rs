//! What a device left, through the devices it added and those they added.

use super::*;
use crate::flow::build::identity_entry;

fn newcomer() -> (DeviceKeys, DeviceId) {
    (
        DeviceKeys::generate().unwrap(),
        DeviceId::new(uuid::Uuid::new_v4()),
    )
}

fn adds(world: &World, keys: &DeviceKeys, by: DeviceId, new: &(DeviceKeys, DeviceId)) {
    let op = IdentityOp::AddDevice {
        device: new.0.entry(new.1),
    };
    append_by(&mut world.state(), keys, by, op);
}

fn removes(world: &World, keys: &DeviceKeys, by: DeviceId, gone: DeviceId) {
    let mut state = world.state();
    let cutoffs = state.cutoffs();
    let op = IdentityOp::RevokeDevice {
        device_id: gone,
        wipe: false,
        cutoffs,
    };
    append_by(&mut state, keys, by, op);
}

fn added_by_recovery(world: &World, words: &str) -> DeviceId {
    let (keys, device_id) = newcomer();
    let mut state = world.state();
    let head = state.identity.head();
    let recovery = recovery_of(words);
    let entry = identity_entry(
        &state.account_id,
        head,
        Signer::Recovery,
        IdentityOp::AddDevice {
            device: keys.entry(device_id),
        },
        |input| recovery.sign(input),
    )
    .unwrap();
    state.apply_identity(entry);

    device_id
}

/// Who the person is told the target left, before and after they decide.
fn told(world: &World, laptop: &Machine, target: DeviceId) -> (Left, Left) {
    let asking = start(
        laptop.host(world),
        target,
        &mut laptop.replica(world),
        &mut laptop.session(world),
    )
    .unwrap();
    let before = asking.left().clone();
    let done = run(world, laptop, &mut asking.revoke(false).unwrap()).unwrap();

    (before, done.left)
}

fn sorted(mut devices: Vec<DeviceId>) -> Vec<DeviceId> {
    devices.sort();
    devices
}

#[test]
fn a_device_added_through_a_revoked_one_is_named() {
    let (world, laptop, phone, _) = with_phone();
    let target = id_of(&world, &phone);
    let keys = phone.keys(&world);
    let (two, three) = (newcomer(), newcomer());
    adds(&world, &keys, target, &two);
    adds(&world, &two.0, two.1, &three);
    removes(&world, &keys, target, two.1);

    let (before, after) = told(&world, &laptop, target);

    assert_eq!(before.added, vec![three.1]);
    assert_eq!(after, before);
    rotate_all(&world, &laptop);
    assert!(!revoked(&world, three.1), "it is the person who revokes it");
}

#[test]
fn every_device_of_a_chain_of_additions_is_named_also_an_honest_ones() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    let keys = phone.keys(&world);
    let (first, second, third, fourth) = (newcomer(), newcomer(), newcomer(), newcomer());
    adds(&world, &keys, target, &first);
    adds(&world, &first.0, first.1, &second);
    removes(&world, &keys, target, first.1);
    adds(&world, &second.0, second.1, &third);
    removes(&world, &third.0, third.1, second.1);
    adds(&world, &keys, target, &fourth);
    let recovered = added_by_recovery(&world, &words);

    let (before, after) = told(&world, &laptop, target);

    assert_eq!(
        sorted(before.added.clone()),
        sorted(vec![third.1, fourth.1])
    );
    assert!(!before.added.contains(&recovered));
    assert_eq!(after, before);
}

#[test]
fn words_set_by_a_device_that_descends_from_the_target_are_told() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    let keys = phone.keys(&world);
    let two = newcomer();
    adds(&world, &keys, target, &two);
    change_words_behind(&mut world.state(), &two.0, two.1, &words);
    removes(&world, &keys, target, two.1);

    let (before, after) = told(&world, &laptop, target);

    assert!(before.set_words && after.set_words);
}

#[test]
fn words_that_another_device_set_are_not_laid_on_the_target() {
    let (world, laptop, phone, words) = with_phone();
    let target = id_of(&world, &phone);
    let mine = id_of(&world, &laptop);
    change_words_behind(&mut world.state(), &laptop.keys(&world), mine, &words);

    let (before, after) = told(&world, &laptop, target);

    assert_eq!((before, after), (Left::default(), Left::default()));
}
