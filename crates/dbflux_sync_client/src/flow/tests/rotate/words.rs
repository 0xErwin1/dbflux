//! A change of the words whose old ones may have been seen leaves a rotation.

use dbflux_sync_protocol::IdentityOp;

use super::{
    super::change::{answered_words, begin as change, deliver_late, not_stored, run as run_change},
    *,
};
use crate::{
    flow::change::{Changing, Pending, Start, resumed as resumed_change},
    test_support::Reply,
};

fn changing(world: &World, machine: &Machine, old: &str, seen: bool) -> (Changing, String) {
    let Start::Ready(shown) = change(world, machine, old, seen).unwrap() else {
        panic!("expected new words");
    };

    answered_words(shown)
}

fn pending_change(world: &World, machine: &Machine) -> Option<Changing> {
    match resumed_change(machine.host(world)).unwrap() {
        Pending::Change(changing) => Some(*changing),
        _ => None,
    }
}

/// The seq of the newest entry that set words.
fn words_set_at(world: &World) -> u64 {
    world
        .state()
        .entries
        .iter()
        .rfind(|entry| matches!(entry.op, IdentityOp::SetRecovery { .. }))
        .unwrap()
        .seq
}

/// Runs the rotation that is due and checks that every key is newer than the
/// words in force.
fn rotate_due(world: &World, machine: &Machine) {
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let held = read(world, machine);
    let mut due = pending(world, machine).expect("a rotation is due");

    assert_eq!(run(world, machine, &mut due), Ok(Rotated::default()));

    assert_rotated(world, machine, &before, &held, "due");
    let set = words_set_at(world);
    let state = world.state();
    for (key_id, _) in rotated_keys(&state, space) {
        let introduced = state.spaces[&space].chain.introducing_identity_seq(&key_id);
        assert!(introduced.unwrap() >= set);
    }
}

#[test]
fn closing_a_change_of_seen_words_leaves_a_rotation() {
    let (world, laptop, old, _) = filled();
    let (mut first, new) = changing(&world, &laptop, &old, true);
    run_change(&world, &laptop, &mut first).unwrap();
    assert!(pending(&world, &laptop).is_none());

    first.close().unwrap();

    assert!(pending_change(&world, &laptop).is_none());
    rotate_due(&world, &laptop);
    assert!(pending(&world, &laptop).is_none());
    let recovered = Machine::default();
    let done = crate::flow::recover::start(recovered.host(&world), EMAIL, &new)
        .unwrap()
        .run(&recovered.copy)
        .unwrap();
    assert_eq!(done.unopened, Vec::new());
}

#[test]
fn closing_a_change_of_words_nobody_saw_leaves_none() {
    let (world, laptop, old, _) = filled();
    let (mut first, _) = changing(&world, &laptop, &old, false);
    run_change(&world, &laptop, &mut first).unwrap();

    first.close().unwrap();

    assert!(pending(&world, &laptop).is_none());
}

#[test]
fn the_save_that_closes_the_change_is_the_one_that_keeps_the_rotation() {
    for wrote in [false, true] {
        let (world, laptop, old, _) = filled();
        let store = Arc::new(Flaky {
            inner: laptop.flows.clone(),
            saves: AtomicUsize::new(0),
            // The entry is saved by the run, and then the close.
            at: 1,
            wrote,
        });
        let host = Host::new(
            world.client.clone(),
            "stable",
            laptop.keyring.clone(),
            store,
        );
        let Start::Ready(shown) = crate::flow::change::start(
            host,
            &old,
            true,
            &mut laptop.replica(&world),
            &mut laptop.session(&world),
        )
        .unwrap() else {
            panic!("expected new words");
        };
        let (mut first, _) = answered_words(shown);
        run_change(&world, &laptop, &mut first).unwrap();

        first.close().unwrap_err();

        // Either the change is still there, or the rotation is.
        assert_eq!(pending_change(&world, &laptop).is_none(), wrote);
        assert_eq!(pending(&world, &laptop).is_some(), wrote);
        if !wrote {
            let mut again = pending_change(&world, &laptop).unwrap();
            run_change(&world, &laptop, &mut again).unwrap();
            again.close().unwrap();
        }
        rotate_due(&world, &laptop);
    }
}

#[test]
fn words_of_a_stopped_change_that_won_leave_a_rotation() {
    let (world, laptop, old, _) = filled();
    let (mut first, new) = changing(&world, &laptop, &old, true);
    not_stored(&world, Reply::dropped());
    run_change(&world, &laptop, &mut first).unwrap_err();
    world.honest_again();
    first.close().unwrap();
    assert!(pending(&world, &laptop).is_none());
    deliver_late(&world);

    let _next = change(&world, &laptop, &new, false).unwrap();

    rotate_due(&world, &laptop);
}

#[test]
fn an_earlier_change_that_wins_over_a_later_one_leaves_a_rotation() {
    for before_the_run in [false, true] {
        let (world, laptop, old, _) = filled();
        let (mut first, _) = changing(&world, &laptop, &old, true);
        not_stored(&world, Reply::dropped());
        run_change(&world, &laptop, &mut first).unwrap_err();
        world.honest_again();
        first.close().unwrap();
        let (mut second, _) = changing(&world, &laptop, &old, false);
        if !before_the_run {
            not_stored(&world, Reply::dropped());
            run_change(&world, &laptop, &mut second).unwrap_err();
            world.honest_again();
        }
        deliver_late(&world);

        let outcome = run_change(&world, &laptop, &mut second).unwrap();
        second.close().unwrap();

        assert_eq!(outcome.words, crate::flow::change::Words::Earlier);
        assert!(outcome.rotation_due);
        rotate_due(&world, &laptop);
    }
}
