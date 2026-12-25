//! A change of the words whose old ones may have been seen leaves a rotation.

use dbflux_sync_protocol::IdentityOp;

use super::{
    super::change::{answered_words, begin as change, deliver_late, not_stored, run as run_change},
    *,
};
use crate::{
    flow::change::{Changing, Pending, Start, Words, resumed as resumed_change},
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

        assert_eq!(outcome.words, Words::Earlier);
        assert!(outcome.rotation_due);
        rotate_due(&world, &laptop);
    }
}

/// Another device changes the words and closes. Gives the new ones.
fn later_change(world: &World, phone: &Machine, old: &str, seen: bool) -> String {
    let (mut other, new) = changing(world, phone, old, seen);
    run_change(world, phone, &mut other).unwrap();
    other.close().unwrap();

    new
}

/// A change of the laptop that the server did not store. With `seen`, the
/// present words may have been seen.
fn unstored(world: &World, laptop: &Machine, old: &str, seen: bool) -> (Changing, String) {
    let (mut first, new) = changing(world, laptop, old, seen);
    not_stored(world, Reply::dropped());
    run_change(world, laptop, &mut first).unwrap_err();
    world.honest_again();

    (first, new)
}

/// A rotation is due, and the keys another device made after `its` entry are
/// new enough.
fn assert_nothing_left_to_do(world: &World, laptop: &Machine) {
    let posted = entry_posts(world);
    let mut due = pending(world, laptop).expect("a rotation is due");

    assert_eq!(run(world, laptop, &mut due), Ok(Rotated::default()));

    assert_eq!(entry_posts(world), posted);
}

/// The entry is in the chain, and then other words take its place.
#[test]
fn a_change_of_seen_words_that_was_replaced_leaves_a_rotation() {
    for (stopped, later) in [(false, 1), (false, 2), (true, 1), (true, 2)] {
        let context = format!("stopped {stopped}, later changes {later}");
        let (world, laptop, old, _) = filled();
        let phone = join(&world, &laptop);
        let (mut first, new) = unstored(&world, &laptop, &old, true);
        deliver_late(&world);
        let mut newest = later_change(&world, &phone, &new, false);
        assert_eq!(rotate(&world, &phone), Ok(Rotated::default()));
        for _ in 1..later {
            newest = later_change(&world, &phone, &newest, false);
        }

        if stopped {
            first.close().unwrap();
            let _next = change(&world, &laptop, &newest, false).unwrap();
        } else {
            let outcome = run_change(&world, &laptop, &mut first).unwrap();
            assert_eq!(outcome.words, Words::Neither, "{context}");
            assert!(outcome.rotation_due, "{context}");
            first.close().unwrap();
        }

        assert_nothing_left_to_do(&world, &laptop);
    }
}

/// The seen words were replaced by the change of another device, so the own
/// entry is never stored.
#[test]
fn seen_words_that_another_device_replaced_leave_a_rotation() {
    for (stopped, later) in [(false, 1), (false, 2), (true, 1), (true, 2)] {
        let context = format!("stopped {stopped}, later changes {later}");
        let (world, laptop, old, _) = filled();
        let phone = join(&world, &laptop);
        let (mut first, _) = unstored(&world, &laptop, &old, true);
        let mut newest = old.clone();
        for _ in 0..later {
            newest = later_change(&world, &phone, &newest, false);
        }

        if stopped {
            first.close().unwrap();
            let _next = change(&world, &laptop, &newest, false).unwrap();
        } else {
            let outcome = run_change(&world, &laptop, &mut first).unwrap();
            assert_eq!(outcome.words, Words::Neither, "{context}");
            assert!(outcome.rotation_due, "{context}");
            first.close().unwrap();
        }

        rotate_due(&world, &laptop);
    }
}

#[test]
fn words_that_another_device_replaced_before_signing_leave_a_rotation_if_seen() {
    for seen in [false, true] {
        let (world, laptop, old, _) = filled();
        let phone = join(&world, &laptop);
        let (mut first, _) = changing(&world, &laptop, &old, seen);
        later_change(&world, &phone, &old, false);

        let done = run_change(&world, &laptop, &mut first);

        assert_eq!(done, Err(FlowError::WordsChanged), "seen {seen}");
        assert_eq!(pending(&world, &laptop).is_some(), seen, "seen {seen}");
    }
}

/// The person said of the stopped change that the words were seen, not of the
/// one that replaced them.
#[test]
fn a_later_change_that_wins_over_a_stopped_one_of_seen_words_leaves_a_rotation_once() {
    let (world, laptop, old, _) = filled();
    let (first, _) = unstored(&world, &laptop, &old, true);
    first.close().unwrap();
    let (mut second, newest) = changing(&world, &laptop, &old, false);

    let outcome = run_change(&world, &laptop, &mut second).unwrap();

    assert_eq!(outcome.words, Words::New);
    assert!(outcome.rotation_due);
    second.close().unwrap();
    rotate_due(&world, &laptop);
    let _next = change(&world, &laptop, &newest, false).unwrap();
    assert!(pending(&world, &laptop).is_none());
}

#[test]
fn a_stopped_change_of_words_nobody_saw_leaves_none_when_it_wins() {
    for replaced in [false, true] {
        let (world, laptop, old, _) = filled();
        let phone = join(&world, &laptop);
        let (first, mut newest) = unstored(&world, &laptop, &old, false);
        first.close().unwrap();
        deliver_late(&world);
        if replaced {
            newest = later_change(&world, &phone, &newest, false);
        }

        let _next = change(&world, &laptop, &newest, false).unwrap();

        assert!(pending(&world, &laptop).is_none(), "replaced {replaced}");
    }
}

/// The present words stay, so new keys would be wrapped to them again.
#[test]
fn a_stopped_change_that_was_not_made_leaves_none_while_the_words_stay() {
    let (world, laptop, old, _) = filled();
    let phone = join(&world, &laptop);
    let (first, _) = unstored(&world, &laptop, &old, true);
    first.close().unwrap();
    // Takes the place of its entry.
    join(&world, &phone);

    let _next = change(&world, &laptop, &old, false).unwrap();

    assert!(pending(&world, &laptop).is_none());
}
