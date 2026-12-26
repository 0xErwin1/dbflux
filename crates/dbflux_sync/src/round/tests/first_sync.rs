//! H6 and H7 again: when a first sync ends, what a stopped round tells, and
//! what can never go up.

use super::*;
use crate::body::NotUnderstood;
use crate::plan::Notice;

#[test]
fn two_first_syncs_at_once_leave_one_of_two_equal_items() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("a", "n", "same");
    phone.device.query("b", "n", "same");
    let mut done = false;

    // The third pull is the one of the push: the feed was read empty.
    run_meanwhile(&world, &mut laptop, nth(3, is_heads), || {
        done = true;
        phone.sync(&world);
    })
    .expect("round");

    assert!(done);
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.items(), phone.items());
    assert_eq!(laptop.texts(), ["same"]);
}

/// A second process turns a kind on while a round runs.
#[test]
fn a_kind_turned_on_in_the_middle_of_a_round_is_read_from_the_start() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    phone
        .device
        .snippet("s1", "n", "a", "a snippet of the account");
    phone.sync(&world);
    laptop.enable_kind(&world, QUERY, 0);
    laptop.sync(&world);
    let other = laptop.device.shadow();
    let space = world.space_of().to_string();
    let mut done = false;

    run_meanwhile(&world, &mut laptop, nth(2, is_heads), || {
        done = true;
        other.tracking.enable(&space, SNIPPET, 0).expect("enable");
    })
    .expect("round");

    assert!(done);
    assert_eq!(laptop.texts(), ["a snippet of the account"]);
    assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);
}

#[test]
fn a_stopped_round_tells_who_waits_and_whether_the_choice_was_read() {
    let (world, mut laptop, phone) = two();
    laptop.sync(&world);
    write_choice(&world, &phone, choice((true, 0), (true, 2)));
    laptop.device.query("q1", "n", "one");
    never_arrives(&world);

    let stopped = laptop.run(&world).expect_err("lost");

    assert_eq!(stopped.done.waiting, [SNIPPET]);
    assert!(!stopped.done.choice_unreadable);
}

fn newer_format(world: &World, peer: &Peer, id: &str) {
    write(
        world,
        peer,
        &[("saved_sql_query", id, FORMAT + 1, Some(b"{}".to_vec()))],
    );
}

#[test]
fn a_newer_format_in_the_account_is_held_and_does_not_hold_the_first_sync() {
    let (world, mut laptop, phone) = two();
    laptop.device.query("q1", "mine", "one");
    newer_format(&world, &phone, "q1");

    for _ in 0..2 {
        let round = laptop.sync(&world);

        assert_eq!(
            round.held,
            [Held {
                collection: QUERY,
                id: "q1".into(),
                name: Some("mine".into()),
                why: HeldWhy::NewerFormat,
            }]
        );
        assert!(!round.left);
        assert!(round.notices.iter().any(|notice| matches!(
            notice,
            Notice::NotUnderstood {
                why: NotUnderstood::NewerFormat,
                ..
            }
        )));
        assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);
    }
}

#[test]
fn an_id_the_protocol_does_not_take_is_held_and_the_rest_goes() {
    let (world, mut laptop) = one();
    let long = "x".repeat(129);
    laptop.device.query(&long, "long one", "one");
    laptop.device.query("q2", "n", "two");

    let round = laptop.sync(&world);

    assert_eq!(
        round.held,
        [Held {
            collection: QUERY,
            id: long.clone(),
            name: Some("long one".into()),
            why: HeldWhy::InvalidId,
        }]
    );
    assert!(!round.left);
    assert_eq!(version(&world, &laptop, "saved_sql_query", "q2"), Some(1));
    assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);

    // No commit can hold it, so its deletion is dropped also while one is open.
    laptop.device.set_sql("q2", "edited");
    lose_commit(&world, &mut laptop);
    laptop.device.delete_query(&long);
    let round = laptop.sync(&world);
    assert!(!round.left && round.held.is_empty(), "{round:?}");
    assert_eq!(laptop.pending(), 0);
}

#[test]
fn a_change_of_a_record_that_was_not_read_keeps_the_first_sync_open() {
    let (world, mut laptop, phone) = two();
    laptop.device.query("q1", "n", "mine");
    write(
        &world,
        &phone,
        &[("saved_sql_query", "q1", FORMAT, Some(b"{}".to_vec()))],
    );

    let round = laptop.sync(&world);

    assert_eq!(round.held.len(), 1);
    assert_eq!(round.held[0].why, HeldWhy::Unread);
    assert_eq!(laptop.enabled(), [(QUERY, false), (SNIPPET, true)]);
}
