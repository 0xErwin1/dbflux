//! What waits: a deletion a full space refuses, and a rename behind an open
//! commit.

use super::limits::one_record_an_answer;
use super::*;

#[test]
fn a_deletion_of_a_new_item_that_a_full_space_refuses_waits_quietly() {
    for first_sync in [false, true] {
        let (world, mut laptop) = one();
        if !first_sync {
            laptop.sync(&world);
        }
        world.limit_commits(Some(0));
        laptop.device.query("new", "n", "does not fit");
        assert!(laptop.sync(&world).space_full);
        laptop.device.delete_query("new");

        let round = laptop.sync(&world);
        let asked = world.commit_bodies().len();

        assert!(!round.space_full && round.held.is_empty(), "{round:?}");
        for _ in 0..2 {
            let round = laptop.sync(&world);
            assert!(!round.space_full, "{round:?}");
        }
        assert_eq!(world.commit_bodies().len(), asked, "sent again");
        assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);

        // Once something takes the place, there is nothing to delete.
        world.limit_commits(None);
        laptop.device.query("other", "n", "fits");
        laptop.sync(&world);
        let round = laptop.sync(&world);
        assert!(!round.left, "{round:?}");
        assert_eq!((laptop.pending(), laptop.open_commits()), (0, 0));
        assert_eq!(version(&world, &laptop, "saved_sql_query", "new"), None);
    }
}

/// One process saves the commit of a new item after another dropped the
/// deletion of it.
#[test]
fn a_deletion_another_process_dropped_still_reaches_the_account() {
    let (world, mut laptop, mut phone) = two();
    laptop.sync(&world);
    let machine = laptop.machine.twin();
    let engine = Engine::of(machine.host(&world), world.space_of(), "laptop").expect("engine");
    let mut second = Peer {
        device: laptop.device.shadow(),
        machine,
        engine,
        next_id: 1000,
    };
    laptop.device.query("q1", "n", "one");
    let mut done = false;

    // The pull of the push: the commit is not saved yet.
    run_meanwhile(&world, &mut second, nth(3, is_heads), || {
        done = true;
        laptop.device.delete_query("q1");
        laptop.sync(&world);
    })
    .expect("round");

    assert!(done);
    settle(&world, &mut [&mut laptop, &mut second, &mut phone]);
    assert!(laptop.items().is_empty());
    assert!(phone.items().is_empty());
}

/// Two equal items here and two in the account that come in two pieces, while
/// the first rename waits.
#[test]
fn what_a_held_piece_renames_is_not_offered_to_the_later_ones() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    laptop.enable_kind(&world, SNIPPET, 0);
    laptop.sync(&world);
    let body = bytes(&Body::Item(query_content("n", "same")));
    for id in ["t1", "t2"] {
        write(
            &world,
            &phone,
            &[("saved_sql_query", id, FORMAT, Some(body.clone()))],
        );
    }
    laptop.device.snippet("s", "n", "z", "draft");
    lose_commit(&world, &mut laptop);
    for id in ["m1", "m2"] {
        laptop.device.query(id, "n", "same");
    }
    laptop.enable_kind(&world, QUERY, 0);
    one_record_an_answer(&world);

    laptop.sync(&world);

    world.honest_again();
    assert_eq!(version(&world, &phone, "saved_sql_query", "m1"), None);
    assert_eq!(version(&world, &phone, "saved_sql_query", "m2"), None);
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.items(), phone.items());
    assert_eq!(laptop.texts(), ["draft", "same", "same"]);
}

#[test]
fn a_round_whose_rename_waits_reads_the_feed_once() {
    let (world, mut laptop, mut phone) = two();
    phone.device.query("theirs", "n", "same");
    phone.sync(&world);
    laptop.device.query("mine", "n", "draft");
    world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        Reply::json(serde_json::json!({ "records": [] }))
    });
    lose_commit(&world, &mut laptop);
    world.honest_again();
    laptop.device.set_sql("mine", "same");
    let before = world.request_paths().len();

    let round = laptop.sync(&world);

    assert!(round.left);
    let reads = world.request_paths()[before..]
        .iter()
        .filter(|path| path.ends_with("/envelopes/read"))
        .count();
    // The record that was unread, and the one piece of the feed.
    assert_eq!(reads, 2);
}
