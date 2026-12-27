//! H5 again: what goes up when the account or the open commits change under a
//! round.

use dbflux_sync_protocol::Hash;

use super::exchange::rotate_keys;
use super::limits::one_record_an_answer;
use super::*;
use crate::plan::Notice;

fn turn_snippets_off(world: &World, peer: &Peer) {
    write_choice(world, peer, choice((true, 0), (false, 1)));
}

#[test]
fn a_kind_turned_off_while_the_feed_is_planned_does_not_go_up() {
    let (world, mut laptop, phone) = two();
    laptop.device.query("q1", "report", "base");
    laptop.sync(&world);
    let theirs = Body::Item(query_content("report", "theirs"));
    write(
        &world,
        &phone,
        &[("saved_sql_query", "q1", FORMAT, Some(bytes(&theirs)))],
    );
    laptop.device.set_sql("q1", "mine");
    laptop.device.snippet("s1", "n", "p", "stays here");
    let mut done = false;

    let round = laptop
        .run_between(&world, || {
            if !std::mem::replace(&mut done, true) {
                turn_snippets_off(&world, &phone);
            }
        })
        .expect("round");

    assert!(done);
    assert_eq!(version(&world, &phone, "snippet", "s1"), None);
    assert_eq!(laptop.enabled(), [(QUERY, true)]);
    // The copy of the conflict still goes.
    assert_eq!(
        version(&world, &phone, "saved_sql_query", "copy-laptop-1"),
        Some(1)
    );
    assert!(!round.left);
}

#[test]
fn a_kind_turned_off_between_two_commits_stops_going_up() {
    let (world, mut laptop, phone) = two();
    laptop.sync(&world);
    for at in 0..300 {
        laptop
            .device
            .snippet(&format!("s{at:03}"), "n", &format!("p{at}"), "snippet");
    }
    let mut committed = false;
    // The pull that follows the first commit.
    let after_the_first = move |request: &Request| {
        committed |= request.method == "POST" && request.path.ends_with("/commits");
        committed && is_heads(request)
    };
    let mut done = false;

    run_meanwhile(&world, &mut laptop, after_the_first, || {
        if !std::mem::replace(&mut done, true) {
            turn_snippets_off(&world, &phone);
        }
    })
    .expect("round");

    assert!(done);
    assert_eq!(version(&world, &phone, "snippet", "s000"), Some(1));
    assert_eq!(version(&world, &phone, "snippet", "s299"), None);
    assert_eq!(laptop.enabled(), [(QUERY, true)]);
}

#[test]
fn a_deletion_of_a_new_item_goes_up_while_a_commit_is_open() {
    let (world, mut laptop, mut phone) = two();
    laptop.sync(&world);
    laptop.device.query("q1", "n", "one");
    lose_commit(&world, &mut laptop);
    laptop.device.delete_query("q1");

    let round = laptop.sync(&world);

    assert!(!round.left, "{round:?}");
    assert_eq!((laptop.pending(), laptop.open_commits()), (0, 0));
    assert_eq!(version(&world, &laptop, "saved_sql_query", "q1"), Some(1));
    // The others take a tombstone of what they never had.
    let round = phone.sync(&world);
    assert!(!round.left && round.notices.is_empty(), "{round:?}");
    assert_eq!(phone.items().len(), 0);
}

#[test]
fn a_commit_that_lands_late_does_not_bring_back_what_was_deleted() {
    let (world, mut laptop, mut phone) = two();
    laptop.sync(&world);
    laptop.device.query("q1", "n", "one");
    lose_commit(&world, &mut laptop);
    laptop.device.delete_query("q1");
    let commit = world.commit_bodies().pop().expect("commit");
    assert!(world.store_late(&commit));

    settle(&world, &mut [&mut laptop, &mut phone]);

    assert_eq!(laptop.items().len(), 0);
    assert_eq!(phone.items().len(), 0);
    assert_eq!(version(&world, &laptop, "saved_sql_query", "q1"), Some(2));
}

#[test]
fn a_held_rename_keeps_back_only_what_it_renames() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    phone.device.snippet("theirs", "n", "a", "same");
    phone.device.query("q0", "n", "zero");
    phone.sync(&world);
    laptop.enable_kind(&world, QUERY, 0);
    laptop.sync(&world);
    laptop.device.query("q1", "n", "draft");
    lose_commit(&world, &mut laptop);
    laptop.device.delete_query("q1");
    laptop.device.snippet("mine", "n", "a", "same");
    laptop.enable_kind(&world, SNIPPET, 0);
    laptop.device.query("q2", "n", "written later");
    laptop.device.set_sql("q0", "edited later");

    let round = laptop.sync(&world);

    assert!(!round.left, "{round:?}");
    assert_eq!((laptop.pending(), laptop.open_commits()), (0, 0));
    assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);
    assert_eq!(laptop.texts(), ["edited later", "same", "written later"]);
    assert_eq!(version(&world, &laptop, "saved_sql_query", "q0"), Some(2));
    assert_eq!(version(&world, &laptop, "snippet", "mine"), None);
}

/// The rename of the only pending item waits: nothing can go up, so the round
/// says that something is left, and nothing is doubled meanwhile.
#[test]
fn a_rename_with_nothing_else_to_send_waits_until_the_feed_moves() {
    let (world, mut laptop, mut phone) = two();
    phone.device.snippet("theirs", "n", "p", "same");
    phone.sync(&world);
    laptop.device.snippet("mine", "n", "p", "draft");
    // The server keeps the other item back while the commit is built.
    world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        Reply::json(serde_json::json!({ "records": [] }))
    });
    lose_commit(&world, &mut laptop);
    world.honest_again();
    laptop.device.sql(
        "UPDATE snp_snippets SET body = 'same' WHERE id = 'mine'",
        &[],
    );

    for _ in 0..2 {
        let round = laptop.sync(&world);
        assert!(round.left && round.held.is_empty() && !round.space_full);
        assert!(round.notices.is_empty(), "{:?}", round.notices);
        assert_eq!((laptop.pending(), laptop.open_commits()), (1, 1));
        assert_eq!(laptop.enabled(), [(QUERY, false), (SNIPPET, false)]);
    }
    assert_eq!(version(&world, &laptop, "snippet", "mine"), None);

    phone.device.query("other", "n", "else");
    phone.sync(&world);
    settle(&world, &mut [&mut laptop, &mut phone]);

    assert_eq!(laptop.open_commits(), 0);
    assert_eq!(laptop.items(), phone.items());
    assert_eq!(laptop.texts(), ["else", "same"]);
}

#[test]
fn in_a_full_space_a_held_rename_does_not_keep_a_deletion_back() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    phone.device.snippet("theirs", "n", "a", "same");
    for at in 0..12 {
        phone.device.query(&format!("q{at}"), "n", "x");
        phone.sync(&world);
    }
    laptop.enable_kind(&world, QUERY, 0);
    laptop.sync(&world);
    world.limit_commits(Some(10));
    laptop.device.query("new", "n", "does not fit");
    assert!(laptop.sync(&world).space_full);
    laptop.device.snippet("mine", "n", "a", "same");
    laptop.enable_kind(&world, SNIPPET, 0);
    laptop.device.delete_query("q0");
    world.limit_commits(Some(12));

    let round = laptop.sync(&world);

    assert!(round.space_full && round.left, "{round:?}");
    assert_eq!(version(&world, &laptop, "saved_sql_query", "q0"), Some(2));
    assert_eq!(version(&world, &laptop, "snippet", "mine"), None);
}

/// Another device writes a record between the pull of a push and the request of
/// its envelopes.
#[test]
fn a_record_written_meanwhile_is_read_again_and_not_held() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "n", "base");
    settle(&world, &mut [&mut laptop, &mut phone]);
    laptop.device.set_sql("q1", "laptop");
    let envelopes = |request: &Request| request.path.ends_with("/envelopes/read");
    let mut done = false;

    let round = run_meanwhile(&world, &mut laptop, nth(1, envelopes), || {
        done = true;
        phone.device.set_sql("q1", "phone");
        phone.sync(&world);
    })
    .expect("round");

    assert!(done);
    assert!(round.held.is_empty() && !round.left, "{round:?}");
    assert_eq!(laptop.texts(), ["laptop", "phone"]);
    assert_eq!(laptop.pending(), 0);
}

#[test]
fn an_id_made_again_after_its_tombstone_goes_up() {
    let (world, mut laptop, mut phone) = two();
    phone.device.query("q1", "n", "one");
    phone.sync(&world);
    phone.device.delete_query("q1");
    phone.sync(&world);
    laptop.sync(&world);
    laptop.device.query("q1", "n", "brought back");

    let round = laptop.sync(&world);

    assert!(!round.left && round.held.is_empty(), "{round:?}");
    assert_eq!(laptop.pending(), 0);
    assert_eq!(version(&world, &laptop, "saved_sql_query", "q1"), Some(3));
    phone.sync(&world);
    assert_eq!(phone.texts(), ["brought back"]);
}

/// Many conflicts while a record is unread ask nothing for each of them.
#[test]
fn a_round_with_many_conflicts_asks_nothing_for_each() {
    let (world, mut laptop, phone) = two();
    for at in 0..100 {
        laptop.device.query(&format!("q{at}"), "n", "x");
    }
    laptop.device.query("c", "n", "c0");
    laptop.sync(&world);
    write(
        &world,
        &phone,
        &[("saved_sql_query", "zz", FORMAT + 1, Some(b"{}".to_vec()))],
    );
    for at in 0..100 {
        laptop.device.set_sql(&format!("q{at}"), "edit");
    }
    let theirs = Body::Item(query_content("n", "theirs"));
    write(
        &world,
        &phone,
        &[("saved_sql_query", "c", FORMAT, Some(bytes(&theirs)))],
    );
    laptop.device.set_sql("c", "mine");
    let before = world.requests();
    let (mut done, mut inside) = (false, 0);

    laptop
        .run_between(&world, || {
            if !std::mem::replace(&mut done, true) {
                let at = world.requests();
                // Every record gets a newer version after the round read them.
                rotate_keys(&world, &phone);
                inside = world.requests() - at;
            }
        })
        .expect("round");

    assert!(done);
    assert_eq!(laptop.pending(), 0);
    let asked = world.requests() - before - inside;
    assert!(asked < 60, "{asked} requests");
}

/// Only the first piece that renames is held where the round stops; what the
/// later ones would rename is kept back too.
#[test]
fn a_held_rename_keeps_back_what_later_pieces_would_rename() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    for (id, prefix) in [("t1", "a"), ("t2", "b")] {
        phone.device.snippet(id, "n", prefix, id);
        phone.sync(&world);
    }
    laptop.enable_kind(&world, QUERY, 0);
    laptop.sync(&world);
    laptop.device.query("q1", "n", "draft");
    lose_commit(&world, &mut laptop);
    laptop.device.snippet("m1", "n", "a", "t1");
    laptop.device.snippet("m2", "n", "b", "t2");
    laptop.enable_kind(&world, SNIPPET, 0);
    one_record_an_answer(&world);

    laptop.sync(&world);

    assert_eq!(version(&world, &laptop, "snippet", "m1"), None);
    assert_eq!(version(&world, &laptop, "snippet", "m2"), None);
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.items(), phone.items());
    assert_eq!(laptop.texts(), ["draft", "t1", "t2"]);
}

/// What follows a held rename is planned and not applied: the saved position
/// stays behind the piece that waits.
#[test]
fn a_held_rename_leaves_the_position_behind_it() {
    let (world, mut laptop, mut phone) = two();
    phone.device.query("theirs", "n", "same");
    phone.sync(&world);
    phone.device.query("later", "n", "else");
    phone.sync(&world);
    laptop.device.query("mine", "n", "same");
    // An open commit whose place the feed is far from.
    let pending = serde_json::json!({
        "space_id": world.space_of(),
        "seq": 999,
        "hash": Hash::ZERO,
        "records": [],
    });
    let commit = format!(r#"{{"pending":{pending},"preferences":null}}"#);
    laptop
        .device
        .tracking
        .save_sent(&commit, &[])
        .expect("save");
    one_record_an_answer(&world);

    let round = laptop.sync(&world);

    assert!(round.left);
    assert_eq!(laptop.texts(), ["same"]);
    assert_eq!(laptop.device.tracking.feed_position().expect("position"), 0);
}

/// Another device writes between the pull of the read and the request of its
/// envelopes.
#[test]
fn a_record_the_read_tells_as_written_meanwhile_does_not_hold_the_edit() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "n", "base");
    settle(&world, &mut [&mut laptop, &mut phone]);
    phone.device.set_sql("q1", "phone 1");
    phone.sync(&world);
    laptop.device.set_sql("q1", "laptop");
    let envelopes = |request: &Request| request.path.ends_with("/envelopes/read");
    let mut done = false;

    let round = run_meanwhile(&world, &mut laptop, nth(1, envelopes), || {
        done = true;
        phone.device.set_sql("q1", "phone 2");
        phone.sync(&world);
    })
    .expect("round");

    assert!(done);
    assert!(round.held.is_empty() && !round.left, "{round:?}");
    // It was read later in the round, so it is not told any more.
    assert!(
        !round
            .notices
            .iter()
            .any(|notice| matches!(notice, Notice::Unread { .. })),
        "{:?}",
        round.notices
    );
    assert_eq!(laptop.texts(), ["laptop", "phone 2"]);
}

/// The item of another kind becomes a built-in one between the snapshot and the
/// save of the commit, so what was read of its kind no longer counts.
#[test]
fn a_change_that_went_stale_before_its_commit_was_saved_is_read_again() {
    let (world, mut laptop) = one();
    laptop
        .device
        .snippet("leaves", "n", "a", "becomes built in");
    laptop.sync(&world);
    laptop.device.snippet("s1", "n", "b", "new");
    let other = laptop.device.shadow();
    let mut done = false;

    // The pull of the push.
    let round = run_meanwhile(&world, &mut laptop, nth(3, is_heads), || {
        done = true;
        other.sql(
            "UPDATE snp_snippets SET builtin_key = ?1 WHERE id = 'leaves'",
            &["key"],
        );
    })
    .expect("round");

    assert!(done);
    assert!(!round.left, "{round:?}");
    assert_eq!(version(&world, &laptop, "snippet", "s1"), Some(1));
}
