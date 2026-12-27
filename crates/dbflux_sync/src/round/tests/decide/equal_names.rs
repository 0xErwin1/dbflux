//! Two queries with one name in a first sync, over a feed that comes in pieces.

use dbflux_sync_protocol::Hash;

use super::*;
use crate::plan::Notice;
use crate::round::tests::limits::one_record_an_answer;

/// The name and text of each query of `peer`, sorted.
fn named(peer: &Peer) -> Vec<(String, String)> {
    let mut queries: Vec<(String, String)> = peer.device.queries().into_values().collect();
    queries.sort();
    queries
}

fn pairs(queries: &[(&str, &str)]) -> Vec<(String, String)> {
    queries
        .iter()
        .map(|(name, sql)| (name.to_string(), sql.to_string()))
        .collect()
}

/// A laptop whose account holds `theirs`, by id, and a phone that holds `mine`.
fn account_and_phone(
    theirs: &[(&str, &str, &str)],
    mine: &[(&str, &str, &str)],
) -> (World, Peer, Peer) {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    for (id, name, sql) in theirs {
        laptop.device.query(id, name, sql);
        laptop.sync(&world);
    }
    for (id, name, sql) in mine {
        phone.device.query(id, name, sql);
    }

    (world, laptop, phone)
}

/// Previews, accepts and runs a round.
fn first_sync(world: &World, peer: &mut Peer) -> (Preview, Round) {
    let preview = peer.preview(world).expect("preview");
    let backup = peer.backup("backup.db");
    peer.accept(world, &preview, &backup).expect("accept");
    let round = peer.sync(world);

    (preview, round)
}

fn query_counts(preview: &Preview) -> (usize, usize) {
    let counts = preview
        .kinds
        .iter()
        .find(|kind| kind.collection == QUERY)
        .expect("queries")
        .counts;

    (counts.equal, counts.conflicts)
}

#[test]
fn turning_queries_off_and_on_renames_nothing_of_what_the_account_has() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "report", "one");
    laptop.sync(&world);
    laptop.device.query("q2", "report", "other");
    settle(&world, &mut [&mut laptop, &mut phone]);
    laptop.set(&world, QUERY, Choice::Off).expect("off");
    phone.sync(&world);
    laptop.set(&world, QUERY, Choice::On).expect("on");
    one_record_an_answer(&world);
    let both = pairs(&[("report", "one"), ("report", "other")]);

    for peer in [&mut laptop, &mut phone] {
        let preview = peer.preview(&world).expect("preview");
        if !preview.kinds.is_empty() {
            assert_eq!(query_counts(&preview), (2, 0));
            let backup = peer.backup("again.db");
            peer.accept(&world, &preview, &backup).expect("accept");
        }
        peer.sync(&world);
        assert_eq!(named(peer), both);
    }
}

#[test]
fn a_copy_name_that_the_account_has_is_not_renamed_a_second_time() {
    for cut in [false, true] {
        let (world, mut laptop, mut phone) = account_and_phone(
            &[("a1", "report", "theirs"), ("a2", "report (phone)", "old")],
            &[("p1", "report", "mine")],
        );
        one_record_an_answer(&world);
        let preview = phone.preview(&world).expect("preview");
        assert_eq!(query_counts(&preview), (0, 1));
        let backup = phone.backup("backup.db");
        phone.accept(&world, &preview, &backup).expect("accept");
        if cut {
            // Renamed here, and the upload does not arrive.
            lose_commit(&world, &mut phone);
            one_record_an_answer(&world);
        }

        settle(&world, &mut [&mut phone, &mut laptop]);

        let all = pairs(&[
            ("report", "theirs"),
            ("report (phone)", "mine"),
            ("report (phone)", "old"),
        ]);
        assert_eq!(named(&phone), all, "cut {cut}");
        assert_eq!(named(&laptop), all, "cut {cut}");
    }
}

#[test]
fn a_query_equal_to_one_of_a_later_piece_is_not_renamed_for_an_earlier_one() {
    let (world, mut laptop, mut phone) = account_and_phone(
        &[("a1", "report", "theirs"), ("a2", "report", "mine")],
        &[("p1", "report", "mine")],
    );
    one_record_an_answer(&world);

    let (preview, _round) = first_sync(&world, &mut phone);

    assert_eq!(query_counts(&preview), (1, 0));
    settle(&world, &mut [&mut phone, &mut laptop]);
    let both = pairs(&[("report", "mine"), ("report", "theirs")]);
    assert_eq!(named(&phone), both);
    assert_eq!(named(&laptop), both);
}

/// The equal query takes the id of the account, which waits for the open
/// commit of a snippet: nothing of the queries goes up before it is answered.
#[test]
fn a_first_sync_held_by_an_open_commit_still_renames() {
    let (world, mut laptop, mut phone) = account_and_phone(
        &[("a1", "report", "theirs"), ("a2", "same", "same")],
        &[("p1", "report", "mine"), ("p2", "same", "same")],
    );
    phone.enable_kind(&world, SNIPPET, 0);
    phone.sync(&world);
    phone.device.snippet("s1", "n", "p", "body");
    lose_commit(&world, &mut phone);

    let (preview, round) = first_sync(&world, &mut phone);

    assert_eq!(query_counts(&preview), (1, 1));
    assert!(
        round
            .notices
            .iter()
            .any(|notice| matches!(notice, Notice::Conflict { .. })),
        "{:?}",
        round.notices
    );
    assert!(!round.left, "{round:?}");
    assert_eq!((phone.pending(), phone.open_commits()), (0, 0));
    assert_eq!(phone.enabled(), [(QUERY, true), (SNIPPET, true)]);
    laptop.sync(&world);
    let all = pairs(&[
        ("report", "theirs"),
        ("report (phone)", "mine"),
        ("same", "same"),
    ]);
    assert_eq!(named(&laptop), all);
}

#[test]
fn a_first_sync_held_with_nothing_else_to_send_ends_once_the_feed_moves() {
    let (world, mut laptop, mut phone) = account_and_phone(
        &[("a1", "report", "theirs"), ("a2", "same", "same")],
        &[("p2", "same", "draft")],
    );
    phone.enable_kind(&world, QUERY, 0);
    // A commit without an answer, for the next place of the feed.
    let pending = serde_json::json!({
        "space_id": world.space_of(),
        "seq": head(&world, &phone) + 1,
        "hash": Hash::ZERO,
        "records": [],
    });
    let commit = format!(r#"{{"pending":{pending},"preferences":null}}"#);
    phone.device.tracking.save_sent(&commit, &[]).expect("save");
    phone.device.query("p1", "report", "mine");
    phone.device.set_sql("p2", "same");

    let round = phone.sync(&world);

    assert!(round.left, "{round:?}");
    assert_eq!(version(&world, &laptop, "saved_sql_query", "p1"), None);
    assert_eq!(phone.enabled(), [(QUERY, false)]);

    laptop.device.query("a3", "other", "else");
    laptop.sync(&world);
    settle(&world, &mut [&mut phone, &mut laptop]);
    assert_eq!(phone.enabled(), [(QUERY, true)]);
    assert_eq!(
        named(&laptop),
        pairs(&[
            ("other", "else"),
            ("report", "theirs"),
            ("report (phone)", "mine"),
            ("same", "same"),
        ])
    );
}

#[test]
fn nothing_is_renamed_or_sent_while_a_record_of_the_account_is_not_read() {
    let (world, mut laptop, mut phone) =
        account_and_phone(&[("a1", "report", "theirs")], &[("p1", "report", "mine")]);
    phone.enable_kind(&world, QUERY, 0);
    world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        Reply::json(serde_json::json!({ "records": [] }))
    });

    let round = phone.sync(&world);

    assert_eq!(named(&phone), pairs(&[("report", "mine")]));
    assert_eq!(version(&world, &laptop, "saved_sql_query", "p1"), None);
    assert_eq!(phone.enabled(), [(QUERY, false)]);
    assert!(!round.left, "{round:?}");

    world.honest_again();
    settle(&world, &mut [&mut phone, &mut laptop]);
    assert_eq!(
        named(&laptop),
        pairs(&[("report", "theirs"), ("report (phone)", "mine")])
    );
}

/// What stays here is not renamed, and the preview goes on saying so.
#[test]
fn a_query_that_cannot_go_up_is_told_as_staying_and_keeps_its_name() {
    let long = "x".repeat(129);
    for (id, why) in [
        ("p1", HeldWhy::NewerFormat),
        (long.as_str(), HeldWhy::InvalidId),
    ] {
        let (world, laptop, mut phone) =
            account_and_phone(&[("a1", "report", "theirs")], &[(id, "report", "mine")]);
        if why == HeldWhy::NewerFormat {
            write(
                &world,
                &laptop,
                &[("saved_sql_query", id, FORMAT + 1, Some(b"{}".to_vec()))],
            );
        }

        let (preview, _round) = first_sync(&world, &mut phone);

        assert_eq!(query_counts(&preview), (0, 0), "{why:?}");
        let told: Vec<(&str, HeldWhy)> = preview
            .stays_here
            .iter()
            .map(|held| (held.id.as_str(), held.why))
            .collect();
        assert_eq!(told, [(id, why)]);
        assert_eq!(
            named(&phone),
            pairs(&[("report", "mine"), ("report", "theirs")]),
            "{why:?}"
        );
    }
}
