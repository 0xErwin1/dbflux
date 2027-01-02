//! Two queries with one name in a first sync, over a feed that comes in pieces.

use std::sync::{Arc, Mutex};

use dbflux_sync_client::flow::rotate;
use dbflux_sync_protocol::RecordId;

use super::*;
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
/// commit of a snippet.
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
    // The review showed it, so the round does not tell it again.
    assert!(round.notices.is_empty(), "{:?}", round.notices);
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

/// The server gives nothing of `record_id` until it is honest again.
fn record_of_account(world: &World, peer: &Peer, collection: &str, id: &str) -> RecordId {
    let records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);

    records
        .record_id(&mut replica, &mut session, &header(collection, id, FORMAT))
        .expect("record id")
}

#[test]
fn two_new_queries_of_one_name_cut_between_their_commits_keep_it() {
    let (world, mut laptop, mut phone) = account_and_phone(&[], &[]);
    for at in 0..=300 {
        let name = if at % 300 == 0 {
            "draft".to_string()
        } else {
            format!("n{at}")
        };
        phone
            .device
            .query(&format!("q{at:03}"), &name, &format!("text {at}"));
    }
    let preview = phone.preview(&world).expect("preview");
    let backup = phone.backup("backup.db");
    phone.accept(&world, &preview, &backup).expect("accept");
    let mut commits = 0;
    world.answer_instead(move |request| {
        if request.method != "POST" || !request.path.ends_with("/commits") {
            return None;
        }
        commits += 1;
        (commits == 2).then(Reply::dropped)
    });
    phone.run(&world).expect_err("cut");
    world.honest_again();

    settle(&world, &mut [&mut phone, &mut laptop]);

    for peer in [&phone, &laptop] {
        let drafts = named(peer)
            .into_iter()
            .filter(|(name, _)| name.starts_with("draft"))
            .map(|(name, _)| name)
            .collect::<Vec<_>>();
        assert_eq!(drafts, ["draft", "draft"]);
    }
}

#[derive(Debug, Clone, Copy)]
enum Unusable {
    Withheld,
    Refused,
    NoKey,
}

#[test]
fn a_record_of_the_account_that_cannot_be_read_keeps_no_new_query_here() {
    for how in [Unusable::Withheld, Unusable::Refused, Unusable::NoKey] {
        let (world, mut laptop, mut phone) = account_and_phone(&[], &[]);
        laptop.device.snippet("s1", "n", "p", "body");
        laptop.sync(&world);
        let record = record_of_account(&world, &laptop, "snippet", "s1").to_string();
        make_unusable(&world, &laptop, record, how);
        phone.device.query("p1", "report", "mine");

        let preview = phone.preview(&world).expect("preview");
        let backup = phone.backup("backup.db");
        phone.accept(&world, &preview, &backup).expect("accept");
        for _ in 0..3 {
            phone.sync(&world);
        }

        assert_eq!(
            version(&world, &laptop, "saved_sql_query", "p1"),
            Some(1),
            "{how:?}"
        );
    }
}

fn make_unusable(world: &World, peer: &Peer, record: String, how: Unusable) {
    match how {
        Unusable::Withheld => blocked::withhold(world, vec![record]),
        Unusable::Refused => world.tamper_replies(move |request, reply| {
            if !request.path.ends_with("/envelopes/read") {
                return reply;
            }
            let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
            for one in body["records"].as_array_mut().into_iter().flatten() {
                if one["record_id"] == record.as_str() {
                    let text = one["ciphertext"].as_str().expect("ciphertext");
                    let first = if text.starts_with('A') { 'B' } else { 'A' };
                    one["ciphertext"] = format!("{first}{}", &text[1..]).into();
                }
            }
            Reply::json(body)
        }),
        Unusable::NoKey => {
            let old = Arc::new(Mutex::new(serde_json::Value::Null));
            let seen = Arc::clone(&old);
            world.tamper_replies(move |request, reply| {
                if request.path.ends_with("/envelopes/read") {
                    let body: serde_json::Value =
                        serde_json::from_slice(reply.body()).expect("json");
                    if let Some(one) = body["records"]
                        .as_array()
                        .and_then(|all| all.iter().find(|one| one["record_id"] == record.as_str()))
                    {
                        *seen.lock().expect("lock") = one["key_id"].clone();
                    }
                }
                reply
            });
            let mut reader = peer.machine.replica(world);
            let mut session = peer.machine.session(world);
            Records::of(peer.machine.host(world), world.space_of())
                .expect("records")
                .read(&mut reader, &mut session, 0)
                .expect("read");
            // A new key, and the record stays under the old one.
            never_arrives(world);
            let mut session = peer.machine.session(world);
            let mut rotating = rotate::start(
                peer.machine.host(world),
                rotate::Scope::Account,
                &mut reader,
                &mut session,
            )
            .expect("start");
            rotating
                .run(&mut reader, &mut session, |_| {})
                .expect_err("cut");
            world.honest_again();
            let old = old.lock().expect("lock").clone();
            assert!(!old.is_null());
            world.tamper_replies(move |request, reply| {
                if request.method != "GET" || !request.path.ends_with("/key-wraps") {
                    return reply;
                }
                let mut body: serde_json::Value =
                    serde_json::from_slice(reply.body()).expect("json");
                if let Some(wraps) = body["key_wraps"].as_array_mut() {
                    wraps.retain(|wrap| wrap["key_id"] != old);
                }
                Reply::json(body)
            });
        }
    }
}

#[test]
fn an_unanswered_choice_does_not_keep_a_first_sync_back() {
    let (world, mut laptop, mut phone) = account_and_phone(&[("a1", "report", "theirs")], &[]);
    phone.enable_kind(&world, SNIPPET, 0);
    phone.sync(&world);
    never_arrives(&world);
    phone
        .set(&world, SNIPPET, Choice::Off)
        .expect_err("no answer");
    world.honest_again();
    phone.device.query("p1", "report", "theirs");
    phone.device.query("p2", "other", "mine");

    first_sync(&world, &mut phone);
    phone.sync(&world);
    phone.sync(&world);

    assert_eq!(version(&world, &laptop, "saved_sql_query", "p2"), Some(1));
    laptop.sync(&world);
    assert_eq!(
        named(&laptop),
        pairs(&[("other", "mine"), ("report", "theirs")])
    );
}

#[test]
fn an_own_record_that_does_not_open_keeps_its_name() {
    let (world, laptop, mut phone) = account_and_phone(
        &[("a1", "report", "theirs"), ("p1", "old", "old")],
        &[("p1", "report", "mine")],
    );
    let record = record_of_account(&world, &laptop, "saved_sql_query", "p1");
    world.write_unopenable(&laptop.machine, record);

    let (preview, _round) = first_sync(&world, &mut phone);
    phone.sync(&world);

    assert_eq!(query_counts(&preview), (0, 0));
    let told: Vec<(&str, HeldWhy)> = preview
        .stays_here
        .iter()
        .map(|held| (held.id.as_str(), held.why))
        .collect();
    assert_eq!(told, [("p1", HeldWhy::Unread)]);
    assert!(
        named(&phone).contains(&("report".into(), "mine".into())),
        "{:?}",
        named(&phone)
    );
}

#[test]
fn only_what_still_has_the_name_of_the_review_is_renamed() {
    let (world, mut laptop, mut phone) = account_and_phone(
        &[("a1", "report", "theirs")],
        &[("p1", "report", "mine"), ("p2", "report", "also mine")],
    );
    let preview = phone.preview(&world).expect("preview");
    assert_eq!(query_counts(&preview), (0, 2));
    phone.device.sql(
        "UPDATE st_saved_queries SET name = 'summary' WHERE id = 'p2'",
        &[],
    );
    phone.device.query("p3", "report", "written since");

    let backup = phone.backup("backup.db");
    phone.accept(&world, &preview, &backup).expect("accept");
    phone.sync(&world);
    laptop.sync(&world);

    assert_eq!(
        named(&laptop),
        pairs(&[
            ("report", "theirs"),
            ("report", "written since"),
            ("report (phone)", "mine"),
            ("summary", "also mine"),
        ])
    );
}

#[test]
fn a_preview_with_a_rename_prints_no_name() {
    let (world, _laptop, mut phone) = account_and_phone(
        &[("a1", "salaries", "theirs")],
        &[("p1", "salaries", "mine")],
    );

    let preview = phone.preview(&world).expect("preview");

    assert_eq!(query_counts(&preview), (0, 1));
    let printed = format!("{preview:?}");
    assert!(!printed.contains("salaries"), "{printed}");
}

/// What sync changed by itself is not an edit of the person.
#[test]
fn a_prefix_that_sync_changed_makes_no_copy_after_the_kind_was_off() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop
        .device
        .snippet("s1", "Late payments", "late", "theirs");
    laptop.sync(&world);
    phone.device.snippet("m1", "Mine", "late", "mine");
    let preview = phone.preview(&world).expect("preview");
    let backup = phone.backup("backup.db");
    phone.accept(&world, &preview, &backup).expect("accept");
    // The renamed prefix does not go up before the kind is turned off.
    lose_commit(&world, &mut phone);
    laptop.set(&world, SNIPPET, Choice::Off).expect("off");
    phone.sync(&world);
    laptop.set(&world, SNIPPET, Choice::On).expect("on");

    let preview = phone.preview(&world).expect("preview");
    let backup = phone.backup("again.db");
    phone.accept(&world, &preview, &backup).expect("accept");
    phone.sync(&world);
    first_sync(&world, &mut laptop);
    settle(&world, &mut [&mut phone, &mut laptop]);

    let mut names: Vec<String> = laptop
        .items()
        .values()
        .filter_map(|content| match content {
            RecordContent::Snippet(snippet) => Some(snippet.name.clone()),
            RecordContent::SavedSqlQuery(_) | RecordContent::SshTunnel(_) => None,
        })
        .collect();
    names.sort();
    assert_eq!(names, ["Late payments", "Mine"]);
}

/// The prefixes of the snippets `peer` holds, sorted.
fn prefixes_of(peer: &Peer) -> Vec<String> {
    let mut prefixes: Vec<String> = peer
        .items()
        .values()
        .filter_map(|content| match content {
            RecordContent::Snippet(snippet) => Some(snippet.prefix.clone()),
            RecordContent::SavedSqlQuery(_) | RecordContent::SshTunnel(_) => None,
        })
        .collect();
    prefixes.sort();
    prefixes
}

/// One snippet on both devices, whose prefix each changes while the kind is
/// off, with nothing that holds the shorter one: both are the person's.
#[test]
fn a_number_at_the_end_of_a_prefix_that_the_person_gave_is_an_edit() {
    for (theirs, mine) in [
        ("rep", "rep-2024"),
        ("rep-2024", "rep"),
        ("rep-2", "rep-3"),
        ("rep", "rep2024"),
    ] {
        let (world, mut laptop, mut phone) = two();
        laptop.device.snippet("s1", "Report", "rep", "body");
        settle(&world, &mut [&mut laptop, &mut phone]);
        laptop.set(&world, SNIPPET, Choice::Off).expect("off");
        phone.sync(&world);
        for (peer, prefix) in [(&laptop, theirs), (&phone, mine)] {
            peer.device.sql(
                "UPDATE snp_snippets SET prefix = ?1 WHERE id = 's1'",
                &[prefix],
            );
        }
        laptop.set(&world, SNIPPET, Choice::On).expect("on");

        let (theirs_review, _round) = first_sync(&world, &mut laptop);
        let (mine_review, _round) = first_sync(&world, &mut phone);
        settle(&world, &mut [&mut phone, &mut laptop]);

        // The account still has `rep`: each side that changed it is a conflict,
        // in the review of its device.
        let conflicts: usize = [theirs_review, mine_review]
            .iter()
            .flat_map(|preview| &preview.kinds)
            .filter(|kind| kind.collection == SNIPPET)
            .map(|kind| kind.counts.conflicts)
            .sum();
        let changed = [theirs, mine].iter().filter(|p| **p != "rep").count();
        assert_eq!(conflicts, changed, "{theirs} {mine}");
        let prefixes = prefixes_of(&phone);
        assert!(
            prefixes.contains(&theirs.to_string()),
            "{theirs} {mine}: {prefixes:?}"
        );
        assert!(
            prefixes.contains(&mine.to_string()),
            "{theirs} {mine}: {prefixes:?}"
        );
    }
}

/// A built-in snippet never makes sync number another: the person wrote it.
#[test]
fn a_number_beside_a_built_in_is_an_edit_of_the_person() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.snippet("s1", "Report", "rep", "body");
    settle(&world, &mut [&mut laptop, &mut phone]);
    laptop.set(&world, SNIPPET, Choice::Off).expect("off");
    phone.sync(&world);
    phone.device.sql(
        "UPDATE snp_snippets SET prefix = 'rep-2' WHERE id = 's1'",
        &[],
    );
    phone.device.built_in("builtin", "rep");
    laptop.set(&world, SNIPPET, Choice::On).expect("on");
    first_sync(&world, &mut laptop);

    let (preview, _round) = first_sync(&world, &mut phone);

    assert!(
        preview
            .differences
            .iter()
            .any(|difference| matches!(difference, Difference::Both { .. }))
    );
    assert_eq!(prefixes_of(&phone), ["rep", "rep-2"]);
}

/// Who had the shorter prefix takes another one in the same answer of the
/// feed, so it does not hold it.
#[test]
fn a_prefix_that_the_same_piece_replaces_is_not_held() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.snippet("s1", "Report", "rep", "body");
    laptop.device.snippet("s2", "Other", "rep-2", "other");
    settle(&world, &mut [&mut laptop, &mut phone]);
    laptop.set(&world, SNIPPET, Choice::Off).expect("off");
    phone.sync(&world);
    for (id, prefix) in [("s1", "rep-2024"), ("s2", "rep")] {
        phone.device.sql(
            "UPDATE snp_snippets SET prefix = ?2 WHERE id = ?1",
            &[id, prefix],
        );
    }
    laptop.set(&world, SNIPPET, Choice::On).expect("on");
    first_sync(&world, &mut laptop);

    first_sync(&world, &mut phone);
    settle(&world, &mut [&mut phone, &mut laptop]);

    let prefixes = prefixes_of(&phone);
    assert!(prefixes.contains(&"rep-2024".to_string()), "{prefixes:?}");
}
