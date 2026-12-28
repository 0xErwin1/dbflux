//! M2: the preview of a first sync.

use super::blocked::{record_ids, withhold};
use super::*;
use crate::plan::FirstSyncCounts;
use crate::plan::tests::snippet_content;

/// A laptop that syncs and a phone with data of its own that waits.
pub(super) fn waiting() -> (World, Peer, Peer) {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop.device.query("q1", "only there", "from laptop");
    laptop.device.query("q2", "same", "same");
    laptop.device.query("q3", "churn", "their churn");
    laptop
        .device
        .snippet("s1", "latest orders", "sel", "theirs");
    laptop.sync(&world);
    phone.device.query("p2", "same", "same");
    phone.device.query("q3", "churn", "my churn");
    phone.device.query("p4", "only here", "from phone");
    phone.device.snippet("m1", "active users", "sel", "mine");

    (world, laptop, phone)
}

fn state_of(peer: &Peer) -> impl PartialEq + std::fmt::Debug + use<> {
    (
        peer.items(),
        peer.enabled(),
        peer.device.snapshot().pending,
        peer.device.tracking.preferences().expect("preferences"),
        peer.device.tracking.feed_position().expect("position"),
    )
}

#[test]
fn it_counts_and_names_what_would_happen_and_changes_nothing() {
    let (world, _laptop, mut phone) = waiting();
    let before = (state_of(&phone), head(&world, &phone));

    let preview = phone.preview(&world).expect("preview");

    assert_eq!((state_of(&phone), head(&world, &phone)), before);
    let counts: Vec<_> = preview
        .kinds
        .iter()
        .map(|kind| (kind.collection, kind.counts))
        .collect();
    assert_eq!(
        counts,
        [
            (
                QUERY,
                FirstSyncCounts {
                    added_here: 1,
                    added_to_account: 1,
                    equal: 1,
                    conflicts: 1,
                }
            ),
            (
                SNIPPET,
                FirstSyncCounts {
                    added_here: 1,
                    added_to_account: 1,
                    equal: 0,
                    conflicts: 0,
                }
            ),
        ]
    );
    assert_eq!(
        preview.differences,
        [
            Difference::Both {
                collection: QUERY,
                here: "churn".into(),
                account: "churn".into(),
                here_becomes: "churn (phone)".into(),
            },
            Difference::Prefix {
                kept: Some("active users".into()),
                renamed: "latest orders".into(),
                renamed_here: false,
                from: "sel".into(),
                to: "sel-2".into(),
            },
        ]
    );
    assert!(preview.unreadable.is_empty());
    assert!(!format!("{preview:?}").contains("churn"));
}

#[test]
fn a_kind_that_is_synced_is_not_touched_by_the_preview_of_the_other() {
    let (world, mut laptop, mut phone) = two();
    phone.sync(&world);
    write_choice(&world, &laptop, choice((true, 0), OFF));
    phone.sync(&world);
    laptop.sync(&world);
    write_choice(&world, &laptop, choice((true, 0), (true, 1)));
    phone.device.query("q1", "n", "pending here");
    let before = (state_of(&phone), head(&world, &phone));

    let preview = phone.preview(&world).expect("preview");

    assert_eq!(preview.kinds.len(), 1);
    assert_eq!(preview.kinds[0].collection, SNIPPET);
    assert_eq!((state_of(&phone), head(&world, &phone)), before);
}

#[test]
fn with_no_kind_waiting_it_is_empty() {
    let (world, mut laptop, _phone) = synced();

    let preview = laptop.preview(&world).expect("preview");

    assert!(preview.kinds.is_empty() && preview.differences.is_empty());
}

#[test]
fn what_cannot_be_read_is_told() {
    let (world, laptop, mut phone) = waiting();
    write(
        &world,
        &laptop,
        &[("saved_sql_query", "q9", FORMAT + 1, Some(b"{}".to_vec()))],
    );

    let preview = phone.preview(&world).expect("preview");

    assert_eq!(preview.unreadable.len(), 1, "{:?}", preview.unreadable);
}

#[test]
fn a_cut_at_any_request_changes_nothing() {
    let mut left = 0;
    loop {
        let (world, _laptop, mut phone) = waiting();
        let before = state_of(&phone);
        world.cut_after(left, false);

        let ran = phone.preview(&world);

        let unreached = world.cut_pending();
        assert_eq!(state_of(&phone), before, "cut {left}");
        assert_eq!(ran.is_ok(), unreached, "cut {left}");
        if unreached {
            break;
        }
        left += 1;
    }
    assert!(left > 3, "only {left} requests");
}

/// One record changed on both sides, with one prefix: the snippet of the
/// account keeps it.
#[test]
fn it_names_the_snippet_that_has_the_prefix_afterwards() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop
        .device
        .snippet("s1", "Theirs name", "sel", "their body");
    laptop.sync(&world);
    phone.device.snippet("s1", "Mine name", "sel", "my body");

    let preview = phone.preview(&world).expect("preview");

    assert!(
        preview.differences.contains(&Difference::Prefix {
            kept: Some("Theirs name".into()),
            renamed: "Mine name (phone)".into(),
            renamed_here: true,
            from: "sel".into(),
            to: "sel-2".into(),
        }),
        "{:?}",
        preview
            .differences
            .iter()
            .map(|difference| match difference {
                Difference::Prefix { kept, renamed, .. } => format!("{kept:?} {renamed}"),
                other => format!("{other:?}"),
            })
            .collect::<Vec<_>>()
    );
}

#[test]
fn what_cannot_be_sent_is_told_apart_and_not_counted_as_added_to_the_account() {
    let (world, mut peers) = devices(&["phone"]);
    let phone = &mut peers[0];
    let long = "x".repeat(129);
    phone.device.query("q1", "goes", "fine");
    phone
        .device
        .query("big", "too large", &"x".repeat(1_100_000));
    phone
        .device
        .query("big2", "just fits", &"x".repeat(1_040_000));
    phone.device.query(&long, "long id", "two");
    phone.device.snippet("s1", "odd one", "\u{1}p", "body");

    let preview = phone.preview(&world).expect("preview");

    let added: Vec<usize> = preview
        .kinds
        .iter()
        .map(|kind| kind.counts.added_to_account)
        .collect();
    assert_eq!(added, [2, 0]);
    let mut told: Vec<(Option<String>, HeldWhy)> = preview
        .stays_here
        .iter()
        .map(|held| (held.name.clone(), held.why))
        .collect();
    told.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        told,
        [
            (Some("long id".into()), HeldWhy::InvalidId),
            (Some("odd one".into()), HeldWhy::NotUnderstood),
            (Some("too large".into()), HeldWhy::TooLarge),
        ]
    );
}

/// It takes the id of the account, so nothing of it stays behind.
#[test]
fn an_item_equal_to_one_of_the_account_is_not_set_apart_for_its_own_id() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop.device.query("q1", "same", "same");
    laptop.sync(&world);
    phone.device.query(&"x".repeat(129), "same", "same");

    let preview = phone.preview(&world).expect("preview");

    assert!(preview.stays_here.is_empty(), "{:?}", preview.stays_here);
    assert_eq!(preview.kinds[0].counts.equal, 1);
}

/// An item whose own id is deleted in the account goes up under it, so it does
/// not unite with an equal one, and the preview must not say so.
#[test]
fn an_id_that_the_account_deleted_does_not_count_as_equal_to_another() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop.device.query("q1", "same", "same");
    laptop.sync(&world);
    write(&world, &laptop, &[(QUERY.name(), "q1", FORMAT, None)]);
    laptop.device.query("q2", "same", "same");
    laptop.sync(&world);
    phone.device.query("q1", "same", "same");
    phone.device.query("q9", "mine", "mine");
    let before = phone.items().len();

    let preview = phone.preview(&world).expect("preview");

    assert_eq!(
        preview.kinds[0].counts,
        FirstSyncCounts {
            added_here: 1,
            added_to_account: 2,
            equal: 0,
            conflicts: 0,
        }
    );
    assert!(preview.stays_here.is_empty(), "{:?}", preview.stays_here);

    let backup = phone.backup("equal.db");
    phone.accept(&world, &preview, &backup).expect("accept");
    phone.sync(&world);

    assert_eq!(phone.items().len(), before + 1);
}

/// The first piece of the feed reads a record, which is written again and then
/// withheld from a later piece.
#[test]
fn a_record_that_a_later_piece_could_not_read_is_not_previewed_as_it_was() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let laptop = peers.pop().expect("laptop");
    let ids: Vec<String> = (0..300).map(|at| format!("s{at}")).collect();
    let body =
        |at: usize, text: &str| bytes(&Body::Item(snippet_content("n", &format!("p{at}"), text)));
    for piece in ids.chunks(200).enumerate() {
        let changes: Vec<_> = piece
            .1
            .iter()
            .enumerate()
            .map(|(at, id)| {
                let body = body(piece.0 * 200 + at, "body");
                ("snippet", id.as_str(), FORMAT, Some(body))
            })
            .collect();
        write(&world, &laptop, &changes);
    }
    let withheld = record_ids(&world, &laptop, &["s0".to_string()]);
    let (mut read, mut paused) = (false, false);

    let Peer {
        engine,
        device,
        machine,
        ..
    } = &mut phone;
    let tracking = &mut device.tracking;
    let there = &world;
    let preview = paused_while(
        &world,
        move |request| {
            read |= request.path.ends_with("/envelopes/read");
            let now = read && !paused && request.path == "/v1/heads";
            paused |= now;
            now
        },
        || {
            write(
                &world,
                &laptop,
                &[("snippet", "s0", FORMAT, Some(body(0, "newer text")))],
            );
            withhold(&world, withheld.clone());
        },
        move |_| {
            engine.preview(
                &mut machine.replica(there),
                &mut machine.session(there),
                tracking,
            )
        },
    )
    .expect("preview");
    world.honest_again();

    assert_eq!(preview.unreadable.len(), 1, "{:?}", preview.unreadable);
    let snippets = preview
        .kinds
        .iter()
        .find(|kind| kind.collection == SNIPPET)
        .expect("snippets");
    assert_eq!(snippets.counts.added_here, 299);
}

#[test]
fn an_item_whose_record_was_not_read_is_told_as_staying_here() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let laptop = peers.pop().expect("laptop");
    let body = bytes(&Body::Item(snippet_content("theirs", "a", "their body")));
    write(&world, &laptop, &[("snippet", "s1", FORMAT, Some(body))]);
    phone.device.snippet("s1", "mine", "b", "my body");
    phone.device.snippet("s2", "goes", "c", "other body");
    withhold(&world, record_ids(&world, &laptop, &["s1".to_string()]));

    let preview = phone.preview(&world).expect("preview");

    let told: Vec<_> = preview
        .stays_here
        .iter()
        .map(|held| (held.id.clone(), held.why))
        .collect();
    assert_eq!(told, [("s1".to_string(), HeldWhy::Unread)]);
    let snippets = preview
        .kinds
        .iter()
        .find(|kind| kind.collection == SNIPPET)
        .expect("snippets");
    assert_eq!(snippets.counts.added_to_account, 1);
    // And that is what the rounds then do.
    phone
        .accept(&world, &preview, &phone.backup("b.db"))
        .expect("accept");
    let round = phone.sync(&world);
    let held: Vec<_> = round
        .held
        .iter()
        .map(|held| (held.id.clone(), held.why))
        .collect();
    assert_eq!(held, told);
}

/// The account and this device each hold a query named `report`, with another
/// id and another text.
fn equal_names() -> (World, Peer, Peer) {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop.device.query("q1", "report", "theirs");
    laptop.sync(&world);
    phone.device.query("p1", "report", "mine");

    (world, laptop, phone)
}

fn accept_review(world: &World, peer: &mut Peer) {
    let preview = peer.preview(world).expect("preview");
    let backup = peer.backup("review.db");
    peer.accept(world, &preview, &backup).expect("accept");
}

fn named(peer: &Peer) -> Vec<(String, String)> {
    let mut queries: Vec<(String, String)> = peer.device.queries().into_values().collect();
    queries.sort();
    queries
}

fn both_kept() -> Vec<(String, String)> {
    vec![
        ("report".into(), "theirs".into()),
        ("report (phone)".into(), "mine".into()),
    ]
}

#[test]
fn a_query_with_the_name_of_one_of_the_account_is_renamed_and_told() {
    let (world, mut laptop, mut phone) = equal_names();

    let preview = phone.preview(&world).expect("preview");

    assert_eq!(
        preview.kinds[0].counts,
        FirstSyncCounts {
            added_here: 1,
            added_to_account: 0,
            equal: 0,
            conflicts: 1,
        }
    );
    assert_eq!(
        preview.differences,
        [Difference::Both {
            collection: QUERY,
            here: "report".into(),
            account: "report".into(),
            here_becomes: "report (phone)".into(),
        }]
    );

    let backup = phone.backup("backup.db");
    phone.accept(&world, &preview, &backup).expect("accept");
    phone.sync(&world);

    assert_eq!(named(&phone), both_kept());
    assert_eq!(phone.pending(), 0);
    laptop.sync(&world);
    assert_eq!(named(&laptop), both_kept());
}

#[test]
fn a_device_that_joins_after_the_rename_sees_no_second_conflict() {
    let (world, mut peers) = devices(&["laptop", "phone", "desk", "new"]);
    let mut new = peers.pop().expect("new");
    let mut desk = peers.pop().expect("desk");
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop.device.query("q1", "report", "theirs");
    laptop.sync(&world);
    phone.device.query("p1", "report", "mine");
    accept_review(&world, &mut phone);
    phone.sync(&world);
    // The same text as the one that kept the name: they are one.
    desk.device.query("d1", "report", "theirs");

    for peer in [&mut desk, &mut new] {
        let preview = peer.preview(&world).expect("preview");
        assert!(preview.differences.is_empty(), "{:?}", preview.differences);
        assert_eq!(preview.kinds[0].counts.conflicts, 0);
        peer.enable(&world);
        peer.sync(&world);
        assert_eq!(named(peer), both_kept());
    }
}

#[test]
fn a_cut_at_any_request_of_the_first_sync_renames_once() {
    let mut left = 0;
    loop {
        let (world, mut laptop, mut phone) = equal_names();
        accept_review(&world, &mut phone);
        world.cut_after(left, true);

        let ran = phone.run(&world);

        let unreached = world.cut_pending();
        assert_eq!(ran.is_ok(), unreached, "cut {left}");
        settle(&world, &mut [&mut phone, &mut laptop]);
        assert_eq!(named(&phone), both_kept(), "cut {left}");
        assert_eq!(named(&laptop), both_kept(), "cut {left}");
        if unreached {
            break;
        }
        left += 1;
    }
}

/// Names that the person can tell apart are not renamed, and neither is one
/// that is equal to a query of the account.
#[test]
fn only_an_equal_name_with_another_text_renames() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop.device.query("q1", "report", "theirs");
    laptop.device.query("q2", "report", "also theirs");
    laptop.sync(&world);
    phone.device.query("p1", "Report", "mine");
    phone.device.query("p2", "report", "also theirs");

    let preview = phone.preview(&world).expect("preview");

    assert!(preview.differences.is_empty(), "{:?}", preview.differences);
    assert_eq!(preview.kinds[0].counts.equal, 1);
    assert_eq!(preview.kinds[0].counts.added_to_account, 1);
}

/// Outside a first sync nothing changes.
#[test]
fn an_equal_name_after_the_first_sync_stays() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "report", "theirs");
    laptop.sync(&world);
    phone.sync(&world);
    phone.device.query("p1", "report", "mine");
    laptop.device.query("q2", "report", "more");

    settle(&world, &mut [&mut laptop, &mut phone]);

    let names: Vec<String> = named(&phone).into_iter().map(|(name, _)| name).collect();
    assert_eq!(names, ["report", "report", "report"]);
}
