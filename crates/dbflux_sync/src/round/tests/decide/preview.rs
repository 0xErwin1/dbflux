//! M2: the preview of a first sync.

use super::*;
use crate::plan::FirstSyncCounts;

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
            },
            Difference::Prefix {
                kept: Some("active users".into()),
                renamed: "latest orders".into(),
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
