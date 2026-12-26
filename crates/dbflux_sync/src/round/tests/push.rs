//! H2 and H5: what goes up, and what is saved around it.

use std::collections::BTreeMap;

use dbflux_storage::{SentChange, error::StorageError};
use dbflux_sync_client::records::Pending;
use dbflux_sync_protocol::{Hash, Head, SpaceId};

use super::exchange::edit;
use super::*;
use crate::round::saved::{SavedChoice, SavedCommit};

fn commits(request_path: &str, method: &str) -> bool {
    method == "POST" && request_path.ends_with("/commits")
}

/// Loses the answer to the next commit, stored or not.
fn lose_the_commit(world: &World, peer: &mut Peer, stored: bool) {
    // The request that carries the commit is found by trying each.
    for left in 0..40 {
        world.cut_after(left, stored);
        let ran = peer.run(world);
        let _unreached = world.cut_pending();
        if peer.open_commits() > 0 {
            return;
        }
        assert!(ran.is_err(), "no commit was saved");
    }
    panic!("no commit was saved");
}

#[test]
fn a_lost_answer_of_a_stored_commit_is_settled_and_not_sent_twice() {
    let (world, mut laptop) = one();
    laptop.device.query("q1", "n", "one");
    lose_the_commit(&world, &mut laptop, true);
    assert_eq!((laptop.pending(), laptop.open_commits()), (1, 1));

    let round = laptop.sync(&world);

    assert!(!round.left);
    assert_eq!((laptop.pending(), laptop.open_commits()), (0, 0));
    assert_eq!(
        in_feed(&world, &laptop, "saved_sql_query", "q1").map(|(version, _)| version),
        Some(1)
    );
}

#[test]
fn a_commit_that_never_arrived_is_built_again_and_the_old_one_dropped() {
    let (world, mut laptop) = one();
    laptop.device.query("q1", "n", "one");
    lose_the_commit(&world, &mut laptop, false);
    assert_eq!(in_feed(&world, &laptop, "saved_sql_query", "q1"), None);

    let round = laptop.sync(&world);

    assert!(!round.left);
    assert_eq!((laptop.pending(), laptop.open_commits()), (0, 0));
    assert_eq!(
        in_feed(&world, &laptop, "saved_sql_query", "q1").map(|(version, _)| version),
        Some(1)
    );
}

#[test]
fn a_change_edited_while_its_commit_is_on_its_way_stays_pending() {
    let (world, mut laptop) = one();
    laptop.device.query("q1", "n", "sent");
    let database = laptop.device.runtime.dbflux_db_path().to_path_buf();
    let mut done = false;
    world.tamper_replies(move |request, reply| {
        if commits(&request.path, &request.method) && !std::mem::replace(&mut done, true) {
            edit(&database, "q1", "edited meanwhile");
        }
        reply
    });

    let round = laptop.sync(&world);

    assert!(round.left);
    assert_eq!((laptop.pending(), laptop.open_commits()), (1, 0));
    assert_eq!(
        laptop.device.snapshot().pending[0].synced_version,
        1,
        "the next one goes up over what was stored"
    );
    assert!(!laptop.sync(&world).left);
}

#[test]
fn a_saved_commit_that_cannot_be_read_is_dropped_and_the_round_ends_well() {
    let (world, mut laptop) = one();
    laptop.device.query("q1", "n", "one");
    laptop.sync(&world);
    for text in ["junk", r#"{"pending":null,"preferences":null}"#] {
        laptop.device.tracking.save_sent(text, &[]).expect("save");
    }

    let round = laptop.sync(&world);

    assert!(!round.left);
    assert_eq!(laptop.open_commits(), 0);
}

#[test]
fn a_saved_commit_is_read_strictly() {
    let pending = serde_json::json!({
        "space_id": SpaceId::new(uuid::Uuid::nil()),
        "seq": 1,
        "hash": Hash::ZERO,
        "records": [],
    });
    let ok = format!(r#"{{"pending":{pending},"preferences":null}}"#);

    assert!(serde_json::from_str::<SavedCommit>(&ok).is_ok(), "{ok}");
    for text in [
        format!(r#"{{"pending":{pending}}}"#),
        format!(r#"{{"pending":{pending},"preferences":null,"more":1}}"#),
    ] {
        assert!(
            serde_json::from_str::<SavedCommit>(&text).is_err(),
            "{text}"
        );
    }
}

/// A commit that carries the choice of kinds, saved and sent as turning a kind
/// off does, with its answer not read.
fn send_choice(world: &World, peer: &mut Peer, body: Vec<u8>) {
    let mut records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    let decoded = Body::decode(PREFERENCES, FORMAT, &body).expect("choice");
    let base = in_feed(world, peer, PREFERENCES, PREFERENCES_ID).map_or(0, |(version, _)| version);
    let change = Change {
        header: header(PREFERENCES, PREFERENCES_ID, FORMAT),
        body: Some(Zeroizing::new(body.clone())),
        base,
    };
    let commit = records
        .prepare(&mut replica, &mut session, &[change])
        .expect("prepare")
        .commit
        .expect("commit");
    let pending: Pending = commit.pending().clone();
    let saved = SavedCommit {
        pending,
        preferences: Some(SavedChoice {
            version: i64::try_from(base).expect("version") + 1,
            digest: decoded.digest().expect("digest"),
            body: String::from_utf8(body).expect("text"),
        }),
    };
    let text = serde_json::to_string(&saved).expect("encode");
    let none: &[SentChange] = &[];
    peer.device.tracking.save_sent(&text, none).expect("save");
    records
        .send(commit, &mut replica, &mut session)
        .expect("send");
}

#[test]
fn a_stored_commit_that_carried_the_choice_saves_it_before_it_is_followed() {
    let (world, mut laptop) = one();
    laptop.sync(&world);
    // A newer counter followed as another device's would turn the kind off.
    send_choice(&world, &mut laptop, choice((true, 0), (false, 1)));

    let round = laptop.sync(&world);

    assert_eq!(laptop.open_commits(), 0);
    assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);
    let saved = laptop.device.tracking.preferences().expect("read");
    assert_eq!(saved.expect("saved").version, 1);
    assert!(round.waiting.is_empty());
}

#[test]
fn what_is_tracked_for_another_space_is_never_sent_to_this_one() {
    let (world, mut peers) = devices(&["laptop"]);
    let laptop = &mut peers[0];
    for kind in SyncCollection::ALL {
        laptop
            .device
            .tracking
            .enable("another space", kind, 0)
            .expect("enable");
    }
    laptop.device.query("q1", "n", "of another account");
    let before = head(&world, laptop);

    let stopped = laptop.run(&world).expect_err("another space");

    assert!(matches!(
        stopped.error,
        RoundError::Storage(StorageError::TrackingSpaceMismatch { .. })
    ));
    assert_eq!(head(&world, laptop), before);
}

#[test]
fn what_the_feed_has_goes_up_before_what_is_new_to_it() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.snippet("s1", "first", "sel", "theirs");
    laptop.sync(&world);
    // The phone's own snippet has the prefix, so the one that arrives is renamed.
    phone.device.snippet("s2", "second", "sel", "mine");

    phone.sync(&world);

    let renamed = in_feed(&world, &phone, "snippet", "s1").expect("renamed");
    let local = in_feed(&world, &phone, "snippet", "s2").expect("local");
    assert_eq!(renamed.0, 2);
    assert!(renamed.1 < local.1, "{renamed:?} {local:?}");
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.items(), phone.items());
}

/// Answers that many commits as if the feed had moved, without storing them.
fn moved_instead(world: &World, mut left: usize) {
    world.answer_instead(move |request| {
        if !commits(&request.path, &request.method) || left == 0 {
            return None;
        }
        left -= 1;
        Some(Reply::new(
            409,
            serde_json::json!({
                "error": "head_moved",
                "head": Head { seq: 1, hash: Hash::ZERO },
            })
            .to_string(),
        ))
    });
}

#[test]
fn a_feed_that_moved_is_read_again_and_the_change_built_again() {
    let (world, mut laptop) = one();
    laptop.device.query("q1", "n", "one");
    moved_instead(&world, 1);

    let round = laptop.sync(&world);

    // The first commit stays saved until the next one takes its place.
    assert!(!round.left);
    assert_eq!((laptop.pending(), laptop.open_commits()), (0, 0));
}

#[test]
fn a_server_that_always_says_the_feed_moved_does_not_keep_a_round_running() {
    let (world, mut laptop) = one();
    laptop.device.query("q1", "n", "one");
    moved_instead(&world, usize::MAX);
    let before = world.requests();

    let round = laptop.sync(&world);

    assert!(round.left);
    assert_eq!(laptop.pending(), 1);
    assert!(
        world.requests() - before < 100,
        "{}",
        world.requests() - before
    );
}

#[test]
fn saved_commits_that_nothing_resolves_do_not_pile_up() {
    let (world, mut laptop) = one();
    laptop.sync(&world);
    world.limit_commits(Some(0));
    laptop.device.query("q1", "n", "one");

    for _ in 0..12 {
        let round = laptop.sync(&world);
        assert!(round.space_full && round.left);
    }

    assert!(laptop.open_commits() <= 8, "{}", laptop.open_commits());
    world.limit_commits(None);
    assert!(!laptop.sync(&world).left);
    assert_eq!((laptop.pending(), laptop.open_commits()), (0, 0));
}

#[test]
fn an_item_made_and_deleted_before_it_went_up_is_dropped() {
    let (world, mut laptop) = one();
    laptop.sync(&world);
    laptop.device.query("q1", "n", "one");
    laptop.device.delete_query("q1");
    let before = head(&world, &laptop);

    let round = laptop.sync(&world);

    assert!(!round.left);
    assert_eq!(laptop.pending(), 0);
    assert_eq!(head(&world, &laptop), before);
}

#[test]
fn a_deletion_of_a_new_item_waits_while_a_commit_is_open() {
    let (world, mut laptop) = one();
    laptop.device.query("q1", "n", "one");
    lose_the_commit(&world, &mut laptop, false);
    laptop.device.delete_query("q1");
    let pending = laptop.device.snapshot().pending;
    assert_eq!((pending.len(), pending[0].synced_version), (1, 0));

    let round = laptop.sync(&world);

    // The commit that made it may still be stored.
    assert!(round.left);
    assert_eq!((laptop.pending(), laptop.open_commits()), (1, 1));
    // Once something takes its place, the deletion is known to be of nothing.
    laptop.device.query("q2", "n", "two");
    laptop.sync(&world);
    let round = laptop.sync(&world);
    assert!(!round.left);
    assert_eq!((laptop.pending(), laptop.open_commits()), (0, 0));
}

/// L20: a rename would end the life of the changes of an open commit.
#[test]
fn a_rename_waits_until_the_open_commit_is_resolved() {
    let (world, mut laptop, mut phone) = two();
    phone.device.query("theirs", "n", "same");
    phone.sync(&world);
    laptop.device.query("mine", "n", "draft");
    // The server keeps the other item back while the commit is built.
    world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        Reply::json(serde_json::json!({ "records": [] }))
    });
    lose_the_commit(&world, &mut laptop, false);
    world.honest_again();
    // Now what is here is what the account holds under another id.
    laptop.device.set_sql("mine", "same");

    settle(&world, &mut [&mut laptop, &mut phone]);

    assert_eq!(laptop.open_commits(), 0);
    assert_eq!(laptop.items(), phone.items());
    assert_eq!(laptop.texts(), ["same", "same"]);
}

pub(super) fn versions(world: &World, peer: &Peer, ids: &[&str]) -> BTreeMap<String, u64> {
    ids.iter()
        .filter_map(|id| {
            let (version, _) = in_feed(world, peer, "saved_sql_query", id)?;
            Some(((*id).to_string(), version))
        })
        .collect()
}
