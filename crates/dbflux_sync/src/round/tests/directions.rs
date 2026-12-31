//! S12: the two choices of each kind on this desktop, over real rounds. The
//! choices are about items that are not shared yet; one that is already on
//! both sides moves in both directions whatever they say.

use super::decide::{EVERY_TEXT, account_choice, every_live, live, synced};
use super::*;
use crate::body::{Body, FORMAT};
use crate::plan::FirstSyncCounts;
use crate::plan::tests::{query_content, snippet_content};
use dbflux_storage::KindDirections;

/// The choices of one kind: both on, only upload, only download, both off.
const UP: KindDirections = KindDirections {
    upload: true,
    download: false,
};
const DOWN: KindDirections = KindDirections {
    upload: false,
    download: true,
};
const NOWHERE: KindDirections = KindDirections {
    upload: false,
    download: false,
};

impl Peer {
    /// Sets the two choices of one kind, as the screen of Settings would.
    fn set_directions(&self, collection: SyncCollection, choices: KindDirections) {
        self.engine
            .set_directions(&self.device.tracking, collection, choices)
            .expect("the choices of this device");
    }

    /// The choices of each kind, as the screen shows them.
    fn directions(&self) -> Vec<(SyncCollection, KindDirections)> {
        self.engine
            .directions(&self.device.tracking)
            .expect("the choices of this device")
    }
}

/// The record id the account holds the snippet `id` under.
fn record_id_of(world: &World, peer: &Peer, id: &str) -> String {
    let records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    records
        .record_id(&mut replica, &mut session, &header("snippet", id, FORMAT))
        .expect("record id")
        .to_string()
}

/// The server does not give the envelope of one record, which keeps a
/// deletion under way until the server is honest again.
fn withhold(world: &World, id: String) {
    world.tamper_replies(move |request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        if let Some(records) = body["records"].as_array_mut() {
            records.retain(|record| {
                let held = record["record_id"].as_str().expect("record id");
                held != id
            });
        }
        Reply::json(body)
    });
}

#[test]
fn both_off_stops_the_kind_here_and_keeps_the_copies() {
    let (world, mut laptop, mut phone) = synced();
    let before = laptop.texts();
    let account = account_choice(&world, &phone);
    let stored = world.commit_bodies().len();

    laptop.set_directions(SNIPPET, NOWHERE);

    // The choice is of this desktop: nothing reaches the account.
    assert_eq!(world.commit_bodies().len(), stored);
    phone.device.snippet("s3", "n", "c", "from phone");
    phone.device.sql(
        "UPDATE snp_snippets SET body = 'edited there' WHERE id = 's1'",
        &[],
    );
    laptop.device.snippet("s9", "n", "z", "from laptop");
    laptop.device.query("q9", "n", "from laptop too");

    settle(&world, &mut [&mut laptop, &mut phone]);

    // The copies here stay as they were, and what is created here stays too.
    let mut texts = before;
    texts.push("from laptop".into());
    texts.push("from laptop too".into());
    texts.sort();
    assert_eq!(laptop.texts(), texts);
    // The account and the other desktop keep the kind without this one.
    assert_eq!(
        live(&world, &phone, SNIPPET, &["s1", "s2", "s3", "s9"]),
        ["s1", "s2", "s3"]
    );
    assert!(phone.texts().contains(&"edited there".to_string()));
    assert!(!phone.texts().contains(&"from laptop".to_string()));
    // The other kind was not turned off: queries still sync.
    assert!(phone.texts().contains(&"from laptop too".to_string()));
    assert_eq!(
        laptop.kinds(),
        [(QUERY, KindState::On), (SNIPPET, KindState::Off)]
    );
    assert_eq!(
        laptop.directions(),
        [(QUERY, KindDirections::default()), (SNIPPET, NOWHERE)]
    );
    // Nothing of the kind is pending here or held.
    assert_eq!(laptop.pending(), 0);
    let round = laptop.sync(&world);
    assert!(round.held.is_empty(), "{round:?}");
    // The account's choice was not written: it is no record of the account.
    assert_eq!(account_choice(&world, &phone), account);
}

#[test]
fn upload_off_keeps_what_is_created_here_and_shares_the_rest_both_ways() {
    let (world, mut laptop, mut phone) = synced();
    laptop.set_directions(QUERY, DOWN);
    laptop.device.query("q9", "n", "created here");
    phone.device.query("q8", "n", "created there");

    let round = laptop.sync(&world);
    assert!(
        round.held.contains(&Held {
            collection: QUERY,
            id: "q9".into(),
            name: Some("n".into()),
            why: HeldWhy::UploadOff,
        }),
        "{round:?}"
    );
    assert!(!round.left);

    // An item already on both sides moves both ways whatever the box says.
    laptop.device.set_sql("q1", "edited here");
    settle(&world, &mut [&mut laptop, &mut phone]);

    assert!(phone.texts().contains(&"edited here".to_string()));
    // What others created still arrives: the download is on.
    assert!(laptop.texts().contains(&"created there".to_string()));
    // What was created here stays here, pending until it is turned on.
    assert!(laptop.texts().contains(&"created here".to_string()));
    assert_eq!(live(&world, &phone, QUERY, &["q9"]), Vec::<String>::new());
    assert_eq!(laptop.pending(), 1);
    assert_eq!(laptop.unread(), Vec::<String>::new());
}

#[test]
fn download_off_adds_none_of_what_others_created_and_shares_the_rest() {
    let (world, mut laptop, mut phone) = synced();
    laptop.set_directions(QUERY, UP);
    phone.device.query("q8", "n", "created there");
    phone.device.set_sql("q2", "edited there");
    laptop.device.query("q9", "n", "created here");

    settle(&world, &mut [&mut laptop, &mut phone]);

    // What others created is not added, and is not asked for again.
    assert!(!laptop.texts().contains(&"created there".to_string()));
    assert_eq!(laptop.unread(), Vec::<String>::new());
    // An item already on both sides still arrives.
    assert!(laptop.texts().contains(&"edited there".to_string()));
    // What is created here still goes up.
    assert!(phone.texts().contains(&"created here".to_string()));
    assert_eq!(live(&world, &phone, QUERY, &["q8", "q9"]), ["q8", "q9"]);
}

#[test]
fn turning_download_on_bring_what_was_left_out_with_the_review_of_a_first_sync() {
    let (world, mut laptop, mut phone) = synced();
    let account = account_choice(&world, &phone);
    laptop.set_directions(SNIPPET, UP);
    phone.device.snippet("s3", "n", "c", "from phone");
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert!(!laptop.texts().contains(&"from phone".to_string()));

    laptop.set_directions(SNIPPET, KindDirections::default());

    // The kind now waits for the review: nothing comes down before it.
    let round = laptop.sync(&world);
    assert_eq!(round.waiting, [SNIPPET]);
    assert!(!laptop.texts().contains(&"from phone".to_string()));
    assert_eq!(
        laptop.kinds(),
        [(QUERY, KindState::On), (SNIPPET, KindState::Off)]
    );

    // The review names what was left out.
    let preview = laptop.preview(&world).expect("preview");
    let counted: Vec<_> = preview
        .kinds
        .iter()
        .map(|kind| (kind.collection, kind.counts))
        .collect();
    assert_eq!(
        counted,
        [(
            SNIPPET,
            FirstSyncCounts {
                added_here: 1,
                added_to_account: 0,
                equal: 2,
                conflicts: 0,
            }
        )]
    );
    assert_eq!(preview.differences, []);

    let backup = laptop.backup("before-the-review.db");
    assert_eq!(
        laptop.accept(&world, &preview, &backup).expect("accept"),
        [SNIPPET]
    );
    settle(&world, &mut [&mut laptop, &mut phone]);

    // What was left out arrived, and no other kind was turned off.
    assert!(laptop.texts().contains(&"from phone".to_string()));
    assert_eq!(laptop.texts(), phone.texts());
    assert_eq!(account_choice(&world, &phone), account);
    assert_eq!(
        laptop.kinds(),
        [(QUERY, KindState::On), (SNIPPET, KindState::On)]
    );
}

#[test]
fn turning_upload_on_sends_what_was_kept_here_through_the_review() {
    let (world, mut laptop, mut phone) = synced();
    let account = account_choice(&world, &phone);
    laptop.set_directions(SNIPPET, DOWN);
    laptop.device.snippet("s9", "n", "z", "kept here");

    let round = laptop.sync(&world);
    assert!(
        round.held.contains(&Held {
            collection: SNIPPET,
            id: "s9".into(),
            name: Some("n".into()),
            why: HeldWhy::UploadOff,
        }),
        "{round:?}"
    );
    assert_eq!(live(&world, &phone, SNIPPET, &["s9"]), Vec::<String>::new());

    laptop.set_directions(SNIPPET, KindDirections::default());

    // It waits for the review: nothing goes up before it.
    let round = laptop.sync(&world);
    assert_eq!(round.waiting, [SNIPPET]);
    assert_eq!(round.held, []);
    assert_eq!(live(&world, &phone, SNIPPET, &["s9"]), Vec::<String>::new());

    // The review names what would go up.
    let preview = laptop.preview(&world).expect("preview");
    let counted: Vec<_> = preview
        .kinds
        .iter()
        .map(|kind| (kind.collection, kind.counts))
        .collect();
    assert_eq!(
        counted,
        [(
            SNIPPET,
            FirstSyncCounts {
                added_here: 0,
                added_to_account: 1,
                equal: 2,
                conflicts: 0,
            }
        )]
    );

    let backup = laptop.backup("before-the-review.db");
    laptop.accept(&world, &preview, &backup).expect("accept");
    settle(&world, &mut [&mut laptop, &mut phone]);

    assert!(phone.texts().contains(&"kept here".to_string()));
    assert_eq!(laptop.texts(), phone.texts());
    assert_eq!(account_choice(&world, &phone), account);
}

#[test]
fn a_choice_made_before_the_first_sync_keeps_the_kind_from_moving() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    phone.device.query("q1", "n", "only there");
    phone.device.snippet("s1", "n", "a", "also there");
    phone.sync(&world);

    // Chosen before the first sync, so that nothing goes up or down before
    // it: the review says nothing of the kind comes down.
    let stored = world.commit_bodies().len();
    laptop.set_directions(QUERY, UP);
    assert_eq!(world.commit_bodies().len(), stored);
    let preview = laptop.preview(&world).expect("preview");
    let counted: Vec<_> = preview
        .kinds
        .iter()
        .map(|kind| (kind.collection, kind.counts))
        .collect();
    assert_eq!(
        counted,
        [
            (
                QUERY,
                FirstSyncCounts {
                    added_here: 0,
                    added_to_account: 0,
                    equal: 0,
                    conflicts: 0,
                }
            ),
            (
                SNIPPET,
                FirstSyncCounts {
                    added_here: 1,
                    added_to_account: 0,
                    equal: 0,
                    conflicts: 0,
                }
            ),
        ]
    );

    let backup = laptop.backup("before-the-first-sync.db");
    laptop.accept(&world, &preview, &backup).expect("accept");
    settle(&world, &mut [&mut laptop, &mut phone]);

    assert!(!laptop.texts().contains(&"only there".to_string()));
    assert!(laptop.texts().contains(&"also there".to_string()));
    // The record the accept wrote says both kinds on for the account: the
    // choice of this desktop is nowhere in it.
    assert_eq!(account_choice(&world, &phone), Some(((true, 0), (true, 0))));
}

/// Turning the boxes of a kind that is being deleted from the server must
/// not stop the kind here, which would cancel the deletion and leave the
/// rest of its records on the server for ever: the choices are saved, the
/// deletion finishes, and the kind is off here once it is done.
#[test]
fn the_boxes_of_a_kind_being_deleted_wait_until_the_deletion_is_done() {
    let (world, mut laptop, mut phone) = synced();
    // A record the server does not give keeps the deletion under way.
    write(
        &world,
        &phone,
        &[(
            "snippet",
            "s9",
            FORMAT,
            Some(bytes(&Body::Item(snippet_content("n", "c", "from phone")))),
        )],
    );
    withhold(&world, record_id_of(&world, &laptop, "s9"));
    laptop.sync(&world);
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    laptop.sync(&world);
    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 1 })
    );

    // The choices are saved without stopping the kind, so the deletion goes
    // on.
    laptop.set_directions(SNIPPET, NOWHERE);
    assert_eq!(laptop.directions()[1], (SNIPPET, NOWHERE));
    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 1 })
    );

    world.honest_again();
    settle(&world, &mut [&mut laptop, &mut phone]);

    // The deletion finished: nothing of the kind is left on the server, and
    // the kind is off here with the choices the person made.
    assert_eq!(every_live(&world, &phone, SNIPPET), Vec::<String>::new());
    assert_eq!(laptop.kinds()[1], (SNIPPET, KindState::Off));
    assert_eq!(laptop.directions()[1], (SNIPPET, NOWHERE));
}

/// A record of a kind whose download is off here, of an id this device never
/// shared, never arrives: it is not decoded, not told as unread and not asked
/// for again, whatever its format says.
#[test]
fn a_record_that_does_not_arrive_here_is_not_told_nor_asked_for_again() {
    let (world, mut laptop, phone) = synced();
    laptop.set_directions(QUERY, UP);
    write(
        &world,
        &phone,
        &[("saved_sql_query", "q9", FORMAT + 1, Some(b"{}".to_vec()))],
    );

    for number in 0..2 {
        let round = laptop.sync(&world);
        assert!(round.notices.is_empty(), "round {number}: {round:?}");
        assert_eq!(laptop.unread(), Vec::<String>::new(), "round {number}");
        assert_eq!(laptop.pending(), 0, "round {number}");
    }
    // What others created of the kind is not added here; the rest stays.
    assert_eq!(laptop.texts(), EVERY_TEXT);
}

/// A record that never arrived because the download of its kind is off is
/// still deleted from the server when the person asks for it: what the
/// account holds of the kind is held as unread before the choice takes its
/// place in the feed, so the deletion finds it and nothing is left. Until
/// then the record is not decoded, not told and not asked for again.
#[test]
fn off_and_delete_takes_what_never_arrived_here_too() {
    let (world, mut laptop, mut phone) = synced();
    laptop.set_directions(QUERY, UP);
    phone.device.query("q9", "n", "from phone");
    settle(&world, &mut [&mut laptop, &mut phone]);

    // The record of the query the phone created left no trace here.
    assert!(!laptop.texts().contains(&"from phone".to_string()));
    assert_eq!(laptop.unread(), Vec::<String>::new());
    assert_eq!(laptop.pending(), 0);

    laptop
        .set(&world, QUERY, Choice::OffAndDelete)
        .expect("off");
    settle(&world, &mut [&mut laptop, &mut phone]);

    // Nothing of the kind is left on the server, the record that never
    // arrived here included, and both devices keep their copies.
    assert_eq!(every_live(&world, &phone, QUERY), Vec::<String>::new());
    assert_eq!(
        laptop.kinds(),
        [(QUERY, KindState::Off), (SNIPPET, KindState::On)]
    );
    assert_eq!(
        phone.kinds(),
        [(QUERY, KindState::Off), (SNIPPET, KindState::On)]
    );
    assert!(laptop.texts().contains(&"query one".to_string()));
    assert!(phone.texts().contains(&"from phone".to_string()));
    assert_eq!(laptop.unread(), Vec::<String>::new());
    assert_eq!(laptop.pending(), 0);
}

/// A first sync of a kind whose download is off still brings the records of
/// the items that are here already, because they are on both sides: the
/// review shows the conflict that accepting then makes.
#[test]
fn the_review_shows_the_conflict_of_an_item_that_is_here_even_with_the_download_off() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    phone.device.snippet("s1", "n", "a", "from phone");
    phone.sync(&world);

    // The same id is here already, with other content.
    laptop.device.snippet("s1", "n", "b", "from laptop");
    laptop.set_directions(SNIPPET, UP);

    let preview = laptop.preview(&world).expect("preview");
    let snippet = preview
        .kinds
        .iter()
        .find(|kind| kind.collection == SNIPPET)
        .expect("the kind waits");
    assert_eq!(
        snippet.counts,
        FirstSyncCounts {
            added_here: 0,
            added_to_account: 0,
            equal: 0,
            conflicts: 1,
        }
    );
    assert_eq!(
        preview.differences,
        [Difference::Both {
            collection: SNIPPET,
            here: "n".into(),
            account: "n".into(),
            here_becomes: "n (laptop)".into(),
        }]
    );

    let backup = laptop.backup("before-the-review.db");
    let turned_on = laptop.accept(&world, &preview, &backup).expect("accept");
    assert!(turned_on.contains(&SNIPPET));
    settle(&world, &mut [&mut laptop, &mut phone]);

    // The review and the acceptance told the same story: the account's
    // snippet arrived and the local one was kept as the conflict copy.
    assert!(laptop.texts().contains(&"from phone".to_string()));
    assert!(laptop.texts().contains(&"from laptop".to_string()));
    assert_eq!(live(&world, &phone, SNIPPET, &["s1"]), ["s1"]);
}

/// A kind whose both boxes are off is not synced here: no review offers it,
// no round tells that it waits, and a review taken before the boxes were
/// turned off turns it on by nothing.
#[test]
fn a_kind_that_goes_nowhere_here_is_not_turned_on_by_the_review() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    phone.device.snippet("s1", "n", "a", "from phone");
    phone.sync(&world);
    laptop.device.snippet("s2", "m", "b", "local one");

    // The review taken while both boxes were still on.
    let stale = laptop.preview(&world).expect("preview");
    assert!(
        stale.kinds.iter().any(|kind| kind.collection == SNIPPET),
        "the review offers the kind while both boxes are on"
    );

    laptop.set_directions(SNIPPET, NOWHERE);
    let fresh = laptop.preview(&world).expect("preview");
    assert!(fresh.kinds.iter().all(|kind| kind.collection != SNIPPET));
    let round = laptop.sync(&world);
    assert!(!round.waiting.contains(&SNIPPET), "{round:?}");

    let backup = laptop.backup("before-the-review.db");
    let turned_on = laptop.accept(&world, &stale, &backup).expect("accept");
    assert!(
        turned_on.iter().all(|kind| *kind != SNIPPET),
        "{turned_on:?}"
    );

    settle(&world, &mut [&mut laptop, &mut phone]);
    // The kind stayed off here, the copy here stayed, and the account keeps
    // its record: it is this desktop that does not sync the kind.
    assert_eq!(laptop.kinds()[1], (SNIPPET, KindState::Off));
    assert_eq!(live(&world, &phone, SNIPPET, &["s1"]), ["s1"]);
    assert_eq!(live(&world, &phone, SNIPPET, &["s2"]), Vec::<String>::new());
    assert_eq!(laptop.texts(), ["local one"]);
    // The account's choice says nothing of the boxes: they are of this
    // desktop.
    assert_eq!(account_choice(&world, &phone), Some(((true, 0), (true, 0))));
}

/// An incoming item that arrives renamed goes back up whatever the upload
/// box says, because it is already on both sides: the review lists as staying
/// here only what never went up.
#[test]
fn what_arrives_renamed_goes_back_up_and_the_review_says_what_stays() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    phone.enable(&world);
    phone.device.snippet("s1", "n", "a", "from phone");
    phone.sync(&world);

    // A snippet here holds the prefix of the incoming one, which arrives
    // renamed; nothing of the local one ever went up.
    laptop.device.snippet("s2", "m", "a", "local one");
    laptop.set_directions(SNIPPET, DOWN);

    let preview = laptop.preview(&world).expect("preview");
    assert_eq!(
        preview.stays_here,
        [Held {
            collection: SNIPPET,
            id: "s2".into(),
            name: Some("m".into()),
            why: HeldWhy::UploadOff,
        }]
    );
    assert_eq!(
        preview.differences,
        [Difference::Prefix {
            kept: Some("m".into()),
            renamed: "n".into(),
            renamed_here: false,
            from: "a".into(),
            to: "a-2".into(),
        }]
    );

    let backup = laptop.backup("before-the-review.db");
    laptop.accept(&world, &preview, &backup).expect("accept");
    settle(&world, &mut [&mut laptop, &mut phone]);

    // The rename went back up, as the round sends it, and the local snippet
    // stayed here.
    assert_eq!(
        feed_body(&world, &phone, "snippet", "s1").as_deref(),
        Some(bytes(&Body::Item(snippet_content("n", "a-2", "from phone"))).as_slice())
    );
    assert_eq!(live(&world, &phone, SNIPPET, &["s2"]), Vec::<String>::new());
    assert!(laptop.texts().contains(&"local one".to_string()));
}

/// A tombstone of an item that is here does not make the review tell that
/// the item stays here: its id is on both sides, so accepting raises it
/// over the deletion and it goes back up whatever the upload box says,
/// which is what the review has to say.
#[test]
fn the_review_says_an_item_the_account_deleted_goes_back_up() {
    let (world, mut laptop, mut phone) = synced();
    // Both boxes off: the kind stops here, the copies stay, and the other
    // device deletes one of them meanwhile.
    laptop.set_directions(SNIPPET, NOWHERE);
    phone
        .device
        .sql("DELETE FROM snp_snippets WHERE id = 's1'", &[]);
    settle(&world, &mut [&mut laptop, &mut phone]);

    // Only the download is turned on: the kind waits for its review.
    laptop.set_directions(SNIPPET, DOWN);
    let preview = laptop.preview(&world).expect("preview");
    let counted: Vec<_> = preview
        .kinds
        .iter()
        .map(|kind| (kind.collection, kind.counts))
        .collect();
    assert_eq!(
        counted,
        [(
            SNIPPET,
            FirstSyncCounts {
                added_here: 0,
                added_to_account: 1,
                equal: 1,
                conflicts: 0,
            }
        )]
    );
    assert_eq!(preview.stays_here, []);

    let backup = laptop.backup("before-the-review.db");
    assert_eq!(
        laptop.accept(&world, &preview, &backup).expect("accept"),
        [SNIPPET]
    );
    settle(&world, &mut [&mut laptop, &mut phone]);

    // The accepted round did what the review said: the item went back up
    // over the deletion, and both devices hold it again.
    assert_eq!(live(&world, &phone, SNIPPET, &["s1"]), ["s1"]);
    assert!(laptop.texts().contains(&"snippet one".to_string()));
    assert!(phone.texts().contains(&"snippet one".to_string()));
    assert_eq!(laptop.pending(), 0);
}

/// A tombstone of an item whose retained copy cannot be sent does not make
/// the review count it as an upload: the id is on both sides, so accepting
/// raises it over the deletion and sends it back up, but only what can be
/// sent goes — the review says that this one stays here and why, as the
/// round then holds it.
#[test]
fn the_review_says_an_unsendable_item_a_tombstone_reached_stays_here() {
    let (world, mut laptop, mut phone) = synced();
    // The kind stops here, the copy is made too large to send, and the
    // other device deletes the record of the account meanwhile.
    laptop.set_directions(QUERY, NOWHERE);
    laptop.device.set_sql("q1", &"x".repeat(1_100_000));
    phone.device.delete_query("q1");
    settle(&world, &mut [&mut laptop, &mut phone]);

    // Only the download is turned on: the kind waits for its review.
    laptop.set_directions(QUERY, DOWN);
    let preview = laptop.preview(&world).expect("preview");
    let counted: Vec<_> = preview
        .kinds
        .iter()
        .map(|kind| (kind.collection, kind.counts))
        .collect();
    assert_eq!(
        counted,
        [(
            QUERY,
            FirstSyncCounts {
                added_here: 0,
                added_to_account: 0,
                equal: 1,
                conflicts: 0,
            }
        )]
    );
    assert_eq!(
        preview.stays_here,
        [Held {
            collection: QUERY,
            id: "q1".into(),
            name: Some("n".into()),
            why: HeldWhy::TooLarge,
        }]
    );
    // What stays here is no conflict of names either: it is not going up.
    assert_eq!(preview.differences, []);

    let backup = laptop.backup("before-the-review.db");
    assert_eq!(
        laptop.accept(&world, &preview, &backup).expect("accept"),
        [QUERY]
    );
    let round = laptop.sync(&world);
    assert!(
        round.held.contains(&Held {
            collection: QUERY,
            id: "q1".into(),
            name: Some("n".into()),
            why: HeldWhy::TooLarge,
        }),
        "{round:?}"
    );

    // The accepted round did what the review said: the copy stayed here,
    // too large to go back up, and the account keeps the deletion.
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(every_live(&world, &phone, QUERY), ["q2"].map(String::from));
    assert_eq!(
        laptop.items().get(&(QUERY, "q1".to_string())),
        Some(&query_content("n", &"x".repeat(1_100_000)))
    );
}

/// The same flow with the boxes at their default, run before every change of
/// the format, pins today's bytes: `diverged` to a quiet account, and the
/// bodies of both kinds as this build writes them. The count of requests is
/// compared with the build before the choices existed, which this test also
/// serves: it prints the count of the whole flow.
#[test]
fn the_default_boxes_leave_today_two_kinds_as_they_are() {
    let (world, mut laptop, mut phone) = diverged();

    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_converged(&world, &mut laptop, &mut phone, "default boxes");
    println!("the flow took {} requests", world.requests());
    // The bytes of today's two kinds, as this build has always written them:
    // literal, so that a change of the encoder cannot pass for the same.
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "q1").as_deref(),
        Some(
            b"{\"name\":\"report\",\"sql\":\"theirs\",\"is_favorite\":false,\"created_at\":\"2026-01-01T00:00:00Z\"}"
                .as_slice(),
        )
    );
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "copy-laptop-1").as_deref(),
        Some(
            b"{\"name\":\"report (laptop)\",\"sql\":\"mine\",\"is_favorite\":false,\"created_at\":\"2026-01-01T00:00:00Z\"}"
                .as_slice(),
        )
    );
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "q3").as_deref(),
        Some(
            b"{\"name\":\"kept\",\"sql\":\"edited\",\"is_favorite\":false,\"created_at\":\"2026-01-01T00:00:00Z\"}"
                .as_slice(),
        )
    );
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "q4").as_deref(),
        Some(
            b"{\"name\":\"new on laptop\",\"sql\":\"from laptop\",\"is_favorite\":false,\"created_at\":\"2026-01-01T00:00:00Z\"}"
                .as_slice(),
        )
    );
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "q5").as_deref(),
        Some(
            b"{\"name\":\"new on phone\",\"sql\":\"from phone\",\"is_favorite\":false,\"created_at\":\"2026-01-01T00:00:00Z\"}"
                .as_slice(),
        )
    );
    assert_eq!(
        feed_body(&world, &phone, "snippet", "s1").as_deref(),
        Some(
            b"{\"name\":\"laptop\",\"prefix\":\"sel\",\"language\":\"sql\",\"body\":\"laptop snippet\"}"
                .as_slice(),
        )
    );
    assert_eq!(
        feed_body(&world, &phone, "snippet", "s2").as_deref(),
        Some(
            b"{\"name\":\"phone\",\"prefix\":\"sel-2\",\"language\":\"sql\",\"body\":\"phone snippet\"}"
                .as_slice(),
        )
    );
}
