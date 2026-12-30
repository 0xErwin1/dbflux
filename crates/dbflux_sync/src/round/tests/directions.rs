//! S12: the two choices of each kind on this desktop, over real rounds. The
//! choices are about items that are not shared yet; one that is already on
//! both sides moves in both directions whatever they say.

use super::decide::{account_choice, live, synced};
use super::*;
use crate::body::Body;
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
    // The bytes of today's two kinds, as this build has always written them.
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "q1").as_deref(),
        Some(bytes(&Body::Item(query_content("report", "theirs"))).as_slice())
    );
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "copy-laptop-1").as_deref(),
        Some(bytes(&Body::Item(query_content("report (laptop)", "mine"))).as_slice())
    );
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "q3").as_deref(),
        Some(bytes(&Body::Item(query_content("kept", "edited"))).as_slice())
    );
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "q4").as_deref(),
        Some(bytes(&Body::Item(query_content("new on laptop", "from laptop"))).as_slice())
    );
    assert_eq!(
        feed_body(&world, &phone, "saved_sql_query", "q5").as_deref(),
        Some(bytes(&Body::Item(query_content("new on phone", "from phone"))).as_slice())
    );
    assert_eq!(
        feed_body(&world, &phone, "snippet", "s1").as_deref(),
        Some(
            bytes(&Body::Item(snippet_content(
                "laptop",
                "sel",
                "laptop snippet"
            )))
            .as_slice()
        )
    );
    assert_eq!(
        feed_body(&world, &phone, "snippet", "s2").as_deref(),
        Some(
            bytes(&Body::Item(snippet_content(
                "phone",
                "sel-2",
                "phone snippet"
            )))
            .as_slice()
        )
    );
}
