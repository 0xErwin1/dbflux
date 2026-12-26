//! M5: turning a kind off with deletion.

use super::super::cuts::{fail_writes_after, heal};
use super::*;
use crate::plan::Notice;
use crate::plan::tests::snippet_content;

const SNIPPETS: [&str; 2] = ["s1", "s2"];

/// Rounds until the laptop has nothing left to delete.
fn finish(world: &World, laptop: &mut Peer) {
    for _ in 0..4 {
        laptop.sync(world);
        if !matches!(laptop.kinds()[1].1, KindState::Deleting { .. }) {
            return;
        }
    }
    panic!("still deleting: {:?}", laptop.kinds());
}

#[test]
fn off_with_deletion_empties_the_account_of_the_kind_and_keeps_every_copy() {
    let (world, mut laptop, mut phone) = synced();
    laptop.device.sql(
        "UPDATE snp_snippets SET body = 'edited here' WHERE id = 's1'",
        &[],
    );
    laptop
        .device
        .sql("DELETE FROM snp_snippets WHERE id = 's2'", &[]);

    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");

    assert_eq!(
        account_choice(&world, &phone),
        Some(((true, 0), (false, 1)))
    );
    // The choice goes up first; the records wait for the rounds.
    assert_eq!(live(&world, &phone, SNIPPET, &SNIPPETS), SNIPPETS);
    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 2 })
    );

    finish(&world, &mut laptop);

    assert_eq!(
        live(&world, &phone, SNIPPET, &SNIPPETS),
        Vec::<String>::new()
    );
    assert_eq!(laptop.enabled(), [(QUERY, true)]);
    assert_eq!(laptop.texts(), ["edited here", "query one", "query two"]);
    phone.sync(&world);
    assert_eq!(phone.enabled(), [(QUERY, true)]);
    assert_eq!(phone.texts(), EVERY_TEXT);
}

#[test]
fn a_device_that_does_not_sync_the_kind_cannot_delete_it() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    phone.enable_kind(&world, QUERY, 0);
    laptop.device.snippet("s1", "n", "a", "snippet one");
    laptop.sync(&world);
    let before = head(&world, &laptop);

    let error = phone
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect_err("not here");

    assert!(
        matches!(error, ChoiceError::NotSyncedHere(SNIPPET)),
        "{error:?}"
    );
    assert_eq!(head(&world, &laptop), before);
}

#[test]
fn what_another_device_wrote_and_this_one_never_read_is_deleted_too() {
    let (world, mut laptop, mut phone) = synced();
    phone.device.snippet("s3", "n", "c", "snippet three");
    phone.sync(&world);
    write(
        &world,
        &phone,
        &[("snippet", "s4", FORMAT + 1, Some(b"{}".to_vec()))],
    );

    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    finish(&world, &mut laptop);

    let ids = ["s1", "s2", "s3", "s4"];
    assert_eq!(live(&world, &phone, SNIPPET, &ids), Vec::<String>::new());
    assert!(laptop.texts().contains(&"snippet three".to_string()));
}

/// An item at version 0 whose commit is open: the commit is taken late, or
/// never.
#[test]
fn an_item_whose_commit_is_still_open_does_not_stay_in_the_account() {
    for late in [false, true] {
        let (world, mut laptop, phone) = synced();
        laptop.device.snippet("s3", "n", "c", "snippet three");
        lose_commit(&world, &mut laptop);
        let lost = world.commit_bodies().pop().expect("commit");

        if late {
            assert!(world.store_late(&lost));
        }
        laptop
            .set(&world, SNIPPET, Choice::OffAndDelete)
            .expect("off");
        assert!(!world.store_late(&lost), "late {late}");
        finish(&world, &mut laptop);

        let ids = ["s1", "s2", "s3"];
        assert_eq!(
            live(&world, &phone, SNIPPET, &ids),
            Vec::<String>::new(),
            "late {late}"
        );
        assert_eq!(laptop.open_commits(), 0);
        assert!(laptop.texts().contains(&"snippet three".to_string()));
    }
}

#[test]
fn every_kind_deleted_leaves_no_state_and_every_copy() {
    let (world, mut laptop, phone) = synced();
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    laptop
        .set(&world, QUERY, Choice::OffAndDelete)
        .expect("off");
    for _ in 0..3 {
        laptop.sync(&world);
    }

    assert_eq!(laptop.enabled(), []);
    assert_eq!(laptop.texts(), EVERY_TEXT);
    assert_eq!(
        live(&world, &phone, SNIPPET, &SNIPPETS),
        Vec::<String>::new()
    );
    assert_eq!(
        live(&world, &phone, QUERY, &["q1", "q2"]),
        Vec::<String>::new()
    );
}

#[test]
fn what_it_applies_before_a_deletion_is_told() {
    let (world, mut laptop, mut phone) = synced();
    phone.device.set_sql("q1", "theirs");
    phone.sync(&world);
    laptop.device.set_sql("q1", "mine");
    let mut replica = laptop.machine.replica(&world);
    let mut session = laptop.machine.session(&world);

    let round = laptop
        .engine
        .set_kind(
            &mut replica,
            &mut session,
            &laptop.device.tracking,
            SNIPPET,
            Choice::OffAndDelete,
        )
        .expect("off");

    assert!(
        matches!(round.notices[..], [Notice::Conflict { .. }]),
        "{:?}",
        round.notices
    );
    assert!(round.changed.contains(&QUERY));
}

#[test]
fn a_kind_whose_first_sync_is_not_finished_is_read_whole_before_it_is_deleted() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop.device.snippet("s1", "n", "a", "snippet one");
    laptop.sync(&world);
    phone.enable(&world);
    phone.device.snippet("s2", "n", "b", "snippet two");

    phone
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    finish(&world, &mut phone);

    assert_eq!(
        live(&world, &laptop, SNIPPET, &SNIPPETS),
        Vec::<String>::new()
    );
    assert_eq!(phone.texts(), ["snippet one", "snippet two"]);
}

#[test]
fn a_change_of_the_other_kind_does_not_end_a_deletion() {
    for own in [false, true] {
        let (world, mut laptop, mut phone) = synced();
        laptop
            .set(&world, SNIPPET, Choice::OffAndDelete)
            .expect("off");
        if own {
            laptop.set(&world, QUERY, Choice::Off).expect("own");
        } else {
            phone.set(&world, QUERY, Choice::Off).expect("phone");
        }

        finish(&world, &mut laptop);

        assert_eq!(
            live(&world, &phone, SNIPPET, &SNIPPETS),
            Vec::<String>::new(),
            "own {own}"
        );
        assert_eq!(laptop.enabled(), [], "own {own}");
    }
}

fn record_ids(world: &World, peer: &Peer, kind: SyncCollection, ids: &[&str]) -> Vec<String> {
    let records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    ids.iter()
        .map(|id| {
            records
                .record_id(&mut replica, &mut session, &header(kind.name(), id, FORMAT))
                .expect("record id")
                .to_string()
        })
        .collect()
}

/// The server does not give the records it is asked to delete.
#[test]
fn a_record_that_cannot_be_read_is_not_deleted_and_is_told() {
    let (world, mut laptop, phone) = synced();
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    // Nothing of a kind being deleted goes up or arrives.
    laptop.device.snippet("s3", "n", "c", "new here");
    let body = bytes(&Body::Item(snippet_content("n", "d", "new there")));
    write(&world, &phone, &[("snippet", "s9", FORMAT, Some(body))]);
    let items = laptop.items();
    let commits = world.commit_bodies().len();
    let withheld = record_ids(&world, &laptop, SNIPPET, &SNIPPETS);
    world.tamper_replies(move |request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        if let Some(records) = body["records"].as_array_mut() {
            records.retain(|record| {
                let id = record["record_id"].as_str().expect("record id");
                !withheld.iter().any(|held| held == id)
            });
        }
        Reply::json(body)
    });

    let round = laptop.sync(&world);

    let held: Vec<_> = round
        .held
        .iter()
        .map(|held| (held.collection, held.id.as_str(), held.why))
        .collect();
    assert_eq!(
        held,
        [
            (SNIPPET, "s1", HeldWhy::Unread),
            (SNIPPET, "s2", HeldWhy::Unread)
        ]
    );
    assert!(round.left);
    assert_eq!(world.commit_bodies().len(), commits);
    assert_eq!(laptop.items(), items);
    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 2 })
    );
    world.honest_again();
    finish(&world, &mut laptop);
    // What arrived is not known here, so it is left.
    assert_eq!(every_live(&world, &phone, SNIPPET), ["s9"]);
    assert!(!laptop.texts().contains(&"new there".to_string()));
}

/// Cuts a request of the deletion, from the call that asks for it to the last
/// round. `true` once there is no request left to cut.
fn delete_under_a_cut(left: usize, done: bool) -> bool {
    let (world, mut laptop, mut phone) = synced();
    let context = format!("cut {left}, done {done}");
    world.cut_after(left, done);

    let asked = laptop.set(&world, SNIPPET, Choice::OffAndDelete);
    let ran = laptop.run(&world);

    let unreached = world.cut_pending();
    assert!(
        unreached || asked.is_err() || ran.is_err() || done,
        "{context}"
    );
    if asked.is_err() {
        laptop.restart(&world);
        laptop
            .set(&world, SNIPPET, Choice::OffAndDelete)
            .unwrap_or_else(|error| {
                // The first one finished the whole deletion meanwhile.
                assert!(
                    matches!(error, ChoiceError::NotSyncedHere(SNIPPET)),
                    "{context}: {error:?}"
                );
            });
    }
    laptop.restart(&world);
    finish(&world, &mut laptop);
    phone.sync(&world);

    assert_eq!(
        live(&world, &phone, SNIPPET, &SNIPPETS),
        Vec::<String>::new(),
        "{context}"
    );
    assert_eq!(laptop.enabled(), [(QUERY, true)], "{context}");
    assert_eq!(phone.enabled(), [(QUERY, true)], "{context}");
    assert_eq!(laptop.open_commits(), 0, "{context}");
    assert_eq!(laptop.texts(), EVERY_TEXT, "{context}");
    assert_eq!(phone.texts(), EVERY_TEXT, "{context}");

    unreached
}

fn every_cut_of_delete(done: bool) {
    let mut left = 0;
    while !delete_under_a_cut(left, done) {
        left += 1;
    }
    assert!(left > 8, "only {left} requests");
}

#[test]
fn a_deletion_goes_on_after_any_request_was_lost() {
    every_cut_of_delete(false);
}

#[test]
fn a_deletion_goes_on_after_any_answer_was_lost() {
    every_cut_of_delete(true);
}

#[test]
fn a_deletion_goes_on_after_an_error_at_any_write() {
    let mut left = 0;
    loop {
        let (world, mut laptop, mut phone) = synced();
        let context = format!("write {left}");
        fail_writes_after(&laptop, left);

        let asked = laptop.set(&world, SNIPPET, Choice::OffAndDelete);
        let ran = laptop.run(&world);

        heal(&laptop);
        let reached = asked.is_err() || ran.is_err();
        if asked.is_err() {
            laptop
                .set(&world, SNIPPET, Choice::OffAndDelete)
                .expect("again");
        }
        finish(&world, &mut laptop);
        phone.sync(&world);
        assert_eq!(
            live(&world, &phone, SNIPPET, &SNIPPETS),
            Vec::<String>::new(),
            "{context}"
        );
        assert_eq!(laptop.enabled(), [(QUERY, true)], "{context}");
        assert_eq!(laptop.texts(), EVERY_TEXT, "{context}");
        assert_eq!(phone.texts(), EVERY_TEXT, "{context}");
        if !reached {
            break;
        }
        left += 1;
    }
    assert!(left > 6, "only {left} writes");
}

/// Snippets enough for more than one commit of tombstones.
fn many() -> (World, Peer, Peer, Vec<String>) {
    let (world, mut laptop, mut phone) = two();
    for at in 0..300 {
        laptop
            .device
            .snippet(&format!("s{at}"), "n", &format!("p{at}"), "body");
    }
    settle(&world, &mut [&mut laptop, &mut phone]);
    let ids = (0..300).map(|at| format!("s{at}")).collect();

    (world, laptop, phone, ids)
}

#[test]
fn another_device_turning_the_kind_on_again_ends_the_deletion() {
    let (world, mut laptop, mut phone, ids) = many();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    let mut done = false;

    // Before the second commit of tombstones.
    run_meanwhile(
        &world,
        &mut laptop,
        nth(2, |request| {
            request.method == "POST" && request.path.ends_with("/commits")
        }),
        || {
            done = true;
            phone.set(&world, SNIPPET, Choice::On).expect("on");
        },
    )
    .expect("round");

    assert!(done);
    assert_eq!(laptop.enabled(), [(QUERY, true)]);
    let left = live(&world, &phone, SNIPPET, &ids).len();
    assert_eq!(left, 44);
    assert_eq!(laptop.sync(&world).waiting, [SNIPPET]);
    assert_eq!(live(&world, &phone, SNIPPET, &ids).len(), left);
    assert_eq!(laptop.texts().len(), 300);
}

#[test]
fn many_records_are_deleted_over_several_commits() {
    let (world, mut laptop, mut phone, ids) = many();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    let mut read_meanwhile = false;

    // The phone reads while only a part is deleted.
    run_meanwhile(
        &world,
        &mut laptop,
        nth(2, |request| {
            request.method == "POST" && request.path.ends_with("/commits")
        }),
        || {
            read_meanwhile = true;
            phone.sync(&world);
        },
    )
    .expect("round");
    assert!(read_meanwhile);
    finish(&world, &mut laptop);

    assert_eq!(live(&world, &phone, SNIPPET, &ids), Vec::<String>::new());
    phone.sync(&world);
    assert_eq!(phone.items().len(), 300);
}

#[test]
fn a_full_space_takes_the_tombstones() {
    let (world, mut laptop, phone) = synced();
    for at in 0..6 {
        laptop.device.set_sql("q1", &format!("edit {at}"));
        laptop.sync(&world);
    }
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    laptop.device.query("q3", "n", "refused");
    let stored = world.commit_bodies().len();
    // Over the reserve too, so the tombstones are refused.
    world.limit_commits(Some(0));
    let round = laptop.sync(&world);
    assert!(round.space_full && round.left);
    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 2 })
    );
    world.limit_commits(Some(stored));

    finish(&world, &mut laptop);

    assert!(laptop.sync(&world).space_full);
    assert_eq!(
        live(&world, &phone, SNIPPET, &SNIPPETS),
        Vec::<String>::new()
    );
}

#[test]
fn a_record_sealed_again_meanwhile_is_still_deleted() {
    let (world, mut laptop, phone) = synced();
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    super::super::exchange::rotate_keys(&world, &phone);

    finish(&world, &mut laptop);

    assert_eq!(
        live(&world, &phone, SNIPPET, &SNIPPETS),
        Vec::<String>::new()
    );
}

#[test]
fn a_device_that_turned_the_kind_on_again_keeps_it_and_takes_no_deletion() {
    let (world, mut laptop, mut phone) = synced();
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    finish(&world, &mut laptop);
    // The phone was away for all of it.
    laptop.set(&world, SNIPPET, Choice::On).expect("on");

    assert_eq!(phone.sync(&world).waiting, [SNIPPET]);
    assert_eq!(phone.texts(), EVERY_TEXT);
    let preview = phone.preview(&world).expect("preview");
    phone
        .accept(&world, &preview, &phone.backup("phone.db"))
        .expect("accept");
    settle(&world, &mut [&mut laptop, &mut phone]);

    assert_eq!(phone.texts(), EVERY_TEXT);
    assert_eq!(live(&world, &phone, SNIPPET, &SNIPPETS), SNIPPETS);
}

/// What the screen shows of a deletion that was cut.
#[test]
fn a_cut_deletion_tells_how_many_are_left() {
    let (world, mut laptop, _phone, _ids) = many();
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    let mut commits = 0;
    world.answer_instead(move |request| {
        let commit = request.method == "POST" && request.path.ends_with("/commits");
        commits += usize::from(commit);
        (commit && commits == 2).then(Reply::dropped)
    });

    laptop.run(&world).expect_err("cut");

    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 44 })
    );
}
