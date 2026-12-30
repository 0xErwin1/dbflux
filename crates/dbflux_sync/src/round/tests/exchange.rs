//! H4: what arrives, and the first syncs (H6).

use dbflux_storage::{RemoteBatch, RemoteOp};
use dbflux_sync_client::records::Why;

use super::*;
use crate::body::NotUnderstood;
use crate::kind;
use crate::plan::Notice;
use crate::plan::tests::snippet_content;

#[test]
fn two_devices_sync_edits_deletions_conflicts_and_prefixes() {
    let (world, mut laptop, mut phone) = diverged();

    let round = laptop.sync(&world);

    assert!(round.notices.iter().any(|notice| matches!(
        notice,
        Notice::Conflict { id, copy_name, .. } if id == "q1" && copy_name == "report (laptop)"
    )));
    assert_eq!(
        round.changed,
        [QUERY, SNIPPET].into_iter().collect::<BTreeSet<_>>()
    );
    assert!(!round.left);
    assert_converged(&world, &mut laptop, &mut phone, "");
}

#[test]
fn a_device_that_brings_and_sends_nothing_writes_nothing() {
    let (world, mut laptop, mut phone) = diverged();
    assert_converged(&world, &mut laptop, &mut phone, "");
    let before = head(&world, &laptop);

    let round = laptop.sync(&world);

    assert!(!round.left && round.changed.is_empty() && round.notices.is_empty());
    assert_eq!(head(&world, &laptop), before);
}

#[test]
fn three_devices_end_equal() {
    let (world, mut peers) = devices(&["a", "b", "c"]);
    for peer in &peers {
        peer.enable(&world);
    }
    for (at, peer) in peers.iter().enumerate() {
        let id = format!("q{at}");
        peer.device.query(&id, "mine", &format!("of {at}"));
        peer.device
            .snippet(&format!("s{at}"), "n", "p", &format!("snippet {at}"));
    }
    let [a, b, c] = &mut peers[..] else { panic!() };

    settle(&world, &mut [a, b, c]);

    assert_eq!(a.items(), b.items());
    assert_eq!(a.items(), c.items());
    assert_eq!(a.items().len(), 6);
    let mut prefixes: Vec<String> = a.device.prefixes().into_values().collect();
    prefixes.sort();
    assert_eq!(prefixes, ["p", "p-2", "p-3"]);
}

#[test]
fn a_record_that_was_not_understood_is_asked_again_until_it_is() {
    let (world, mut laptop, phone) = two();
    write(
        &world,
        &phone,
        &[("saved_sql_query", "q9", FORMAT + 1, Some(b"{}".to_vec()))],
    );

    let round = laptop.sync(&world);

    assert_eq!(laptop.unread().len(), 1);
    assert!(matches!(
        &round.notices[..],
        [Notice::NotUnderstood {
            why: NotUnderstood::NewerFormat,
            ..
        }]
    ));
    assert_eq!(laptop.items().len(), 0);
    // Told again while it lasts, once.
    assert_eq!(laptop.sync(&world).notices.len(), 1);
}

#[test]
fn a_withheld_record_is_told_and_arrives_once_it_is_given() {
    let (world, mut laptop, mut phone) = two();
    phone.device.query("q1", "n", "withheld");
    phone.sync(&world);
    world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        Reply::json(serde_json::json!({ "records": [] }))
    });

    let round = laptop.sync(&world);

    assert!(round.notices.iter().any(|notice| matches!(
        notice,
        Notice::Unread {
            why: Why::Withheld,
            ..
        }
    )));
    assert_eq!(laptop.unread().len(), 1);
    assert_eq!(laptop.items().len(), 0);
    world.honest_again();
    let round = laptop.sync(&world);

    assert_eq!(laptop.texts(), ["withheld"]);
    assert_eq!(laptop.unread(), Vec::<String>::new());
    assert!(round.notices.is_empty(), "{:?}", round.notices);
    assert_eq!(round.changed, [QUERY].into_iter().collect::<BTreeSet<_>>());
}

#[test]
fn more_records_than_one_request_names_all_arrive_and_end_the_first_sync() {
    let (world, mut laptop, mut phone) = two();
    for at in 0..300 {
        laptop
            .device
            .query(&format!("q{at}"), "n", &format!("{at}"));
    }
    laptop.sync(&world);

    let round = phone.sync(&world);

    assert_eq!(phone.items().len(), 300);
    assert!(!round.left);
    assert_eq!(phone.enabled(), [(QUERY, true), (SNIPPET, true)]);
}

#[test]
fn an_edit_between_the_snapshot_and_the_apply_is_not_lost() {
    let (world, mut laptop, mut phone) = diverged();
    let database = laptop.device.runtime.dbflux_db_path().to_path_buf();
    let mut done = false;

    let round = laptop
        .run_between(&world, || {
            if !std::mem::replace(&mut done, true) {
                edit(&database, "q1", "meanwhile");
            }
        })
        .expect("round");

    assert!(done);
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.items(), phone.items());
    assert!(laptop.texts().contains(&"meanwhile".to_string()));
    assert!(laptop.texts().contains(&"theirs".to_string()));
    let copies = round
        .notices
        .iter()
        .filter(|notice| matches!(notice, Notice::Conflict { .. }))
        .count();
    assert_eq!(copies, 1);
}

#[test]
fn a_piece_that_is_edited_every_time_is_left_for_the_next_round() {
    let (world, mut laptop, mut phone) = diverged();
    let database = laptop.device.runtime.dbflux_db_path().to_path_buf();
    let mut edits = 0;
    let position = laptop.device.tracking.feed_position().expect("position");

    let round = laptop
        .run_between(&world, || {
            edits += 1;
            edit(&database, "q1", &format!("edit {edits}"));
        })
        .expect("round");

    assert!(round.left);
    assert!((2..=5).contains(&edits), "{edits}");
    assert!(round.notices.is_empty() && round.changed.is_empty());
    assert_eq!(
        laptop.device.tracking.feed_position().expect("position"),
        position
    );
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.items(), phone.items());
    assert!(laptop.texts().contains(&format!("edit {edits}")));
}

pub(super) fn edit(database: &std::path::Path, id: &str, sql: &str) {
    dbflux_storage::test_support::execute_at(
        database,
        "UPDATE st_saved_queries SET sql = ?2 WHERE id = ?1",
        &[id.into(), sql.into()],
    )
    .expect("edit");
}

#[test]
fn a_rotation_between_two_rounds_copies_nothing() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "n", "one");
    laptop.device.query("q2", "n", "two");
    settle(&world, &mut [&mut laptop, &mut phone]);
    phone.device.set_sql("q1", "pending on phone");
    phone.device.delete_query("q2");
    rotate_keys(&world, &laptop);

    let round = phone.sync(&world);

    assert!(round.notices.is_empty(), "{:?}", round.notices);
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.texts(), ["pending on phone"]);
    assert_eq!(phone.items(), laptop.items());
}

pub(super) fn rotate_keys(world: &World, peer: &Peer) {
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    let mut rotating = rotate::start(
        peer.machine.host(world),
        rotate::Scope::Account,
        &mut replica,
        &mut session,
    )
    .expect("start");
    rotating
        .run(&mut replica, &mut session, |_| {})
        .expect("rotate");
}

#[test]
fn a_revoked_device_gets_the_remedy_and_changes_nothing() {
    let (world, laptop, mut phone) = two();
    phone.device.query("q1", "n", "kept here");
    let mut replica = laptop.machine.replica(&world);
    let mut session = laptop.machine.session(&world);
    revoke::start(
        laptop.machine.host(&world),
        phone.machine.member(&world).device_id,
        &mut replica,
        &mut session,
    )
    .expect("start")
    .revoke(false)
    .expect("decide")
    .run(&mut replica, &mut session)
    .expect("revoke");

    let stopped = phone.run(&world).expect_err("revoked");

    let RoundError::Flow(error) = &stopped.error else {
        panic!("{:?}", stopped.error);
    };
    assert_eq!(error.remedy(), dbflux_sync_client::Remedy::LeaveRevoked);
    assert_eq!(phone.texts(), ["kept here"]);
    assert_eq!(phone.pending(), 1);
}

#[test]
fn an_error_part_way_keeps_what_was_done_and_told() {
    let (world, mut laptop, mut phone) = diverged();
    world.tamper_replies(|request, reply| {
        if request.method == "POST" && request.path.ends_with("/commits") {
            return Reply::error(429, "too_many_requests");
        }
        reply
    });

    let stopped = laptop.run(&world).expect_err("told to wait");

    assert!(matches!(&stopped.error, RoundError::Flow(error)
        if error.remedy() == dbflux_sync_client::Remedy::TryAgain));
    assert!(
        stopped
            .done
            .notices
            .iter()
            .any(|notice| matches!(notice, Notice::Conflict { .. }))
    );
    assert!(stopped.done.left);
    assert!(stopped.done.changed.contains(&QUERY));
    world.honest_again();
    assert_converged(&world, &mut laptop, &mut phone, "");
}

#[test]
fn a_first_sync_that_cannot_push_is_not_finished_and_a_later_round_ends_it() {
    let (world, mut laptop) = one();
    laptop.device.query("q1", "n", "one");
    world.tamper_replies(|request, reply| {
        if request.method == "POST" && request.path.ends_with("/commits") {
            return Reply::error(429, "too_many_requests");
        }
        reply
    });
    laptop.run(&world).expect_err("told to wait");
    assert_eq!(laptop.enabled(), [(QUERY, false), (SNIPPET, false)]);
    world.honest_again();

    let round = laptop.sync(&world);

    assert!(!round.left);
    assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);
}

#[test]
fn a_kind_turned_on_later_reads_from_the_start_and_keeps_the_position() {
    let (world, mut peers) = devices(&["laptop", "phone"]);
    let mut phone = peers.pop().expect("phone");
    let mut laptop = peers.pop().expect("laptop");
    laptop.enable(&world);
    laptop.device.snippet("s1", "n", "a", "early snippet");
    laptop.sync(&world);
    phone.enable_kind(&world, QUERY, 0);
    phone.sync(&world);
    laptop.device.query("q1", "n", "query");
    laptop.sync(&world);
    phone.sync(&world);
    let position = phone.device.tracking.feed_position().expect("position");
    phone.enable_kind(&world, SNIPPET, 0);

    let round = phone.sync(&world);

    assert_eq!(phone.texts(), ["early snippet", "query"]);
    assert!(!round.left);
    assert_eq!(phone.enabled(), [(QUERY, true), (SNIPPET, true)]);
    assert!(phone.device.tracking.feed_position().expect("position") >= position);
}

/// What a conflict does is of the kind of the item: a round names the local
/// copy as its kind says, in each kind of today.
#[test]
fn a_round_names_each_conflict_copy_as_its_kind_says() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q", "report", "base");
    laptop.device.snippet("s", "snip", "p", "base");
    settle(&world, &mut [&mut laptop, &mut phone]);

    phone.device.set_sql("q", "theirs");
    phone.device.sql(
        "UPDATE snp_snippets SET body = 'theirs' WHERE id = 's'",
        &[],
    );
    phone.sync(&world);
    laptop.device.set_sql("q", "mine");
    laptop
        .device
        .sql("UPDATE snp_snippets SET body = 'mine' WHERE id = 's'", &[]);

    let round = laptop.sync(&world);

    let mut query = query_content("report", "mine");
    let mut snippet = snippet_content("snip", "p", "mine");
    for (collection, id, name) in [
        (QUERY, "q", kind::conflicting_name(&mut query, "laptop")),
        (SNIPPET, "s", kind::conflicting_name(&mut snippet, "laptop")),
    ] {
        assert!(
            round.notices.iter().any(|notice| matches!(
                notice,
                Notice::Conflict {
                    collection: found,
                    id: found_id,
                    copy_name,
                    ..
                } if *found == collection && *found_id == id && *copy_name == name
            )),
            "{collection:?}: {:?}",
            round.notices
        );
    }

    // Both devices end with both versions of each item.
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.items(), phone.items());
    for peer in [&laptop, &phone] {
        assert_eq!(peer.pending(), 0);
    }
}

/// Another writer of the database gives a record a newer version than the one
/// the piece was planned with: storage refuses it, and it is planned again.
#[test]
fn a_piece_older_than_what_is_here_by_now_is_planned_again() {
    let (world, mut laptop, mut phone) = diverged();
    assert_converged(&world, &mut laptop, &mut phone, "");
    phone.device.set_sql("q1", "their next");
    phone.device.set_sql("q3", "their other");
    phone.sync(&world);
    laptop.device.set_sql("q1", "my next");
    let other = laptop.device.shadow();
    let mut done = false;

    let ran = laptop.run_between(&world, || {
        if std::mem::replace(&mut done, true) {
            return;
        }
        let state = other
            .tracking
            .state(QUERY, "q3")
            .expect("state")
            .expect("tracked");
        other.apply(&RemoteBatch {
            space_id: world.space_of().to_string(),
            operations: vec![RemoteOp::Raise {
                collection: QUERY,
                id: "q3".into(),
                version: state.synced_version + 5,
                digest: state.digest,
            }],
            ..RemoteBatch::default()
        });
    });

    assert!(done);
    ran.expect("planned again");
    assert!(laptop.texts().contains(&"their next".to_string()));
}

/// Another writer takes, between the snapshot and the apply, the prefix that
/// the incoming snippet was to get.
#[test]
fn a_prefix_taken_meanwhile_is_planned_again() {
    let (world, mut laptop, _phone) = diverged();
    let other = laptop.device.shadow();
    let mut done = false;

    let ran = laptop.run_between(&world, || {
        if !std::mem::replace(&mut done, true) {
            other.snippet("taken", "n", "sel-2", "meanwhile");
        }
    });

    assert!(done);
    ran.expect("planned again");
    assert_eq!(laptop.device.prefixes()["s2"], "sel-3");
}

#[test]
fn more_unread_records_than_one_request_names_are_all_asked_again() {
    let (world, mut laptop, phone) = two();
    laptop.sync(&world);
    let body = bytes(&Body::Item(query_content("n", "filler")));
    let ids: Vec<String> = (0..300).map(|at| format!("q{at}")).collect();
    for piece in ids.chunks(200) {
        let changes: Vec<_> = piece
            .iter()
            .map(|id| ("saved_sql_query", id.as_str(), FORMAT, Some(body.clone())))
            .collect();
        write(&world, &phone, &changes);
    }
    world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        Reply::json(serde_json::json!({ "records": [] }))
    });
    laptop.sync(&world);
    assert_eq!(laptop.unread().len(), 300);
    world.honest_again();

    laptop.sync(&world);

    assert_eq!(laptop.unread(), Vec::<String>::new());
    assert_eq!(laptop.items().len(), 300);
}
