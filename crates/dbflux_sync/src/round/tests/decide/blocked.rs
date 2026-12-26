//! A deletion that meets records it cannot delete now, and tombstones of a
//! newer format.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::plan::Notice;

pub(super) fn record_ids(world: &World, peer: &Peer, ids: &[String]) -> Vec<String> {
    let records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    ids.iter()
        .map(|id| {
            records
                .record_id(&mut replica, &mut session, &header("snippet", id, FORMAT))
                .expect("record id")
                .to_string()
        })
        .collect()
}

/// The server does not give the envelopes of these records.
pub(super) fn withhold(world: &World, ids: Vec<String>) {
    world.tamper_replies(move |request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        if let Some(records) = body["records"].as_array_mut() {
            records.retain(|record| {
                let id = record["record_id"].as_str().expect("record id");
                !ids.iter().any(|held| held == id)
            });
        }
        Reply::json(body)
    });
}

fn newer(world: &World, peer: &Peer, id: &str) {
    write(
        world,
        peer,
        &[("snippet", id, FORMAT + 1, Some(b"{}".to_vec()))],
    );
}

/// Records whose newer version the server withholds, more than one window of
/// them or a few, all before one that can be deleted.
#[test]
fn records_that_cannot_be_read_now_do_not_keep_the_others_from_being_deleted() {
    for count in [2, 256] {
        let (world, mut laptop, mut phone) = two();
        for at in 0..count {
            laptop
                .device
                .snippet(&format!("a{at:03}"), "n", &format!("p{at}"), "body");
        }
        laptop.device.snippet("z", "n", "z", "body z");
        settle(&world, &mut [&mut laptop, &mut phone]);
        phone.device.sql(
            "UPDATE snp_snippets SET body = 'edited' WHERE id <> 'z'",
            &[],
        );
        phone.sync(&world);
        let ids: Vec<String> = (0..count).map(|at| format!("a{at:03}")).collect();
        withhold(&world, record_ids(&world, &laptop, &ids));

        laptop
            .set(&world, SNIPPET, Choice::OffAndDelete)
            .expect("off");
        let round = laptop.sync(&world);

        assert!(round.left, "{count}");
        assert_eq!(round.held.len(), count, "{count}");
        assert!(round.held.iter().all(|held| held.why == HeldWhy::Unread));
        assert_eq!(
            laptop.kinds()[1],
            (SNIPPET, KindState::Deleting { left: count }),
            "{count}"
        );

        world.honest_again();
        assert_eq!(live(&world, &phone, SNIPPET, &["z"]), Vec::<String>::new());
        laptop.sync(&world);
        assert_eq!(laptop.enabled(), [(QUERY, true)], "{count}");
        assert_eq!(every_live(&world, &phone, SNIPPET), Vec::<String>::new());
    }
}

/// A record this device never used, sealed again while the deletion asks for
/// it, is not forgotten.
#[test]
fn a_record_rotated_while_it_is_asked_for_is_still_deleted() {
    for number in 1..=8 {
        let (world, mut laptop, phone) = synced();
        newer(&world, &phone, "s4");
        laptop.sync(&world);
        laptop
            .set(&world, SNIPPET, Choice::OffAndDelete)
            .expect("off");

        run_meanwhile(
            &world,
            &mut laptop,
            nth(number, |request| request.path.ends_with("/envelopes/read")),
            || super::super::exchange::rotate_keys(&world, &phone),
        )
        .expect("round");
        world.honest_again();
        if laptop.kinds()[1].1 == KindState::Off {
            assert_eq!(
                every_live(&world, &phone, SNIPPET),
                Vec::<String>::new(),
                "read {number}: told as finished"
            );
        }
        for _ in 0..3 {
            laptop.sync(&world);
        }

        assert_eq!(
            laptop.kinds()[1],
            (SNIPPET, KindState::Off),
            "read {number}"
        );
        assert_eq!(every_live(&world, &phone, SNIPPET), Vec::<String>::new());
    }
}

/// The same with a server that withholds one answer.
#[test]
fn a_record_withheld_once_is_still_deleted() {
    for number in 1..=8 {
        let (world, mut laptop, phone) = synced();
        newer(&world, &phone, "s4");
        laptop.sync(&world);
        laptop
            .set(&world, SNIPPET, Choice::OffAndDelete)
            .expect("off");
        let mut seen = 0;
        world.tamper_replies(move |request, reply| {
            if !request.path.ends_with("/envelopes/read") {
                return reply;
            }
            seen += 1;
            if seen == number {
                return Reply::json(serde_json::json!({ "records": [] }));
            }
            reply
        });

        let _may_fail = laptop.run(&world);
        world.honest_again();
        if laptop.kinds()[1].1 == KindState::Off {
            assert_eq!(
                every_live(&world, &phone, SNIPPET),
                Vec::<String>::new(),
                "read {number}: told as finished"
            );
        }
        for _ in 0..3 {
            laptop.sync(&world);
        }

        assert_eq!(
            laptop.kinds()[1],
            (SNIPPET, KindState::Off),
            "read {number}"
        );
        assert_eq!(every_live(&world, &phone, SNIPPET), Vec::<String>::new());
    }
}

/// A server can keep a deletion open for ever. It stays visible, every round
/// ends, and turning the kind on stops it.
#[test]
fn a_record_that_is_always_withheld_keeps_the_deletion_open_until_the_kind_is_on() {
    let (world, mut laptop, phone) = synced();
    newer(&world, &phone, "s4");
    withhold(&world, record_ids(&world, &laptop, &["s4".to_string()]));
    laptop.sync(&world);
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");

    for _ in 0..3 {
        let round = laptop.sync(&world);

        assert!(round.left);
        assert!(
            round
                .notices
                .iter()
                .any(|notice| matches!(notice, Notice::Unread { .. })),
            "{round:?}"
        );
        assert_eq!(
            laptop.kinds()[1],
            (SNIPPET, KindState::Deleting { left: 1 })
        );
    }
    laptop.set(&world, SNIPPET, Choice::On).expect("on");
    world.honest_again();
    // The rest was deleted before it was stopped.
    assert_eq!(every_live(&world, &phone, SNIPPET), ["s4"]);
    assert_eq!(laptop.enabled(), [(QUERY, true)]);
}

#[test]
fn what_is_left_counts_the_records_that_were_not_read() {
    let (world, mut laptop, phone) = synced();
    newer(&world, &phone, "s4");
    laptop.sync(&world);

    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");

    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 3 })
    );
}

fn newer_tombstone(world: &World, peer: &Peer, id: &str) {
    write(world, peer, &[("snippet", id, FORMAT + 1, None)]);
}

#[test]
fn a_tombstone_of_a_newer_format_deletes_where_the_kind_is_on() {
    let (world, mut laptop, phone) = synced();
    newer_tombstone(&world, &phone, "s1");

    let round = laptop.sync(&world);

    assert!(!laptop.texts().contains(&"snippet one".to_string()));
    assert!(round.notices.is_empty(), "{round:?}");
    assert!(laptop.unread().is_empty());
}

#[test]
fn a_tombstone_of_a_newer_format_is_not_kept_as_unread_where_the_kind_is_not_on() {
    let (world, mut laptop, mut phone) = synced();
    newer(&world, &phone, "s4");
    laptop.sync(&world);
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");

    // While deleting, the tombstone of the newer record arrives.
    laptop.sync(&world);
    let round = laptop.sync(&world);
    assert!(round.notices.is_empty(), "{round:?}");
    assert!(laptop.unread().is_empty());

    // Turned on again, a first sync reads that tombstone.
    laptop.set(&world, SNIPPET, Choice::On).expect("on");
    phone.sync(&world);
    let preview = laptop.preview(&world).expect("preview");
    assert!(preview.unreadable.is_empty(), "{:?}", preview.unreadable);
    laptop
        .accept(&world, &preview, &laptop.backup("on.db"))
        .expect("accept");
    let round = laptop.sync(&world);
    assert!(round.notices.is_empty(), "{round:?}");
    assert!(laptop.unread().is_empty());
}

/// A record that this build reads, unread when the deletion asks for it and
/// read by the same round a moment later, is not forgotten.
#[test]
fn a_record_read_right_after_the_deletion_asked_for_it_is_still_deleted() {
    for times in 1..=5 {
        let (world, mut laptop, mut phone) = synced();
        phone.device.snippet("s3", "n", "c", "snippet three");
        phone.sync(&world);
        let id = record_ids(&world, &laptop, &["s3".to_string()]).remove(0);
        let mut left = times;
        world.tamper_replies(move |request, reply| {
            if !request.path.ends_with("/envelopes/read") {
                return reply;
            }
            let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
            if let Some(records) = body["records"].as_array_mut() {
                let before = records.len();
                records.retain(|record| left == 0 || record["record_id"] != id.as_str());
                left -= usize::from(records.len() < before);
            }
            Reply::json(body)
        });

        let _may_not_be_caught_up = laptop.set(&world, SNIPPET, Choice::OffAndDelete);
        for _ in 0..5 {
            let _may_fail = laptop.run(&world);
            if laptop.kinds()[1].1 == KindState::Off {
                break;
            }
        }
        world.honest_again();

        assert_eq!(laptop.kinds()[1], (SNIPPET, KindState::Off), "{times}");
        assert_eq!(
            every_live(&world, &phone, SNIPPET),
            Vec::<String>::new(),
            "{times}"
        );
    }
}

/// What the server gives may stop breaking a rule, so it holds the deletion
/// open. One record this device knows and one it never used.
#[test]
fn a_refused_record_keeps_the_deletion_open_until_it_is_given_as_signed() {
    let (world, mut laptop, phone) = synced();
    newer(&world, &phone, "s4");
    laptop.sync(&world);
    laptop
        .set(&world, SNIPPET, Choice::OffAndDelete)
        .expect("off");
    let damaged = record_ids(&world, &laptop, &["s1".to_string(), "s4".to_string()]);
    world.tamper_replies(move |request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        for record in body["records"].as_array_mut().into_iter().flatten() {
            let id = record["record_id"].as_str().expect("record id");
            if damaged.iter().any(|held| held == id) {
                let text = record["ciphertext"].as_str().expect("ciphertext");
                let first = if text.starts_with('A') { 'B' } else { 'A' };
                record["ciphertext"] = format!("{first}{}", &text[1..]).into();
            }
        }
        Reply::json(body)
    });

    let round = laptop.sync(&world);

    assert!(round.left, "{round:?}");
    assert_eq!(
        laptop.kinds()[1],
        (SNIPPET, KindState::Deleting { left: 2 })
    );
    assert!(
        round
            .held
            .iter()
            .any(|held| held.id == "s1" && held.why == HeldWhy::Unread),
        "{round:?}"
    );
    assert!(
        round
            .notices
            .iter()
            .any(|notice| matches!(notice, Notice::Unread { .. })),
        "{round:?}"
    );
    world.honest_again();
    laptop.sync(&world);
    assert_eq!(laptop.kinds()[1], (SNIPPET, KindState::Off));
    assert_eq!(every_live(&world, &phone, SNIPPET), Vec::<String>::new());
}

/// Withholds these records, and loses every request after the first answer
/// without one of them until `lost` is cleared.
fn withhold_and_lose_the_rest(world: &World, ids: Vec<String>, lost: &Arc<AtomicBool>) {
    let (seen, lose) = (Arc::new(AtomicBool::new(false)), lost.clone());
    let trigger = seen.clone();
    world.tamper_replies(move |request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        if let Some(records) = body["records"].as_array_mut() {
            let all = records.len();
            records.retain(|record| {
                let id = record["record_id"].as_str().expect("record id");
                !ids.iter().any(|held| held == id)
            });
            if records.len() < all {
                trigger.store(true, Ordering::SeqCst);
            }
        }
        Reply::json(body)
    });
    world.answer_instead(move |_| {
        (seen.load(Ordering::SeqCst) && lose.load(Ordering::SeqCst)).then(Reply::dropped)
    });
}

/// A record this device keeps no state of, written anew while it is deleted
/// and then withheld, in a round that is cut right after: its place among the
/// unread ones is all that says that the account holds it. And each record is
/// counted once.
#[test]
fn a_record_without_a_state_that_moved_and_was_withheld_is_not_forgotten() {
    for number in 1..=24 {
        let (world, mut laptop, phone) = synced();
        newer(&world, &phone, "s4");
        laptop.sync(&world);
        laptop
            .set(&world, SNIPPET, Choice::OffAndDelete)
            .expect("off");
        let id = record_ids(&world, &laptop, &["s4".to_string()]);
        let lost = Arc::new(AtomicBool::new(true));

        let _may_be_cut = run_meanwhile(&world, &mut laptop, nth(number, |_| true), || {
            if every_live(&world, &phone, SNIPPET).contains(&"s4".to_string()) {
                newer(&world, &phone, "s4");
                withhold_and_lose_the_rest(&world, id.clone(), &lost);
            }
        });
        lost.store(false, Ordering::SeqCst);
        let _may_fail = laptop.run(&world);
        let state = laptop.kinds()[1].1;
        world.honest_again();

        if state == KindState::Off {
            assert_eq!(
                every_live(&world, &phone, SNIPPET),
                Vec::<String>::new(),
                "request {number}: left on the server"
            );
        } else {
            assert_eq!(state, KindState::Deleting { left: 1 }, "request {number}");
        }
        laptop.sync(&world);
        assert_eq!(laptop.kinds()[1].1, KindState::Off, "request {number}");
        assert_eq!(
            every_live(&world, &phone, SNIPPET),
            Vec::<String>::new(),
            "request {number}"
        );
    }
}
