//! A cut at every request and an error at every write, each followed by rounds
//! that end well.

use dbflux_storage::test_support;

use super::*;

/// Cuts the request after `left` of the laptop's round. `true` once the round
/// has no request left to cut.
fn under_a_cut(left: usize, done: bool) -> bool {
    let (world, mut laptop, mut phone) = diverged();
    let context = format!("cut {left}, done {done}");
    world.cut_after(left, done);

    let ran = laptop.run(&world);

    let unreached = world.cut_pending();
    assert!(unreached || ran.is_err() || done, "{context}");
    assert_converged(&world, &mut laptop, &mut phone, &context);

    unreached
}

fn every_cut(done: bool) {
    let mut left = 0;
    while !under_a_cut(left, done) {
        left += 1;
    }
    assert!(left > 6, "only {left} requests");
}

#[test]
fn a_round_goes_on_after_any_request_was_lost() {
    every_cut(false);
}

#[test]
fn a_round_goes_on_after_any_request_was_done_and_its_answer_lost() {
    every_cut(true);
}

const TABLES: [&str; 10] = [
    "syn_meta",
    "syn_preferences",
    "syn_kinds",
    "syn_records",
    "syn_unread",
    "syn_sent",
    "syn_sent_changes",
    "st_saved_queries",
    "snp_snippets",
    "cfg_sync_directions",
];

/// Fails the write of a row after `left` of them, until healed.
pub(super) fn fail_writes_after(peer: &Peer, left: usize) {
    let mut sql = format!(
        "CREATE TABLE fail_after (left INTEGER NOT NULL);
         INSERT INTO fail_after VALUES ({left});"
    );
    for table in TABLES.into_iter().filter(|table| {
        test_support::query_i64(
            &peer.device.runtime,
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            &[(*table).into()],
        )
        .expect("tables")
            > 0
    }) {
        for operation in ["INSERT", "UPDATE", "DELETE"] {
            sql.push_str(&format!(
                "CREATE TRIGGER fail_{table}_{operation} BEFORE {operation} ON {table}
                 BEGIN
                     SELECT RAISE(ABORT, 'disk full') FROM fail_after WHERE left = 0;
                     UPDATE fail_after SET left = left - 1;
                 END;"
            ));
        }
    }
    test_support::execute_batch(&peer.device.runtime, &sql).expect("triggers");
}

/// A trigger is gone with its table, which a round that turns every kind off
/// drops.
pub(super) fn heal(peer: &Peer) {
    let mut sql = String::new();
    for table in TABLES {
        for operation in ["INSERT", "UPDATE", "DELETE"] {
            sql.push_str(&format!("DROP TRIGGER IF EXISTS fail_{table}_{operation};"));
        }
    }
    sql.push_str("DROP TABLE fail_after;");
    test_support::execute_batch(&peer.device.runtime, &sql).expect("heal");
}

#[test]
fn a_round_goes_on_after_an_error_at_any_write() {
    let mut left = 0;
    loop {
        let (world, mut laptop, mut phone) = diverged();
        let context = format!("write {left}");
        fail_writes_after(&laptop, left);

        let ran = laptop.run(&world);

        heal(&laptop);
        let reached = ran.is_err();
        if let Err(stopped) = ran {
            assert!(
                matches!(stopped.error, RoundError::Storage(_)),
                "{context}: {:?}",
                stopped.error
            );
        }
        assert_converged(&world, &mut laptop, &mut phone, &context);
        if !reached {
            break;
        }
        left += 1;
    }
    assert!(left > 20, "only {left} writes");
}
