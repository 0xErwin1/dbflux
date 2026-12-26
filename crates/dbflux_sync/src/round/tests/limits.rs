//! H5 and H7: what cannot go up.

use super::push::versions;
use super::*;

#[test]
fn a_record_that_is_too_large_stays_here_and_is_told_by_name() {
    let (world, mut laptop) = one();
    laptop
        .device
        .query("big", "huge one", &"x".repeat(1_100_000));
    laptop.device.query("q1", "n", "small");

    let round = laptop.sync(&world);

    assert_eq!(
        round.held,
        [Held {
            collection: QUERY,
            id: "big".into(),
            name: Some("huge one".into()),
            why: HeldWhy::TooLarge,
        }]
    );
    assert!(!round.left);
    assert_eq!(laptop.pending(), 1);
    assert_eq!(versions(&world, &laptop, &["big", "q1"]).len(), 1);
    // What can never go up does not hold the first sync open.
    assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);
    let shown = format!("{round:?}");
    assert!(!shown.contains("huge one"), "{shown}");
}

/// L31: no other device would understand it.
#[test]
fn a_change_that_would_not_be_understood_stays_here_and_is_told() {
    let (world, mut laptop) = one();
    laptop.device.snippet("s1", "odd one", "\u{1}p", "body");
    laptop.device.snippet("s2", "fine", "q", "other");

    let round = laptop.sync(&world);

    assert_eq!(
        round.held,
        [Held {
            collection: SNIPPET,
            id: "s1".into(),
            name: Some("odd one".into()),
            why: HeldWhy::NotUnderstood,
        }]
    );
    assert!(!round.left);
    assert_eq!(laptop.pending(), 1);
    assert_eq!(in_feed(&world, &laptop, "snippet", "s1"), None);
    assert!(in_feed(&world, &laptop, "snippet", "s2").is_some());
    assert_eq!(laptop.enabled(), [(QUERY, true), (SNIPPET, true)]);
}

#[test]
fn a_record_of_the_feed_that_was_not_read_is_never_written_over() {
    let (world, mut laptop, phone) = two();
    write(
        &world,
        &phone,
        &[("saved_sql_query", "q1", FORMAT + 1, Some(b"{}".to_vec()))],
    );
    laptop.device.query("q1", "same id", "local");
    laptop.device.query("q2", "n", "goes");

    let round = laptop.sync(&world);

    assert_eq!(
        round.held,
        [Held {
            collection: QUERY,
            id: "q1".into(),
            name: Some("same id".into()),
            why: HeldWhy::NewerFormat,
        }]
    );
    assert_eq!(
        versions(&world, &laptop, &["q1", "q2"]),
        [("q1".to_string(), 1), ("q2".to_string(), 1)].into()
    );
    assert_eq!(laptop.pending(), 1);
}

/// K1 of the client: the deletion behind a new item still goes.
#[test]
fn in_a_full_space_the_deletions_go_on_their_own() {
    let (world, mut laptop) = one();
    laptop.device.query("a-kept", "n", "kept");
    laptop.device.query("b-old", "n", "old");
    laptop.sync(&world);
    // Five commits, so that the space keeps a reserve for one deletion.
    for at in 0..4 {
        laptop.device.query(&format!("filler{at}"), "n", "x");
        laptop.sync(&world);
    }
    world.limit_commits(Some(5));
    // The change that cannot go is ahead of the deletion.
    laptop.device.set_sql("a-kept", "edited");
    laptop.device.delete_query("b-old");
    laptop.device.query("c-new", "n", "new");

    let round = laptop.sync(&world);

    assert!(round.space_full && round.left);
    assert_eq!(
        versions(&world, &laptop, &["a-kept", "b-old", "c-new"]),
        [("a-kept".to_string(), 1), ("b-old".to_string(), 2)].into()
    );
    assert_eq!(laptop.pending(), 2);
    world.limit_commits(None);
    let round = laptop.sync(&world);
    assert!(!round.space_full && !round.left);
    assert_eq!(laptop.pending(), 0);
}

#[test]
fn a_full_space_does_not_finish_the_first_sync() {
    let (world, mut laptop) = one();
    world.limit_commits(Some(0));
    laptop.device.query("q1", "n", "one");

    let round = laptop.sync(&world);

    assert!(round.space_full && round.left);
    assert_eq!(laptop.enabled()[0], (QUERY, false));
    // It is on already: nothing waits for the person.
    assert!(round.waiting.is_empty());
}

#[test]
fn more_changes_than_a_commit_holds_all_go_in_one_round() {
    let (world, mut laptop, mut phone) = two();
    for at in 0..600 {
        laptop.device.query(&format!("q{at:03}"), "n", "x");
    }

    let round = laptop.sync(&world);

    assert!(!round.left);
    assert_eq!(laptop.pending(), 0);
    phone.sync(&world);
    assert_eq!(phone.items().len(), 600);
}

#[test]
fn nothing_of_a_record_is_in_a_debug_or_an_error() {
    let (world, mut laptop, mut phone) = diverged();
    let round = laptop.sync(&world);
    let database = laptop.device.runtime.dbflux_db_path().to_path_buf();
    dbflux_storage::test_support::execute_at(
        &database,
        "UPDATE st_saved_queries SET sql = 'secret text' WHERE id = 'q1'",
        &[],
    )
    .expect("edit");
    world.tamper_replies(|request, reply| {
        if request.method == "POST" && request.path.ends_with("/commits") {
            return Reply::error(429, "too_many_requests");
        }
        reply
    });
    let stopped = laptop.run(&world).expect_err("told to wait");
    phone.sync(&world);

    let shown = format!("{round:?} {stopped:?} {stopped}");

    for secret in [
        "secret text",
        "report",
        "laptop snippet",
        "theirs",
        "from phone",
    ] {
        assert!(!shown.contains(secret), "{secret} in {shown}");
    }
}

#[test]
fn an_open_commit_with_nothing_to_send_leaves_the_round_unfinished() {
    let (world, mut laptop) = one();
    laptop.sync(&world);
    laptop.device.query("q1", "n", "one");
    lose_commit(&world, &mut laptop);
    laptop.device.set_sql("q1", &"x".repeat(1_100_000));

    let round = laptop.sync(&world);

    assert_eq!(round.held[0].why, HeldWhy::TooLarge);
    assert_eq!(laptop.open_commits(), 1);
    assert!(round.left);
}

/// One record in each answer about envelopes.
pub(super) fn one_record_an_answer(world: &World) {
    world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        let first: Vec<_> = body["records"]
            .as_array()
            .expect("records")
            .iter()
            .take(1)
            .collect();
        Reply::json(serde_json::json!({ "records": first }))
    });
}

/// The bound of a pull counts from where it starts: a writer that keeps the
/// feed ahead of a round does not keep it for as long as the feed is.
#[test]
fn a_writer_that_never_stops_does_not_keep_a_round_for_the_length_of_the_feed() {
    let (world, mut laptop, phone) = two();
    let write_one = |at: usize| {
        let body = Body::Item(query_content("n", "filler"));
        let id = format!("w{at}");
        write(
            &world,
            &phone,
            &[("saved_sql_query", &id, FORMAT, Some(bytes(&body)))],
        );
    };
    (0..40).for_each(write_one);
    laptop.sync(&world);
    write_one(40);
    write_one(41);
    one_record_an_answer(&world);
    let asked = world.request_paths().len();
    let mut written = 42;

    let round = run_meanwhile(&world, &mut laptop, is_heads, || {
        if written < 142 {
            write_one(written);
            written += 1;
        }
    })
    .expect("round");

    let pieces = world.request_paths()[asked..]
        .iter()
        .filter(|path| path.ends_with("/envelopes/read"))
        .count();
    assert!(pieces < 20, "{pieces} pieces");
    assert!(round.left);
}
