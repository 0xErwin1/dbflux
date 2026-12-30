//! H1 and H3: the choice of the account.

use dbflux_storage::{KindChoice, PreferencesState};

use super::cuts::{fail_writes_after, heal};
use super::decide::synced;
use super::*;
use crate::body::NotUnderstood;
use crate::plan::Notice;

fn preferences_version(peer: &Peer) -> Option<i64> {
    peer.device
        .tracking
        .preferences()
        .expect("preferences")
        .map(|state: PreferencesState| state.version)
}

#[test]
fn without_a_choice_both_kinds_wait_and_nothing_is_touched() {
    let (world, mut peers) = devices(&["laptop"]);
    let laptop = &mut peers[0];
    laptop.device.query("q1", "n", "local");
    let before = head(&world, laptop);

    let round = laptop.sync(&world);

    assert_eq!(round.waiting, [QUERY, SNIPPET]);
    assert!(!round.choice_unreadable && !round.left && round.notices.is_empty());
    assert_eq!(laptop.enabled(), []);
    assert_eq!(head(&world, laptop), before);
}

/// A choice this build cannot read.
fn unreadable_choice(world: &World, peer: &Peer) {
    write_choice(world, peer, b"{}".to_vec());
}

#[test]
fn with_a_choice_that_cannot_be_read_nothing_goes_up_and_nothing_is_deleted() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "n", "one");
    laptop.device.query("q2", "n", "two");
    settle(&world, &mut [&mut laptop, &mut phone]);
    phone.device.delete_query("q1");
    phone.sync(&world);
    phone.device.query("q3", "n", "three");
    phone.sync(&world);
    unreadable_choice(&world, &phone);
    laptop.device.set_sql("q2", "edited here");
    let before = head(&world, &laptop);

    let round = laptop.sync(&world);

    assert!(round.choice_unreadable && round.left);
    assert!(!round.choice_withheld);
    assert!(round.notices.iter().any(|notice| matches!(
        notice,
        Notice::NotUnderstood {
            why: NotUnderstood::Invalid,
            ..
        }
    )));
    // What is new arrives, the deletion waits and the edit stays here.
    assert_eq!(laptop.texts(), ["edited here", "one", "three"]);
    assert_eq!(laptop.pending(), 1);
    assert_eq!(head(&world, &laptop), before);

    // A deletion on its own, with the choice already behind the position.
    write(&world, &phone, &[("saved_sql_query", "q3", FORMAT, None)]);
    let round = laptop.sync(&world);
    assert!(round.choice_unreadable);
    assert_eq!(laptop.texts(), ["edited here", "one", "three"]);

    write_choice(&world, &phone, choice((true, 0), (true, 0)));
    let round = laptop.sync(&world);

    assert!(!round.choice_unreadable);
    settle(&world, &mut [&mut laptop, &mut phone]);
    assert_eq!(laptop.texts(), ["edited here"]);
    assert_eq!(phone.items(), laptop.items());
}

#[test]
fn a_choice_the_server_withholds_is_not_taken_for_no_choice() {
    let (world, mut laptop, phone) = two();
    write_choice(&world, &phone, choice((true, 0), (false, 0)));
    laptop.device.query("q1", "n", "one");
    world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        Reply::json(serde_json::json!({ "records": [] }))
    });
    let before = head(&world, &laptop);

    let round = laptop.sync(&world);

    assert!(round.choice_unreadable && round.left);
    assert!(round.choice_withheld);
    assert!(round.waiting.is_empty());
    assert_eq!(head(&world, &laptop), before);
    assert_eq!(laptop.enabled(), [(QUERY, false), (SNIPPET, false)]);
}

#[test]
fn a_kind_the_account_turned_off_keeps_its_copies_and_stops() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.snippet("s1", "n", "a", "snippet");
    laptop.device.query("q1", "n", "query");
    settle(&world, &mut [&mut laptop, &mut phone]);
    write_choice(&world, &laptop, choice((true, 0), (false, 0)));
    phone.device.snippet("s2", "n", "b", "new snippet");
    let before = head(&world, &laptop);

    let round = phone.sync(&world);

    assert_eq!(phone.enabled(), [(QUERY, true)]);
    assert!(round.waiting.is_empty() && !round.left);
    assert_eq!(phone.texts(), ["new snippet", "query", "snippet"]);
    assert_eq!(head(&world, &laptop), before);
    assert_eq!(preferences_version(&phone), Some(1));
}

#[test]
fn a_newer_counter_never_deletes_and_the_kind_waits_for_a_first_sync() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.snippet("s1", "n", "a", "snippet");
    settle(&world, &mut [&mut laptop, &mut phone]);
    write_choice(&world, &laptop, choice((true, 0), (false, 1)));
    write(&world, &laptop, &[("snippet", "s1", FORMAT, None)]);
    write_choice(&world, &laptop, choice((true, 0), (true, 2)));

    let round = phone.sync(&world);

    assert_eq!(round.waiting, [SNIPPET]);
    assert_eq!(phone.enabled(), [(QUERY, true)]);
    assert_eq!(phone.texts(), ["snippet"]);
    assert_eq!(phone.sync(&world).waiting, [SNIPPET]);
    assert_eq!(phone.texts(), ["snippet"]);
}

/// The kind is turned off with deletion, and the choice sealed again, between
/// the first lookup of the round and its first piece. The choice then comes in
/// a later piece than the deletion.
#[test]
fn a_choice_written_after_the_first_lookup_is_followed_before_the_deletions() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.snippet("s1", "n", "a", "snippet");
    write_choice(&world, &laptop, choice((true, 0), (true, 0)));
    settle(&world, &mut [&mut laptop, &mut phone]);
    let before = answers_now(&world, &phone);
    write_choice(&world, &laptop, choice((true, 0), (false, 1)));
    write(&world, &laptop, &[("snippet", "s1", FORMAT, None)]);
    for at in 0..300 {
        laptop.device.query(&format!("q{at}"), "n", "filler");
    }
    push_queries(&world, &laptop, 300);
    write_choice(&world, &laptop, choice((true, 0), (false, 1)));
    answer_first(&world, before);

    let round = phone.sync(&world);

    assert!(phone.texts().contains(&"snippet".to_string()));
    assert_eq!(phone.enabled(), [(QUERY, true)]);
    assert!(!round.changed.contains(&SNIPPET));
    assert_eq!(phone.items().len(), 301);
}

/// The queries `q0` to `qN` written into the account without the loop.
fn push_queries(world: &World, peer: &Peer, count: usize) {
    let records: Vec<(String, Vec<u8>)> = (0..count)
        .map(|at| {
            let id = format!("q{at}");
            let body = Body::Item(query_content("n", "filler"));
            (id, bytes(&body))
        })
        .collect();
    for piece in records.chunks(200) {
        let changes: Vec<_> = piece
            .iter()
            .map(|(id, body)| ("saved_sql_query", id.as_str(), FORMAT, Some(body.clone())))
            .collect();
        write(world, peer, &changes);
    }
}

/// The server's answers to the last request for its heads and for envelopes.
type Answers = (Vec<u8>, Vec<u8>);

fn answers_now(world: &World, peer: &Peer) -> Answers {
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Answers::default()));
    let kept = seen.clone();
    world.tamper_replies(move |request, reply| {
        let mut kept = kept.lock().expect("lock");
        if request.path == "/v1/heads" {
            kept.0 = reply.body().to_vec();
        }
        if request.path.ends_with("/envelopes/read") {
            kept.1 = reply.body().to_vec();
        }
        reply
    });
    let _found = in_feed(world, peer, PREFERENCES, PREFERENCES_ID);
    let mut replica = peer.machine.replica(world);
    let mut records = Records::of(peer.machine.host(world), world.space_of()).expect("records");
    let id = records
        .record_id(
            &mut replica,
            &mut peer.machine.session(world),
            &header(PREFERENCES, PREFERENCES_ID, FORMAT),
        )
        .expect("record id");
    records
        .again(&mut replica, &mut peer.machine.session(world), &[id])
        .expect("again");
    world.honest_again();
    let answers = seen.lock().expect("lock");

    answers.clone()
}

/// Answers the lookup of the choice that starts a round as before: two requests
/// for the heads and one for envelopes.
fn answer_first(world: &World, (heads, envelopes): Answers) {
    let (mut heads_left, mut envelopes_left) = (2, 1);
    world.tamper_replies(move |request, reply| {
        if request.path == "/v1/heads" && heads_left > 0 {
            heads_left -= 1;
            return Reply::new(200, heads.clone());
        }
        if request.path.ends_with("/envelopes/read") && envelopes_left > 0 {
            envelopes_left -= 1;
            return Reply::new(200, envelopes.clone());
        }
        reply
    });
}

#[test]
fn every_kind_off_and_on_again_is_recognised_in_the_feed() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.query("q1", "n", "query");
    settle(&world, &mut [&mut laptop, &mut phone]);
    write_choice(&world, &laptop, choice((false, 0), (false, 0)));

    let round = phone.sync(&world);

    assert_eq!(phone.enabled(), []);
    assert!(round.waiting.is_empty() && !round.left);
    assert_eq!(phone.texts(), ["query"]);
    write_choice(&world, &laptop, choice((true, 1), (false, 0)));
    assert_eq!(phone.sync(&world).waiting, [QUERY]);
}

#[test]
fn a_newer_version_of_the_same_choice_only_raises_what_is_saved() {
    let (world, mut laptop, phone) = two();
    write_choice(&world, &phone, choice((true, 0), (true, 0)));
    laptop.sync(&world);
    assert_eq!(preferences_version(&laptop), Some(1));
    write_choice(&world, &phone, choice((true, 0), (true, 0)));

    let round = laptop.sync(&world);

    assert_eq!(preferences_version(&laptop), Some(2));
    assert!(round.waiting.is_empty() && !round.choice_unreadable);
}

#[test]
fn a_kind_the_person_already_turned_off_stays_off() {
    let (world, mut laptop, phone) = two();
    write_choice(&world, &phone, choice((true, 0), (false, 0)));
    let space = world.space_of().to_string();
    laptop
        .device
        .tracking
        .choose(
            &space,
            &[KindChoice::Disable {
                collection: SNIPPET,
            }],
            None,
        )
        .expect("off");

    let round = laptop.sync(&world);

    assert_eq!(laptop.enabled(), [(QUERY, true)]);
    assert!(round.waiting.is_empty());
}

/// The choice is turned over after the first lookup of a round that has nothing
/// to delete or push: only the piece brings it.
#[test]
fn a_choice_a_piece_brings_is_followed_in_the_same_round() {
    let (world, mut laptop, mut phone) = two();
    write_choice(&world, &laptop, choice((true, 0), (true, 0)));
    settle(&world, &mut [&mut laptop, &mut phone]);
    let before = answers_now(&world, &phone);
    write_choice(&world, &laptop, choice((true, 0), (false, 0)));
    answer_first(&world, before);

    phone.sync(&world);

    assert_eq!(phone.enabled(), [(QUERY, true)]);
}

#[test]
fn a_choice_withheld_from_the_piece_that_brings_it_is_told() {
    let (world, mut laptop, mut phone) = two();
    write_choice(&world, &laptop, choice((true, 0), (true, 0)));
    settle(&world, &mut [&mut laptop, &mut phone]);
    let (heads, envelopes) = answers_now(&world, &phone);
    write_choice(&world, &laptop, choice((true, 0), (false, 0)));
    // The first lookup is answered as before, every later one with nothing.
    let (mut heads_left, mut first) = (2, Some(envelopes));
    world.tamper_replies(move |request, reply| {
        if request.path == "/v1/heads" && heads_left > 0 {
            heads_left -= 1;
            return Reply::new(200, heads.clone());
        }
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        match first.take() {
            Some(envelopes) => Reply::new(200, envelopes),
            None => Reply::json(serde_json::json!({ "records": [] })),
        }
    });

    let round = phone.sync(&world);

    assert!(round.choice_unreadable, "{round:?}");
    assert_eq!(phone.enabled(), [(QUERY, true), (SNIPPET, true)]);
}

/// The kind is turned off after the first lookup of a round, and the piece with
/// an edit of it does not bring the choice.
#[test]
fn an_edit_of_a_kind_turned_off_since_the_first_lookup_is_not_applied() {
    let (world, mut laptop, mut phone) = two();
    laptop.device.snippet("s1", "n", "a", "as synced");
    write_choice(&world, &laptop, choice((true, 0), (true, 0)));
    settle(&world, &mut [&mut laptop, &mut phone]);
    let (heads, envelopes) = answers_now(&world, &phone);
    laptop.device.sql(
        "UPDATE snp_snippets SET body = 'edited' WHERE id = 's1'",
        &[],
    );
    laptop.sync(&world);
    write_choice(&world, &laptop, choice((true, 0), (false, 0)));
    // The first lookup is answered as before, then one record an answer.
    let (mut heads_left, mut first) = (2, Some(envelopes));
    world.tamper_replies(move |request, reply| {
        if request.path == "/v1/heads" && heads_left > 0 {
            heads_left -= 1;
            return Reply::new(200, heads.clone());
        }
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        if let Some(envelopes) = first.take() {
            return Reply::new(200, envelopes);
        }
        let body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        let one: Vec<_> = body["records"]
            .as_array()
            .expect("records")
            .iter()
            .take(1)
            .collect();
        Reply::json(serde_json::json!({ "records": one }))
    });

    phone.sync(&world);

    assert_eq!(phone.enabled(), [(QUERY, true)]);
    assert_eq!(phone.texts(), ["as synced"]);
}

fn with_dream(peer: &mut Peer, world: &World) {
    peer.engine = Engine::of(peer.machine.host(world), world.space_of(), peer.device.name)
        .expect("engine")
        .with_choice_kind("dream");
}

#[test]
fn an_own_choice_record_of_a_test_kind_is_asked_followed_and_rotated() {
    let (world, mut laptop) = one();
    with_dream(&mut laptop, &world);
    write_choice(&world, &laptop, choice((true, 0), (true, 0)));
    let body = bytes(&Body::KindChoice(KindPreference {
        on: true,
        generation: 3,
    }));
    write(
        &world,
        &laptop,
        &[(PREFERENCES, "sync:dream", FORMAT, Some(body.clone()))],
    );

    let round = laptop.sync(&world);

    assert!(!round.left && !round.choice_unreadable && !round.choice_withheld);
    let saved = laptop
        .device
        .tracking
        .preference("sync:dream")
        .expect("read")
        .expect("saved");
    assert_eq!(saved.version, 1);
    assert_eq!(saved.body.as_bytes(), body.as_slice());
    assert_eq!(
        saved.digest,
        Body::decode_record(PREFERENCES, "sync:dream", FORMAT, &body)
            .expect("decode")
            .digest()
            .expect("digest")
    );

    // A rotation raises the saved version and follows nothing.
    write(
        &world,
        &laptop,
        &[(PREFERENCES, "sync:dream", FORMAT, Some(body))],
    );
    laptop.sync(&world);
    let saved = laptop
        .device
        .tracking
        .preference("sync:dream")
        .expect("read")
        .expect("saved");
    assert_eq!(saved.version, 2);
    assert_eq!(
        laptop
            .device
            .tracking
            .preferences()
            .expect("shared")
            .map(|s| s.version),
        Some(1)
    );
}

#[test]
fn a_kind_of_its_own_starts_off_and_turning_it_on_writes_its_own_record() {
    let (world, mut laptop) = one();
    with_dream(&mut laptop, &world);
    write_choice(&world, &laptop, choice((true, 0), (true, 0)));
    let mut replica = laptop.machine.replica(&world);
    let mut session = laptop.machine.session(&world);

    let round = laptop
        .engine
        .set_kind_named(
            &mut replica,
            &mut session,
            &laptop.device.tracking,
            "dream",
            Choice::On,
        )
        .expect("on");

    assert!(!round.left, "{round:?}");
    let body = feed_body(&world, &laptop, PREFERENCES, "sync:dream").expect("own record");
    assert_eq!(
        Body::decode_record(PREFERENCES, "sync:dream", FORMAT, &body),
        Ok(Body::KindChoice(KindPreference {
            on: true,
            generation: 1,
        }))
    );
    let saved = laptop
        .device
        .tracking
        .preference("sync:dream")
        .expect("read")
        .expect("saved");
    assert_eq!(saved.version, 1);
    assert_eq!(
        laptop
            .device
            .tracking
            .preferences()
            .expect("shared")
            .map(|s| s.version),
        Some(1)
    );
}

#[test]
fn an_unreadable_choice_of_a_later_kind_holds_back_only_that_kind() {
    for (format, text) in [
        (FORMAT + 1, r#"{"on":true,"generation":1}"#),
        (FORMAT, "{}"),
    ] {
        let (world, mut laptop, phone) = synced();
        with_dream(&mut laptop, &world);
        write_choice(&world, &phone, choice((true, 0), (true, 0)));
        write(
            &world,
            &phone,
            &[(PREFERENCES, "sync:dream", format, Some(text.into()))],
        );
        laptop.device.query("new", "n", "edited here");

        let round = laptop.sync(&world);

        assert!(!round.choice_unreadable, "format {format}: {round:?}");
        assert!(!round.left, "format {format}: {round:?}");
        assert_eq!(laptop.pending(), 0, "format {format}: queries go up");
        laptop
            .set(&world, SNIPPET, Choice::Off)
            .expect("snippets can still be turned off");
    }
}

#[test]
fn a_choice_of_an_unknown_kind_costs_nothing_and_is_never_touched() {
    let unknown = br#"{"on":true,"generation":1}"#.to_vec();
    let mut requests = Vec::new();
    let mut left_on_server = Vec::new();
    for with in [false, true] {
        let (world, mut laptop, mut phone) = synced();
        write_choice(&world, &phone, choice((true, 0), (true, 0)));
        if with {
            write(
                &world,
                &phone,
                &[(PREFERENCES, "sync:dream", FORMAT, Some(unknown.clone()))],
            );
        }
        laptop.sync(&world);
        phone.sync(&world);
        let mut asked = Vec::new();
        for _ in 0..2 {
            let before = world.request_paths().len();
            let round = laptop.sync(&world);
            asked.push(world.request_paths().len() - before);
            assert!(!round.left, "with {with}: {round:?}");
            if with {
                assert!(laptop.unread().is_empty(), "{round:?}");
                assert!(round.notices.is_empty(), "{round:?}");
            }
        }
        requests.push(asked);
        laptop.device.query("new", "n", "still syncs");
        laptop.sync(&world);
        phone.sync(&world);
        assert!(phone.texts().contains(&"still syncs".to_string()));
        laptop
            .set(&world, SNIPPET, Choice::OffAndDelete)
            .expect("delete");
        let mut replica = laptop.machine.replica(&world);
        let mut session = laptop.machine.session(&world);
        let round = laptop
            .engine
            .set_kind(
                &mut replica,
                &mut session,
                &laptop.device.tracking,
                SNIPPET,
                Choice::Off,
            )
            .expect("off");
        left_on_server.push(round.left_on_server);
        if with {
            assert_eq!(
                feed_body(&world, &laptop, PREFERENCES, "sync:dream"),
                Some(unknown.clone())
            );
            assert_eq!(version(&world, &laptop, PREFERENCES, "sync:dream"), Some(1));
        }
    }

    assert_eq!(requests[0], requests[1], "costs no request");
    assert_eq!(
        left_on_server[0], left_on_server[1],
        "counts in no deletion"
    );
}

fn set_dream(peer: &mut Peer, world: &World, choice: Choice) -> Result<(), ChoiceError> {
    let mut replica = peer.machine.replica(world);
    let mut session = peer.machine.session(world);
    peer.engine
        .set_kind_named(
            &mut replica,
            &mut session,
            &peer.device.tracking,
            "dream",
            choice,
        )
        .map(drop)
        .map_err(|not_set| not_set.error)
}

#[test]
fn turning_on_a_later_kind_moves_the_database_to_format_3() {
    let (world, mut laptop, _phone) = synced();
    with_dream(&mut laptop, &world);
    let format = |peer: &Peer| {
        dbflux_storage::test_support::query_i64(
            &peer.device.runtime,
            "SELECT format FROM syn_meta",
            &[],
        )
        .expect("format")
    };
    assert_eq!(format(&laptop), 2);

    set_dream(&mut laptop, &world, Choice::On).expect("on");

    assert_eq!(format(&laptop), 3);
    assert!(
        laptop
            .device
            .tracking
            .preference("sync:dream")
            .expect("read")
            .is_some()
    );
}

#[test]
fn an_own_choice_goes_on_and_off_after_an_error_at_any_write() {
    let mut left = 0;
    loop {
        let (world, mut laptop, _phone) = synced();
        with_dream(&mut laptop, &world);
        set_dream(&mut laptop, &world, Choice::On).expect("first on");
        fail_writes_after(&laptop, left);

        let ran = set_dream(&mut laptop, &world, Choice::Off);

        heal(&laptop);
        if ran.is_err() {
            set_dream(&mut laptop, &world, Choice::Off).expect("again");
        }
        laptop.sync(&world);
        let saved = laptop
            .device
            .tracking
            .preference("sync:dream")
            .expect("read")
            .expect("saved");
        let Ok(Body::KindChoice(preference)) =
            Body::decode_record(PREFERENCES, "sync:dream", FORMAT, saved.body.as_bytes())
        else {
            panic!("not a later kind: {}", saved.body);
        };
        assert!(!preference.on, "write {left}");
        if ran.is_ok() {
            break;
        }
        left += 1;
    }
    assert!(left > 3, "only {left} writes");
}
