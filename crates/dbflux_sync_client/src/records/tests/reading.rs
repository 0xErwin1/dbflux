use std::collections::BTreeSet;

use dbflux_sync_crypto::{RecordIdsKey, SpaceKey};
use dbflux_sync_protocol::{KeyId, KeyPurpose, RecordEnvelope, Signature};
use serde_json::{Value, json};

use super::*;
use crate::{
    ApiError,
    flow::tests::{deciding_revocation, rotate::Write},
    records::Why,
    test_support::{Reply, Request},
};

#[test]
fn what_another_device_wrote_is_read_with_its_writer_and_time() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(
        &world,
        &[
            ("one", Write::Body(b"first")),
            ("two", Write::Body(b"gone")),
        ],
    );
    other(&world, &phone).write(&world, &[("two", Write::Delete)]);

    let all = read(&world, &laptop);

    let phone_id = phone.member(&world).device_id;
    assert_eq!(all.unread, Vec::new());
    assert_eq!(all.records.len(), 2);
    assert_eq!(all.records["one"].header, header("one"));
    assert_eq!(all.body("one"), Some(&b"first"[..]));
    assert_eq!(all.records["one"].version, 1);
    assert_eq!(all.records["one"].written_by, phone_id);
    assert_eq!(all.body("two"), None);
    assert_eq!(all.records["two"].version, 2);
    // The writer of the tests dates its commits at 0.
    assert_eq!(all.records["two"].written_at_ms, 0);
    assert_eq!(all.position(), 2);
}

#[test]
fn only_what_changed_after_the_position_is_read() {
    let (world, laptop, phone) = two();
    let writer = other(&world, &phone);
    writer.write(
        &world,
        &[("one", Write::Body(b"1")), ("two", Write::Body(b"2"))],
    );
    let first = read(&world, &laptop);
    writer.write(&world, &[("two", Write::Body(b"22"))]);

    let second = read_from(&world, &laptop, first.position()).unwrap();
    let third = read_from(&world, &laptop, second.position()).unwrap();

    assert_eq!(second.records.keys().collect::<Vec<_>>(), ["two"]);
    assert_eq!(second.body("two"), Some(&b"22"[..]));
    assert_eq!(second.position(), 2);
    assert_eq!((third.records.len(), third.position()), (0, 2));
    // And the time of its writer is that of the commit that wrote the version.
    pushed(&world, &phone, vec![put("three", b"3", 0)]);
    let fourth = read_from(&world, &laptop, third.position()).unwrap();
    assert!(fourth.records["three"].written_at_ms > 0);
}

#[test]
fn a_long_feed_is_read_in_pieces_that_end_on_a_commit() {
    let (world, laptop, phone) = two();
    let writer = other(&world, &phone);
    let names: Vec<String> = (0..300).map(|number| format!("n{number}")).collect();
    for chunk in names.chunks(100) {
        let records: Vec<_> = chunk
            .iter()
            .map(|name| (name.as_str(), Write::Body(b"x")))
            .collect();
        writer.write(&world, &records);
    }

    let all = read(&world, &laptop);

    assert_eq!(all.records.len(), 300);
    assert_eq!(all.positions, [2, 3]);
}

#[test]
fn a_piece_holds_no_more_than_one_answer_of_envelopes() {
    let (world, laptop, phone) = two();
    let writer = other(&world, &phone);
    let body = vec![7; 1_000_000];
    for number in 0..4 {
        let names: Vec<String> = (0..5).map(|at| format!("n{number}-{at}")).collect();
        let records: Vec<_> = names
            .iter()
            .map(|name| (name.as_str(), Write::Body(&body)))
            .collect();
        writer.write(&world, &records);
    }

    let all = read(&world, &laptop);

    // An answer takes 11 of these: two commits and a part of the third.
    assert_eq!(all.records.len(), 20);
    assert_eq!(all.positions, [2, 4]);
}

#[test]
fn a_cut_read_gives_nothing_and_the_saved_position_stays() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(&world, &[("one", Write::Body(b"1"))]);

    for left in 0.. {
        let mut records = records(&world, &laptop);
        let mut replica = laptop.replica(&world);
        let mut session = laptop.session(&world);
        session.sign_in().unwrap();
        world.cut_after(left, true);
        let cut = records.read(&mut replica, &mut session, 0);
        if world.cut_pending() {
            assert_eq!(cut.unwrap().records.len(), 1);
            assert!(left > 2);
            break;
        }
        assert!(cut.is_err(), "cut after {left}");
        assert_eq!(read(&world, &laptop).records.len(), 1, "cut after {left}");
    }
}

fn tamper_envelopes(
    world: &World,
    mut change: impl FnMut(&mut Vec<RecordEnvelope>) + Send + 'static,
) {
    world.tamper(move |_, request: &Request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        let mut envelopes: Vec<RecordEnvelope> =
            serde_json::from_value(body["records"].clone()).unwrap();
        change(&mut envelopes);
        Reply::json(json!({ "records": envelopes }))
    });
}

/// The server gives no wrap of `key` from now on.
pub(crate) fn without_wraps_of(world: &World, key: KeyId) {
    world.tamper(move |_, request: &Request, reply| {
        if request.method != "GET" || !request.path.ends_with("/key-wraps") {
            return reply;
        }
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        let wraps: Vec<&Value> = body["key_wraps"]
            .as_array()
            .unwrap()
            .iter()
            // The page after the last one stays empty.
            .filter(|wrap| request.query.is_empty() && wrap["key_id"] != json!(key))
            .collect();
        Reply::json(json!({ "key_wraps": wraps }))
    });
}

pub(crate) fn newest_records_key(world: &World) -> KeyId {
    let space = world.space_of();
    let state = world.state();
    let chain = &state.spaces[&space].chain;

    chain.newest_records_key(chain.head().seq).unwrap()
}

fn whys(all: &Whole) -> Vec<Why> {
    all.unread.iter().map(|unread| unread.why.clone()).collect()
}

/// Asks again, by id, for what could not be used, once the server is honest.
fn asked_again(world: &World, laptop: &Machine, all: &Whole) {
    world.honest_again();
    let before = world.server.seen().len();
    let ids: Vec<RecordId> = all.unread.iter().map(|unread| unread.record_id).collect();

    let (given, unread) = records(world, laptop)
        .again(&mut laptop.replica(world), &mut laptop.session(world), &ids)
        .unwrap();

    assert_eq!(unread, Vec::new());
    let given: BTreeSet<RecordId> = given.iter().map(|record| record.record_id).collect();
    assert_eq!(given, ids.into_iter().collect());
    let feed_from_start = world.server.seen()[before..]
        .iter()
        .any(|request| request.path.contains("/commits?after=0"));
    assert!(!feed_from_start);
}

#[test]
fn a_record_the_server_withholds_is_told_and_the_others_are_read() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(
        &world,
        &[("one", Write::Body(b"1")), ("two", Write::Body(b"2"))],
    );
    let withheld = record_id_of(&world, world.space_of(), 0)[0];
    tamper_envelopes(&world, move |envelopes| {
        envelopes.retain(|envelope| envelope.record_id != withheld);
    });

    let all = read(&world, &laptop);

    assert_eq!(all.records.keys().collect::<Vec<_>>(), ["two"]);
    assert_eq!(whys(&all), [Why::Withheld]);
    assert_eq!(all.unread[0].record_id, withheld);
    assert_eq!(all.position(), 1);
    asked_again(&world, &laptop, &all);
}

/// The other device writes `one` before the server answers the first request
/// for envelopes. The server is honest.
pub(crate) fn write_before_the_envelopes(world: &World, writer_at: &Machine) {
    let writer = other(world, writer_at);
    let space_id = world.space_of();
    let mut done = false;
    world.tamper(move |state, request: &Request, reply| {
        if done || !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        done = true;
        writer.push(state, space_id, &[("one", Write::Body(b"theirs"))]);
        let ids: Vec<RecordId> =
            serde_json::from_value(request.json()["record_ids"].clone()).unwrap();
        let envelopes = &state.spaces[&space_id].envelopes;
        let records: Vec<_> = ids.iter().filter_map(|id| envelopes.get(id)).collect();
        Reply::json(json!({ "records": records }))
    });
}

#[test]
fn a_record_written_while_it_is_read_is_told_to_be_asked_again() {
    let (world, laptop, phone) = two();
    pushed(&world, &phone, vec![put("one", b"1", 0)]);
    write_before_the_envelopes(&world, &phone);

    let first = read(&world, &laptop);

    assert_eq!(whys(&first), [Why::WrittenMeanwhile]);
    assert_eq!(first.position(), 1);
    let next = read_from(&world, &laptop, first.position()).unwrap();
    assert_eq!(next.body("one"), Some(&b"theirs"[..]));
}

#[test]
fn a_record_that_breaks_the_feed_is_refused() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(&world, &[("one", Write::Body(b"1"))]);
    tamper_envelopes(&world, |envelopes| {
        envelopes[0].signature = Signature::new([1; 64]);
    });

    let all = read(&world, &laptop);

    assert_eq!(all.records.len(), 0);
    assert!(matches!(whys(&all)[..], [Why::Refused(_)]));
    asked_again(&world, &laptop, &all);
}

#[test]
fn a_record_that_does_not_open_is_told() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(&world, &[("one", Write::Junk), ("two", Write::Body(b"2"))]);

    let all = read(&world, &laptop);

    assert_eq!(all.records.keys().collect::<Vec<_>>(), ["two"]);
    assert_eq!(whys(&all), [Why::DoesNotOpen]);
}

#[test]
fn a_record_whose_header_does_not_give_its_id_is_not_used() {
    let (world, laptop, phone) = two();
    let mut writer = other(&world, &phone);
    for keys in writer.spaces.values_mut() {
        for key in keys {
            if key.purpose() == KeyPurpose::RecordIds {
                *key = SpaceKey::RecordIds(RecordIdsKey::generate().unwrap());
            }
        }
    }
    writer.write(&world, &[("one", Write::Body(b"1"))]);

    let all = read(&world, &laptop);

    assert_eq!(all.records.len(), 0);
    assert_eq!(whys(&all), [Why::DoesNotOpen]);
}

#[test]
fn a_record_under_a_key_this_device_lacks_is_told() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(&world, &[("one", Write::Body(b"1"))]);
    without_wraps_of(&world, newest_records_key(&world));

    let all = read(&world, &laptop);

    assert_eq!(all.records.len(), 0);
    assert_eq!(whys(&all), [Why::KeyNotHeld]);
    asked_again(&world, &laptop, &all);
}

#[test]
fn a_revoked_device_reads_nothing() {
    let (world, laptop, phone) = two();
    deciding_revocation(&world, &laptop, &phone);

    let refused = read_from(&world, &phone, 0).map(|all| all.records.len());

    assert_eq!(refused, Err(FlowError::Revoked));
}

#[test]
fn a_rate_limit_of_reads_is_passed_on() {
    let (world, laptop, _) = two();
    world.tamper(|_, request: &Request, reply| {
        if request.path == "/v1/heads" {
            return Reply::error(429, "too_many_requests").header("Retry-After", "5");
        }
        reply
    });

    let refused = read_from(&world, &laptop, 0).map(|_| ());

    assert!(matches!(
        refused,
        Err(FlowError::Pull(crate::PullError::Api(
            ApiError::Wait { .. }
        )))
    ));
}

#[test]
fn what_holds_a_body_or_a_local_id_shows_neither() {
    let (world, laptop, phone) = two();
    other(&world, &phone).write(&world, &[("secret-name", Write::Body(b"secret-body"))]);
    let all = read(&world, &laptop);
    let mut records = records(&world, &laptop);
    let change = put("secret-name", b"secret-body", 1);
    let shown = format!("{:?}{change:?}", all.records["secret-name"]);
    let prepared = records
        .prepare(
            &mut laptop.replica(&world),
            &mut laptop.session(&world),
            &[change],
        )
        .unwrap();
    let pending = prepared.commit.as_ref().unwrap().pending();
    let shown = format!("{shown}{prepared:?}{pending:?}{records:?}");

    assert!(!shown.contains("secret"), "{shown}");
    // The bytes of the body, as a derived Debug would print them.
    assert!(!shown.contains("115, 101, 99"), "{shown}");
}
