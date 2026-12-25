//! What a rotation cannot do, and what stops it.

use dbflux_sync_protocol::SpaceEntry;

use super::*;
use crate::{
    ApiError, Refusal, Remedy,
    flow::rotate::{Kept, KeptKey, RecordAt},
    test_support::Reply,
};

fn records_key(world: &World) -> KeyId {
    let state = world.state();
    let chain = &state.spaces[&space_of(&state)].chain;
    chain.newest_records_key(chain.head().seq).unwrap()
}

fn still_unretired(world: &World, key_id: KeyId) -> bool {
    let space = world.space_of();
    rotated_keys(&world.state(), space)
        .iter()
        .any(|(id, _)| *id == key_id)
}

fn at(world: &World, record_id: RecordId) -> RecordAt {
    RecordAt {
        space_id: world.space_of(),
        record_id,
    }
}

fn kept(world: &World, key_id: KeyId, why: Kept) -> Vec<KeptKey> {
    vec![KeptKey {
        space_id: world.space_of(),
        key_id,
        why,
    }]
}

#[test]
fn a_record_that_does_not_open_is_told_and_the_rest_is_rewritten() {
    let (world, laptop, _, writer) = filled();
    writer.write(&world, &[("bad", Write::Junk)]);
    let bad = writer.record_id(world.space_of(), "bad");
    let old = records_key(&world);
    let envelope = envelope_of(&world, bad);
    let space = world.space_of();
    let audit = rotated_keys(&world.state(), space);

    let done = rotate(&world, &laptop).unwrap();

    let expected = Rotated {
        unopened: vec![at(&world, bad)],
        withheld: Vec::new(),
        // This server cannot tell it apart and keeps the key.
        kept: kept(&world, old, Kept::InUse { records_left: 1 }),
    };
    assert_eq!(done, expected);
    assert_eq!(envelope_of(&world, bad), envelope);
    assert!(still_unretired(&world, old));
    assert!(
        audit
            .iter()
            .filter(|key| still_unretired(&world, key.0))
            .count()
            == 1
    );
    let new = records_key(&world);
    assert_eq!(under_keys(&world.state(), space), [old, new].into());
    // Said again after a restart, and the run can be repeated.
    let mut again = pending(&world, &laptop).unwrap();
    assert_eq!(again.left(), Some(&expected));
    assert_eq!(run(&world, &laptop, &mut again), Ok(expected));
    assert_eq!(records_key(&world), new);

    // A newer version that opens ends it.
    let writer = Writer::of(&world, &laptop);
    writer.write(&world, &[("bad", Write::Body(b"mended"))]);
    let mut again = pending(&world, &laptop).unwrap();
    assert_eq!(run(&world, &laptop, &mut again), Ok(Rotated::default()));
    assert!(!still_unretired(&world, old));
    assert!(pending(&world, &laptop).is_none());
}

#[test]
fn a_server_that_retires_a_key_under_records_that_do_not_open_ends_it() {
    let (world, laptop, _, writer) = filled();
    writer.write(&world, &[("bad", Write::Junk)]);
    let bad = writer.record_id(world.space_of(), "bad");
    let old = records_key(&world);
    world.tamper(move |state, request, reply| {
        if !(request.method == "POST" && request.path.ends_with("/entries") && reply.status == 422)
        {
            return reply;
        }
        let entry: SpaceEntry = serde_json::from_value(request.json()["entry"].clone()).unwrap();
        let identity = state.identity.clone();
        let space_id = space_of(state);
        let space = state.spaces.get_mut(&space_id).unwrap();
        space
            .chain
            .extend(std::slice::from_ref(&entry), &identity)
            .unwrap();
        space.entries.push(entry);
        Reply::new(204, "")
    });

    let done = rotate(&world, &laptop).unwrap();

    assert_eq!(done.unopened, vec![at(&world, bad)]);
    assert_eq!(done.kept, Vec::new());
    assert!(!still_unretired(&world, old));
    assert!(pending(&world, &laptop).is_none());
}

/// Each way the server can keep a current envelope from this device.
#[test]
fn a_key_is_not_retired_while_the_server_keeps_an_envelope_back() {
    for replaced in [false, true] {
        let (world, laptop, _, writer) = filled();
        let space = world.space_of();
        let held = read(&world, &laptop);
        let before = rotated_keys(&world.state(), space);
        let record = writer.record_id(space, "three");
        let old = records_key(&world);
        world.tamper(move |state, request, reply| {
            if !request.path.ends_with("/envelopes/read") {
                return reply;
            }
            let mut body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
            let records = body["records"].as_array_mut().unwrap();
            let asked: RecordEnvelope = state.spaces[&space_of(state)].envelopes[&record].clone();
            let asked = serde_json::to_value(asked).unwrap();
            let count = records.len();
            records.retain(|envelope| *envelope != asked);
            if replaced && records.len() < count {
                // The version before it.
                let space = &state.spaces[&space_of(state)];
                let older = space
                    .log
                    .iter()
                    .flat_map(|push| &push.records)
                    .find(|envelope| envelope.record_id == record)
                    .unwrap();
                records.push(serde_json::to_value(older).unwrap());
            }
            Reply::json(body)
        });

        let done = rotate(&world, &laptop).unwrap();

        let expected = Rotated {
            unopened: Vec::new(),
            withheld: vec![at(&world, record)],
            kept: kept(&world, old, Kept::Records),
        };
        assert_eq!(done, expected, "replaced {replaced}");
        assert!(still_unretired(&world, old), "replaced {replaced}");
        assert!(pending(&world, &laptop).is_some());

        world.honest_again();
        let mut again = pending(&world, &laptop).unwrap();
        assert_eq!(run(&world, &laptop, &mut again), Ok(Rotated::default()));
        assert_rotated(&world, &laptop, &before, &held, "given again");
    }
}

#[test]
fn records_under_a_key_this_device_does_not_hold_are_told_and_left() {
    let (world, laptop, _, writer) = filled();
    let space = world.space_of();
    let old = records_key(&world);
    let envelopes = world.state().spaces[&space].envelopes.clone();
    let device = laptop.member(&world).device_id;
    world
        .state()
        .enrolling
        .wraps
        .get_mut(&space)
        .unwrap()
        .retain(|wrap| {
            wrap.key_id != old
                || !matches!(wrap.recipient, KeyRecipient::Device { device_id, .. }
                    if device_id == device)
        });

    let done = rotate(&world, &laptop).unwrap();

    let mut unopened: Vec<_> = ["one", "two", "three"]
        .map(|local| at(&world, writer.record_id(space, local)))
        .into();
    unopened.sort();
    assert_eq!(done.unopened, unopened);
    assert_eq!(done.kept, kept(&world, old, Kept::NotHeld));
    assert!(still_unretired(&world, old));
    assert_eq!(world.state().spaces[&space].envelopes, envelopes);
    assert!(pushes(&world).is_empty());
}

/// The server answers `reply` to every write whose path ends so, and stores
/// nothing of it.
fn refuse(world: &World, path_end: &'static str, reply: Reply) {
    let mut before: Option<State> = None;
    world.tamper(move |state, request, answer| {
        if request.method == "POST" && request.path.ends_with(path_end) {
            *state = before.clone().unwrap();
            return reply.clone();
        }
        before = Some(state.clone());
        answer
    });
}

#[test]
fn a_full_space_or_account_stops_the_run_and_keeps_the_rotation() {
    for (path_end, code, refusal) in [
        ("/entries", "space_full", Refusal::SpaceFull),
        ("/commits", "space_full", Refusal::SpaceFull),
        ("/entries", "account_full", Refusal::AccountFull),
    ] {
        let (world, laptop, _, _) = filled();
        let space = world.space_of();
        let before = rotated_keys(&world.state(), space);
        let held = read(&world, &laptop);
        refuse(&world, path_end, Reply::error(422, code));

        let error = rotate(&world, &laptop).unwrap_err();

        assert_eq!(error, FlowError::Api(ApiError::Refused(refusal)), "{code}");
        assert_eq!(error.remedy(), Remedy::Stop);
        world.honest_again();
        let mut again = pending(&world, &laptop).unwrap();
        assert_eq!(run(&world, &laptop, &mut again), Ok(Rotated::default()));
        assert_rotated(&world, &laptop, &before, &held, code);
    }
}

#[test]
fn a_spent_quota_stops_the_run_and_what_is_left_is_gone_on_with() {
    let (world, laptop, _) = account();
    let writer = Writer::of(&world, &laptop);
    let names: Vec<String> = (0..300).map(|number| format!("n{number}")).collect();
    for chunk in names.chunks(256) {
        let records: Vec<_> = chunk
            .iter()
            .map(|name| (name.as_str(), Write::Body(b"x")))
            .collect();
        writer.write(&world, &records);
    }
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let held = read(&world, &laptop);
    let mut taken = 0;
    let mut kept_state: Option<State> = None;
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path.ends_with("/commits") {
            taken += 1;
            if taken > 1 {
                *state = kept_state.clone().unwrap();
                return Reply::error(429, "too_many_requests").header("Retry-After", "3000");
            }
        }
        kept_state = Some(state.clone());
        reply
    });
    let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();
    let mut last = Progress::default();

    let error = rotating
        .run(
            &mut laptop.replica(&world),
            &mut laptop.session(&world),
            |progress| last = progress,
        )
        .unwrap_err();

    assert!(matches!(error, FlowError::Api(ApiError::Wait { .. })));
    assert_eq!(
        last,
        Progress {
            done: 256,
            left: 44
        }
    );
    world.honest_again();
    let mut again = pending(&world, &laptop).unwrap();
    assert_eq!(run(&world, &laptop, &mut again), Ok(Rotated::default()));
    assert_rotated(&world, &laptop, &before, &held, "quota");
}

#[test]
fn closing_forgets_only_what_a_run_could_not_do() {
    let (world, laptop, _, writer) = filled();
    writer.write(&world, &[("bad", Write::Junk)]);

    begin(&world, &laptop, Scope::Account)
        .unwrap()
        .close()
        .unwrap();
    let mut due = pending(&world, &laptop).unwrap();
    assert_eq!(due.left(), None);
    run(&world, &laptop, &mut due).unwrap();
    pending(&world, &laptop).unwrap().close().unwrap();

    assert!(pending(&world, &laptop).is_none());
}
