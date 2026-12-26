//! What a rotation cannot do, and what stops it.

use std::sync::{Arc, Mutex};

use dbflux_sync_protocol::SpaceEntry;

use super::*;
use crate::{
    ApiError, NetworkFault, Refusal, Remedy,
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
    let again = pending(&world, &laptop).unwrap();
    assert_eq!(again.left(), Some(&done));
    assert_eq!(again.close(), Ok(true));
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

        // Dropping the rotation would leave the old keys writing.
        let full = refusal == Refusal::SpaceFull;
        assert_eq!(error, FlowError::Api(ApiError::Refused(refusal)), "{code}");
        let remedy = if full { Remedy::MakeRoom } else { Remedy::Stop };
        assert_eq!(error.remedy(), remedy, "{code}");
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

    let closed = begin(&world, &laptop, Scope::Account).unwrap().close();
    assert_eq!(closed, Ok(false));
    let mut due = pending(&world, &laptop).unwrap();
    assert_eq!(due.left(), None);
    run(&world, &laptop, &mut due).unwrap();
    assert_eq!(pending(&world, &laptop).unwrap().close(), Ok(true));

    assert!(pending(&world, &laptop).is_none());
}

#[test]
fn closing_ends_only_the_result_its_value_saw() {
    let (world, laptop, _, writer) = filled();
    writer.write(&world, &[("bad", Write::Junk)]);
    let unrun = begin(&world, &laptop, Scope::Account).unwrap();
    let mut ran = pending(&world, &laptop).unwrap();
    run(&world, &laptop, &mut ran).unwrap();
    let resumed = pending(&world, &laptop).unwrap();
    Writer::of(&world, &laptop).write(&world, &[("worse", Write::Junk)]);
    let mut newer = begin(&world, &laptop, Scope::Account).unwrap();
    let second = run(&world, &laptop, &mut newer).unwrap();

    for older in [unrun, ran, resumed] {
        assert_eq!(older.close(), Ok(false));
        let held = pending(&world, &laptop).unwrap();
        assert_eq!(held.left(), Some(&second));
    }
    assert_eq!(newer.close(), Ok(true));
    assert!(pending(&world, &laptop).is_none());
}

/// The server hides a commit under the old key until that key is retired.
#[test]
fn a_record_under_a_retired_key_is_told_as_unopened() {
    let (world, laptop, _) = account();
    let writer = Writer::of(&world, &laptop);
    let mut fork = world.state().clone();
    assert_eq!(rotate(&world, &laptop), Ok(Rotated::default()));
    let space = world.space_of();
    writer.push(&mut fork, space, &[("ghost", Write::Body(b"ghost"))]);
    let ghost = writer.record_id(space, "ghost");
    {
        let hidden = fork.spaces.remove(&space).unwrap();
        let mut state = world.state();
        let shown = state.spaces.get_mut(&space).unwrap();
        shown.feed = hidden.feed;
        shown.log = hidden.log;
        shown.envelopes = hidden.envelopes;
    }

    let done = rotate(&world, &laptop).unwrap();

    assert_eq!(done.unopened, vec![at(&world, ghost)]);
    assert_eq!(done.kept, []);
    // No key was kept, and it is still said after a restart until it is closed.
    let again = pending(&world, &laptop).unwrap();
    assert_eq!(again.left(), Some(&done));
    assert_eq!(again.close(), Ok(true));
    assert!(pending(&world, &laptop).is_none());
}

/// The server refuses to retire a key over a record that the feed gets just
/// after: `times` in a row.
fn retiring_refused_while_the_feed_moves(world: &World, machine: &Machine, times: usize) {
    let (device, keys) = (machine.member(world).device_id, machine.keys(world));
    let space = world.space_of();
    let mut refused = 0;
    let before: Arc<Mutex<Option<State>>> = Arc::default();
    world.tamper(move |state, request, reply| {
        let retires = request.method == "POST"
            && request.path.ends_with("/entries")
            && request.json()["entry"]["op"]["type"] == "retire_key";
        if retires && refused < times {
            let held = before.lock().unwrap().take().unwrap();
            let sessions = state.clone();
            *state = held;
            state.keep_sessions_of(sessions);
            let record = format!("moved{refused}");
            let keys = DeviceKeys::import(&keys.export()).unwrap();
            let writer = Writer::holding(state, device, keys);
            writer.push(state, space, &[(&record, Write::Body(b"new"))]);
            refused += 1;
            return Reply::new(
                422,
                r#"{"error":"key_in_use","records_left":1,"record_ids":[]}"#,
            );
        }
        *before.lock().unwrap() = Some(state.clone());
        reply
    });
}

#[test]
fn a_key_the_server_kept_is_tried_again_once_the_feed_moved() {
    let (world, laptop, _, _) = filled();
    retiring_refused_while_the_feed_moves(&world, &laptop, 1);

    let done = rotate(&world, &laptop).unwrap();

    assert_eq!(done, Rotated::default());
}

#[test]
fn a_key_the_server_keeps_while_the_feed_moves_ends_the_run() {
    let (world, laptop, _, _) = filled();
    let old = records_key(&world);
    retiring_refused_while_the_feed_moves(&world, &laptop, usize::MAX);

    let done = rotate(&world, &laptop).unwrap();

    assert!(done.kept.iter().any(|kept| kept.key_id == old), "{done:?}");
}

/// Commits of `count` records of one byte each.
fn commits(world: &World, writer: &Writer, count: usize) {
    for number in 0..count {
        writer.write(world, &[(&format!("c{number}"), Write::Body(b"x"))]);
    }
}

#[test]
fn a_space_full_of_commits_is_rotated_in_the_reserve() {
    let (world, laptop, _, writer) = filled();
    commits(&world, &writer, 3);
    world.state().limits.space_commits = Some(5);
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let held = read(&world, &laptop);

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    assert_eq!(world.state().spaces[&space].log.len(), 6);
    assert_rotated(&world, &laptop, &before, &held, "reserve");
}

#[test]
fn a_full_space_is_kept_until_there_is_room_again() {
    let (world, laptop, _, _) = filled();
    // No commit and no reserve is left.
    world.state().limits.space_commits = Some(1);
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let held = read(&world, &laptop);
    let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();

    let error = run(&world, &laptop, &mut rotating).unwrap_err();

    assert_eq!(error, FlowError::Api(ApiError::Refused(Refusal::SpaceFull)));
    assert_eq!(error.remedy(), Remedy::MakeRoom);
    // Not forgotten: the old keys would go on writing.
    let closed = pending(&world, &laptop).unwrap().close();
    assert_eq!(closed, Ok(false));
    assert!(pending(&world, &laptop).is_some());
    world.state().limits.space_commits = None;
    assert_eq!(run(&world, &laptop, &mut rotating), Ok(Rotated::default()));
    assert_rotated(&world, &laptop, &before, &held, "room again");
}

#[test]
fn the_quota_of_a_day_is_waited_for() {
    let (world, laptop, _, _) = filled();
    world.state().limits.daily_commits = Some(0);
    let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();

    let error = run(&world, &laptop, &mut rotating).unwrap_err();

    let wait = std::time::Duration::from_secs(3000);
    assert_eq!(error.remedy(), Remedy::TryAfter(wait));
    world.state().limits.daily_commits = None;
    assert_eq!(run(&world, &laptop, &mut rotating), Ok(Rotated::default()));
}

/// The records of each commit that was sent.
fn sent(world: &World) -> Vec<usize> {
    pushes(world)
        .iter()
        .map(|push| push.records.len())
        .collect()
}

/// The size of the content of a record that takes more than 128 KiB when it is
/// sent.
const LARGE: usize = 100_000;

/// Eight records of one size, in one commit.
fn eight(size: usize) -> (World, Machine) {
    let (world, laptop, _) = account();
    let writer = Writer::of(&world, &laptop);
    let body = vec![7; size];
    let names: Vec<String> = (0..8).map(|number| format!("n{number}")).collect();
    let records: Vec<_> = names
        .iter()
        .map(|name| (name.as_str(), Write::Body(&body)))
        .collect();
    writer.write(&world, &records);

    (world, laptop)
}

/// The next push breaks its connection and is not stored.
fn break_the_next_push(world: &World) {
    let mut before: Option<State> = None;
    let mut once = true;
    world.tamper(move |state, request, reply| {
        if once && request.method == "POST" && request.path.ends_with("/commits") {
            once = false;
            *state = before.clone().unwrap();
            return Reply::dropped();
        }
        before = Some(state.clone());
        reply
    });
}

#[test]
fn a_push_that_does_not_arrive_in_time_is_followed_by_smaller_ones() {
    let (world, laptop) = eight(LARGE);
    // Room for two of the records, not for four.
    world.state().limits.slow_above = Some(300_000);
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let held = read(&world, &laptop);

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()), "{:?}", sent(&world));
    assert_eq!(sent(&world)[..3], [8, 4, 2]);
    assert!(sent(&world)[3..].iter().all(|count| *count <= 2));
    assert_rotated(&world, &laptop, &before, &held, "slow link");
}

#[test]
fn a_push_whose_connection_breaks_is_followed_by_a_smaller_one() {
    let (world, laptop) = eight(LARGE);
    break_the_next_push(&world);

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    assert_eq!(sent(&world)[..2], [8, 4]);
}

/// Every commit takes a place of the space for ever, so a bad connection does
/// not make one of each record.
#[test]
fn a_small_push_whose_connection_breaks_is_not_made_smaller() {
    let (world, laptop) = eight(1);
    break_the_next_push(&world);
    let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();

    let error = run(&world, &laptop, &mut rotating).unwrap_err();

    assert_eq!(error.remedy(), Remedy::TryAgain);
    assert_eq!(run(&world, &laptop, &mut rotating), Ok(Rotated::default()));
    assert_eq!(sent(&world), [8, 8]);
}

#[test]
fn a_chain_with_one_place_left_still_has_its_records_sealed_again() {
    let (world, laptop, _, _) = filled();
    let space = world.space_of();
    let room = world.state().spaces[&space].entries.len() + 1;
    let mut before: Option<State> = None;
    world.tamper(move |state, _, reply| {
        if state.spaces[&space].entries.len() > room {
            *state = before.clone().unwrap();
            return Reply::error(422, "space_full");
        }
        before = Some(state.clone());
        reply
    });

    let error = rotate(&world, &laptop).unwrap_err();

    assert_eq!(error.remedy(), Remedy::MakeRoom);
    let newest = records_key(&world);
    assert_eq!(under_keys(&world.state(), space), [newest].into());
}

#[test]
fn a_push_of_one_record_that_does_not_arrive_ends_the_run() {
    let (world, laptop) = eight(LARGE);
    world.state().limits.slow_above = Some(100);
    let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();

    let error = run(&world, &laptop, &mut rotating).unwrap_err();

    assert_eq!(
        error,
        FlowError::Api(ApiError::Network(NetworkFault::Timeout))
    );
    assert_eq!(sent(&world), [8, 4, 2, 1]);
    assert!(pending(&world, &laptop).is_some());
}

/// The first space in the order of a run cannot take `path_end`.
#[test]
fn a_stuck_space_does_not_keep_the_others_from_their_new_keys() {
    for path_end in ["/commits", "/entries"] {
        let (world, laptop, words, _) = filled();
        let a = world.space_of();
        let b = second_space(&world, &laptop, &words);
        let (stuck, other) = if a < b { (a, b) } else { (b, a) };
        let before = rotated_keys(&world.state(), other);
        let mut kept: Option<State> = None;
        world.tamper(move |state, request, reply| {
            let full = request.method == "POST"
                && request.path.ends_with(path_end)
                && request.path.contains(&stuck.to_string());
            if full {
                *state = kept.clone().unwrap();
                return Reply::error(422, "space_full");
            }
            kept = Some(state.clone());
            reply
        });

        let done = rotate(&world, &laptop);

        assert_eq!(
            done,
            Err(FlowError::Api(ApiError::Refused(Refusal::SpaceFull))),
            "{path_end}"
        );
        let now = rotated_keys(&world.state(), other);
        assert!(now.iter().any(|key| !before.contains(key)), "{path_end}");
    }
}
