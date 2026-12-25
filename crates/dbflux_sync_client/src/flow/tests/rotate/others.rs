//! What other devices and the server do in the middle of a rotation.

use dbflux_sync_protocol::IdentityOp;

use super::*;
use crate::{
    ApiError, ServerFault,
    test_support::{Reply, Request},
};

/// `hook` runs on the server once, after it answered the first request of this
/// kind and before the next one.
pub(super) fn after_answering(
    world: &World,
    method: &'static str,
    path_end: &'static str,
    hook: impl FnOnce(&mut State) + Send + 'static,
) {
    let mut hook = Some(hook);
    world.tamper(move |state, request: &Request, reply| {
        if request.method == method
            && request.path.ends_with(path_end)
            && let Some(hook) = hook.take()
        {
            hook(state);
        }
        reply
    });
}

/// Runs a rotation of the laptop in which `meanwhile` happens once its pull of
/// number `pull` is verified: 1 is before the new key, 2 after it.
fn rotate_while(
    world: &World,
    laptop: &Machine,
    pull: usize,
    meanwhile: impl FnOnce() + Send + 'static,
) -> Result<Rotated, FlowError> {
    let mut rotating = begin(world, laptop, Scope::Account)?;
    let copy = HookedCopy::new(laptop.copy.clone(), At::Append(pull - 1), meanwhile);
    let mut replica = laptop
        .host(world)
        .replica(laptop.member(world), copy)
        .unwrap();

    rotating.run(&mut replica, &mut laptop.session(world), |_| {})
}

/// What another device does, in a world shared with its thread.
fn shared(world: World) -> Arc<World> {
    Arc::new(world)
}

#[test]
fn a_newer_version_written_meanwhile_is_rewritten_and_never_overwritten() {
    for write in [Write::Body(b"newest"), Write::Delete] {
        let (world, laptop, _, writer) = filled();
        let space = world.space_of();
        let before = rotated_keys(&world.state(), space);
        let record = writer.record_id(space, "one");
        after_answering(&world, "POST", "/envelopes/read", move |state| {
            // The other device saw the new key.
            let wraps = opened(state, writer.device, &writer.keys);
            let writer = Writer {
                spaces: wraps,
                ..writer
            };
            writer.push(state, space, &[("one", write)]);
        });

        let done = rotate(&world, &laptop);

        assert_eq!(done, Ok(Rotated::default()));
        let held = read(&world, &laptop);
        let (_, deleted, body) = held[&record].clone().unwrap();
        match write {
            Write::Delete => assert!(deleted && body.is_empty()),
            _ => assert_eq!(body, b"newest"),
        }
        world.honest_again();
        assert_rotated(&world, &laptop, &before, &held, "written meanwhile");
    }
}

#[test]
fn a_record_added_under_the_old_key_meanwhile_is_rewritten_too() {
    let (world, laptop, _, writer) = filled();
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let record = writer.record_id(space, "late");
    // After the pull, before the new key reaches the server.
    after_answering(&world, "GET", "/key-wraps", move |state| {
        writer.push(state, space, &[("late", Write::Body(b"late"))]);
    });

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    let held = read(&world, &laptop);
    assert_eq!(held[&record].clone().unwrap().2, b"late");
    assert_eq!(held.len(), 4);
    assert_rotated(&world, &laptop, &before, &held, "added meanwhile");
}

#[test]
fn two_devices_that_rotate_at_once_end_with_one_key_and_nothing_lost() {
    for pull in 1..=4 {
        let (world, laptop, _, _) = filled();
        let phone = join(&world, &laptop);
        let space = world.space_of();
        let before = rotated_keys(&world.state(), space);
        let held = read(&world, &laptop);
        let world = shared(world);
        let other = Arc::clone(&world);
        let phone = Arc::new(phone);
        let rotating_phone = Arc::clone(&phone);

        let done = rotate_while(&world, &laptop, pull, move || {
            assert_eq!(rotate(&other, &rotating_phone), Ok(Rotated::default()));
        });

        let context = format!("other rotation at pull {pull}");
        assert_eq!(done, Ok(Rotated::default()), "{context}");
        assert_rotated(&world, &laptop, &before, &held, &context);
        assert_eq!(read(&world, &phone), held, "{context}");
        assert!(pending(&world, &laptop).is_none(), "{context}");
    }
}

#[test]
fn a_device_added_meanwhile_gets_the_new_keys() {
    for pull in 1..=3 {
        let (world, laptop, _, _) = filled();
        let phone = join(&world, &laptop);
        let held = read(&world, &laptop);
        let world = shared(world);
        let other = Arc::clone(&world);
        let tablet = Arc::new(Mutex::new(None));
        let joined = Arc::clone(&tablet);

        let done = rotate_while(&world, &laptop, pull, move || {
            *joined.lock().unwrap() = Some(join(&other, &phone));
        });

        assert_eq!(done, Ok(Rotated::default()), "joined at pull {pull}");
        let tablet = tablet.lock().unwrap().take().unwrap();
        assert_eq!(read(&world, &tablet), held, "joined at pull {pull}");
    }
}

#[test]
fn words_changed_meanwhile_recover_the_new_keys() {
    for pull in 1..=3 {
        let (world, laptop, old, _) = filled();
        let phone = join(&world, &laptop);
        let held = read(&world, &laptop);
        let space = world.space_of();
        let before = rotated_keys(&world.state(), space);
        let world = shared(world);
        let other = Arc::clone(&world);
        let words = Arc::new(Mutex::new(String::new()));
        let new = Arc::clone(&words);

        let done = rotate_while(&world, &laptop, pull, move || {
            let (mut changing, words) = super::super::change::changing(&other, &phone, &old);
            super::super::change::run(&other, &phone, &mut changing).unwrap();
            changing.close().unwrap();
            *new.lock().unwrap() = words;
        });

        let context = format!("words changed at pull {pull}");
        assert_eq!(done, Ok(Rotated::default()), "{context}");
        assert_rotated(&world, &laptop, &before, &held, &context);
        let recovered = Machine::default();
        let recovery =
            crate::flow::recover::start(recovered.host(&world), EMAIL, &words.lock().unwrap())
                .unwrap()
                .run(&recovered.copy)
                .unwrap();
        assert_eq!(recovery.unopened, Vec::new(), "{context}");
        assert_eq!(read(&world, &recovered), held, "{context}");
    }
}

fn revoke_behind(state: &mut State, keys: &DeviceKeys, signer: DeviceId, target: DeviceId) {
    let cutoffs = state.cutoffs();
    let op = IdentityOp::RevokeDevice {
        device_id: target,
        wipe: false,
        cutoffs,
    };
    append_by(state, keys, signer, op);
}

#[test]
fn a_device_revoked_meanwhile_is_left_behind_by_a_newer_key() {
    for (method, path) in [("GET", "/key-wraps"), ("POST", "/envelopes/read")] {
        let (world, laptop, _, _) = filled();
        let phone = join(&world, &laptop);
        let held = read(&world, &laptop);
        let space = world.space_of();
        let before = rotated_keys(&world.state(), space);
        let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
        let gone = phone.member(&world).device_id;
        after_answering(&world, method, path, move |state| {
            revoke_behind(state, &keys, me, gone);
        });

        let done = rotate(&world, &laptop);

        assert_eq!(done, Ok(Rotated::default()), "{path}");
        world.honest_again();
        assert_rotated(&world, &laptop, &before, &held, path);
        let state = world.state();
        let revocation = state.identity.newest_revocation_seq().unwrap();
        for (key_id, _) in rotated_keys(&state, space) {
            let introduced = state.spaces[&space].chain.introducing_identity_seq(&key_id);
            assert!(introduced.unwrap() >= revocation, "{path}");
        }
    }
}

#[test]
fn a_device_revoked_in_the_middle_of_its_rotation_is_told() {
    let (world, laptop, _, _) = filled();
    let phone = join(&world, &laptop);
    let space = world.space_of();
    let (keys, me) = (phone.keys(&world), phone.member(&world).device_id);
    let gone = laptop.member(&world).device_id;
    after_answering(&world, "POST", "/envelopes/read", move |state| {
        revoke_behind(state, &keys, me, gone);
    });

    let done = rotate(&world, &laptop);

    assert_eq!(done, Err(FlowError::Revoked));
    // The new records and audit keys are there, and nothing was retired.
    assert_eq!(rotated_keys(&world.state(), space).len(), 4);
    assert!(pending(&world, &laptop).is_some());
}

#[test]
fn a_write_the_server_takes_and_never_shows_stops_the_run() {
    for path_end in ["/entries", "/commits"] {
        let (world, laptop, _, _) = filled();
        let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();
        let mut before: Option<State> = None;
        world.tamper(move |state, request, reply| {
            if request.method == "POST" && request.path.ends_with(path_end) {
                *state = before.clone().unwrap();
                return reply;
            }
            before = Some(state.clone());
            reply
        });

        let done = run(&world, &laptop, &mut rotating);

        assert_eq!(
            done,
            Err(FlowError::Api(ApiError::Server(ServerFault::Unexpected))),
            "{path_end}"
        );
        // The audit key of the account, the new keys and one commit.
        assert!(
            entry_posts(&world) + pushes(&world).len() <= 4,
            "{path_end}"
        );
        assert!(pending(&world, &laptop).is_some());
    }
}

#[test]
fn a_server_that_keeps_refusing_ends_the_run() {
    let (world, laptop, _, _) = filled();
    let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();
    let mut before: Option<State> = None;
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path.ends_with("/commits") {
            *state = before.clone().unwrap();
            return Reply::error(422, "rejected");
        }
        before = Some(state.clone());
        reply
    });

    let done = run(&world, &laptop, &mut rotating);

    assert_eq!(
        done,
        Err(FlowError::Api(ApiError::Refused(crate::Refusal::Rejected)))
    );
    assert_eq!(pushes(&world).len(), 4);
}

#[test]
fn a_newer_version_written_between_any_two_requests_is_kept() {
    for nth in 1.. {
        let (world, laptop, _, writer) = filled();
        let space = world.space_of();
        let before = rotated_keys(&world.state(), space);
        let record = writer.record_id(space, "one");
        let mut left = nth;
        let written = Arc::new(Mutex::new(false));
        let done_writing = Arc::clone(&written);
        world.tamper(move |state, request, reply| {
            let read = request.method == "GET" && request.path.ends_with("/key-wraps");
            if read && left > 0 {
                left -= 1;
                if left == 0 {
                    // The other device has seen whatever key is newest.
                    let spaces = opened(state, writer.device, &writer.keys);
                    let writer = Writer {
                        device: writer.device,
                        keys: DeviceKeys::import(&writer.keys.export()).unwrap(),
                        spaces,
                    };
                    writer.push(state, space, &[("one", Write::Body(b"newest"))]);
                    *done_writing.lock().unwrap() = true;
                }
            }
            reply
        });

        let done = rotate(&world, &laptop);

        world.honest_again();
        if !*written.lock().unwrap() {
            assert!(nth > 4, "{nth}");
            break;
        }
        assert_eq!(done, Ok(Rotated::default()), "read {nth}");
        let held = read(&world, &laptop);
        assert_eq!(held[&record].clone().unwrap().2, b"newest", "read {nth}");
        // A write after the run ended is under the new key.
        assert_rotated(&world, &laptop, &before, &held, &format!("read {nth}"));
    }
}

#[test]
fn a_server_that_keeps_back_the_wraps_of_new_keys_ends_the_run() {
    let (world, laptop, _, _) = filled();
    let space = world.space_of();
    let before: Vec<_> = world.state().spaces[&space].chain.unretired_keys();
    world.tamper(move |_, request, reply| {
        if !(request.method == "GET" && request.path.ends_with("/key-wraps")) {
            return reply;
        }
        let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let wraps: Vec<KeyWrap> = serde_json::from_value(body["key_wraps"].clone()).unwrap();
        let old: Vec<_> = wraps
            .into_iter()
            .filter(|wrap| before.iter().any(|(key_id, _)| *key_id == wrap.key_id))
            .collect();
        Reply::json(serde_json::json!({ "key_wraps": old }))
    });
    let posted = entry_posts(&world);

    let done = rotate(&world, &laptop);

    assert_eq!(
        done,
        Err(FlowError::Api(ApiError::Server(ServerFault::Unexpected)))
    );
    assert_eq!(entry_posts(&world) - posted, 3);
    assert!(pushes(&world).is_empty());
}

#[test]
fn a_version_the_server_claims_and_never_shows_is_withheld() {
    let (world, laptop, _, writer) = filled();
    let space = world.space_of();
    let record = writer.record_id(space, "one");
    world.tamper(move |_, request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let claimed = serde_json::to_value(record).unwrap();
        for envelope in body["records"].as_array_mut().unwrap() {
            if envelope["record_id"] == claimed {
                envelope["version"] = 9.into();
            }
        }
        Reply::json(body)
    });

    let done = rotate(&world, &laptop).unwrap();

    assert_eq!(
        done.withheld,
        vec![crate::flow::rotate::RecordAt {
            space_id: space,
            record_id: record
        }]
    );
    assert_eq!(done.kept.len(), 1);
}

#[test]
fn what_becomes_due_while_a_run_ends_is_done_too() {
    let (world, laptop, _, _) = filled();
    let space = world.space_of();
    let host = laptop.host(&world);
    let mut once = true;
    world.tamper(move |state, request, reply| {
        if once && request.method == "POST" && request.path.ends_with("/key-wraps") {
            once = false;
            let head = state.spaces[&space].chain.head().seq;
            host.update(|saved| {
                saved.rotation.as_mut().unwrap().space(space, head);
                Ok(())
            })
            .unwrap();
        }
        reply
    });
    let posted = entry_posts(&world);

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    // Two keys introduced and two retired, twice.
    assert_eq!(entry_posts(&world) - posted, 8);
    assert!(pending(&world, &laptop).is_none());
}

/// The other rotation ends between a pull and the read of the wraps, where the
/// wraps of the keys it retired are not given any more.
#[test]
fn another_device_that_ends_the_same_rotation_leaves_nothing_told_unreadable() {
    for pull in 1..=9 {
        let (world, laptop, _, _) = filled();
        let phone = join(&world, &laptop);
        let mut theirs = begin(&world, &phone, Scope::Account).unwrap();
        let world = shared(world);
        let other = Arc::clone(&world);

        let done = rotate_while(&world, &laptop, pull, move || {
            assert_eq!(run(&other, &phone, &mut theirs), Ok(Rotated::default()));
        });

        assert_eq!(done, Ok(Rotated::default()), "pull {pull}");
        assert!(pending(&world, &laptop).is_none(), "pull {pull}");
    }
}

/// Also one that only the last pull of the run brings.
#[test]
fn a_run_ends_with_no_key_older_than_a_revocation_it_has_read() {
    for pull in 1..=9 {
        let (world, laptop, _, _) = filled();
        let phone = join(&world, &laptop);
        let space = world.space_of();
        let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
        let gone = phone.member(&world).device_id;
        let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();
        let world = shared(world);
        let other = Arc::clone(&world);
        let copy = HookedCopy::new(laptop.copy.clone(), At::Append(pull - 1), move || {
            revoke_behind(&mut other.state(), &keys, me, gone);
        });
        let mut replica = laptop
            .host(&world)
            .replica(laptop.member(&world), copy)
            .unwrap();

        let done = rotating.run(&mut replica, &mut laptop.session(&world), |_| {});

        assert_eq!(done, Ok(Rotated::default()), "pull {pull}");
        let identity = replica.identity().unwrap();
        let Some(revocation) = identity.newest_revocation_seq() else {
            continue;
        };
        let state = world.state();
        for (key_id, _) in rotated_keys(&state, space) {
            let introduced = state.spaces[&space].chain.introducing_identity_seq(&key_id);
            assert!(introduced.unwrap() >= revocation, "pull {pull}");
        }
    }
}

#[test]
fn a_server_whose_heads_move_for_ever_ends_the_run() {
    let (world, laptop, _, writer) = filled();
    let space = world.space_of();
    let mut rotating = begin(&world, &laptop, Scope::Account).unwrap();
    let before = rotated_keys(&world.state(), space);
    let mut written = 0;
    world.tamper(move |state, request, reply| {
        // Once the old keys are retired, so that no write of the run is refused.
        let ending = !rotated_keys(state, space)
            .iter()
            .any(|key| before.contains(key));
        // The server gives up after many, so that a run that never ends fails.
        if ending && request.path == "/v1/heads" && written < 40 {
            written += 1;
            let writer = Writer {
                device: writer.device,
                keys: DeviceKeys::import(&writer.keys.export()).unwrap(),
                spaces: opened(state, writer.device, &writer.keys),
            };
            writer.push(
                state,
                space,
                &[(&format!("new{written}"), Write::Body(b"x"))],
            );
        }
        reply
    });

    let error = run(&world, &laptop, &mut rotating).unwrap_err();

    assert_eq!(error, FlowError::StillChanging);
    assert_eq!(error.remedy(), crate::Remedy::TryAgain);
    assert!(pending(&world, &laptop).is_some());
    world.honest_again();
    assert_eq!(run(&world, &laptop, &mut rotating), Ok(Rotated::default()));
}

/// The server answers the first read of envelopes with one of `record` that
/// does not pass, and `then` happens.
fn spoil_once(world: &World, record: RecordId, then: impl FnOnce(&mut State) + Send + 'static) {
    let mut then = Some(then);
    world.tamper(move |state, request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let Some(then) = then.take() else {
            return reply;
        };
        let mut body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
        let id = serde_json::to_value(record).unwrap();
        for envelope in body["records"].as_array_mut().unwrap() {
            if envelope["record_id"] == id {
                let nonce = dbflux_sync_protocol::Nonce::new([1; 24]);
                envelope["nonce"] = serde_json::to_value(nonce).unwrap();
            }
        }
        then(state);
        Reply::json(body)
    });
}

/// Writes the next version of "one" as the server has the keys now.
fn write_one(state: &mut State, writer: Writer, space: SpaceId) {
    let writer = Writer {
        spaces: opened(state, writer.device, &writer.keys),
        ..writer
    };
    writer.push(state, space, &[("one", Write::Body(b"next"))]);
}

#[test]
fn a_version_that_was_withheld_and_replaced_is_not_told() {
    let (world, laptop, _, writer) = filled();
    let space = world.space_of();
    let record = writer.record_id(space, "one");
    spoil_once(&world, record, move |state| write_one(state, writer, space));

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    assert!(pending(&world, &laptop).is_none());
}

/// What is set aside is one version: a newer one is sealed again when its key
/// becomes old too.
#[test]
fn a_newer_version_of_a_record_set_aside_is_sealed_again() {
    let (world, laptop, _, writer) = filled();
    let space = world.space_of();
    let before = rotated_keys(&world.state(), space);
    let record = writer.record_id(space, "one");
    let host = laptop.host(&world);
    spoil_once(&world, record, move |state| {
        write_one(state, writer, space);
        let head = state.spaces[&space].chain.head().seq;
        host.update(|saved| {
            saved.rotation.as_mut().unwrap().space(space, head);
            Ok(())
        })
        .unwrap();
    });

    let done = rotate(&world, &laptop);

    assert_eq!(done, Ok(Rotated::default()));
    world.honest_again();
    let held = read(&world, &laptop);
    assert_eq!(held[&record].clone().unwrap().2, b"next");
    assert_rotated(&world, &laptop, &before, &held, "replaced");
}
