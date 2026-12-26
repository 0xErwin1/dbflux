use super::*;

#[test]
fn a_kept_reply_is_sent_again_as_it_was_and_asks_nothing() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    world.tamper(|state, request, reply| {
        if request.method == "PUT" && request.path.ends_with("/reply") {
            state.enrolling.replies.clear();
            return Reply::dropped();
        }
        reply
    });
    run(&world, &laptop, &mut adding).unwrap_err();
    world.honest_again();
    let gets = world.server.seen().len();

    let Approve::Resend(mut again) = begin(&world, &laptop, &code).unwrap() else {
        panic!("expected the kept reply to be sent again");
    };
    assert_eq!(world.server.seen().len(), gets);
    run(&world, &laptop, &mut again).unwrap();

    let sent: Vec<_> = world
        .server
        .seen()
        .into_iter()
        .filter(|r| r.method == "PUT" && r.path.ends_with("/reply"))
        .map(|r| r.body)
        .collect();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0], sent[1]);
    assert!(laptop.host(&world).saved().unwrap().approval().is_some());
    close(&laptop.host(&world)).unwrap();
    assert!(laptop.host(&world).saved().unwrap().approval().is_none());
}

#[test]
fn a_reply_someone_else_left_fails_the_approval_and_adds_nothing() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let compare = comparing(&world, &laptop, &code);
    {
        let mut state = world.state();
        let someone = state.enrolling.requests.values().next().unwrap().clone();
        state.enrolling.replies.insert(someone.request_id, someone);
    }

    let error = run(&world, &laptop, &mut compare.codes_match()).unwrap_err();

    assert_eq!(
        error,
        FlowError::AnsweredByOther {
            added: None,
            also: None
        }
    );
    assert_eq!(posts(&world, "/v1/identity"), 0);
    assert!(laptop.host(&world).saved().unwrap().approval().is_none());
}

#[test]
fn a_stored_reply_that_is_not_the_kept_one_offers_to_revoke_the_device() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let compare = comparing(&world, &laptop, &code);
    // Another reply arrives just before this one is stored.
    world.tamper(move |state, request, reply| {
        if request.method == "PUT" && request.path.ends_with("/reply") {
            let mut other = state.enrolling.replies.values().next().unwrap().clone();
            other.nonce = dbflux_sync_protocol::Nonce::new([1; 24]);
            state.enrolling.replies.insert(other.request_id, other);
            return Reply::error(409, "already_exists");
        }
        reply
    });

    let error = run(&world, &laptop, &mut compare.codes_match()).unwrap_err();

    let added = devices(&world)
        .into_iter()
        .find(|id| *id != laptop.member(&world).device_id)
        .unwrap();
    assert_eq!(
        error,
        FlowError::AnsweredByOther {
            added: Some(added),
            also: None
        }
    );
    assert_eq!(error.remedy(), Remedy::Revoke(added, None));
}

#[test]
fn an_account_with_no_room_for_a_device_says_so() {
    let (world, laptop, _) = account();
    let keys = laptop.keys(&world);
    let me = laptop.member(&world).device_id;
    {
        let mut state = world.state();
        for _ in 0..31 {
            let device = DeviceKeys::generate()
                .unwrap()
                .entry(DeviceId::new(Uuid::new_v4()));
            append_by(&mut state, &keys, me, IdentityOp::AddDevice { device });
        }
    }
    let (_request, code) = requesting(&world, &Machine::default());

    let error = run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &code).codes_match(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        FlowError::Api(ApiError::Refused(Refusal::AccountFull))
    );
    assert_eq!(error.remedy(), Remedy::Stop);
    assert_eq!(world.state().enrolling.replies.len(), 0);
}

#[test]
fn a_third_device_is_added_by_the_second() {
    let (world, laptop, _) = account();
    let phone = join(&world, &laptop);
    let tablet = join(&world, &phone);

    assert_eq!(tablet.open_all(&world), (3, 0));
    assert_same_state(&world, &laptop, &tablet);
}

#[test]
fn a_chain_that_moved_is_pulled_before_the_device_is_added() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let compare = comparing(&world, &laptop, &code);
    let keys = laptop.keys(&world);
    let me = laptop.member(&world).device_id;
    let mut once = true;
    world.tamper(move |state, request, reply| {
        // After the approval pulled, and before it appends.
        if once && request.path.ends_with("/reply") {
            once = false;
            let other = DeviceKeys::generate()
                .unwrap()
                .entry(DeviceId::new(Uuid::new_v4()));
            append_by(state, &keys, me, IdentityOp::AddDevice { device: other });
        }
        reply
    });

    let added = run(&world, &laptop, &mut compare.codes_match()).unwrap();

    assert_eq!(posts(&world, "/v1/identity"), 2);
    assert!(devices(&world).contains(&added.device_id));
    assert_eq!(devices(&world).len(), 3);
}

#[test]
fn a_reply_after_the_request_is_gone_says_the_code_expired() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let compare = comparing(&world, &laptop, &code);
    world.tamper(|state, request, reply| {
        if request.method == "POST" && request.path.ends_with("/key-wraps") {
            state.enrolling.requests.clear();
        }
        reply
    });

    let error = run(&world, &laptop, &mut compare.codes_match()).unwrap_err();

    let added = devices(&world)
        .into_iter()
        .find(|id| *id != laptop.member(&world).device_id)
        .unwrap();
    assert_eq!(error, FlowError::Expired { added: Some(added) });
    assert_eq!(error.remedy(), Remedy::Revoke(added, None));
    assert!(laptop.host(&world).saved().unwrap().approval().is_none());
}

#[test]
fn a_request_for_a_device_id_the_chain_has_is_refused() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let keys = EnrollmentKeys::from_code(&EnrollmentCode::parse(&code).unwrap()).unwrap();
    let request = EnrollmentRequest {
        device: DeviceKeys::generate()
            .unwrap()
            .entry(laptop.member(&world).device_id),
        name: DeviceName::new("thinkpad").unwrap(),
        system: DeviceSystem::Linux,
    };
    let sealed = keys.seal_request(&request).unwrap();
    world
        .state()
        .enrolling
        .requests
        .insert(sealed.request_id, sealed);

    let error = run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &code).codes_match(),
    )
    .unwrap_err();

    assert_eq!(error, FlowError::DeviceRefused);
    assert_eq!(posts(&world, "/v1/identity"), 0);
}

#[test]
fn codes_that_differ_leave_the_approval_of_another_code_alone() {
    let (world, laptop, _) = account();
    let (_first, first) = requesting(&world, &Machine::default());
    let (_second, second) = requesting(&world, &Machine::default());
    let compare = comparing(&world, &laptop, &second);
    run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &first).codes_match(),
    )
    .unwrap();
    let held = laptop.host(&world).saved().unwrap().approval();

    let differ = compare.codes_differ();

    assert_eq!(differ, Ok(None));
    assert_eq!(laptop.host(&world).saved().unwrap().approval(), held);
}

#[test]
fn a_foreign_reply_names_the_device_an_earlier_run_added() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true => Reply::error(503, "busy"),
            false => reply,
        },
    );
    run(&world, &laptop, &mut adding).unwrap_err();
    world.honest_again();
    let added = laptop.host(&world).saved().unwrap().approval().unwrap().1;
    other_request(&world, &code);
    let compare = comparing(&world, &laptop, &code);
    {
        let mut state = world.state();
        let someone = state.enrolling.requests.values().next().unwrap().clone();
        state.enrolling.replies.insert(someone.request_id, someone);
    }

    let error = run(&world, &laptop, &mut compare.codes_match()).unwrap_err();

    assert_eq!(
        error,
        FlowError::AnsweredByOther {
            added: Some(added),
            also: None
        }
    );
}

/// Loses the answer to the reply, so that it stays kept.
fn drop_the_reply(world: &World) {
    world.tamper(|_, request, reply| {
        match (request.method.as_str(), request.path.ends_with("/reply")) {
            ("PUT", true) => Reply::dropped(),
            _ => reply,
        }
    });
}

#[test]
fn lost_keys_are_told_when_the_kept_reply_is_sent_again() {
    let (world, laptop, words) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let bad = introduce_behind(
        &mut world.state(),
        &laptop.keys(&world),
        laptop.member(&world).device_id,
        &recovery_of(&words),
        Some(KeyCommitment::new([9; 32])),
    );
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    drop_the_reply(&world);
    run(&world, &laptop, &mut adding).unwrap_err();
    world.honest_again();

    let Approve::Resend(mut again) = begin(&world, &laptop, &code).unwrap() else {
        panic!("expected the kept reply to be sent again");
    };
    let added = run(&world, &laptop, &mut again).unwrap();

    assert_eq!(added.unopened.len(), 1);
    assert_eq!(added.unopened[0].key_id, bad);
}

#[test]
fn a_second_approval_waits_for_the_first() {
    let (world, laptop, _) = account();
    let (_first, first) = requesting(&world, &Machine::default());
    let (_second, second) = requesting(&world, &Machine::default());
    let early = comparing(&world, &laptop, &second);
    let mut adding = comparing(&world, &laptop, &first).codes_match();
    drop_the_reply(&world);
    run(&world, &laptop, &mut adding).unwrap_err();
    world.honest_again();
    let held = laptop.host(&world).saved().unwrap().approval();

    let refused = begin(&world, &laptop, &second).unwrap_err();
    let ran = run(&world, &laptop, &mut early.codes_match()).unwrap_err();

    assert_eq!(refused, FlowError::ApprovalPending);
    assert_eq!(ran, FlowError::ApprovalPending);
    assert_eq!(refused.remedy(), Remedy::CloseApproval);
    assert_eq!(laptop.host(&world).saved().unwrap().approval(), held);
    assert_eq!(devices(&world).len(), 2);
    run(&world, &laptop, &mut adding).unwrap();
    assert_eq!(close(&laptop.host(&world)), Ok(held.map(|held| held.1)));
    comparing(&world, &laptop, &second);
}

/// Runs `at_save` just before the save number `at`, counted from 0.
struct Raced {
    inner: std::sync::Arc<MemoryFlows>,
    saves: std::sync::atomic::AtomicUsize,
    at: usize,
    at_save: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl crate::FlowStore for Raced {
    fn load(&self) -> Result<crate::Saved, crate::StoreError> {
        self.inner.load()
    }

    fn save(&self, base: &crate::Saved, saved: &crate::Saved) -> Result<(), crate::StoreError> {
        if self.saves.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == self.at {
            let hook = self.at_save.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }

        self.inner.save(base, saved)
    }
}

#[test]
fn two_windows_on_one_code_send_one_reply() {
    for at in 0..2 {
        let (world, laptop, _) = account();
        let (_request, code) = requesting(&world, &Machine::default());
        let world = std::sync::Arc::new(world);
        let laptop = std::sync::Arc::new(laptop);
        let second = std::sync::Arc::new(std::sync::Mutex::new(None));
        let (w, l, c, out) = (world.clone(), laptop.clone(), code.clone(), second.clone());
        let store = std::sync::Arc::new(Raced {
            inner: laptop.flows.clone(),
            saves: Default::default(),
            at,
            at_save: std::sync::Mutex::new(Some(Box::new(move || {
                let added = run(&w, &l, &mut comparing(&w, &l, &c).codes_match()).unwrap();
                *out.lock().unwrap() = Some(added.check_code.to_string());
            }))),
        });
        let host = Host::new(
            world.client.clone(),
            "stable",
            laptop.keyring.clone(),
            store,
        );
        let mut session = laptop.session(&world);
        let Approve::Compare(compare) = start(host, &mut session, &code).unwrap() else {
            panic!("expected a request to compare");
        };
        let mut adding = compare.codes_match();
        let mut replica = laptop.replica(&world);

        let first = adding.run(&mut replica, &mut session).or_else(|error| {
            assert!(matches!(error, FlowError::Store(_)), "{at}: {error:?}");
            adding.run(&mut laptop.replica(&world), &mut session)
        });

        let second = second.lock().unwrap().clone();
        assert_eq!(Some(first.unwrap().check_code.to_string()), second, "{at}");
        assert_eq!(devices(&world).len(), 2);
    }
}

#[test]
fn a_key_introduced_in_every_round_is_passed_or_told() {
    let (world, laptop, words) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let (keys, me) = (laptop.keys(&world), laptop.member(&world).device_id);
    let recovery = recovery_of(&words);
    let compare = comparing(&world, &laptop, &code);
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path.ends_with("/key-wraps") {
            introduce_behind(state, &keys, me, &recovery, None);
        }
        reply
    });

    let added = run(&world, &laptop, &mut compare.codes_match()).unwrap();

    let state = world.state();
    let total = state.spaces[&space_of(&state)].chain.unretired_keys().len();
    let passed = wraps_to_device(&state, added.device_id);
    assert_eq!(total, passed + added.unopened.len());
    assert!(
        added
            .unopened
            .iter()
            .all(|lost| lost.fault == KeyFault::NotPassed)
    );
}

/// Revokes `device_id` in the name of the laptop.
fn revoke(world: &World, laptop: &Machine, device_id: DeviceId) {
    let keys = laptop.keys(world);
    let me = laptop.member(world).device_id;
    let mut state = world.state();
    let cutoffs = state.cutoffs();
    let op = IdentityOp::RevokeDevice {
        device_id,
        wipe: false,
        cutoffs,
    };
    append_by(&mut state, &keys, me, op);
}

#[test]
fn a_device_revoked_between_two_runs_gets_no_reply() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true => Reply::error(503, "busy"),
            false => reply,
        },
    );
    run(&world, &laptop, &mut adding).unwrap_err();
    world.honest_again();
    let device_id = laptop.host(&world).saved().unwrap().approval().unwrap().1;
    revoke(&world, &laptop, device_id);

    let error = run(&world, &laptop, &mut adding).unwrap_err();

    assert_eq!(error, FlowError::DeviceRefused);
    assert_eq!(error.remedy(), Remedy::StartOver);
    assert_eq!(world.state().enrolling.replies.len(), 0);
}

#[test]
fn a_request_gone_after_the_device_was_added_names_it() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true => Reply::error(503, "busy"),
            false => reply,
        },
    );
    run(&world, &laptop, &mut adding).unwrap_err();
    world.honest_again();
    world.state().enrolling.requests.clear();
    let added = laptop.host(&world).saved().unwrap().approval().unwrap().1;

    let error = begin(&world, &laptop, &code).unwrap_err();

    assert_eq!(error, FlowError::Expired { added: Some(added) });
    assert!(laptop.host(&world).saved().unwrap().approval().is_none());
}

#[test]
fn a_second_device_under_one_code_stops_the_approval_and_names_the_first() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    world.tamper(
        |_, request, reply| match request.path.ends_with("/key-wraps") {
            true => Reply::error(503, "busy"),
            false => reply,
        },
    );
    run(&world, &laptop, &mut adding).unwrap_err();
    world.honest_again();
    let first = laptop.host(&world).saved().unwrap().approval().unwrap().1;
    let (_, second) = other_request(&world, &code);

    let error = run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &code).codes_match(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        FlowError::AnsweredByOther {
            added: Some(first),
            also: None
        }
    );
    assert_eq!(error.remedy(), Remedy::Revoke(first, None));
    assert!(!devices(&world).contains(&second));
    assert!(laptop.host(&world).saved().unwrap().approval().is_none());
}

#[test]
fn a_kept_reply_about_another_device_is_not_sent() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut first_adding = comparing(&world, &laptop, &code).codes_match();
    let (_, second) = other_request(&world, &code);
    let mut second_adding = comparing(&world, &laptop, &code).codes_match();
    drop_the_reply(&world);
    run(&world, &laptop, &mut first_adding).unwrap_err();
    world.honest_again();
    let first = laptop.host(&world).saved().unwrap().approval().unwrap().1;
    let replies = world.server.count("PUT", &reply_path(&world));

    let error = run(&world, &laptop, &mut second_adding).unwrap_err();

    assert_eq!(
        error,
        FlowError::AnsweredByOther {
            added: Some(first),
            also: None
        }
    );
    assert_eq!(world.server.count("PUT", &reply_path(&world)), replies);
    assert!(!devices(&world).contains(&second));
}

/// Where the reply of the only request is put.
fn reply_path(world: &World) -> String {
    world
        .server
        .seen()
        .into_iter()
        .map(|request| request.path)
        .find(|path| path.ends_with("/reply"))
        .unwrap()
}

/// Approves the request under `code` in another window, up to the sent reply.
fn approve_in_another_window(world: &World, laptop: &Machine, code: &str) -> Added {
    run(
        world,
        laptop,
        &mut comparing(world, laptop, code).codes_match(),
    )
    .unwrap()
}

/// Runs `adding` while `hook` acts at one append of its copy, which is its own,
/// so that only the flow store is shared with the hook. The first append is the
/// pull before the approval is saved, the second the one after the device was
/// added.
fn overtaken_at(
    world: &World,
    laptop: &Machine,
    append: usize,
    adding: &mut Adding,
    hook: impl FnOnce() + Send + 'static,
) -> Result<Added, FlowError> {
    let own = MemoryStore::default();
    own.set(laptop.copy.messages());
    let copy = HookedCopy::new(own, At::Append(append), hook);
    let mut replica = laptop
        .host(world)
        .replica(laptop.member(world), copy)
        .unwrap();

    adding.run(&mut replica, &mut laptop.session(world))
}

#[test]
fn a_reply_that_another_window_kept_is_the_one_that_stays() {
    for append in 0..2 {
        let (world, laptop, _) = account();
        let (_request, code) = requesting(&world, &Machine::default());
        let world = std::sync::Arc::new(world);
        let laptop = std::sync::Arc::new(laptop);
        let shown = std::sync::Arc::new(std::sync::Mutex::new(None));
        let mut adding = comparing(&world, &laptop, &code).codes_match();
        let (w, l, c, out) = (world.clone(), laptop.clone(), code.clone(), shown.clone());

        let added = overtaken_at(&world, &laptop, append, &mut adding, move || {
            let added = approve_in_another_window(&w, &l, &c);
            *out.lock().unwrap() = Some(added.check_code.to_string());
        });

        let shown = shown.lock().unwrap().clone();
        assert_eq!(
            added.map(|added| Some(added.check_code.to_string())),
            Ok(shown),
            "append {append}"
        );
        assert_eq!(devices(&world).len(), 2);
    }
}

#[test]
fn another_window_that_approved_another_device_stops_this_one() {
    for append in 0..2 {
        let (world, laptop, _) = account();
        let (_request, code) = requesting(&world, &Machine::default());
        let before = devices(&world);
        let world = std::sync::Arc::new(world);
        let laptop = std::sync::Arc::new(laptop);
        let other = std::sync::Arc::new(std::sync::Mutex::new(None));
        let mut adding = comparing(&world, &laptop, &code).codes_match();
        let (w, l, c, out) = (world.clone(), laptop.clone(), code.clone(), other.clone());

        let error = overtaken_at(&world, &laptop, append, &mut adding, move || {
            if append > 0 {
                // What this window saved is closed there first.
                close(&l.host(&w)).unwrap();
            }
            other_request(&w, &c);
            *out.lock().unwrap() = Some(approve_in_another_window(&w, &l, &c));
            // The server takes the reply of this window, if it sends one.
            w.state().enrolling.replies.clear();
        })
        .unwrap_err();

        let other = other.lock().unwrap().as_ref().unwrap().device_id;
        // Once this window added its device, it is named too.
        let also = devices(&world)
            .into_iter()
            .find(|device| *device != other && !before.contains(device));
        assert_eq!(also.is_some(), append == 1);
        assert_eq!(
            error,
            FlowError::AnsweredByOther {
                added: Some(other),
                also
            },
            "append {append}"
        );
        assert!(
            world.state().enrolling.replies.is_empty(),
            "append {append}"
        );
        assert_eq!(devices(&world).len(), 2 + append, "append {append}");
    }
}

/// An approval of another code, as another window would save it.
fn saved_meanwhile(world: &World) -> crate::flow::ApprovalRecord {
    let (_request, code) = requesting(world, &Machine::default());
    let code = EnrollmentCode::parse(&code).unwrap();

    crate::flow::ApprovalRecord {
        request_id: EnrollmentKeys::from_code(&code).unwrap().request_id(),
        device: DeviceKeys::generate()
            .unwrap()
            .entry(DeviceId::new(Uuid::new_v4())),
        reply: None,
        unopened: Vec::new(),
    }
}

/// Saves `record` over whatever approval is held.
fn replace_approval(host: &Host, record: crate::flow::ApprovalRecord) {
    host.update(|saved| {
        saved.approval = Some(record);
        Ok(())
    })
    .unwrap();
}

#[derive(Debug, Clone, Copy)]
enum ClosedBy {
    RequestGone,
    ForeignReply,
    ReplyRefused,
    ReplyExists,
}

#[test]
fn an_approval_that_ends_by_itself_leaves_another_one_alone() {
    for by in [
        ClosedBy::RequestGone,
        ClosedBy::ForeignReply,
        ClosedBy::ReplyRefused,
        ClosedBy::ReplyExists,
    ] {
        let (world, laptop, _) = account();
        let (_request, code) = requesting(&world, &Machine::default());
        let other = saved_meanwhile(&world);
        let mut adding = comparing(&world, &laptop, &code).codes_match();
        if matches!(by, ClosedBy::RequestGone) {
            world.tamper(
                |_, request, reply| match request.path.ends_with("/key-wraps") {
                    true => Reply::error(503, "busy"),
                    false => reply,
                },
            );
            run(&world, &laptop, &mut adding).unwrap_err();
            world.honest_again();
            world.state().enrolling.requests.clear();
        }
        let host = laptop.host(&world);
        let meanwhile = other.clone();
        world.tamper(move |state, request, reply| {
            let at_reply = request.path.ends_with("/reply");
            let answer = match (by, request.method.as_str(), at_reply) {
                (ClosedBy::RequestGone, "GET", false) if request.path.contains("/enrollments/") => {
                    reply
                }
                (ClosedBy::ForeignReply, "GET", true) => {
                    let theirs = state.enrolling.requests.values().next().unwrap();
                    Reply::json(serde_json::to_value(theirs).unwrap())
                }
                (ClosedBy::ReplyRefused, "PUT", true) => Reply::error(404, "not_found"),
                (ClosedBy::ReplyExists, "PUT", true) => {
                    let theirs = state.enrolling.requests.values().next().unwrap().clone();
                    for kept in state.enrolling.replies.values_mut() {
                        *kept = theirs.clone();
                    }
                    Reply::error(409, "already_exists")
                }
                _ => return reply,
            };
            replace_approval(&host, meanwhile.clone());
            answer
        });

        let error = match by {
            ClosedBy::RequestGone => begin(&world, &laptop, &code).map(|_| ()).unwrap_err(),
            _ => run(&world, &laptop, &mut adding).map(|_| ()).unwrap_err(),
        };

        assert!(
            matches!(
                error,
                FlowError::Expired { .. } | FlowError::AnsweredByOther { .. }
            ),
            "{by:?}: {error:?}"
        );
        assert_eq!(
            laptop.host(&world).saved().unwrap().approval(),
            Some((other.request_id, other.device.device_id)),
            "{by:?}"
        );
    }
}

#[test]
fn a_second_device_under_one_code_names_the_first_that_the_chain_has_not_yet() {
    let (world, laptop, _) = account();
    let (_request, code) = requesting(&world, &Machine::default());
    let mut adding = comparing(&world, &laptop, &code).codes_match();
    // The addition of the first device is lost on its way: it may still arrive.
    world.tamper(move |state, request, reply| {
        if request.method == "POST" && request.path == "/v1/identity" {
            state.entries.truncate(1);
            state.identity =
                dbflux_sync_verify::IdentityChain::genesis(state.account_id, &state.entries[0])
                    .unwrap();
            return Reply::dropped();
        }
        reply
    });
    run(&world, &laptop, &mut adding).unwrap_err();
    world.honest_again();
    let first = laptop.host(&world).saved().unwrap().approval().unwrap().1;
    assert!(!devices(&world).contains(&first));
    let (_, second) = other_request(&world, &code);

    let error = run(
        &world,
        &laptop,
        &mut comparing(&world, &laptop, &code).codes_match(),
    )
    .unwrap_err();

    assert_eq!(
        error,
        FlowError::AnsweredByOther {
            added: Some(first),
            also: None
        }
    );
    assert_eq!(error.remedy(), Remedy::Revoke(first, None));
    assert!(!devices(&world).contains(&second));
    assert!(laptop.host(&world).saved().unwrap().approval().is_none());
}
