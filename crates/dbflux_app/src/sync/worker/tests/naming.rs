use std::sync::atomic::{AtomicUsize, Ordering};

use dbflux_storage::GateState;
use dbflux_sync::Engine;
use dbflux_sync_client::{
    flow::rotate,
    records::Records,
    test_support::{Reply, World, account},
};
use dbflux_sync_protocol::{
    CollectionName, DeviceId, DeviceName, DeviceSystem, LocalId, RecordHeader, RecordId,
};

use super::*;
use crate::sync::worker::{FlowKind, Reason};

/// What another device of the account reads of the names.
fn named(rig: &Rig, peer: &mut Peer, device: DeviceId) -> Option<String> {
    let mut replica = peer.machine.replica(&rig.world);
    let mut session = peer.machine.session(&rig.world);
    let names = peer
        .engine
        .device_names(&mut replica, &mut session)
        .expect("names");

    names.get(&device).map(|info| info.name.as_str().to_owned())
}

fn give_name(rig: &Rig, peer: &mut Peer, name: &str) {
    let mut replica = peer.machine.replica(&rig.world);
    let mut session = peer.machine.session(&rig.world);
    let name = DeviceName::new(name).expect("name");
    peer.engine
        .name_device(&mut replica, &mut session, &name, DeviceSystem::Linux)
        .expect("named");
}

fn name_of(rig: &Rig, device: DeviceId) -> Option<String> {
    let devices = rig.state().devices;

    devices
        .into_iter()
        .find(|held| held.id == device)
        .expect("listed")
        .name
}

fn this_device(rig: &Rig) -> DeviceId {
    rig.state().account.expect("account").device
}

fn commits(rig: &Rig) -> Arc<AtomicUsize> {
    let sent = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&sent);
    rig.world.before_each_request(move |request| {
        if request.method == "POST" && request.path.ends_with("/commits") {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });

    sent
}

#[test]
fn the_name_of_the_configuration_is_written_once() {
    let (mut rig, mut peer, device) = member();
    let sent = commits(&rig);

    rig.start();

    assert_eq!(named(&rig, &mut peer, device).as_deref(), Some("desk"));
    assert_eq!(sent.load(Ordering::SeqCst), 1);
    for _ in 0..3 {
        rig.sync_now();
    }
    rig.restart();
    assert_eq!(sent.load(Ordering::SeqCst), 1);
    assert_eq!(name_of(&rig, device).as_deref(), Some("desk"));
}

#[test]
fn the_typed_name_is_written_by_create_join_and_recover() {
    let mut rig = Rig::new(World::empty());
    rig.start();
    let told = rig.ask(Request::Create {
        server: rig.server(),
        email: Secret::new(EMAIL),
        invite: Secret::new(INVITE),
        name: "typed at create".to_owned(),
    });
    let flow = told.id;
    let FlowStep::Words(words) = told.step(flow) else {
        panic!("expected the words");
    };
    let FlowStep::AskWords(positions) = rig.say(flow, Step::WordsWritten).step(flow) else {
        panic!("expected positions");
    };
    rig.say(flow, Step::AskedWords(words_at(&words, positions)));
    let first = this_device(&rig);
    assert_eq!(name_of(&rig, first).as_deref(), Some("typed at create"));
    rig.ask(Request::TurnOff {
        delete_local: false,
        without_server: false,
    });

    let told = rig.ask(Request::Recover {
        server: rig.server(),
        email: Secret::new(EMAIL),
        words,
        name: "typed at recover".to_owned(),
    });
    assert_eq!(told.answer(), Answer::Done);
    let second = this_device(&rig);
    assert_eq!(name_of(&rig, second).as_deref(), Some("typed at recover"));
    // The other device of the account, by the name it wrote.
    assert_eq!(name_of(&rig, first).as_deref(), Some("typed at create"));
}

#[test]
fn a_name_that_is_typed_at_join_is_written() {
    let (world, laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();
    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: "typed at join".to_owned(),
    });
    let flow = told.id;
    let FlowStep::JoinCode { code, .. } = told.step(flow) else {
        panic!("expected a code");
    };
    super::joining::approve_on(&rig.world, &laptop, &code);
    rig.advance(secs(2));
    rig.say(flow, Step::CodesMatch);
    let device = this_device(&rig);
    let mut peer = Peer::of(&rig.world, laptop);

    assert_eq!(
        named(&rig, &mut peer, device).as_deref(),
        Some("typed at join")
    );
}

#[test]
fn a_name_that_is_no_good_opens_nothing() {
    let mut rig = Rig::new(World::empty());
    rig.start();
    let requests = [
        Request::Create {
            server: rig.server(),
            email: Secret::new(EMAIL),
            invite: Secret::new(INVITE),
            name: String::new(),
        },
        Request::Recover {
            server: rig.server(),
            email: Secret::new(EMAIL),
            words: Secret::new("one"),
            name: "a".repeat(65),
        },
    ];

    for request in requests {
        let before = rig.world.requests();
        let told = rig.ask(request);
        assert_eq!(told.answer(), Answer::Failed(Reason::DeviceName));
        assert!(told.steps(told.id).is_empty());
        assert_eq!(rig.world.requests(), before);
        assert!(rig.keyring.is_empty());
        let saved = rig.host(&rig.store()).saved().expect("saved");
        assert_eq!(saved, dbflux_sync_client::Saved::default());
    }
}

#[test]
fn a_name_the_account_has_is_kept_and_names_the_conflict_copies() {
    let (mut rig, mut peer, device) = member();
    {
        let store = rig.store();
        let host = rig.host(&store);
        let member = host.saved().expect("saved").member().expect("member");
        let mut replica = host.replica(member, store.clone()).expect("replica");
        let mut session = host.session(member).expect("session");
        let mut engine = Engine::of(host, rig.world.space_of(), "desk").expect("engine");
        let name = DeviceName::new("Ana's laptop").expect("name");
        engine
            .name_device(&mut replica, &mut session, &name, DeviceSystem::Linux)
            .expect("named");
    }

    rig.start();

    assert_eq!(name_of(&rig, device).as_deref(), Some("Ana's laptop"));
    assert_eq!(
        named(&rig, &mut peer, device).as_deref(),
        Some("Ana's laptop")
    );
    let id = rig.save_query("shared", "SELECT 1");
    rig.sync_now();
    peer.sync(&rig.world);
    peer.runtime
        .saved_queries()
        .set_sql(&id, "SELECT 2")
        .expect("edit");
    peer.sync(&rig.world);
    rig.ui
        .saved_queries()
        .set_sql(&id, "SELECT 3")
        .expect("edit");
    rig.sync_now();
    let names: Vec<String> = rig
        .ui
        .saved_queries()
        .all()
        .expect("queries")
        .into_iter()
        .map(|query| query.name)
        .collect();
    assert!(
        names.iter().any(|name| name.ends_with("(Ana's laptop)")),
        "{names:?}"
    );
}

#[test]
fn the_state_has_the_names_the_other_devices_wrote() {
    let (rig, mut peer, _) = up_to_date();
    let laptop = peer.machine.member(&rig.world).device_id;
    assert_eq!(name_of(&rig, laptop), None);
    give_name(&rig, &mut peer, "laptop at home");

    rig.sync_now();

    assert_eq!(name_of(&rig, laptop).as_deref(), Some("laptop at home"));
}

#[test]
fn a_name_that_cannot_be_written_is_no_failure_of_sync() {
    let (mut rig, mut peer, device) = member();
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path.ends_with("/commits"))
            .then(|| Reply::error(500, "server_error"))
    });

    rig.start();

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.gate(), GateState::Open);
    assert!(rig.audit.rows().is_empty());
    // The person asks, and the server takes it now.
    rig.world.honest_again();
    rig.sync_now();
    assert_eq!(named(&rig, &mut peer, device).as_deref(), Some("desk"));
}

#[test]
fn a_name_that_cannot_be_written_is_not_tried_again_every_round() {
    let (mut rig, _peer, _) = member();
    let sent = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&sent);
    rig.world.answer_instead(move |request| {
        (request.method == "POST" && request.path.ends_with("/commits")).then(|| {
            counted.fetch_add(1, Ordering::SeqCst);
            Reply::error(500, "server_error")
        })
    });
    rig.start();
    let first = sent.load(Ordering::SeqCst);
    assert!(first > 0);

    for _ in 0..5 {
        rig.advance(secs(30));
    }

    assert_eq!(sent.load(Ordering::SeqCst), first);
}

#[test]
fn a_conflict_of_the_first_round_carries_the_name_the_account_has() {
    let (mut rig, mut peer, _) = member();
    {
        let store = rig.store();
        let host = rig.host(&store);
        let member = host.saved().expect("saved").member().expect("member");
        let mut replica = host.replica(member, store.clone()).expect("replica");
        let mut session = host.session(member).expect("session");
        let mut engine = Engine::of(host, rig.world.space_of(), "desk").expect("engine");
        let name = DeviceName::new("Ana's laptop").expect("name");
        engine
            .name_device(&mut replica, &mut session, &name, DeviceSystem::Linux)
            .expect("named");
    }
    rig.start();
    let id = rig.save_query("shared", "SELECT 1");
    rig.sync_now();
    peer.sync(&rig.world);
    rig.stop();
    peer.runtime
        .saved_queries()
        .set_sql(&id, "SELECT 2")
        .expect("edit");
    peer.sync(&rig.world);
    rig.ui.sync_gate().set(GateState::Open);
    rig.ui
        .saved_queries()
        .set_sql(&id, "SELECT 3")
        .expect("edit");

    rig.start();

    let names: Vec<String> = rig
        .ui
        .saved_queries()
        .all()
        .expect("queries")
        .into_iter()
        .map(|query| query.name)
        .collect();
    assert!(
        names.iter().any(|name| name.ends_with("(Ana's laptop)")),
        "{names:?}"
    );
}

/// The names of this device that are saved, and the one it has in the account.
fn saved_name(rig: &mut Rig) -> Option<String> {
    rig.stop();
    let name = {
        let store = rig.store();
        let saved = rig.host(&store).saved().expect("saved");
        saved.device_name().map(|name| name.as_str().to_owned())
    };
    rig.start();

    name
}

#[test]
fn the_typed_name_is_used_by_continue_after_a_restart_and_not_kept() {
    let mut rig = Rig::new(World::empty());
    rig.start();
    let told = rig.ask(Request::Create {
        server: rig.server(),
        email: Secret::new(EMAIL),
        invite: Secret::new(INVITE),
        name: "typed".to_owned(),
    });
    let flow = told.id;
    let FlowStep::Words(words) = told.step(flow) else {
        panic!("expected the words");
    };
    let FlowStep::AskWords(positions) = rig.say(flow, Step::WordsWritten).step(flow) else {
        panic!("expected positions");
    };
    rig.world
        .answer_instead(|request| (request.path == "/v1/accounts").then(Reply::dropped));
    rig.say(flow, Step::AskedWords(words_at(&words, positions)));
    rig.world.honest_again();
    assert_eq!(saved_name(&mut rig).as_deref(), Some("typed"));

    let told = rig.ask(Request::Continue(FlowKind::Creating));
    let told = rig.say(
        told.id,
        Step::Details {
            email: Secret::new(EMAIL),
            invite: Secret::new(INVITE),
        },
    );

    assert_eq!(told.answer(), Answer::Done);
    let device = this_device(&rig);
    assert_eq!(name_of(&rig, device).as_deref(), Some("typed"));
    assert_eq!(saved_name(&mut rig), None);
}

/// The record id the name of `device` is under.
fn name_record(rig: &Rig, peer: &Peer, device: DeviceId) -> RecordId {
    let records =
        Records::of(peer.machine.host(&rig.world), rig.world.space_of()).expect("records");
    let mut replica = peer.machine.replica(&rig.world);
    let mut session = peer.machine.session(&rig.world);
    let header = RecordHeader {
        collection: CollectionName::new("device_info").expect("collection"),
        local_id: LocalId::new(device.to_string()).expect("id"),
        format: 1,
    };

    records
        .record_id(&mut replica, &mut session, &header)
        .expect("record id")
}

/// Every record is written again with what it says, as after a revocation.
fn written_again(rig: &Rig, peer: &Peer) {
    let mut replica = peer.machine.replica(&rig.world);
    let mut session = peer.machine.session(&rig.world);
    rotate::start(
        peer.machine.host(&rig.world),
        rotate::Scope::Account,
        &mut replica,
        &mut session,
    )
    .expect("start")
    .run(&mut replica, &mut session, |_| {})
    .expect("rotated");
}

/// The server does not give `record` in the `nth` answer that would hold it,
/// nor when it is asked for once more.
fn not_answered(rig: &Rig, record: RecordId, nth: usize) {
    let kept = serde_json::json!(record);
    let seen = AtomicUsize::new(0);
    rig.world.tamper_replies(move |request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("json");
        let records = body["records"].as_array_mut().expect("records");
        if records.iter().any(|one| one["record_id"] == kept) {
            let at = seen.fetch_add(1, Ordering::SeqCst) + 1;
            if at == nth || at == nth + 1 {
                records.retain(|one| one["record_id"] != kept);
            }
        }
        Reply::json(body)
    });
}

#[test]
fn a_name_that_is_not_known_now_is_not_written_over() {
    for restarted in [false, true] {
        for nth in 1..=4 {
            let (mut rig, mut peer, device) = member();
            {
                let store = rig.store();
                let host = rig.host(&store);
                let member = host.saved().expect("saved").member().expect("member");
                let mut replica = host.replica(member, store.clone()).expect("replica");
                let mut session = host.session(member).expect("session");
                let mut engine = Engine::of(host, rig.world.space_of(), "desk").expect("engine");
                let name = DeviceName::new("kitchen").expect("name");
                engine
                    .name_device(&mut replica, &mut session, &name, DeviceSystem::Linux)
                    .expect("named");
            }
            rig.start();
            give_name(&rig, &mut peer, "Study");
            written_again(&rig, &peer);
            not_answered(&rig, name_record(&rig, &peer, device), nth);

            match restarted {
                true => rig.restart(),
                false => rig.sync_now(),
            }
            rig.world.honest_again();
            rig.sync_now();

            let context = format!("restarted {restarted}, answer {nth}");
            assert_eq!(
                named(&rig, &mut peer, device).as_deref(),
                Some("kitchen"),
                "{context}"
            );
            assert_eq!(
                name_of(&rig, device).as_deref(),
                Some("kitchen"),
                "{context}"
            );
        }
    }
}

#[test]
fn continue_uses_the_typed_name_also_when_the_start_could_not_read_it() {
    let mut rig = Rig::new(World::empty());
    rig.start();
    let told = rig.ask(Request::Create {
        server: rig.server(),
        email: Secret::new(EMAIL),
        invite: Secret::new(INVITE),
        name: "typed".to_owned(),
    });
    let flow = told.id;
    let FlowStep::Words(words) = told.step(flow) else {
        panic!("expected the words");
    };
    let FlowStep::AskWords(positions) = rig.say(flow, Step::WordsWritten).step(flow) else {
        panic!("expected positions");
    };
    rig.world
        .answer_instead(|request| (request.path == "/v1/accounts").then(Reply::dropped));
    rig.say(flow, Step::AskedWords(words_at(&words, positions)));
    rig.world.honest_again();
    rig.stop();
    // Another process holds the lock while the worker starts.
    let lock = rig.ui.try_sync_lock().expect("lock").expect("free");
    rig.start();
    assert_eq!(rig.status(), Status::OtherProcess);
    drop(lock);

    let told = rig.ask(Request::Continue(FlowKind::Creating));
    let told = rig.say(
        told.id,
        Step::Details {
            email: Secret::new(EMAIL),
            invite: Secret::new(INVITE),
        },
    );

    assert_eq!(told.answer(), Answer::Done);
    let device = this_device(&rig);
    assert_eq!(name_of(&rig, device).as_deref(), Some("typed"));
}
