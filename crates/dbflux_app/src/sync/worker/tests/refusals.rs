//! What a server, another device or this one can do to a flow that is open,
//! and the reason each one gives.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};

use dbflux_sync_client::{
    KeyringError,
    flow::{change, change::Words, join},
    test_support::{Machine, MemoryStore, Reply, World, account, join as join_machine},
};
use dbflux_sync_protocol::{DeviceName, DeviceSystem};

use dbflux_storage::test_support;

use super::*;
use crate::sync::worker::{FlowKind, Reason, StoppedReason};

/// A member whose other device is `laptop`, with the words of the account.
fn member_with_words() -> (Rig, Machine, Secret) {
    let (world, laptop, words) = account();
    let mut rig = Rig::new(world);
    super::join(&rig, &laptop);
    rig.start();

    (rig, laptop, Secret::new(words))
}

/// The code of a new device that waits for an approval.
fn newcomer(rig: &Rig) -> Secret {
    let now = Instant::now();
    let mut request = join::start(
        Machine::default().host(&rig.world),
        DeviceName::new("thinkpad").expect("name"),
        DeviceSystem::Linux,
        now,
        &MemoryStore::default(),
    )
    .expect("join");
    request.send(now).expect("send");

    Secret::new(request.codes().expect("codes").0.to_string())
}

/// The ids of the requests the server is given from now on.
fn request_ids(rig: &Rig) -> Arc<Mutex<Vec<String>>> {
    let ids = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&ids);
    rig.world.before_each_request(move |request| {
        if request.method == "PUT" && request.path.ends_with("/request") {
            let id = request.path.split('/').nth(3).expect("id");
            seen.lock().expect("ids").push(id.to_owned());
        }
    });

    ids
}

/// The sealed request the server holds, as bytes. Put where a reply is
/// expected, it is a message that is not the one.
fn sealed_request(rig: &Rig, laptop: &Machine, ids: &Mutex<Vec<String>>) -> Vec<u8> {
    let id = ids.lock().expect("ids").last().expect("a request").clone();
    let id: dbflux_sync_protocol::RequestId =
        serde_json::from_value(serde_json::json!(id)).expect("id");
    let sealed = laptop
        .session(&rig.world)
        .enrollment_request(id)
        .expect("the request");

    serde_json::to_vec(&sealed).expect("json")
}

fn comparing(rig: &Rig) -> RequestId {
    let told = rig.ask(Request::Approve {
        code: newcomer(rig),
    });
    assert!(matches!(told.step(told.id), FlowStep::Compare { .. }));

    told.id
}

/// A join of this device that shows its code.
fn joining() -> (Rig, Machine, RequestId, Secret, Arc<Mutex<Vec<String>>>) {
    let (world, laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();
    let ids = request_ids(&rig);
    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: "desk".to_owned(),
    });
    let FlowStep::JoinCode { code, .. } = told.step(told.id) else {
        panic!("expected a code: {:?}", told.events);
    };

    (rig, laptop, told.id, code, ids)
}

fn later(rig: &Rig, flow: RequestId) -> Told {
    rig.advance(secs(2));

    Told {
        id: flow,
        events: rig.events(),
    }
}

#[test]
fn a_reply_that_is_not_one_ends_the_join() {
    let (rig, laptop, flow, _code, ids) = joining();
    let body = sealed_request(&rig, &laptop, &ids);
    rig.world.answer_instead(move |request| {
        (request.method == "GET" && request.path.ends_with("/reply"))
            .then(|| Reply::new(200, body.clone()))
    });

    let told = later(&rig, flow);

    assert!(
        matches!(
            told.steps(flow).as_slice(),
            [FlowStep::Ended(Reason::ReplyRefused), FlowStep::Closed]
        ),
        "{:?}",
        told.events
    );
    assert!(rig.keyring.is_empty());
}

#[test]
fn a_device_revoked_before_it_finished_joining_is_told() {
    let (rig, laptop, flow, code, _) = joining();
    super::joining::approve_on(&rig.world, &laptop, &code);
    later(&rig, flow);
    let peer = Peer::of(&rig.world, laptop);
    let own = peer.machine.member(&rig.world).device_id;
    let mut replica = peer.machine.replica(&rig.world);
    replica
        .pull(&mut peer.machine.session(&rig.world))
        .expect("pull");
    let new = replica
        .identity()
        .expect("identity")
        .active_devices()
        .map(|device| device.device_id)
        .find(|device| *device != own)
        .expect("the new device");
    super::flows::revoke_the_rig(&rig, &peer, new, false);

    let told = rig.say(flow, Step::CodesMatch);

    assert_eq!(
        told.answer(),
        Answer::Failed(Reason::RevokedWhileJoining),
        "{:?}",
        told.events
    );
    assert!(told.closed(flow));
}

#[test]
fn a_code_the_server_holds_already_ends_the_join() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();
    rig.world.answer_instead(|request| {
        (request.method == "PUT" && request.path.ends_with("/request"))
            .then(|| Reply::error(409, "already_exists"))
    });

    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: "desk".to_owned(),
    });

    assert_eq!(told.answer(), Answer::Failed(Reason::CodeTaken));
    assert!(told.closed(told.id));
    assert!(rig.keyring.is_empty());
}

#[test]
fn a_reply_of_another_device_ends_the_approval_and_names_what_was_added() {
    let (rig, laptop, _) = member_with_words();
    let ids = request_ids(&rig);
    let flow = comparing(&rig);
    let other = sealed_request(&rig, &laptop, &ids);
    // The server takes no reply of this device: it holds another one.
    let put = AtomicBool::new(false);
    rig.world.answer_instead(move |request| {
        if !request.path.ends_with("/reply") {
            return None;
        }
        if request.method == "PUT" {
            put.store(true, Ordering::SeqCst);
            return Some(Reply::error(409, "already_exists"));
        }
        put.load(Ordering::SeqCst)
            .then(|| Reply::new(200, other.clone()))
    });

    let told = rig.say(flow, Step::CodesMatch);

    assert!(
        matches!(
            told.answer(),
            Answer::Failed(Reason::AnsweredByOther {
                added: Some(_),
                also: None
            })
        ),
        "{:?}",
        told.events
    );
    assert!(told.closed(flow));
}

#[test]
fn an_expired_approval_names_the_device_that_may_have_been_added() {
    let (rig, _laptop, _) = member_with_words();
    let flow = comparing(&rig);
    rig.world.answer_instead(|request| {
        (request.method == "PUT" && request.path.ends_with("/reply"))
            .then(|| Reply::error(404, "not_found"))
    });

    let told = rig.say(flow, Step::CodesMatch);

    assert!(
        matches!(
            told.answer(),
            Answer::Failed(Reason::Expired { added: Some(_) })
        ),
        "{:?}",
        told.events
    );
    assert!(told.closed(flow));
}

/// A change of the words whose entry got no answer.
fn cut_change(rig: &Rig, words: &Secret) -> RequestId {
    let told = rig.ask(Request::ChangeWords {
        words: words.clone(),
        seen_by_others: false,
    });
    let flow = told.id;
    let FlowStep::Words(new) = told.step(flow) else {
        panic!("expected the new words");
    };
    let FlowStep::AskWords(positions) = rig.say(flow, Step::WordsWritten).step(flow) else {
        panic!("expected positions");
    };
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path == "/v1/identity").then(Reply::dropped)
    });
    let told = rig.say(flow, Step::AskedWords(words_at(&new, positions)));
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    rig.world.honest_again();

    flow
}

fn change_on(world: &World, laptop: &Machine, words: &Secret) {
    let mut replica = laptop.replica(world);
    let mut session = laptop.session(world);
    let change::Start::Ready(shown) = change::start(
        laptop.host(world),
        words.expose(),
        false,
        &mut replica,
        &mut session,
    )
    .expect("start") else {
        panic!("expected new words");
    };
    let new = Secret::new(shown.words().expect("words").to_string());
    let check = shown.written();
    let back = words_at(&new, check.positions());
    let mut changing = check
        .answer([back[0].expose(), back[1].expose(), back[2].expose()])
        .expect("answer");
    changing.run(&mut replica, &mut session).expect("run");
    changing.close().expect("close");
}

fn outcome(told: &Told, flow: RequestId) -> Option<Words> {
    told.steps(flow).into_iter().find_map(|step| match step {
        FlowStep::WordsOutcome(words) => Some(words),
        _ => None,
    })
}

#[test]
fn a_change_overtaken_by_another_one_is_neither() {
    let (rig, laptop, words) = member_with_words();
    let flow = cut_change(&rig, &words);
    change_on(&rig.world, &laptop, &words);

    let told = rig.say(flow, Step::TryAgain);

    assert_eq!(
        outcome(&told, flow),
        Some(Words::Neither),
        "{:?}",
        told.events
    );
    assert!(told.closed(flow));
}

#[test]
fn a_change_that_cannot_be_stored_any_more_leaves_the_old_words() {
    let (mut rig, laptop, words) = member_with_words();
    cut_change(&rig, &words);
    // Its place in the chain is taken, and its words are gone with the cut.
    join_machine(&rig.world, &laptop);
    rig.restart();

    let told = rig.ask(Request::Continue(FlowKind::ChangingWords));

    assert_eq!(
        outcome(&told, told.id),
        Some(Words::Old),
        "{:?}",
        told.events
    );
    assert_eq!(rig.state().unfinished, Vec::new());
}

#[test]
fn a_keyring_that_fails_in_a_flow_keeps_it() {
    let (rig, _laptop, _) = member_with_words();
    let flow = comparing(&rig);
    rig.keyring.fail(Some(KeyringError::Locked));

    let told = rig.say(flow, Step::CodesMatch);

    assert_eq!(
        told.answer(),
        Answer::Failed(Reason::Stopped(StoppedReason::Keyring(
            KeyringError::Locked
        )))
    );
    assert!(!told.closed(flow));
    rig.keyring.fail(None);
    let told = rig.say(flow, Step::TryAgain);
    assert!(matches!(told.step(flow), FlowStep::Added { .. }));
}

#[test]
fn a_copy_that_changed_in_a_flow_is_opened_again() {
    let (rig, _laptop, _) = member_with_words();
    // Pulls the commit that wrote the name of this device.
    rig.sync_now();
    let flow = comparing(&rig);
    // The stored copy is no longer the one the replica was opened from.
    test_support::execute_batch_at(
        &rig.database,
        "DELETE FROM syn_store_messages WHERE list LIKE 'commits/%'
         AND place = (SELECT MAX(place) FROM syn_store_messages WHERE list LIKE 'commits/%')",
    )
    .expect("shorten");

    let told = rig.say(flow, Step::CodesMatch);

    assert_eq!(
        told.answer(),
        Answer::Failed(Reason::TryAgain),
        "{:?}",
        told.events
    );
    assert!(!told.closed(flow));
    let told = rig.say(flow, Step::TryAgain);
    assert_eq!(told.answer(), Answer::Done, "{:?}", told.events);
    assert!(matches!(told.step(flow), FlowStep::Added { .. }));
}
