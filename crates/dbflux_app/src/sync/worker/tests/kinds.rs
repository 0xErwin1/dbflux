use dbflux_storage::SyncCollection;
use dbflux_sync::{Choice, KindState};
use dbflux_sync_client::test_support::{Reply, account};

use super::*;
use crate::sync::worker::{Reason, Refused};

fn set(rig: &Rig, kind: SyncCollection, choice: Choice) -> Told {
    rig.ask(Request::SetKind { kind, choice })
}

fn state_of(rig: &Rig, kind: SyncCollection) -> KindState {
    let kinds = rig.state().kinds;

    kinds
        .iter()
        .find(|held| held.kind == kind)
        .expect("kind")
        .state
}

fn synced() -> (Rig, Peer) {
    let (rig, peer, _) = up_to_date();
    rig.save_query("one", "SELECT 1");
    rig.sync_now();

    (rig, peer)
}

#[test]
fn a_kind_is_turned_off_and_on_again() {
    let (rig, _peer) = synced();

    let told = set(&rig, QUERY, Choice::Off);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(state_of(&rig, QUERY), KindState::Off);
    assert_eq!(state_of(&rig, SNIPPET), KindState::On);
    assert_eq!(rig.queries(), ["SELECT 1"]);

    let told = set(&rig, QUERY, Choice::On);

    assert_eq!(told.answer(), Answer::Done);
    let held = rig.state().kinds;
    let queries = held.iter().find(|held| held.kind == QUERY).expect("kind");
    assert!(queries.waiting);
}

#[test]
fn turning_off_with_deletion_ends_with_the_copies_here() {
    let (rig, mut peer) = synced();
    peer.sync(&rig.world);

    let told = set(&rig, QUERY, Choice::OffAndDelete);

    assert_eq!(told.answer(), Answer::Done);
    rig.advance(secs(30));
    assert_eq!(state_of(&rig, QUERY), KindState::Off);
    assert_eq!(rig.queries(), ["SELECT 1"]);
    peer.sync(&rig.world);
    assert_eq!(queries(&peer.runtime), ["SELECT 1"]);
}

#[test]
fn a_choice_that_cannot_be_made_says_why() {
    let (rig, _peer) = synced();
    set(&rig, SNIPPET, Choice::Off);

    let told = set(&rig, SNIPPET, Choice::OffAndDelete);
    assert_eq!(told.answer(), Answer::Failed(Reason::NotSynced));

    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path.ends_with("/commits"))
            .then(|| Reply::error(422, "space_full"))
    });
    let told = set(&rig, QUERY, Choice::OffAndDelete);
    assert_eq!(told.answer(), Answer::Failed(Reason::SpaceFull));

    rig.world.answer_instead(|_| Some(Reply::dropped()));
    let told = set(&rig, QUERY, Choice::Off);
    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert_eq!(state_of(&rig, QUERY), KindState::On);
}

#[test]
fn kinds_need_an_account() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();

    let told = set(&rig, QUERY, Choice::Off);

    assert_eq!(told.answer(), Answer::Refused(Refused::NoAccount));
    assert!(rig.tables_of_sync().is_empty());
}

#[test]
fn the_state_says_when_each_device_was_last_seen() {
    let (rig, _peer) = synced();
    let ids: Vec<_> = rig.state().devices.iter().map(|device| device.id).collect();
    let seen: Vec<_> = ids
        .iter()
        .map(|id| serde_json::json!({ "device_id": id, "last_seen_at": 7 }))
        .collect();
    rig.world.answer_instead(move |request| {
        (request.path == "/v1/devices").then(|| Reply::json(serde_json::json!({ "devices": seen })))
    });

    rig.sync_now();

    assert!(
        rig.state()
            .devices
            .iter()
            .all(|device| device.last_seen_ms == Some(7) && device.added_ms.is_some())
    );
}

/// The state told with the answer, before any round runs.
#[test]
fn a_kind_that_is_turned_off_does_not_wait_any_more() {
    let (rig, _peer) = synced();
    set(&rig, QUERY, Choice::Off);
    set(&rig, QUERY, Choice::On);
    let waits = |state: &SyncState| {
        state
            .kinds
            .iter()
            .any(|held| held.kind == QUERY && held.waiting)
    };
    let before = rig.state();
    assert!(waits(&before));

    let told = set(&rig, QUERY, Choice::Off);

    let with_the_answer = told
        .events
        .iter()
        .take_while(|event| !matches!(event, SyncEvent::Answer(..)))
        .filter_map(|event| match event {
            SyncEvent::State(state) => Some(state.clone()),
            _ => None,
        })
        .last()
        .unwrap_or(before);
    assert!(!waits(&with_the_answer), "{:?}", with_the_answer.kinds);
}
