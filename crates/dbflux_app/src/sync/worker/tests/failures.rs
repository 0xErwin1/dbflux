use dbflux_storage::{GateReason, GateState};
use dbflux_sync::{FORMAT, PREFERENCES, PREFERENCES_ID};
use dbflux_sync_client::{
    KeyringError,
    records::{Change, Records},
    test_support::Reply,
};
use dbflux_sync_protocol::{CollectionName, LocalId, RecordHeader};

use super::*;
use crate::sync::worker::StoppedReason;

fn offline_with(open_kinds: &[SyncCollection]) -> GateState {
    GateState::Closed {
        reason: GateReason::Offline,
        open_kinds: open_kinds.to_vec(),
    }
}

fn stopped_gate(rig: &Rig) {
    assert_eq!(rig.gate().closes(QUERY), Some(GateReason::Stopped));
}

/// Nothing is tried again however long it takes.
fn no_next_try(rig: &Rig) {
    let before = (rig.world.requests(), rig.keyring.calls());
    rig.advance(secs(3600));
    assert_eq!((rig.world.requests(), rig.keyring.calls()), before);
}

#[test]
fn a_server_that_does_not_answer_is_offline_and_tried_again() {
    let (mut rig, _laptop, _) = member();
    rig.world.answer_instead(|_| Some(Reply::dropped()));

    rig.start();

    assert_eq!(rig.status(), Status::Offline);
    assert_eq!(rig.gate(), offline_with(&[]));
    assert!(rig.audit.rows().is_empty());
    let before = rig.world.requests();
    rig.advance(secs(5));
    assert!(rig.world.requests() > before);

    rig.world.honest_again();
    rig.advance(secs(10));

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.gate(), GateState::Open);
    let gates = rig.gates.lock().expect("gates");
    assert_eq!(
        gates
            .iter()
            .filter(|gate| **gate == GateState::Open)
            .count(),
        1
    );
}

#[test]
fn a_kind_that_is_off_stays_editable_while_the_gate_is_closed() {
    let (world, laptop, _) = account();
    let mut rig = Rig::new(world);
    join(&rig, &laptop);
    enable(&rig.ui, &rig.world, &[QUERY]);
    rig.world.answer_instead(|_| Some(Reply::dropped()));

    rig.start();

    assert_eq!(rig.gate(), offline_with(&[SNIPPET]));
}

#[test]
fn server_errors_are_tried_again_and_audited_once() {
    for reply in [
        Reply::error(503, "busy"),
        Reply::error(500, "internal"),
        Reply::error(429, "too_many_requests"),
        Reply::new(502, "a proxy says no"),
    ] {
        let (mut rig, _laptop, _) = member();
        rig.world.answer_instead(move |_| Some(reply.clone()));

        rig.start();

        assert_eq!(rig.status(), Status::ServerError);
        assert_eq!(rig.gate(), offline_with(&[]));
        let before = rig.world.requests();
        rig.advance(secs(5));
        rig.advance(secs(10));
        assert!(rig.world.requests() >= before + 2);
        assert_eq!(rig.audit.rows().len(), 1);
    }
}

#[test]
fn a_keyring_that_fails_stops_until_asked() {
    for fault in [KeyringError::Locked, KeyringError::Unavailable] {
        let (mut rig, _laptop, _) = member();
        rig.keyring.fail(Some(fault));

        rig.start();

        assert_eq!(rig.status(), Status::Stopped(StoppedReason::Keyring(fault)));
        stopped_gate(&rig);
        no_next_try(&rig);
        assert_eq!(rig.audit.rows().len(), 1);
        rig.sync_now();
        assert_eq!(rig.audit.rows().len(), 1);

        rig.keyring.fail(None);
        rig.sync_now();

        assert_eq!(rig.status(), Status::UpToDate);
        assert_eq!(rig.gate(), GateState::Open);
    }
}

#[test]
fn a_failure_that_comes_back_is_audited_again() {
    let (rig, _laptop, _) = up_to_date();

    for rows in 1..=2 {
        rig.keyring.fail(Some(KeyringError::Locked));
        rig.sync_now();
        assert_eq!(rig.audit.rows().len(), rows);
        rig.keyring.fail(None);
        rig.sync_now();
    }
}

#[test]
fn keys_that_are_gone_stop() {
    let (mut rig, _laptop, _) = member();
    rig.keyring.lose_everything();

    rig.start();

    assert_eq!(rig.status(), Status::Stopped(StoppedReason::KeysGone));
    stopped_gate(&rig);
    no_next_try(&rig);
}

#[test]
fn a_server_that_shows_less_than_before_stops() {
    let (rig, _laptop, _) = up_to_date();
    rig.world.tamper_replies(|request, reply| {
        if request.path != "/v1/heads" {
            return reply;
        }
        let mut heads: serde_json::Value = serde_json::from_slice(reply.body()).expect("heads");
        heads["identity_head"]["seq"] = 0.into();
        Reply::json(heads)
    });

    rig.sync_now();

    assert_eq!(rig.status(), Status::Stopped(StoppedReason::BadData));
    stopped_gate(&rig);
    no_next_try(&rig);
    assert_eq!(rig.audit.rows().len(), 1);
}

#[test]
fn a_saved_state_that_does_not_read_stops() {
    let (mut rig, _laptop, _) = member();
    test_support::execute_batch_at(&rig.database, "UPDATE syn_store SET flow_state = 'broken'")
        .expect("break");

    rig.start();

    assert_eq!(rig.status(), Status::Stopped(StoppedReason::Storage));
    stopped_gate(&rig);
    no_next_try(&rig);
}

#[test]
fn a_choice_of_a_newer_format_stops() {
    let (rig, laptop, _) = up_to_date();
    let world = &rig.world;
    let mut records = Records::of(laptop.machine.host(world), world.space_of()).expect("records");
    let mut replica = laptop.machine.replica(world);
    let mut session = laptop.machine.session(world);
    let change = Change {
        header: RecordHeader {
            collection: CollectionName::new(PREFERENCES).expect("collection"),
            local_id: LocalId::new(PREFERENCES_ID).expect("id"),
            format: FORMAT + 1,
        },
        body: Some(Zeroizing::new(b"{}".to_vec())),
        base: 0,
    };
    let commit = records
        .prepare(&mut replica, &mut session, &[change])
        .expect("prepare")
        .commit
        .expect("commit");
    records
        .send(commit, &mut replica, &mut session)
        .expect("send");

    rig.sync_now();

    assert_eq!(rig.status(), Status::Stopped(StoppedReason::NewerChoice));
    stopped_gate(&rig);
    no_next_try(&rig);
}
