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
    let made = || {
        let world = &rig.world;
        (world.requests(), world.streams(), rig.keyring.calls())
    };
    let before = made();
    rig.advance(secs(3600));
    assert_eq!(made(), before);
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
    for (status, reply) in [
        (503, Reply::error(503, "busy")),
        (500, Reply::error(500, "internal")),
        (429, Reply::error(429, "too_many_requests")),
        (502, Reply::new(502, "a proxy says no")),
    ] {
        let (mut rig, _laptop, _) = member();
        rig.world.answer_instead(move |_| Some(reply.clone()));

        rig.start();

        assert_eq!(rig.status(), Status::ServerError(Some(status)));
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

/// The laptop writes the account's choice of kinds.
fn write_choice(rig: &Rig, laptop: &Peer, format: u32, body: &[u8]) {
    let world = &rig.world;
    let mut records = Records::of(laptop.machine.host(world), world.space_of()).expect("records");
    let mut replica = laptop.machine.replica(world);
    let mut session = laptop.machine.session(world);
    let change = Change {
        header: RecordHeader {
            collection: CollectionName::new(PREFERENCES).expect("collection"),
            local_id: LocalId::new(PREFERENCES_ID).expect("id"),
            format,
        },
        body: Some(Zeroizing::new(body.to_vec())),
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
}

#[test]
fn a_choice_of_a_newer_format_stops() {
    let (rig, laptop, _) = up_to_date();
    write_choice(&rig, &laptop, FORMAT + 1, b"{}");

    rig.sync_now();

    assert_eq!(rig.status(), Status::Stopped(StoppedReason::NewerChoice));
    stopped_gate(&rig);
    no_next_try(&rig);
}

#[test]
fn a_database_that_fails_is_no_failure_of_sync_without_an_account() {
    let mut rig = Rig::new(account().0);
    // A directory does not open as a database.
    let database = rig.database.clone();
    rig.database = database.parent().expect("directory").to_path_buf();

    rig.start();
    rig.advance(secs(3600));

    assert_eq!(rig.status(), Status::Off);
    assert_ne!(rig.gate(), GateState::Open);
    assert!(!rig.save_query("mine", "select 1").is_empty());
    assert!(rig.audit.rows().is_empty());
}

#[test]
fn a_database_that_fails_is_tried_again() {
    let (rig, _laptop, _) = up_to_date();
    let rename = |from: &str, to: &str| {
        let sql = format!("ALTER TABLE {from} RENAME TO {to}");
        test_support::execute_batch_at(&rig.database, &sql).expect("rename");
    };
    rename("st_saved_queries", "away");

    rig.sync_now();

    assert_eq!(rig.status(), Status::Stopped(StoppedReason::Storage));
    stopped_gate(&rig);
    rig.advance(secs(5));
    assert_eq!(rig.status(), Status::Stopped(StoppedReason::Storage));
    assert_eq!(rig.audit.rows().len(), 1);

    rename("away", "st_saved_queries");
    rig.advance(secs(10));

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.gate(), GateState::Open);
}

#[test]
fn tracking_of_a_newer_build_waits_for_the_person() {
    let (rig, _laptop, _) = up_to_date();
    test_support::execute_batch_at(&rig.database, "UPDATE syn_meta SET format = 99")
        .expect("newer");

    rig.sync_now();

    assert_eq!(rig.status(), Status::Stopped(StoppedReason::Storage));
    no_next_try(&rig);
}

#[test]
fn a_copy_that_changed_under_the_replica_is_opened_again() {
    let (rig, mut laptop, _) = up_to_date();
    save_query(&laptop.runtime, "one", "select 1");
    laptop.sync(&rig.world);
    rig.sync_now();
    test_support::execute_batch_at(
        &rig.database,
        "DELETE FROM syn_store_messages WHERE list LIKE 'commits/%'
         AND place = (SELECT MAX(place) FROM syn_store_messages WHERE list LIKE 'commits/%')",
    )
    .expect("shorten");
    save_query(&laptop.runtime, "two", "select 2");
    laptop.sync(&rig.world);

    rig.sync_now();
    assert_eq!(rig.queries(), ["select 1"]);
    assert_eq!(rig.gate().closes(QUERY), Some(GateReason::Offline));
    rig.advance(secs(5));

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.queries(), ["select 1", "select 2"]);
}

#[test]
fn keys_not_given_yet_count_as_the_network() {
    let (rig, _laptop, _) = up_to_date();
    rig.world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/key-wraps") {
            return reply;
        }
        let mut body: serde_json::Value = serde_json::from_slice(reply.body()).expect("wraps");
        for list in body.as_object_mut().expect("object").values_mut() {
            *list = serde_json::Value::Array(Vec::new());
        }
        Reply::json(body)
    });

    rig.sync_now();

    assert_eq!(rig.status(), Status::Offline);
    assert!(rig.audit.rows().is_empty());
    rig.world.honest_again();
    rig.advance(secs(5));
    assert_eq!(rig.status(), Status::UpToDate);
}

/// The statuses told while `run` runs.
fn told(rig: &Rig, run: impl FnOnce()) -> Vec<Status> {
    rig.events();
    run();

    rig.events()
        .into_iter()
        .filter_map(|event| match event {
            SyncEvent::State(state) => Some(state.status),
            _ => None,
        })
        .collect()
}

#[test]
fn a_try_again_keeps_the_failure_until_its_round_ends() {
    let (rig, _laptop, _) = up_to_date();
    rig.world.answer_instead(|_| Some(Reply::dropped()));
    rig.sync_now();
    assert_eq!(rig.status(), Status::Offline);

    let during = told(&rig, || rig.advance(secs(5)));
    assert_eq!(during, []);

    rig.world.honest_again();
    let after = told(&rig, || rig.advance(secs(10)));
    assert_eq!(after, [Status::UpToDate]);
}

#[test]
fn a_choice_the_server_does_not_give_is_tried_again() {
    let (rig, laptop, _) = up_to_date();
    write_choice(
        &rig,
        &laptop,
        FORMAT,
        br#"{"saved_sql_query":{"on":true,"generation":0},"snippet":{"on":true,"generation":0}}"#,
    );
    rig.world.tamper_replies(|request, reply| {
        if !request.path.ends_with("/envelopes/read") {
            return reply;
        }
        Reply::json(serde_json::json!({ "records": [] }))
    });

    rig.sync_now();

    assert_eq!(rig.status(), Status::ServerError(None));
    rig.world.honest_again();
    rig.advance(secs(5));
    assert_eq!(rig.status(), Status::UpToDate);
}

#[test]
fn an_account_without_a_server_is_a_state_that_cannot_be_read() {
    let (mut rig, _laptop, _) = member();
    test_support::execute_batch_at(
        &rig.database,
        "UPDATE syn_store SET flow_state = json_remove(flow_state, '$.origin')",
    )
    .expect("forget the server");

    rig.start();

    assert_eq!(rig.status(), Status::Stopped(StoppedReason::Storage));
    stopped_gate(&rig);
    no_next_try(&rig);
}
