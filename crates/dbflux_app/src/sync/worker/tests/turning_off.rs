use dbflux_storage::{GateState, test_support};
use dbflux_sync_client::{
    KeyringError,
    test_support::{Reply, account},
};

use super::*;
use crate::sync::worker::{FlowKind, Reason, Refused, StoppedReason};

fn turn_off(rig: &Rig, delete_local: bool) -> Told {
    rig.ask(Request::TurnOff {
        delete_local,
        without_server: false,
    })
}

fn items_changed(events: &[SyncEvent]) -> bool {
    events
        .iter()
        .any(|event| matches!(event, SyncEvent::ItemsChanged(kinds) if kinds.contains(&QUERY)))
}

/// Up to date, with one query in the account and one that never went up.
fn with_both() -> (Rig, Peer) {
    let (mut rig, peer, _) = member();
    rig.start();
    assert_eq!(rig.status(), Status::UpToDate);
    rig.save_query("synced", "SELECT 1");
    rig.sync_now();
    // No round sees this one: nothing has looked at the database since.
    rig.save_query("local", "SELECT 2");

    (rig, peer)
}

fn assert_off(rig: &Rig) {
    assert_eq!(rig.status(), Status::Off);
    assert!(rig.state().account.is_none());
    assert!(rig.state().devices.is_empty());
    assert_eq!(rig.gate(), GateState::Open);
    assert!(rig.keyring.is_empty());
    assert!(rig.lock_is_free());
    let before = (rig.world.requests(), rig.world.streams());
    rig.advance(secs(3600));
    assert_eq!((rig.world.requests(), rig.world.streams()), before);
}

#[test]
fn sync_is_turned_off_and_the_data_stays() {
    let (rig, _peer) = with_both();

    let told = turn_off(&rig, false);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.queries(), ["SELECT 1", "SELECT 2"]);
    assert_off(&rig);
}

#[test]
fn turning_off_with_deletion_keeps_what_was_never_synced() {
    let (rig, _peer) = with_both();

    let told = turn_off(&rig, true);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.queries(), ["SELECT 2"]);
    assert!(items_changed(&told.events));
    assert_off(&rig);
}

#[test]
fn turning_off_that_does_not_reach_the_server_changes_nothing() {
    let (rig, _peer) = with_both();
    rig.world.answer_instead(|_| Some(Reply::dropped()));

    let told = turn_off(&rig, true);

    assert_eq!(told.answer(), Answer::Failed(Reason::Offline));
    assert_eq!(rig.queries(), ["SELECT 1", "SELECT 2"]);
    assert!(!rig.keyring.is_empty());
}

#[test]
fn with_the_keys_gone_it_is_turned_off_without_the_server() {
    let (mut rig, _peer) = with_both();
    rig.stop();
    rig.keyring.lose_everything();
    rig.start();
    assert_eq!(rig.status(), Status::Stopped(StoppedReason::KeysGone));
    let before = rig.world.requests();

    let told = turn_off(&rig, true);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.world.requests(), before);
    assert_eq!(rig.status(), Status::Off);
    assert_eq!(rig.queries(), ["SELECT 2"]);
}

#[test]
fn turning_off_that_is_cut_is_finished_after_a_restart() {
    let (mut rig, _peer) = with_both();
    rig.keyring.fail_deletes(true);
    let told = turn_off(&rig, false);
    assert_eq!(
        told.answer(),
        Answer::Failed(Reason::Stopped(StoppedReason::Keyring(
            KeyringError::Failed
        )))
    );

    rig.keyring.fail_deletes(false);
    rig.restart();

    assert_off(&rig);
}

#[test]
fn turning_off_is_refused_while_it_makes_no_sense() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();
    let told = turn_off(&rig, false);
    assert_eq!(told.answer(), Answer::Refused(Refused::NoAccount));
    assert!(rig.tables_of_sync().is_empty());
}

#[test]
fn turning_off_waits_for_an_unfinished_approval() {
    let (rig, _peer) = with_both();
    let machine = dbflux_sync_client::test_support::Machine::default();
    let now = std::time::Instant::now();
    let mut request = dbflux_sync_client::flow::join::start(
        machine.host(&rig.world),
        dbflux_sync_protocol::DeviceName::new("thinkpad").expect("name"),
        dbflux_sync_protocol::DeviceSystem::Linux,
        now,
        &dbflux_sync_client::test_support::MemoryStore::default(),
    )
    .expect("join");
    request.send(now).expect("send");
    let code = Secret::new(request.codes().expect("codes").0.to_string());
    let told = rig.ask(Request::Approve { code });
    let flow = told.id;
    rig.world.answer_instead(|request| {
        (request.method == "PUT" && request.path.ends_with("/reply")).then(Reply::dropped)
    });
    rig.say(flow, Step::CodesMatch);
    rig.world.honest_again();
    rig.ask(Request::Cancel(flow));

    let told = turn_off(&rig, true);

    assert_eq!(
        told.answer(),
        Answer::Refused(Refused::Unfinished(FlowKind::Approval))
    );
    assert_eq!(rig.queries(), ["SELECT 1", "SELECT 2"]);
}

#[test]
fn a_revocation_ends_the_open_flow_and_its_notice_is_forgotten_when_acted_on() {
    let (mut rig, peer, device) = up_to_date();
    // A dialog is open when the revocation is seen.
    let told = rig.ask(Request::Revoke {
        device: peer.machine.member(&rig.world).device_id,
    });
    let flow = told.id;
    super::flows::revoke_the_rig(&rig, &peer, device, false);

    rig.advance(secs(30));

    let told = Told {
        id: flow,
        events: rig.events(),
    };
    assert!(
        matches!(
            told.steps(flow).as_slice(),
            [FlowStep::Ended(Reason::Revoked), FlowStep::Closed]
        ),
        "{:?}",
        told.events
    );
    assert!(matches!(rig.status(), Status::Revoked(_)));
    rig.restart();
    let notice = rig
        .events()
        .into_iter()
        .find_map(|event| match event {
            SyncEvent::AccountNotices(notices) => notices.into_iter().next(),
            _ => None,
        })
        .expect("the notice");

    let told = rig.ask(Request::NoticeShown(notice));

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.status(), Status::Off);
    assert!(rig.lock_is_free());
    rig.restart();
    assert_eq!(rig.status(), Status::Off);
    let told_again = rig.events();
    assert!(
        told_again
            .iter()
            .all(|event| !matches!(event, SyncEvent::AccountNotices(_))),
        "{told_again:?}"
    );
}

#[test]
fn another_process_has_the_lock() {
    let (mut rig, _peer, _) = member();
    let lock = rig.ui.try_sync_lock().expect("lock").expect("free");
    rig.start();
    assert_eq!(rig.status(), Status::OtherProcess);
    let requests = [
        Request::Join {
            server: rig.server(),
            name: "desk".to_owned(),
        },
        Request::Preview,
        Request::TurnOff {
            delete_local: false,
            without_server: false,
        },
        Request::Discard(FlowKind::Creating),
    ];

    for request in requests {
        let told = rig.ask(request);
        assert_eq!(told.answer(), Answer::Refused(Refused::OtherProcess));
    }
    let told = rig.ask(Request::SyncNow);
    assert_eq!(told.answer(), Answer::Done);
    drop(lock);
}

/// One synced query that was then edited, and one that stays as it was synced.
fn with_two_synced() -> (Rig, Peer, String) {
    let (rig, peer, _) = up_to_date();
    let edited = rig.save_query("edited", "SELECT 1");
    rig.save_query("kept in step", "SELECT 2");
    rig.sync_now();

    (rig, peer, edited)
}

fn edit(rig: &Rig, id: &str) {
    let queries = rig.ui.saved_queries();
    queries.set_sql(id, "SELECT 10").expect("edit");
}

#[test]
fn turning_off_with_deletion_keeps_an_edit_that_waits() {
    let (rig, _peer, edited) = with_two_synced();
    // No round sees it: nothing has looked at the database since.
    edit(&rig, &edited);

    let told = turn_off(&rig, true);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.queries(), ["SELECT 10"]);
}

#[test]
fn turning_off_with_deletion_keeps_an_edit_whose_upload_has_no_answer() {
    let (rig, _peer, edited) = with_two_synced();
    edit(&rig, &edited);
    rig.world.answer_instead(|request| {
        (request.method == "POST" && request.path.ends_with("/commits")).then(Reply::dropped)
    });
    rig.sync_now();
    assert_eq!(rig.status(), Status::Offline);
    rig.world.honest_again();

    let told = turn_off(&rig, true);

    assert_eq!(told.answer(), Answer::Done);
    assert_eq!(rig.queries(), ["SELECT 10"]);
}

#[test]
fn a_wipe_deletes_an_edit_that_waits() {
    let (rig, peer, edited) = with_two_synced();
    let device = rig.state().account.expect("account").device;
    super::flows::revoke_the_rig(&rig, &peer, device, true);
    edit(&rig, &edited);

    rig.sync_now();

    assert!(matches!(rig.status(), Status::Revoked(_)));
    assert_eq!(rig.queries(), Vec::<String>::new());
}

#[test]
fn turning_off_with_the_server_says_that_the_device_stays_listed() {
    let (rig, _peer) = with_both();
    let device = rig.state().account.expect("account").device;

    let told = turn_off(&rig, false);

    assert_eq!(told.answer(), Answer::Done);
    let events = [told.events, rig.events()].concat();
    assert!(
        events.iter().any(|event| matches!(
            event,
            SyncEvent::AccountNotices(notices) if notices.iter().any(|notice| matches!(
                notice,
                dbflux_sync_client::Notice::LeftListed { device_id, .. } if *device_id == device
            ))
        )),
        "{events:?}"
    );
}

/// The copy of the account that sync keeps does not read any more.
#[test]
fn turning_off_anyway_works_with_a_copy_that_cannot_be_read() {
    for delete_local in [false, true] {
        let (mut rig, _peer) = with_both();
        rig.stop();
        test_support::execute_batch_at(
            &rig.database,
            "UPDATE syn_store_messages SET body = 'broken'",
        )
        .expect("break");
        rig.start();
        assert!(matches!(rig.status(), Status::Stopped(_)));

        let told = rig.ask(Request::TurnOff {
            delete_local,
            without_server: true,
        });

        assert_eq!(
            told.answer(),
            Answer::Done,
            "{delete_local}: {:?}",
            told.events
        );
        assert_eq!(rig.status(), Status::Off);
        assert_eq!(rig.gate(), GateState::Open);
        assert!(rig.keyring.is_empty());
        let mut kept = rig.queries();
        kept.sort();
        let expected: &[&str] = match delete_local {
            // What never went up stays.
            true => &["SELECT 2"],
            false => &["SELECT 1", "SELECT 2"],
        };
        assert_eq!(kept, expected, "{delete_local}");
    }
}

#[test]
fn joining_the_account_again_takes_back_that_the_device_stays_listed() {
    let (world, laptop, _) = account();
    let mut rig = Rig::new(world);
    join(&rig, &laptop);
    rig.start();
    turn_off(&rig, false);
    rig.events();

    let told = rig.ask(Request::Join {
        server: rig.server(),
        name: "desk".to_owned(),
    });
    let flow = told.id;
    let FlowStep::JoinCode { code, .. } = told.step(flow) else {
        panic!("expected a code: {:?}", told.events);
    };
    super::joining::approve_on(&rig.world, &laptop, &code);
    rig.advance(secs(2));
    let done = rig.say(flow, Step::CodesMatch);
    assert_eq!(done.answer(), Answer::Done);
    rig.sync_now();

    let events = [done.events, rig.events()].concat();
    assert!(
        events.iter().any(|event| matches!(
            event,
            SyncEvent::AccountNoticesDropped(dropped) if matches!(
                dropped[..],
                [dbflux_sync_client::Notice::LeftListed { .. }]
            )
        )),
        "{events:?}"
    );
    rig.stop();
    let store = rig.store();
    assert!(
        rig.host(&store)
            .saved()
            .expect("saved")
            .notices()
            .is_empty()
    );
}
