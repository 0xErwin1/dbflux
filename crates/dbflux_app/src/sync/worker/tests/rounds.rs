use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use dbflux_storage::{GateReason, GateState};
use dbflux_sync::Notice;
use dbflux_sync_client::{flow::leave, test_support::account};

use super::*;

#[test]
fn without_an_account_nothing_is_done_that_anyone_can_notice() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    let before = rig.world.requests();

    rig.start();
    rig.advance(secs(3600));
    rig.sync_now();
    let id = rig.save_query("mine", "select 1");

    assert_eq!(rig.status(), Status::Off);
    assert_eq!(rig.gate(), GateState::Open);
    rig.stop();
    assert_eq!(rig.world.requests(), before);
    assert_eq!(rig.keyring.calls(), 0);
    assert_eq!(rig.tables_of_sync(), Vec::<String>::new());
    assert!(!rig.lock_file().exists());
    assert!(rig.audit.rows().is_empty());
    assert!(!id.is_empty());
}

#[test]
fn a_member_syncs_at_start_and_the_gate_opens_after_that_round() {
    let (mut rig, _laptop, _) = member();
    assert!(matches!(
        rig.gate(),
        GateState::Closed {
            reason: GateReason::NotStarted,
            ..
        }
    ));

    rig.start();

    assert_eq!(rig.status(), Status::UpToDate);
    assert!(rig.state().last_sync.is_some());
    assert_eq!(rig.state().unfinished, Vec::new());
    assert_eq!(*rig.gates.lock().expect("gates"), [GateState::Open]);
}

#[test]
fn the_lock_of_another_process_is_waited_for() {
    let (mut rig, _laptop, _) = member();
    let lock = rig.ui.try_sync_lock().expect("lock").expect("free");
    let before = rig.world.requests();

    rig.start();

    assert_eq!(rig.status(), Status::OtherProcess);
    assert_eq!(rig.gate().closes(QUERY), Some(GateReason::OtherProcess));
    assert_eq!(rig.world.requests(), before);

    drop(lock);
    rig.advance(secs(10));

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.gate(), GateState::Open);
}

#[test]
fn a_local_write_is_noticed_and_pushed() {
    let (rig, mut laptop, _) = up_to_date();
    let commits = rig.world.commit_bodies().len();

    rig.save_query("mine", "select 1");
    rig.advance(secs(1));
    rig.advance(secs(2));

    assert_eq!(rig.world.commit_bodies().len(), commits + 1);
    laptop.sync(&rig.world);
    assert_eq!(queries(&laptop.runtime), ["select 1"]);
}

#[test]
fn a_write_of_another_connection_is_noticed_too() {
    let (rig, mut laptop, _) = up_to_date();
    let other = StorageRuntime::for_path(rig.database.clone()).expect("runtime");
    other.sync_gate().set(GateState::Open);

    save_query(&other, "theirs", "select 2");
    rig.advance(secs(1));
    rig.advance(secs(2));

    laptop.sync(&rig.world);
    assert_eq!(queries(&laptop.runtime), ["select 2"]);
}

#[test]
fn a_write_that_is_of_no_synced_item_starts_no_round() {
    let (rig, _laptop, _) = up_to_date();
    let before = rig.world.requests();

    test_support::execute_batch_at(&rig.database, "CREATE TABLE elsewhere (id INTEGER)")
        .expect("another write");
    rig.advance(secs(1));
    rig.advance(secs(2));

    assert_eq!(rig.world.requests(), before);
}

#[test]
fn what_another_device_wrote_is_told_as_changed() {
    let (rig, mut laptop, _) = up_to_date();
    save_query(&laptop.runtime, "theirs", "select 3");
    laptop.sync(&rig.world);
    rig.events();

    rig.advance(secs(30));

    assert_eq!(rig.queries(), ["select 3"]);
    let changed: Vec<_> = rig
        .events()
        .into_iter()
        .filter_map(|event| match event {
            SyncEvent::ItemsChanged(kinds) => Some(kinds),
            _ => None,
        })
        .collect();
    assert_eq!(changed, [[QUERY].into_iter().collect()]);
}

#[test]
fn a_conflict_is_told_once() {
    let (rig, mut laptop, _) = up_to_date();
    let id = rig.save_query("report", "select 1");
    rig.sync_now();
    laptop.sync(&rig.world);
    test_support::execute_batch(
        &laptop.runtime,
        "UPDATE st_saved_queries SET sql = 'select 2'",
    )
    .expect("edit");
    laptop.sync(&rig.world);
    rig.ui.saved_queries().delete(&id).expect("delete");
    rig.save_query("other", "select 4");
    test_support::execute_batch(&rig.ui, "UPDATE st_saved_queries SET sql = 'select 5'")
        .expect("edit");
    rig.events();

    rig.sync_now();
    rig.sync_now();

    let told: Vec<Notice> = rig
        .events()
        .into_iter()
        .filter_map(|event| match event {
            SyncEvent::Notices(notices) => Some(notices),
            _ => None,
        })
        .flatten()
        .collect();
    assert_eq!(told.len(), 1, "{told:?}");
}

#[test]
fn what_is_left_for_ever_does_not_spin() {
    let (mut rig, _laptop, _) = member();
    rig.world.limit_commits(Some(0));
    rig.ui.sync_gate().set(GateState::Open);
    rig.save_query("mine", "select 1");

    rig.start();
    let commits = rig.world.commit_bodies().len();
    rig.advance(secs(1));

    assert!((1..=11).contains(&commits), "{commits}");
    assert!(rig.state().space_full);
    assert_eq!(rig.audit.rows().len(), 1);
}

#[test]
fn a_cut_join_is_dropped_at_start_and_told() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    {
        let store = rig.store();
        let now = Instant::now();
        let name = DeviceName::new("desk").expect("name");
        let mut request =
            join::start(rig.host(&store), name, DeviceSystem::Linux, now, &store).expect("join");
        request.send(now).expect("send");
    }

    rig.start();

    assert_eq!(rig.status(), Status::Off);
    assert_eq!(rig.gate(), GateState::Open);
    let notices: Vec<_> = rig
        .events()
        .into_iter()
        .filter_map(|event| match event {
            SyncEvent::AccountNotices(notices) => Some(notices),
            _ => None,
        })
        .flatten()
        .collect();
    assert!(
        matches!(
            notices[..],
            [dbflux_sync_client::Notice::JoinDropped { .. }]
        ),
        "{notices:?}"
    );
    assert!(rig.keyring.is_empty());
}

#[test]
fn a_second_window_without_an_account_never_says_another_process() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();
    let first = rig.worker.take().expect("started");

    rig.start();

    assert_eq!(rig.status(), Status::Off);
    assert_eq!(rig.gate(), GateState::Open);
    assert!(first.stop());
}

#[test]
fn an_account_made_by_another_process_closes_the_gate_of_this_one() {
    let (world, laptop, _) = account();
    let mut rig = Rig::new(world);
    rig.start();
    assert_eq!(rig.status(), Status::Off);

    let store = rig.store();
    join_on(&rig, &store, &laptop);
    enable(&rig.ui, &rig.world, &[QUERY, SNIPPET]);
    rig.advance(secs(10));

    assert_eq!(rig.status(), Status::OtherProcess);
    assert_eq!(rig.gate().closes(QUERY), Some(GateReason::OtherProcess));

    drop(store);
    rig.advance(secs(10));

    assert_eq!(rig.status(), Status::UpToDate);
    assert_eq!(rig.gate(), GateState::Open);
}

#[test]
fn the_lock_is_let_go_when_nothing_is_saved() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    {
        let lock = rig.ui.try_sync_lock().expect("lock").expect("free");
        let added = [("identity".to_owned(), vec!["{}".to_owned()])];
        lock.state()
            .expect("state")
            .append_messages(&BTreeMap::new(), &added.into_iter().collect())
            .expect("append");
    }

    rig.start();

    assert_eq!(rig.status(), Status::Off);
    assert!(rig.lock_is_free());
}

#[test]
fn an_item_too_large_is_told_as_held_once() {
    let (rig, _laptop, _) = up_to_date();
    rig.save_query("large", &"x".repeat(3_000_000));
    rig.events();

    rig.sync_now();
    rig.sync_now();

    let held: Vec<_> = rig
        .events()
        .into_iter()
        .filter_map(|event| match event {
            SyncEvent::Held(held) => Some(held),
            _ => None,
        })
        .collect();
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0][0].why, dbflux_sync::HeldWhy::TooLarge);
}

#[test]
fn what_another_process_may_have_changed_is_told_once_it_is_gone() {
    let (mut rig, _laptop, _) = member();
    let lock = rig.ui.try_sync_lock().expect("lock").expect("free");
    rig.start();
    rig.events();

    drop(lock);
    rig.advance(secs(10));
    rig.sync_now();

    let changed: Vec<_> = rig
        .events()
        .into_iter()
        .filter_map(|event| match event {
            SyncEvent::ItemsChanged(kinds) => Some(kinds),
            _ => None,
        })
        .collect();
    assert_eq!(changed, [[QUERY, SNIPPET].into_iter().collect()]);
}

#[test]
fn what_another_process_deleted_as_it_left_is_told_too() {
    let (mut rig, _laptop, _) = member();
    let lock = rig.ui.try_sync_lock().expect("lock").expect("free");
    rig.start();
    rig.events();
    let tracking = rig.ui.change_tracking().expect("tracking");
    for kind in [QUERY, SNIPPET] {
        tracking.disable(kind).expect("disable");
    }

    drop(lock);
    rig.advance(secs(10));

    let told = rig.events().into_iter().any(|event| {
        matches!(event, SyncEvent::ItemsChanged(kinds) if kinds == [QUERY, SNIPPET].into_iter().collect())
    });
    assert!(told);
}

#[test]
fn a_database_nobody_wrote_is_not_asked_again() {
    let (world, _laptop, _) = account();
    let mut rig = Rig::new(world);
    {
        let lock = rig.ui.try_sync_lock().expect("lock").expect("free");
        let added = [("identity".to_owned(), vec!["{}".to_owned()])];
        lock.state()
            .expect("state")
            .append_messages(&BTreeMap::new(), &added.into_iter().collect())
            .expect("append");
    }
    rig.start();
    let _other_process = rig.ui.try_sync_lock().expect("lock").expect("free");

    rig.advance(secs(10));

    assert_eq!(rig.status(), Status::Off);
}

#[test]
fn what_another_process_wrote_is_told_when_it_turned_sync_off() {
    let (mut rig, _laptop, _) = member();
    let store = rig.store();
    rig.start();
    assert_eq!(rig.status(), Status::OtherProcess);
    rig.events();
    let tracking = rig.ui.change_tracking().expect("tracking");
    for kind in [QUERY, SNIPPET] {
        tracking.disable(kind).expect("disable");
    }
    leave::forget(rig.host(&store), &store)
        .expect("forget")
        .finish(&store)
        .expect("finish");
    drop(store);

    rig.advance(secs(10));

    assert_eq!(rig.status(), Status::Off);
    let told = rig
        .events()
        .iter()
        .filter(|event| matches!(event, SyncEvent::ItemsChanged(_)))
        .count();
    assert_eq!(told, 1);
}

/// What a round that changes nothing costs, the period after period.
#[test]
fn ten_quiet_rounds_make_few_requests() {
    let (rig, _peer, _) = up_to_date();
    rig.sync_now();
    rig.sync_now();
    let before = rig.world.requests();

    for _ in 0..10 {
        rig.advance(secs(30));
    }

    // Six for each round, and one for when the devices were last seen, which
    // falls due once in five minutes. Nothing for their names.
    assert_eq!(rig.world.requests() - before, 61);
}

#[test]
fn the_devices_are_asked_for_every_five_minutes_and_when_the_person_does_something() {
    let (rig, _peer, _) = up_to_date();
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&asked);
    rig.world.before_each_request(move |request| {
        if request.path == "/v1/devices" {
            counted.fetch_add(1, Ordering::SeqCst);
        }
    });
    let since = || asked.swap(0, Ordering::SeqCst);

    rig.sync_now();
    assert_eq!(since(), 1);
    for _ in 0..9 {
        rig.advance(secs(30));
    }
    assert_eq!(since(), 0);
    rig.advance(secs(30));
    assert_eq!(since(), 1);
    rig.ask(Request::SetKind {
        kind: SNIPPET,
        choice: crate::sync::worker::Choice::Off,
    });
    assert_eq!(since(), 1);
}
