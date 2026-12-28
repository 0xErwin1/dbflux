#![allow(clippy::unwrap_used, clippy::expect_used)]

use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::{GateReason, GateState, KindChoice, SyncCollection, SyncGate};
use gpui::{AppContext as _, Entity, TestAppContext};

use super::{SyncReadOnly, read_only, read_only_line};
use crate::app_state_entity::AppStateEntity;

const QUERY: SyncCollection = SyncCollection::SavedSqlQuery;
const SNIPPET: SyncCollection = SyncCollection::Snippet;

struct Rig {
    app_state: Entity<AppStateEntity>,
    gate: SyncGate,
    monitor: Entity<SyncReadOnly>,
}

/// A database whose sync tracks `tracked`, watched from the start.
fn rig(cx: &mut TestAppContext, tracked: &[SyncCollection]) -> Rig {
    let runtime = StorageRuntime::in_memory().expect("in-memory storage");
    let gate = runtime.sync_gate();
    if !tracked.is_empty() {
        let choices: Vec<KindChoice> = tracked
            .iter()
            .map(|collection| KindChoice::Enable {
                collection: *collection,
                generation: 1,
            })
            .collect();
        runtime
            .change_tracking()
            .expect("tracking")
            .choose("space", &choices, None)
            .expect("enable");
    }
    let app_state = cx.update(|cx| {
        cx.new(|_| AppStateEntity::new_with_storage_runtime(runtime).expect("app state"))
    });
    let monitor = cx.update(|cx| read_only(&app_state, cx));
    cx.run_until_parked();

    Rig {
        app_state,
        gate,
        monitor,
    }
}

fn closed(reason: GateReason, open_kinds: Vec<SyncCollection>) -> GateState {
    GateState::Closed { reason, open_kinds }
}

fn set(cx: &mut TestAppContext, rig: &Rig, state: GateState) {
    rig.gate.set(state);
    cx.run_until_parked();
}

fn reasons(cx: &mut TestAppContext, rig: &Rig) -> [Option<GateReason>; 2] {
    rig.monitor
        .read_with(cx, |monitor, _| [QUERY, SNIPPET].map(|k| monitor.reason(k)))
}

#[gpui::test]
fn nothing_is_read_only_with_sync_off(cx: &mut TestAppContext) {
    let off = rig(cx, &[]);
    set(cx, &off, closed(GateReason::Offline, Vec::new()));
    assert_eq!(reasons(cx, &off), [None, None], "sync is off");
}

#[gpui::test]
fn a_kind_that_is_off_stays_editable(cx: &mut TestAppContext) {
    let queries = rig(cx, &[QUERY]);
    set(cx, &queries, closed(GateReason::Offline, Vec::new()));
    assert_eq!(reasons(cx, &queries), [Some(GateReason::Offline), None]);
}

#[gpui::test]
fn it_follows_the_gate_as_it_closes_and_opens(cx: &mut TestAppContext) {
    let rig = rig(cx, &[QUERY, SNIPPET]);
    let notified = std::rc::Rc::new(std::cell::Cell::new(0));
    let count = notified.clone();
    cx.update(|cx| {
        cx.observe(&rig.monitor, move |_, _| count.set(count.get() + 1))
            .detach();
    });

    set(cx, &rig, GateState::Open);
    assert_eq!(reasons(cx, &rig), [None, None]);

    set(cx, &rig, closed(GateReason::Stopped, vec![QUERY]));
    assert_eq!(reasons(cx, &rig), [None, Some(GateReason::Stopped)]);
    assert!(notified.get() >= 2);
    let again = cx.update(|cx| read_only(&rig.app_state, cx));
    assert_eq!(again, rig.monitor, "one for the application");
}

#[test]
fn each_reason_has_its_line_and_a_start_has_none() {
    for (reason, line) in [
        (GateReason::Offline, Some("Read-only: offline")),
        (GateReason::Stopped, Some("Read-only: sync is stopped")),
        (
            GateReason::ReadOnlyAccount,
            Some("Read-only: sync is stopped"),
        ),
        (
            GateReason::OtherProcess,
            Some("Read-only: another DBFlux process is syncing"),
        ),
        (GateReason::NotStarted, None),
    ] {
        assert_eq!(read_only_line(reason).as_deref(), line, "{reason:?}");
    }
}

#[gpui::test]
fn it_speaks_only_when_the_kinds_or_the_gate_change(cx: &mut TestAppContext) {
    use dbflux_app::sync::worker::{KindInfo, Status, SyncEvent, SyncState};
    use dbflux_storage::SyncCollection::Snippet;

    let runtime = StorageRuntime::in_memory().expect("in-memory storage");
    let gate = runtime.sync_gate();
    let app_state = cx.update(|cx| {
        cx.new(|_| AppStateEntity::new_with_storage_runtime(runtime).expect("app state"))
    });
    // A handle with no worker, so that nothing but the test moves anything.
    let sync = cx.update(|cx| {
        let (sync, _events) = crate::sync::listen(app_state.clone(), cx);
        cx.set_global(crate::sync::SyncGlobal(sync.clone()));
        sync
    });
    let monitor = cx.update(|cx| read_only(&app_state, cx));
    cx.run_until_parked();
    let told = std::rc::Rc::new(std::cell::Cell::new(0));
    let _subscription = cx.update(|cx| {
        let told = told.clone();
        cx.observe(&monitor, move |_, _| told.set(told.get() + 1))
    });
    let state = |status, kinds: Vec<KindInfo>| {
        SyncEvent::State(SyncState {
            status,
            kinds,
            ..SyncState::default()
        })
    };
    let say = |cx: &mut TestAppContext, event| {
        sync.update(cx, |sync, cx| sync.tell(event, cx));
        cx.run_until_parked();
    };

    say(cx, state(Status::Syncing, Vec::new()));
    say(cx, state(Status::UpToDate, Vec::new()));
    assert_eq!(told.get(), 0, "nothing changed");

    cx.update(|cx| {
        app_state
            .read(cx)
            .storage_runtime()
            .change_tracking()
            .expect("tracking")
            .choose(
                "space",
                &[KindChoice::Enable {
                    collection: Snippet,
                    generation: 1,
                }],
                None,
            )
            .expect("enable");
    });
    let on = vec![KindInfo {
        kind: Snippet,
        items: 0,
        state: crate::sync::KindState::On,
        waiting: false,
    }];
    say(cx, state(Status::UpToDate, on));
    assert_eq!(told.get(), 1, "a kind is synced now");

    gate.set(closed(GateReason::Offline, Vec::new()));
    cx.run_until_parked();
    assert_eq!(told.get(), 2, "the gate closed");
    assert_eq!(
        monitor.read_with(cx, |monitor, _| monitor.reason(Snippet)),
        Some(GateReason::Offline)
    );
}

#[gpui::test]
fn a_tracking_that_did_not_open_is_opened_at_the_next_reload(cx: &mut TestAppContext) {
    let runtime = StorageRuntime::in_memory().expect("in-memory storage");
    let gate = runtime.sync_gate();
    let database = runtime.dbflux_db_path().to_path_buf();
    runtime
        .change_tracking()
        .expect("tracking")
        .choose(
            "space",
            &[KindChoice::Enable {
                collection: QUERY,
                generation: 1,
            }],
            None,
        )
        .expect("enable");
    let app_state = cx.update(|cx| {
        cx.new(|_| AppStateEntity::new_with_storage_runtime(runtime).expect("app state"))
    });
    // Nothing can be opened where a directory is.
    let aside = database.with_extension("aside");
    std::fs::rename(&database, &aside).expect("aside");
    std::fs::create_dir(&database).expect("directory");
    let monitor = cx.update(|cx| read_only(&app_state, cx));
    cx.run_until_parked();
    std::fs::remove_dir(&database).expect("removed");
    std::fs::rename(&aside, &database).expect("back");
    let rig = Rig {
        app_state,
        gate,
        monitor,
    };

    set(cx, &rig, closed(GateReason::Offline, Vec::new()));

    assert_eq!(reasons(cx, &rig), [Some(GateReason::Offline), None]);
}
