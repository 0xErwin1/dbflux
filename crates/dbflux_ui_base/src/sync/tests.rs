#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
// The keyring double implements a trait whose methods return a `Result`.
#![allow(clippy::unwrap_in_result)]

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use dbflux_app::sync::worker::{
    AccountInfo, Answer, DeviceInfo, FlowStep, Request, RequestId, Secret, Status, Step, SyncEvent,
    SyncState, WorkerGone,
};
use dbflux_core::access::AccessKind;
use dbflux_core::{ConnectionProfile, DbConfig, SshAuthMethod, SshTunnelConfig, SshTunnelProfile};
use dbflux_storage::bootstrap::StorageRuntime;
use dbflux_storage::error::StorageError;
use dbflux_storage::repositories::ssh_tunnel_profiles::SshTunnelProfileRepository;
use dbflux_storage::repositories::state::saved_queries::SavedQueryDto;
use dbflux_storage::{
    GateReason, GateState, RemoteBatch, RemoteOp, SnippetDraft, SyncCollection, test_support,
};
use dbflux_sync_client::test_support::World;
use dbflux_sync_client::{KeyRef, Keyring, KeyringError};
use dbflux_sync_protocol::DeviceId;
use gpui::{AppContext as _, Entity, TestAppContext};
use uuid::Uuid;
use zeroize::Zeroizing;

use super::{
    MAX_WAITING, SyncHandle, SyncNews, Waiting, device_name, handle, is_wanted, listen, start,
    stop, worker,
};
use crate::SavedItemsReloaded;
use crate::app_state_entity::{AppStateEntity, AppStateGlobal};
use crate::toast::{ToastGlobal, ToastHost};
use crate::user_error::capture::capture_user_error_events;

#[derive(Default)]
struct TestKeyring {
    entries: Mutex<BTreeMap<String, String>>,
    calls: AtomicUsize,
}

impl Keyring for TestKeyring {
    fn store(&self, key: &KeyRef, secret: &str) -> Result<(), KeyringError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let mut entries = self.entries.lock().expect("ring");
        entries.insert(key.name(), secret.to_owned());
        Ok(())
    }

    fn load(&self, key: &KeyRef) -> Result<Zeroizing<String>, KeyringError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let entries = self.entries.lock().expect("ring");
        let held = entries.get(&key.name()).cloned();
        held.map(Zeroizing::new).ok_or(KeyringError::NotFound)
    }

    fn delete(&self, key: &KeyRef) -> Result<(), KeyringError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let held = self.entries.lock().expect("ring").remove(&key.name());
        held.map(drop).ok_or(KeyringError::NotFound)
    }
}

struct Rig {
    app_state: Entity<AppStateEntity>,
    database: PathBuf,
    _directory: tempfile::TempDir,
}

fn rig(cx: &mut TestAppContext) -> Rig {
    // The worker is a real thread that wakes the foreground.
    cx.executor().allow_parking();
    let directory = tempfile::tempdir().expect("directory");
    let database = directory.path().join("dbflux.db");
    let runtime = StorageRuntime::for_path(database.clone()).expect("runtime");
    let app_state = cx.update(|cx| {
        cx.new(|_| AppStateEntity::new_with_storage_runtime(runtime).expect("app state"))
    });

    Rig {
        app_state,
        database,
        _directory: directory,
    }
}

/// Runs the foreground until the condition holds.
fn until(cx: &mut TestAppContext, mut holds: impl FnMut(&mut TestAppContext) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        cx.run_until_parked();
        if holds(cx) {
            return;
        }
        assert!(Instant::now() < deadline, "never held");
        std::thread::sleep(Duration::from_millis(10));
    }
}

type Heard = Rc<RefCell<Vec<(RequestId, Result<FlowStep, Answer>)>>>;

fn hear(cx: &mut TestAppContext, sync: &Entity<SyncHandle>) -> Heard {
    let heard = Heard::default();
    let into = heard.clone();
    cx.update(|cx| {
        cx.subscribe(sync, move |_, news: &SyncNews, _| {
            into.borrow_mut().push(match news {
                SyncNews::Answer(id, answer) => (*id, Err(answer.clone())),
                SyncNews::Flow(id, step) => (*id, Ok(step.clone())),
            });
        })
        .detach();
    });
    heard
}

fn listening(cx: &mut TestAppContext, rig: &Rig) -> (Entity<SyncHandle>, super::EventSender) {
    let app_state = rig.app_state.clone();
    cx.update(|cx| listen(app_state, cx))
}

fn started(cx: &mut TestAppContext, rig: &Rig, keyring: Arc<TestKeyring>) -> Entity<SyncHandle> {
    let app_state = rig.app_state.clone();
    cx.update(|cx| start(&app_state, keyring, cx));
    cx.update(|cx| handle(cx)).expect("started")
}

fn status(cx: &mut TestAppContext, sync: &Entity<SyncHandle>) -> Status {
    sync.read_with(cx, |sync, _| sync.state().status.clone())
}

/// Tells the events from another thread, as the worker does.
fn tell(events: super::EventSender, told: Vec<SyncEvent>) {
    std::thread::spawn(move || told.into_iter().for_each(events))
        .join()
        .expect("sender");
}

fn id_of_a_request(cx: &mut TestAppContext, rig: &Rig) -> Vec<RequestId> {
    let sync = started(cx, rig, Arc::default());
    sync.update(cx, |sync, _| {
        (0..3)
            .map(|_| sync.send(Request::SyncNow).expect("running"))
            .collect()
    })
}

#[gpui::test]
fn events_reach_the_foreground_in_order(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let ids = id_of_a_request(cx, &rig);
    let (sync, events) = listening(cx, &rig);
    let heard = hear(cx, &sync);

    tell(
        events,
        vec![
            SyncEvent::Flow(ids[0], FlowStep::Working),
            SyncEvent::Answer(ids[1], Answer::Done),
            SyncEvent::Flow(ids[0], FlowStep::Closed),
            SyncEvent::Answer(ids[2], Answer::Done),
        ],
    );
    until(cx, |_| heard.borrow().len() == 4);

    let order: Vec<(RequestId, bool)> = heard
        .borrow()
        .iter()
        .map(|(id, news)| (*id, news.is_ok()))
        .collect();
    assert_eq!(
        order,
        [
            (ids[0], true),
            (ids[1], false),
            (ids[0], true),
            (ids[2], false)
        ]
    );
}

#[gpui::test]
fn a_step_nobody_listens_to_is_dropped(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let ids = id_of_a_request(cx, &rig);
    let (sync, events) = listening(cx, &rig);
    let notified = Rc::new(Cell::new(false));
    let seen = notified.clone();
    cx.update(|cx| cx.observe(&sync, move |_, _| seen.set(true)).detach());

    let state = dbflux_app::sync::worker::SyncState {
        status: Status::Off,
        ..Default::default()
    };
    tell(
        events,
        vec![
            SyncEvent::Flow(ids[0], FlowStep::Words(Secret::new("words"))),
            SyncEvent::State(state),
        ],
    );
    until(cx, |cx| status(cx, &sync) == Status::Off);
    let heard = hear(cx, &sync);
    cx.run_until_parked();

    assert!(notified.get());
    assert!(heard.borrow().is_empty());
    assert!(sync.update(cx, |sync, _| sync.take_waiting()).is_empty());
}

fn count_reloads(cx: &mut TestAppContext, rig: &Rig) -> Rc<Cell<usize>> {
    let reloads = Rc::new(Cell::new(0));
    let count = reloads.clone();
    cx.update(|cx| {
        cx.subscribe(&rig.app_state, move |_, _: &SavedItemsReloaded, _| {
            count.set(count.get() + 1);
        })
        .detach();
    });
    reloads
}

/// A saved query and a snippet that reached the database behind the caches.
fn write_behind_the_caches(cx: &mut TestAppContext, rig: &Rig) {
    rig.app_state.read_with(cx, |state, _| {
        let query = SavedQueryDto::new("synced".to_owned(), "SELECT 1".to_owned(), None);
        state
            .storage_runtime()
            .saved_queries()
            .insert(&query)
            .expect("query");
        state
            .snippets
            .repo()
            .insert(&SnippetDraft {
                name: "Synced".to_owned(),
                prefix: "synced".to_owned(),
                language: "sql".to_owned(),
                body: "SELECT 2".to_owned(),
            })
            .expect("snippet");
    });
}

fn cached(cx: &mut TestAppContext, rig: &Rig) -> (usize, usize) {
    rig.app_state.read_with(cx, |state, _| {
        let queries = state.saved_queries();
        let snippets = state.snippets.all();
        (
            queries
                .iter()
                .filter(|query| query.name == "synced")
                .count(),
            snippets
                .iter()
                .filter(|snippet| snippet.prefix == "synced")
                .count(),
        )
    })
}

#[gpui::test]
fn items_changed_read_each_cache_again_once(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let (_sync, events) = listening(cx, &rig);
    let reloads = count_reloads(cx, &rig);
    write_behind_the_caches(cx, &rig);
    assert_eq!(cached(cx, &rig), (0, 0));

    let both = BTreeSet::from([SyncCollection::SavedSqlQuery, SyncCollection::Snippet]);
    tell(events, vec![SyncEvent::ItemsChanged(both)]);
    until(cx, |cx| cached(cx, &rig) == (1, 1));

    assert_eq!(reloads.get(), 2);
}

#[gpui::test]
fn a_kind_that_did_not_change_is_not_read(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let (_sync, events) = listening(cx, &rig);
    let reloads = count_reloads(cx, &rig);
    write_behind_the_caches(cx, &rig);

    let queries = BTreeSet::from([SyncCollection::SavedSqlQuery]);
    tell(events, vec![SyncEvent::ItemsChanged(queries)]);
    until(cx, |cx| cached(cx, &rig).0 == 1);

    assert_eq!((cached(cx, &rig), reloads.get()), ((1, 0), 1));
}

#[gpui::test]
fn a_cache_that_cannot_be_read_again_is_reported(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let (_sync, events) = listening(cx, &rig);
    // Where the failure is reported.
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
        cx.set_global(AppStateGlobal {
            entity: rig.app_state.clone(),
        });
    });
    rig.app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "ALTER TABLE snp_snippets RENAME TO snp_gone;
             ALTER TABLE st_saved_queries RENAME TO st_gone",
        )
        .expect("break the tables");
    });

    let both = BTreeSet::from([SyncCollection::SavedSqlQuery, SyncCollection::Snippet]);
    let (_, reported) = capture_user_error_events(|| {
        tell(events, vec![SyncEvent::ItemsChanged(both)]);
        cx.run_until_parked();
    });

    assert_eq!(reported.len(), 2, "{reported:?}");
}

#[gpui::test]
fn what_waits_for_the_screens_is_bounded_and_the_last_ones_win(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let (sync, events) = listening(cx, &rig);
    let device = |number: usize| DeviceId::new(uuid::Uuid::from_u128(number as u128));

    let told = (0..MAX_WAITING + 3)
        .map(|number| SyncEvent::MayBeInAccount(device(number)))
        .collect();
    tell(events, told);
    cx.run_until_parked();
    let waiting = sync.update(cx, |sync, _| sync.take_waiting());

    assert_eq!(waiting.len(), MAX_WAITING);
    assert_eq!(waiting[0], Waiting::MayBeInAccount(device(3)));
    assert_eq!(
        waiting.last(),
        Some(&Waiting::MayBeInAccount(device(MAX_WAITING + 2)))
    );
    assert!(sync.update(cx, |sync, _| sync.take_waiting()).is_empty());
}

#[gpui::test]
fn a_notice_that_no_longer_holds_does_not_wait_any_more(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let (sync, events) = listening(cx, &rig);
    let notice = |number| dbflux_sync_client::Notice::JoinDropped {
        account_id: None,
        device_id: DeviceId::new(uuid::Uuid::from_u128(number)),
    };

    tell(
        events,
        vec![
            SyncEvent::AccountNotices(vec![notice(1), notice(2)]),
            SyncEvent::AccountNoticesDropped(vec![notice(1)]),
        ],
    );
    cx.run_until_parked();

    let waiting = sync.update(cx, |sync, _| sync.take_waiting());
    assert_eq!(waiting, [Waiting::Account(notice(2))]);
}

#[gpui::test]
fn sync_is_wanted_only_when_asked_for_or_in_use(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let wanted = |cx: &mut TestAppContext, asked: Option<&str>| {
        cx.update(|cx| is_wanted(asked.map(OsStr::new), &rig.app_state, cx))
    };

    assert!(!wanted(cx, None));
    assert!(!wanted(cx, Some("0")));
    assert!(!wanted(cx, Some("")));
    assert!(wanted(cx, Some("1")));

    rig.app_state.read_with(cx, |state, _| {
        test_support::execute_batch(
            state.storage_runtime(),
            "CREATE TABLE syn_store (id INTEGER)",
        )
        .expect("table");
    });
    assert!(wanted(cx, None));
}

#[gpui::test]
fn the_start_makes_one_worker(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let first = started(cx, &rig, Arc::default());
    let second_ring = Arc::new(TestKeyring::default());

    let second = started(cx, &rig, second_ring.clone());

    assert_eq!(first.entity_id(), second.entity_id());
    assert_eq!(Arc::strong_count(&second_ring), 1, "no second worker");
}

#[gpui::test]
fn without_an_account_a_start_costs_nothing(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let keyring = Arc::new(TestKeyring::default());

    let sync = started(cx, &rig, keyring.clone());
    until(cx, |cx| status(cx, &sync) == Status::Off);
    cx.update(stop).detach();
    until(cx, |cx| {
        sync.update(cx, |sync, _| sync.send(Request::SyncNow)) == Err(WorkerGone)
    });

    let tables = test_support::query_column_at(
        &rig.database,
        "SELECT name FROM sqlite_master WHERE name LIKE 'syn\\_%' ESCAPE '\\'",
        &[],
    )
    .expect("tables");
    assert!(tables.is_empty(), "{tables:?}");
    let mut lock = rig.database.clone().into_os_string();
    lock.push(".sync-lock");
    assert!(!PathBuf::from(lock).exists());
    assert_eq!(keyring.calls.load(Ordering::SeqCst), 0);
}

fn step_of(heard: &Heard, flow: RequestId) -> Option<FlowStep> {
    heard
        .borrow()
        .iter()
        .rev()
        .find_map(|(id, news)| news.as_ref().ok().filter(|_| *id == flow).cloned())
}

fn answered(heard: &Heard, request: RequestId) -> Option<Answer> {
    heard
        .borrow()
        .iter()
        .find_map(|(id, news)| news.as_ref().err().filter(|_| *id == request).cloned())
}

fn say(cx: &mut TestAppContext, sync: &Entity<SyncHandle>, request: Request) -> RequestId {
    sync.update(cx, |sync, _| sync.send(request))
        .expect("running")
}

/// An account made through the handle, as a dialog would.
fn create_account(cx: &mut TestAppContext, sync: &Entity<SyncHandle>, world: &World) {
    let heard = hear(cx, sync);
    until(cx, |cx| status(cx, sync) == Status::Off);
    let flow = say(
        cx,
        sync,
        Request::Create {
            server: world.origin().as_str().to_owned(),
            email: Secret::new("bo@example.com"),
            invite: Secret::new("DBF-7Q2M-XKLD"),
            name: "desk".to_owned(),
        },
    );
    assert!(sync.read_with(cx, |sync, _| sync.is_open(flow)));
    until(cx, |_| {
        matches!(step_of(&heard, flow), Some(FlowStep::Words(_)))
            && answered(&heard, flow).is_some()
    });
    assert_eq!(answered(&heard, flow), Some(Answer::Done));
    assert!(!sync.read_with(cx, |sync, _| sync.is_open(flow)));
    let Some(FlowStep::Words(words)) = step_of(&heard, flow) else {
        panic!("words");
    };
    say(cx, sync, Request::Step(flow, Step::WordsWritten));
    until(cx, |_| {
        matches!(step_of(&heard, flow), Some(FlowStep::AskWords(_)))
    });
    let Some(FlowStep::AskWords(positions)) = step_of(&heard, flow) else {
        panic!("positions");
    };
    let typed = positions.map(|position| {
        let word = words.expose().split_ascii_whitespace().nth(position - 1);
        Secret::new(word.expect("word"))
    });
    say(cx, sync, Request::Step(flow, Step::AskedWords(typed)));
    until(cx, |cx| status(cx, sync) == Status::UpToDate);
}

#[gpui::test]
fn the_exit_does_not_block_with_a_worker_that_does_not_end(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let world = World::empty();
    let sync = started(cx, &rig, Arc::default());
    create_account(cx, &sync, &world);
    let (release, hold) = mpsc::channel::<()>();
    let (asked, arrived) = mpsc::channel::<()>();
    let hold = Mutex::new(hold);
    world.before_each_request(move |_| {
        asked.send(()).ok();
        // Returns once the test drops the sender.
        hold.lock().expect("hold").recv().ok();
    });
    say(cx, &sync, Request::SyncNow);
    arrived
        .recv_timeout(Duration::from_secs(60))
        .expect("a request");

    let began = Instant::now();
    let stopping = cx.update(stop);
    assert!(began.elapsed() < Duration::from_secs(1));
    let ended = Rc::new(Cell::new(false));
    let done = ended.clone();
    cx.update(|cx| {
        cx.spawn(async move |_| {
            stopping.await;
            done.set(true);
        })
        .detach();
    });
    cx.run_until_parked();
    assert!(!ended.get(), "waits for the worker");
    assert_eq!(
        sync.update(cx, |sync, _| sync.send(Request::SyncNow)),
        Err(WorkerGone)
    );
    until(cx, |_| ended.get());

    let waited = began.elapsed();
    assert!(
        waited >= Duration::from_secs(2) && waited < Duration::from_secs(8),
        "{waited:?}"
    );
    drop(release);
    world.honest_again();
}

#[gpui::test]
fn the_exit_ends_the_worker(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let sync = started(cx, &rig, Arc::default());
    until(cx, |cx| status(cx, &sync) == Status::Off);
    let gate = rig
        .app_state
        .read_with(cx, |state, _| state.storage_runtime().sync_gate());

    let ended = Rc::new(Cell::new(false));
    let done = ended.clone();
    let stopping = cx.update(stop);
    cx.update(|cx| {
        cx.spawn(async move |_| {
            stopping.await;
            done.set(true);
        })
        .detach();
    });
    until(cx, |_| ended.get());

    assert_ne!(
        gate.state(),
        GateState::Open,
        "the worker closes it as it ends"
    );
}

#[test]
fn the_name_of_the_device_is_the_host_name_cut_to_what_fits() {
    assert_eq!(device_name(Some("desk".to_owned())), "desk");
    assert_eq!(device_name(Some("  desk\n".to_owned())), "desk");
    assert_eq!(device_name(Some("é".repeat(40))), "é".repeat(32));
    assert_eq!(
        device_name(Some(format!("{} b", "a".repeat(63)))),
        "a".repeat(63)
    );
    assert_eq!(device_name(Some("\u{202e}".to_owned())), "DBFlux");
    assert_eq!(device_name(Some(String::new())), "DBFlux");
    assert_eq!(device_name(None), "DBFlux");
}

/// Where `needle` is used outside tests, with the file relative to `crates`.
fn call_sites(needle: &str) -> Vec<String> {
    fn walk(directory: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(directory).expect("sources").flatten() {
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            if path.is_dir() {
                if name != "tests" && name != "target" {
                    walk(&path, found);
                }
            } else if name.ends_with(".rs") && name != "tests.rs" {
                found.push(path);
            }
        }
    }

    let crates = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates");
    let mut files = Vec::new();
    for entry in std::fs::read_dir(crates).expect("crates").flatten() {
        let sources = entry.path().join("src");
        if sources.is_dir() {
            walk(&sources, &mut files);
        }
    }
    let mut sites: Vec<String> = files
        .iter()
        .flat_map(|file| {
            let text = std::fs::read_to_string(file).expect("source");
            let name = file.strip_prefix(crates).expect("under crates");
            let name = name.display().to_string().replace('\\', "/");
            text.matches(needle)
                .map(|_| name.clone())
                .collect::<Vec<_>>()
        })
        .collect();
    sites.sort();
    sites
}

#[test]
fn only_the_graphical_start_makes_a_worker() {
    assert_eq!(
        call_sites("Worker::start("),
        ["dbflux_ui_base/src/sync/mod.rs"],
        "one worker per process: start it through `dbflux_ui_base::sync::start`"
    );
    assert_eq!(
        call_sites("sync::start("),
        ["dbflux/src/main.rs"],
        "only the graphical application syncs; the MCP server and the CLI never do"
    );
}

fn conflict(name: &str) -> dbflux_sync::Notice {
    dbflux_sync::Notice::Conflict {
        collection: SyncCollection::SavedSqlQuery,
        id: "1".to_owned(),
        copy_id: "2".to_owned(),
        copy_name: format!("{name} (desk-pc)"),
    }
}

fn toasts(cx: &mut TestAppContext) -> (usize, Option<String>) {
    cx.update(|cx| {
        let host = cx.global::<ToastGlobal>().host.read(cx);
        (host.toast_count(), host.last_toast_title())
    })
}

#[gpui::test]
fn a_round_tells_one_toast_with_the_number_of_the_rest(cx: &mut TestAppContext) {
    let rig = rig(cx);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });
    let (sync, events) = listening(cx, &rig);

    tell(
        events,
        vec![
            SyncEvent::State(named_here("desk-pc")),
            SyncEvent::Notices(vec![conflict("Monthly churn"), conflict("Daily revenue")]),
        ],
    );
    until(cx, |cx| toasts(cx).0 == 1);

    assert_eq!(
        toasts(cx).1.as_deref(),
        Some("Monthly churn was edited on two devices: both are kept (and 1 more)")
    );
    assert!(sync.update(cx, |sync, _| sync.take_waiting()).is_empty());
}

#[gpui::test]
fn a_renamed_prefix_names_its_snippet(cx: &mut TestAppContext) {
    let rig = rig(cx);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });
    let id = rig.app_state.update(cx, |state, _| {
        state
            .snippets
            .create(&SnippetDraft {
                name: "Select latest orders".to_owned(),
                prefix: "sel-2".to_owned(),
                body: "select 1".to_owned(),
                language: "sql".to_owned(),
            })
            .expect("snippet")
            .id
    });
    let (_sync, events) = listening(cx, &rig);

    tell(
        events,
        vec![SyncEvent::Notices(vec![
            dbflux_sync::Notice::PrefixRenamed {
                id,
                from: "sel".to_owned(),
                to: "sel-2".to_owned(),
            },
        ])],
    );
    until(cx, |cx| toasts(cx).0 == 1);

    assert_eq!(
        toasts(cx).1.as_deref(),
        Some("The prefix sel of Select latest orders is sel-2 now")
    );
}

#[gpui::test]
fn what_is_told_stays_until_it_is_closed_and_is_marked_as_shown(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let app_state = rig.app_state.clone();
    let sync =
        cx.update(|cx| super::test_support::install(&app_state, Arc::<TestKeyring>::default(), cx));
    let notice = dbflux_sync_client::Notice::JoinDropped {
        account_id: None,
        device_id: DeviceId::new(uuid::Uuid::from_u128(1)),
    };

    sync.update(cx, |sync, cx| {
        sync.tell(SyncEvent::AccountNotices(vec![notice.clone()]), cx)
    });
    let told = sync.read_with(cx, |sync, _| sync.waiting());
    assert_eq!(told, [Waiting::Account(notice.clone())]);

    sync.update(cx, |sync, _| sync.dismiss(&told[0]))
        .expect("sent");

    assert!(sync.read_with(cx, |sync, _| sync.waiting()).is_empty());
    sync.read_with(cx, |sync, _| {
        assert!(matches!(
            sync.sent(),
            [(_, Request::NoticeShown(shown))] if *shown == notice
        ));
    });
}

#[gpui::test]
fn a_device_that_may_be_in_the_account_stops_waiting_once_it_leaves_the_list(
    cx: &mut TestAppContext,
) {
    let rig = rig(cx);
    let (sync, _events) = listening(cx, &rig);
    let device = |number: u128| DeviceId::new(uuid::Uuid::from_u128(number));
    let listing = |numbers: &[u128]| {
        SyncEvent::State(SyncState {
            status: Status::UpToDate,
            account: (!numbers.is_empty()).then(|| AccountInfo {
                server: "https://sync.example.com".to_owned(),
                device: device(1),
            }),
            devices: numbers
                .iter()
                .map(|number| DeviceInfo {
                    id: device(*number),
                    name: None,
                    added_ms: None,
                    last_seen_ms: None,
                    this_device: *number == 1,
                })
                .collect(),
            ..SyncState::default()
        })
    };
    let say = |cx: &mut TestAppContext, event| {
        sync.update(cx, |sync, cx| sync.tell(event, cx));
    };
    let waiting = |cx: &mut TestAppContext| sync.read_with(cx, |sync, _| sync.waiting());
    let both = [
        Waiting::MayBeInAccount(device(2)),
        Waiting::MayBeInAccount(device(3)),
    ];

    say(cx, listing(&[1]));
    say(cx, SyncEvent::MayBeInAccount(device(2)));
    say(cx, SyncEvent::MayBeInAccount(device(3)));
    // Not listed yet: it may still be added.
    say(cx, listing(&[1, 4]));
    assert_eq!(waiting(cx), both);
    say(cx, listing(&[1, 2]));
    // Without an account the list says nothing of who left it.
    say(cx, listing(&[]));
    assert_eq!(waiting(cx), both);

    say(cx, listing(&[1, 2]));
    say(cx, listing(&[1]));
    assert_eq!(waiting(cx), [Waiting::MayBeInAccount(device(3))]);
}

#[gpui::test]
fn a_conflict_of_a_device_with_parentheses_names_the_item(cx: &mut TestAppContext) {
    let rig = rig(cx);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });
    let (_sync, events) = listening(cx, &rig);
    let notice = dbflux_sync::Notice::Conflict {
        collection: SyncCollection::SavedSqlQuery,
        id: "1".to_owned(),
        copy_id: "2".to_owned(),
        copy_name: "Monthly churn (v2) (laptop (work))".to_owned(),
    };

    tell(
        events,
        vec![
            SyncEvent::State(named_here("laptop (work)")),
            SyncEvent::Notices(vec![notice]),
        ],
    );
    until(cx, |cx| toasts(cx).0 == 1);

    assert_eq!(
        toasts(cx).1.as_deref(),
        Some("Monthly churn (v2) was edited on two devices: both are kept")
    );
}

/// The state of a member whose device has the name `name`.
fn named_here(name: &str) -> SyncState {
    SyncState {
        status: Status::UpToDate,
        devices: vec![DeviceInfo {
            id: DeviceId::new(uuid::Uuid::from_u128(1)),
            name: Some(name.to_owned()),
            added_ms: None,
            last_seen_ms: None,
            this_device: true,
        }],
        ..SyncState::default()
    }
}

/// The toast of one round with `notice`, on a device called `device`.
fn told_of(cx: &mut TestAppContext, device: &str, notice: dbflux_sync::Notice) -> Option<String> {
    let rig = rig(cx);
    cx.update(|cx| {
        let host = cx.new(|_| ToastHost::new());
        cx.set_global(ToastGlobal { host });
    });
    let (_sync, events) = listening(cx, &rig);
    tell(
        events,
        vec![
            SyncEvent::State(named_here(device)),
            SyncEvent::Notices(vec![notice]),
        ],
    );
    until(cx, |cx| toasts(cx).0 == 1);

    toasts(cx).1
}

#[gpui::test]
fn an_item_that_came_back_has_its_toast(cx: &mut TestAppContext) {
    let notice = dbflux_sync::Notice::Restored {
        collection: SyncCollection::Snippet,
        id: "1".to_owned(),
        name: "Latest orders".to_owned(),
    };

    assert_eq!(
        told_of(cx, "desk-pc", notice).as_deref(),
        Some("Latest orders is back: it was changed on another device")
    );
}

#[gpui::test]
fn an_item_kept_over_a_deletion_has_its_toast(cx: &mut TestAppContext) {
    let notice = dbflux_sync::Notice::KeptOverDeletion {
        collection: SyncCollection::Snippet,
        id: "1".to_owned(),
        name: "Latest orders".to_owned(),
    };

    assert_eq!(
        told_of(cx, "desk-pc", notice).as_deref(),
        Some("Latest orders was deleted on another device and stays here")
    );
}

#[gpui::test]
fn the_name_of_a_conflict_is_the_copy_without_the_suffix_of_this_device(cx: &mut TestAppContext) {
    let copy = |name: &str| dbflux_sync::Notice::Conflict {
        collection: SyncCollection::SavedSqlQuery,
        id: "1".to_owned(),
        copy_id: "2".to_owned(),
        copy_name: name.to_owned(),
    };

    assert_eq!(
        told_of(cx, "desk (old", copy("Report (desk (old)")).as_deref(),
        Some("Report was edited on two devices: both are kept")
    );
}

#[gpui::test]
fn a_notice_that_could_not_be_marked_as_shown_says_so(cx: &mut TestAppContext) {
    let rig = rig(cx);
    // No worker, as after one that was stopped.
    let (sync, _events) = listening(cx, &rig);
    let notice = dbflux_sync_client::Notice::JoinDropped {
        account_id: None,
        device_id: DeviceId::new(uuid::Uuid::from_u128(1)),
    };

    let sent = sync.update(cx, |sync, _| sync.dismiss(&Waiting::Account(notice)));

    assert!(sent.is_err());
}

/// A tunnel that took the id of the account, and a connection that dials
/// through it, as the state held them before.
#[gpui::test]
fn items_changed_read_the_tunnels_and_the_connections_again(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let (_sync, events) = listening(cx, &rig);
    let (connection, before, after) = (Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3));
    rig.app_state.update(cx, |state, _| {
        state.add_ssh_tunnel(tunnel(before, "work"));
        let mut profile = ConnectionProfile::new("db", DbConfig::default_sqlite());
        profile.id = connection;
        profile.access_kind = Some(AccessKind::Ssh {
            ssh_tunnel_profile_id: before,
        });
        state.add_profile_in_folder(profile, None);
        test_support::execute_batch(
            state.storage_runtime(),
            &format!(
                "BEGIN; PRAGMA defer_foreign_keys = ON;
                 UPDATE cfg_connection_profiles SET ssh_tunnel_profile_id = '{after}';
                 UPDATE cfg_ssh_tunnel_auth SET ssh_tunnel_profile_id = '{after}';
                 UPDATE cfg_ssh_tunnel_profiles SET id = '{after}';
                 COMMIT"
            ),
        )
        .expect("rename behind the state");
    });

    let tunnels = BTreeSet::from([SyncCollection::SshTunnel]);
    tell(events, vec![SyncEvent::ItemsChanged(tunnels)]);

    until(cx, |cx| {
        rig.app_state.read_with(cx, |state, _| {
            state.ssh_tunnels().first().map(|tunnel| tunnel.id) == Some(after)
        })
    });
    rig.app_state.read_with(cx, |state, _| {
        assert_eq!(state.ssh_tunnels().len(), 1);
        let profile = state.profiles().iter().find(|held| held.id == connection);
        assert_eq!(
            profile.expect("the connection").access_kind,
            Some(AccessKind::Ssh {
                ssh_tunnel_profile_id: after
            })
        );
    });
}

fn tunnel(id: Uuid, name: &str) -> SshTunnelProfile {
    SshTunnelProfile {
        id,
        name: name.to_owned(),
        config: SshTunnelConfig {
            host: "bastion".to_owned(),
            port: 22,
            user: "me".to_owned(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        },
        save_secret: false,
    }
}

#[gpui::test]
fn a_secret_that_waits_to_be_moved_asks_for_sync(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let kind = SyncCollection::SshTunnel;
    let (from, to) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let wanted = |cx: &mut TestAppContext| cx.update(|cx| is_wanted(None, &rig.app_state, cx));
    assert!(!wanted(cx));

    rig.app_state.update(cx, |state, _| {
        let runtime = state.storage_runtime();
        runtime.sync_gate().set(GateState::Open);
        let tracking = runtime.change_tracking().expect("tracking");
        tracking.enable("space-a", kind, 0).expect("enable");
        state.add_ssh_tunnel(tunnel(from, "work"));
        let resolved = tracking.snapshot(&[]).expect("snapshot").pending;
        tracking
            .apply(&RemoteBatch {
                space_id: "space-a".to_owned(),
                operations: vec![RemoteOp::Rename {
                    collection: kind,
                    from: from.to_string(),
                    to: to.to_string(),
                }],
                resolved,
                ..RemoteBatch::default()
            })
            .expect("rename");
        tracking.disable(kind).expect("disable");
    });

    assert!(wanted(cx));
}

/// The tunnels are written by path, off the foreground.
#[gpui::test]
fn a_started_worker_gates_the_tunnels_written_by_path(cx: &mut TestAppContext) {
    let rig = rig(cx);
    let id = Uuid::from_u128(1);
    rig.app_state.update(cx, |state, _| {
        let runtime = state.storage_runtime();
        runtime.sync_gate().set(GateState::Open);
        let tracking = runtime.change_tracking().expect("tracking");
        tracking
            .enable("space-a", SyncCollection::SshTunnel, 0)
            .expect("enable");
        state.add_ssh_tunnel(tunnel(id, "work"));
    });
    let runtime_gate = rig
        .app_state
        .read_with(cx, |state, _| state.storage_runtime().sync_gate());
    let (events, _told) = mpsc::channel();
    let worker = cx.update(|cx| {
        let sender = Box::new(move |event| {
            events.send(event).ok();
        });
        let keyring = Arc::new(TestKeyring::default());
        worker(&rig.app_state, keyring, "test".to_owned(), sender, cx).expect("worker")
    });
    assert!(worker.stop());
    runtime_gate.set(GateState::Closed {
        reason: GateReason::Offline,
        open_kinds: Vec::new(),
    });

    let refused = SshTunnelProfileRepository::open_at(&rig.database)
        .expect("open")
        .delete(&id.to_string());

    assert!(
        matches!(
            refused,
            Err(StorageError::SyncGateClosed {
                reason: GateReason::Offline
            })
        ),
        "{refused:?}"
    );
}
