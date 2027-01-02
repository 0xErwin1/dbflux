//! The worker against the server double and a database in a temporary
//! directory. Its clock is moved by the tests, and `settle` returns once it has
//! nothing due.

// The doubles implement traits whose methods return a `Result`.
#![allow(clippy::unwrap_in_result)]

mod afterwards;
mod approving;
mod changing;
mod create;
mod failures;
mod first_sync;
mod flows;
mod interrupted;
mod joining;
mod kinds;
mod listening;
mod naming;
mod recovering;
mod redaction;
mod refusals;
mod revoking;
mod rounds;
mod stop;
mod tunnel_secrets;
mod turning_off;

use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicUsize, Ordering},
        mpsc::{self, Receiver},
    },
    time::{Duration, Instant},
};

use dbflux_core::SecretStore;
use dbflux_core::observability::{EventRecord, EventSink, EventSinkError};
use dbflux_storage::{
    GateState, StorageRuntime, SyncCollection, repositories::state::saved_queries::SavedQueryDto,
    test_support,
};
use dbflux_sync::{Engine, SyncStore};
use dbflux_sync_client::{
    Client, Host, KeyRef, Keyring, KeyringError,
    flow::{
        approve::{self, Approve},
        join::{self, Poll},
    },
    test_support::{Machine, World, account},
};
use dbflux_sync_protocol::{DeviceId, DeviceName, DeviceSystem};
use zeroize::Zeroizing;

use super::{
    Answer, FlowStep, Request, RequestId, Secret, Status, Step, SyncEvent, SyncState, Worker,
    WorkerConfig,
};
use crate::sync::tunnel_secrets::tests::TestStore;

pub(super) const INVITE: &str = "DBF-7Q2M-XKLD";
pub(super) const EMAIL: &str = "bo@example.com";

/// What was told since a request was sent, once nothing is due.
pub(super) struct Told {
    pub(super) id: RequestId,
    pub(super) events: Vec<SyncEvent>,
}

impl Told {
    /// The one answer of the request.
    pub(super) fn answer(&self) -> Answer {
        let answers: Vec<&Answer> = self
            .events
            .iter()
            .filter_map(|event| match event {
                SyncEvent::Answer(id, answer) if *id == self.id => Some(answer),
                _ => None,
            })
            .collect();
        assert_eq!(answers.len(), 1, "one answer: {:?}", self.events);

        answers[0].clone()
    }

    /// The steps told of `flow`, in order.
    pub(super) fn steps(&self, flow: RequestId) -> Vec<FlowStep> {
        self.events
            .iter()
            .filter_map(|event| match event {
                SyncEvent::Flow(id, step) if *id == flow => Some(step.clone()),
                _ => None,
            })
            .collect()
    }

    /// The last step told of `flow`.
    pub(super) fn step(&self, flow: RequestId) -> FlowStep {
        self.steps(flow).pop().expect("a step")
    }

    pub(super) fn closed(&self, flow: RequestId) -> bool {
        matches!(self.steps(flow).last(), Some(FlowStep::Closed))
    }
}

pub(super) fn words_at(words: &Secret, positions: [usize; 3]) -> [Secret; 3] {
    positions.map(|position| {
        let word = words.expose().split_ascii_whitespace().nth(position - 1);
        Secret::new(word.expect("word"))
    })
}

pub(super) const QUERY: SyncCollection = SyncCollection::SavedSqlQuery;
pub(super) const SNIPPET: SyncCollection = SyncCollection::Snippet;

pub(super) fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

#[derive(Default)]
struct Ring {
    entries: BTreeMap<String, String>,
    fault: Option<KeyringError>,
    panics: bool,
    keeps_entries: bool,
}

#[derive(Default)]
pub(super) struct TestKeyring {
    ring: Mutex<Ring>,
    calls: AtomicUsize,
}

impl TestKeyring {
    pub(super) fn fail(&self, fault: Option<KeyringError>) {
        self.ring.lock().expect("ring").fault = fault;
    }

    pub(super) fn fail_deletes(&self, fail: bool) {
        self.ring.lock().expect("ring").keeps_entries = fail;
    }

    pub(super) fn panic_from_now(&self) {
        self.ring.lock().expect("ring").panics = true;
    }

    pub(super) fn lose_everything(&self) {
        self.ring.lock().expect("ring").entries.clear();
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ring.lock().expect("ring").entries.is_empty()
    }

    pub(super) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn call<T>(
        &self,
        run: impl FnOnce(&mut Ring) -> Result<T, KeyringError>,
    ) -> Result<T, KeyringError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        // The lock is let go before a panic, so that the test can go on.
        let panics = self.ring.lock().expect("ring").panics;
        assert!(!panics, "the keyring of the test panics");

        let mut ring = self.ring.lock().expect("ring");
        match ring.fault {
            Some(fault) => Err(fault),
            None => run(&mut ring),
        }
    }
}

impl Keyring for TestKeyring {
    fn store(&self, key: &KeyRef, secret: &str) -> Result<(), KeyringError> {
        self.call(|ring| {
            ring.entries.insert(key.name(), secret.to_owned());
            Ok(())
        })
    }

    fn load(&self, key: &KeyRef) -> Result<Zeroizing<String>, KeyringError> {
        self.call(|ring| {
            let held = ring.entries.get(&key.name()).cloned();
            held.map(Zeroizing::new).ok_or(KeyringError::NotFound)
        })
    }

    fn delete(&self, key: &KeyRef) -> Result<(), KeyringError> {
        self.call(|ring| {
            if ring.keeps_entries {
                return Err(KeyringError::Failed);
            }
            let held = ring.entries.remove(&key.name());
            held.map(drop).ok_or(KeyringError::NotFound)
        })
    }
}

#[derive(Default)]
pub(super) struct Recorder(Mutex<Vec<EventRecord>>);

impl Recorder {
    pub(super) fn rows(&self) -> Vec<EventRecord> {
        self.0.lock().expect("audit").clone()
    }
}

impl EventSink for Recorder {
    fn record(&self, event: EventRecord) -> Result<EventRecord, EventSinkError> {
        self.0.lock().expect("audit").push(event.clone());
        Ok(event)
    }
}

/// One installation whose sync a worker runs, and the server.
pub(super) struct Rig {
    pub(super) world: World,
    /// The runtime of the interface, whose gate the worker sets.
    pub(super) ui: StorageRuntime,
    pub(super) database: PathBuf,
    pub(super) keyring: Arc<TestKeyring>,
    pub(super) secrets: TestStore,
    pub(super) audit: Arc<Recorder>,
    pub(super) gates: Arc<Mutex<Vec<GateState>>>,
    events: Option<Receiver<SyncEvent>>,
    pub(super) worker: Option<Worker>,
    _directory: tempfile::TempDir,
}

impl Rig {
    pub(super) fn new(world: World) -> Self {
        let directory = tempfile::tempdir().expect("directory");
        let database = directory.path().join("dbflux.db");
        let ui = StorageRuntime::for_path(database.clone()).expect("runtime");
        let gates = Arc::new(Mutex::new(Vec::new()));
        let gate = ui.sync_gate();
        let seen = Arc::clone(&gates);
        let watched = gate.clone();
        gate.watch(move || seen.lock().expect("gates").push(watched.state()));

        Self {
            world,
            ui,
            database,
            keyring: Arc::default(),
            secrets: TestStore::default(),
            audit: Arc::default(),
            gates,
            events: None,
            worker: None,
            _directory: directory,
        }
    }

    pub(super) fn host(&self, store: &SyncStore) -> Host {
        Host::new(
            Client::new(self.world.origin()).expect("client"),
            "stable",
            self.keyring.clone(),
            Arc::new(store.clone()),
        )
    }

    /// The stores of sync, while no worker holds the lock.
    pub(super) fn store(&self) -> SyncStore {
        let lock = self.ui.try_sync_lock().expect("lock").expect("free");
        SyncStore::open(&lock).expect("store")
    }

    pub(super) fn start(&mut self) {
        let (sender, receiver) = mpsc::channel();
        let config = WorkerConfig {
            database: self.database.clone(),
            gate: self.ui.sync_gate(),
            keyring: self.keyring.clone(),
            secrets: secrets_of(&self.secrets),
            device_name: "desk".to_owned(),
            audit: self.audit.clone(),
            events: Box::new(move |event| {
                // The test may have stopped listening.
                sender.send(event).ok();
            }),
        };
        self.events = Some(receiver);
        self.worker = Some(Worker::start(config).expect("worker"));
        self.settle();
    }

    pub(super) fn worker(&self) -> &Worker {
        self.worker.as_ref().expect("started")
    }

    pub(super) fn settle(&self) {
        self.worker().settle();
    }

    pub(super) fn advance(&self, by: Duration) {
        self.worker().advance(by);
        self.settle();
    }

    pub(super) fn sync_now(&self) {
        self.worker().send(Request::SyncNow).expect("running");
        self.settle();
    }

    pub(super) fn ask(&self, request: Request) -> Told {
        let id = self.worker().send(request).expect("running");
        self.settle();

        Told {
            id,
            events: self.events(),
        }
    }

    pub(super) fn say(&self, flow: RequestId, step: Step) -> Told {
        self.ask(Request::Step(flow, step))
    }

    pub(super) fn server(&self) -> String {
        self.world.origin().as_str().to_owned()
    }

    /// Stops the worker as a cut does, and starts it again.
    pub(super) fn restart(&mut self) {
        self.stop();
        self.start();
    }

    pub(super) fn state(&self) -> SyncState {
        self.worker().state()
    }

    pub(super) fn status(&self) -> Status {
        self.state().status
    }

    pub(super) fn gate(&self) -> GateState {
        self.ui.sync_gate().state()
    }

    /// The events told since the last call.
    pub(super) fn events(&self) -> Vec<SyncEvent> {
        self.events.as_ref().expect("started").try_iter().collect()
    }

    pub(super) fn stop(&mut self) {
        assert!(self.worker.take().expect("started").stop());
    }

    pub(super) fn lock_file(&self) -> PathBuf {
        let mut name = self.database.clone().into_os_string();
        name.push(".sync-lock");
        PathBuf::from(name)
    }

    pub(super) fn lock_is_free(&self) -> bool {
        self.ui.try_sync_lock().expect("lock").is_some()
    }

    pub(super) fn save_query(&self, name: &str, sql: &str) -> String {
        save_query(&self.ui, name, sql)
    }

    pub(super) fn queries(&self) -> Vec<String> {
        queries(&self.ui)
    }

    pub(super) fn tables_of_sync(&self) -> Vec<String> {
        test_support::query_column_at(
            &self.database,
            "SELECT name FROM sqlite_master WHERE name LIKE 'syn\\_%' ESCAPE '\\'",
            &[],
        )
        .expect("tables")
        .into_iter()
        .map(|value| format!("{value:?}"))
        .collect()
    }
}

pub(super) fn secrets_of(store: &TestStore) -> Arc<RwLock<Box<dyn SecretStore>>> {
    Arc::new(RwLock::new(Box::new(store.clone())))
}

pub(super) fn save_query(runtime: &StorageRuntime, name: &str, sql: &str) -> String {
    let query = SavedQueryDto::new(name.to_owned(), sql.to_owned(), None);
    runtime.saved_queries().insert(&query).expect("save");

    query.id
}

pub(super) fn queries(runtime: &StorageRuntime) -> Vec<String> {
    let tracking = runtime.change_tracking().expect("tracking");
    let mut sql: Vec<String> = tracking
        .rows(QUERY)
        .expect("rows")
        .into_iter()
        .map(|record| match record.content {
            dbflux_storage::RecordContent::SavedSqlQuery(query) => query.sql,
            dbflux_storage::RecordContent::Snippet(snippet) => snippet.body,
            dbflux_storage::RecordContent::SshTunnel(tunnel) => tunnel.name,
        })
        .collect();
    sql.sort();
    sql
}

/// Another device of the account, with its own database.
pub(super) struct Peer {
    pub(super) machine: Machine,
    pub(super) runtime: StorageRuntime,
    engine: Engine,
}

impl Peer {
    pub(super) fn of(world: &World, machine: Machine) -> Self {
        let runtime = StorageRuntime::in_memory().expect("runtime");
        runtime.sync_gate().set(GateState::Open);
        let engine = Engine::of(machine.host(world), world.space_of(), "laptop").expect("engine");

        Self {
            machine,
            runtime,
            engine,
        }
    }

    pub(super) fn enable(&self, world: &World) {
        enable(&self.runtime, world, &[QUERY, SNIPPET]);
    }

    pub(super) fn sync(&mut self, world: &World) {
        let mut replica = self.machine.replica(world);
        let mut session = self.machine.session(world);
        let tracking = self.runtime.change_tracking().expect("tracking");
        self.engine
            .round(&mut replica, &mut session, &tracking)
            .expect("round of the peer");
    }
}

pub(super) fn enable(runtime: &StorageRuntime, world: &World, kinds: &[SyncCollection]) {
    let tracking = runtime.change_tracking().expect("tracking");
    for kind in kinds {
        tracking
            .enable(&world.space_of().to_string(), *kind, 0)
            .expect("enable");
    }
}

/// Makes the database of `rig` a device that `active` approves. Both kinds
/// are still off.
pub(super) fn join(rig: &Rig, active: &Machine) -> DeviceId {
    join_on(rig, &rig.store(), active)
}

/// [`join`] with stores that the caller keeps, as another process does.
pub(super) fn join_on(rig: &Rig, store: &SyncStore, active: &Machine) -> DeviceId {
    let world = &rig.world;
    let host = rig.host(store);
    let now = Instant::now();
    let name = DeviceName::new("desk").expect("name");
    let mut request =
        join::start(host.clone(), name, DeviceSystem::Linux, now, store).expect("join");
    request.send(now).expect("send");
    let code = request.codes().expect("code").0.to_string();

    let mut session = active.session(world);
    let Approve::Compare(compare) =
        approve::start(active.host(world), &mut session, &code).expect("approve")
    else {
        panic!("expected a request to compare");
    };
    compare
        .codes_match()
        .run(&mut active.replica(world), &mut active.session(world))
        .expect("add");
    approve::close(&active.host(world)).expect("close");
    let Poll::Answered(reply) = request.poll(Instant::now()).expect("poll") else {
        panic!("expected a reply");
    };
    reply.codes_match().run(store).expect("joined");

    host.saved()
        .expect("saved")
        .member()
        .expect("member")
        .device_id
}

/// An account of a laptop and of the database of the rig, which syncs both
/// kinds, not started.
pub(super) fn member() -> (Rig, Peer, DeviceId) {
    let (world, laptop, _words) = account();
    let rig = Rig::new(world);
    let device = join(&rig, &laptop);
    let peer = Peer::of(&rig.world, laptop);
    enable(&rig.ui, &rig.world, &[QUERY, SNIPPET]);
    peer.enable(&rig.world);

    (rig, peer, device)
}

/// [`member`] with its worker up to date.
pub(super) fn up_to_date() -> (Rig, Peer, DeviceId) {
    let (mut rig, peer, device) = member();
    rig.start();
    assert_eq!(rig.status(), Status::UpToDate);

    (rig, peer, device)
}
