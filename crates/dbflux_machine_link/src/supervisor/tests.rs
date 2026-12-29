use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use dbflux_ipc::daemon_socket::{ALL_CAPABILITIES, OperatorOp, OperatorReply};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use super::*;
use crate::backoff::TokioClock;
use crate::connector::{ExitReport, Transport, TransportProcess};
use crate::fake_server::{Script, ServerLog, spawn_abortable};
use crate::host_key::{HostKey, blob_for_tests};
use crate::pin::PinProblem;
use crate::state::UnreachableReason;
use crate::test_support::{FakeKeyring, new_pin_store, sample_machine};

/// A clock that only moves when the test lets it: every `sleep` is recorded
/// and then waits for a permit, so the test reads the state the supervisor
/// publishes while it waits, instead of racing it.
struct ManualClock {
    base: Instant,
    elapsed: Mutex<Duration>,
    sleeps: Mutex<Vec<Duration>>,
    permits: Semaphore,
}

impl ManualClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            base: Instant::now(),
            elapsed: Mutex::new(Duration::ZERO),
            sleeps: Mutex::new(Vec::new()),
            permits: Semaphore::new(0),
        })
    }

    fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Lets one pending (or the next) sleep finish.
    fn release(&self) {
        self.permits.add_permits(1);
    }

    fn advance(&self, by: Duration) {
        *Self::lock(&self.elapsed) += by;
    }

    fn sleeps(&self) -> Vec<Duration> {
        Self::lock(&self.sleeps).clone()
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Instant {
        self.base + *Self::lock(&self.elapsed)
    }

    fn sleep(
        &self,
        duration: Duration,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Self::lock(&self.sleeps).push(duration);
        Box::pin(async move {
            match self.permits.acquire().await {
                Ok(permit) => permit.forget(),
                Err(_) => std::future::pending().await,
            }
        })
    }
}

enum Step {
    /// A server that runs the given script; its task is kept so the test can
    /// end the connection.
    Serve(Script),
    /// The stream ends at once and `ssh` reports this.
    SshEnds(ExitReport),
    /// The transport cannot be started.
    CannotStart(&'static str),
}

struct StaticProcess(Option<ExitReport>);

#[async_trait]
impl TransportProcess for StaticProcess {
    async fn finish(self: Box<Self>) -> Option<ExitReport> {
        self.0
    }
}

struct ScriptedConnector {
    steps: Mutex<VecDeque<Step>>,
    opened: AtomicUsize,
    servers: Mutex<Vec<(Arc<ServerLog>, tokio::task::JoinHandle<()>)>>,
}

impl ScriptedConnector {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            opened: AtomicUsize::new(0),
            servers: Mutex::new(Vec::new()),
        })
    }

    fn opened(&self) -> usize {
        self.opened.load(Ordering::SeqCst)
    }

    fn server(&self, index: usize) -> (Arc<ServerLog>, tokio::task::AbortHandle) {
        let servers = self.servers.lock().unwrap_or_else(PoisonError::into_inner);
        let (log, task) = servers.get(index).expect("a server was started");
        (log.clone(), task.abort_handle())
    }
}

#[async_trait]
impl Connector for ScriptedConnector {
    async fn open(&self, _machine: &MachineRecord, _pin_file: &Path) -> Result<Transport, String> {
        self.opened.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front();
        match step {
            None => Err("no more scripted steps".to_string()),
            Some(Step::CannotStart(reason)) => Err(reason.to_string()),
            Some(Step::SshEnds(report)) => Ok(Transport {
                reader: Box::new(tokio::io::empty()),
                writer: Box::new(tokio::io::sink()),
                process: Box::new(StaticProcess(Some(report))),
            }),
            Some(Step::Serve(script)) => {
                let (stream, log, task) = spawn_abortable(script);
                self.servers
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push((log, task));
                let (reader, writer) = tokio::io::split(stream);
                Ok(Transport {
                    reader: Box::new(reader),
                    writer: Box::new(writer),
                    process: Box::new(StaticProcess(None)),
                })
            }
        }
    }
}

struct Fixture {
    _directory: tempfile::TempDir,
    clock: Arc<ManualClock>,
    connector: Arc<ScriptedConnector>,
    keyring: Arc<FakeKeyring>,
    link: MachineLink,
}

fn pinned_machine(pins: &PinStore) -> MachineRecord {
    let key = HostKey::from_base64(&blob_for_tests([1; 32])).expect("key");
    let machine = sample_machine();
    pins.write(&machine, &key).expect("pin");
    machine.with_pin(key.fingerprint())
}

fn start(steps: Vec<Step>) -> Fixture {
    start_with(
        steps,
        LinkConfig {
            keepalive_interval: None,
            ..LinkConfig::default()
        },
    )
}

fn start_with(steps: Vec<Step>, config: LinkConfig) -> Fixture {
    let directory = tempfile::tempdir().expect("temp dir");
    let keyring = FakeKeyring::new();
    let pins = Arc::new(new_pin_store(
        directory.path().join("pins"),
        keyring.clone(),
    ));
    let machine = pinned_machine(&pins);
    let clock = ManualClock::new();
    let connector = ScriptedConnector::new(steps);
    let link = MachineLink::spawn(
        machine,
        LinkDeps {
            pins,
            connector: connector.clone(),
            clock: clock.clone(),
        },
        config,
    );
    Fixture {
        _directory: directory,
        clock,
        connector,
        keyring,
        link,
    }
}

/// Waits for a state the link must reach, and fails the test by assertion,
/// naming the state the link was stuck in, rather than hanging when it never
/// does. The deadline is real time in ordinary tests and virtual time in the
/// paused-clock ones.
async fn reaches_within(
    link: &MachineLink,
    deadline: Duration,
    wanted: impl Fn(&LinkState) -> bool,
) -> LinkState {
    let mut receiver = link.subscribe();
    let reached = tokio::time::timeout(deadline, receiver.wait_for(|state| wanted(state))).await;
    match reached {
        Ok(Ok(state)) => state.clone(),
        Ok(Err(_)) => panic!("the link ended before reaching the state"),
        Err(_) => panic!(
            "the link did not reach the state within {deadline:?}; it is {:?}",
            link.state()
        ),
    }
}

async fn reaches(link: &MachineLink, wanted: impl Fn(&LinkState) -> bool) -> LinkState {
    reaches_within(link, Duration::from_secs(10), wanted).await
}

fn is_unreachable(state: &LinkState) -> bool {
    matches!(state, LinkState::Unreachable { .. })
}

#[tokio::test]
async fn a_machine_connects_and_serves_requests() {
    let fixture = start(vec![Step::Serve(Script::Normal)]);

    let state = reaches(&fixture.link, LinkState::is_connected).await;

    assert_eq!(
        state,
        LinkState::Connected {
            server_version: "9.9.9-test".to_string(),
            capabilities: ALL_CAPABILITIES.to_vec(),
            server_id: uuid::Uuid::parse_str(crate::fake_server::FAKE_SERVER_ID).ok(),
            egress_mode: Some(dbflux_core::DaemonEgressMode::Relaxed),
        }
    );
    let reply = fixture
        .link
        .request(OperatorOp::ListProfiles)
        .await
        .expect("reply");
    assert!(matches!(reply, OperatorReply::Profiles { .. }));
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn a_request_noticed_on_the_link_carries_the_audit_notice() {
    let fixture = start(vec![Step::Serve(Script::AuditUnavailable(
        "not written".to_string(),
    ))]);
    reaches(&fixture.link, LinkState::is_connected).await;

    let (reply, notice) = fixture
        .link
        .request_noticed(OperatorOp::ListProfiles)
        .await
        .expect("reply");

    assert!(matches!(reply, OperatorReply::Profiles { .. }));
    assert_eq!(notice.as_deref(), Some("not written"));
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn the_first_published_state_is_connecting() {
    let fixture = start(vec![Step::Serve(Script::Normal)]);

    assert!(matches!(
        fixture.link.state(),
        LinkState::Connecting { .. } | LinkState::Connected { .. }
    ));
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn an_unreachable_machine_retries_on_the_backoff_schedule() {
    let fixture = start(vec![
        Step::CannotStart("a"),
        Step::CannotStart("b"),
        Step::CannotStart("c"),
        Step::CannotStart("d"),
    ]);

    for (expected_attempt, expected_delay) in [(1, 1), (2, 2), (3, 4), (4, 8)] {
        let state = reaches(&fixture.link, |state| {
            matches!(state, LinkState::Unreachable { attempt, .. } if *attempt == expected_attempt)
        })
        .await;
        let LinkState::Unreachable {
            retry_in, attempt, ..
        } = state
        else {
            panic!("not unreachable");
        };
        assert_eq!(attempt, expected_attempt);
        assert_eq!(retry_in, Duration::from_secs(expected_delay));
        fixture.clock.release();
    }

    assert_eq!(
        fixture.clock.sleeps()[..4],
        [1, 2, 4, 8].map(Duration::from_secs)
    );
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn the_reason_is_published_with_the_unreachable_state() {
    let fixture = start(vec![Step::CannotStart("no such program")]);

    let state = reaches(&fixture.link, is_unreachable).await;

    let LinkState::Unreachable { reason, .. } = state else {
        panic!("not unreachable");
    };
    assert_eq!(
        reason,
        UnreachableReason::Spawn("no such program".to_string())
    );
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn a_machine_that_comes_back_connects_again() {
    let fixture = start(vec![Step::CannotStart("down"), Step::Serve(Script::Normal)]);
    reaches(&fixture.link, is_unreachable).await;

    fixture.clock.release();

    reaches(&fixture.link, LinkState::is_connected).await;
    assert_eq!(fixture.connector.opened(), 2);
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn a_connection_that_dies_young_keeps_growing_the_backoff() {
    let fixture = start(vec![
        Step::CannotStart("down"),
        Step::Serve(Script::Normal),
        Step::Serve(Script::Normal),
    ]);
    reaches(&fixture.link, is_unreachable).await;
    fixture.clock.release();
    reaches(&fixture.link, LinkState::is_connected).await;

    fixture.connector.server(0).1.abort();
    let state = reaches(&fixture.link, is_unreachable).await;

    let LinkState::Unreachable {
        reason, retry_in, ..
    } = state
    else {
        panic!("not unreachable");
    };
    assert!(
        matches!(reason, UnreachableReason::ConnectionLost(_)),
        "{reason:?}"
    );
    assert_eq!(retry_in, Duration::from_secs(2));
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn a_connection_that_lived_long_starts_the_backoff_over() {
    let fixture = start(vec![
        Step::CannotStart("down"),
        Step::CannotStart("down"),
        Step::Serve(Script::Normal),
        Step::Serve(Script::Normal),
    ]);
    reaches(&fixture.link, is_unreachable).await;
    fixture.clock.release();
    reaches(&fixture.link, |state| {
        matches!(state, LinkState::Unreachable { attempt: 2, .. })
    })
    .await;
    fixture.clock.release();
    reaches(&fixture.link, LinkState::is_connected).await;

    fixture.clock.advance(Duration::from_secs(120));
    fixture.connector.server(0).1.abort();
    let state = reaches(&fixture.link, is_unreachable).await;

    let LinkState::Unreachable {
        retry_in, attempt, ..
    } = state
    else {
        panic!("not unreachable");
    };
    assert_eq!((attempt, retry_in), (1, Duration::from_secs(1)));
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn a_pin_that_does_not_match_its_keyring_copy_stops_the_link_before_ssh_runs() {
    let directory = tempfile::tempdir().expect("temp dir");
    let keyring = FakeKeyring::new();
    let pins = Arc::new(new_pin_store(
        directory.path().join("pins"),
        keyring.clone(),
    ));
    let machine = pinned_machine(&pins);
    keyring.overwrite("machine-link-pin:machine-1", "tampered");
    let connector = ScriptedConnector::new(vec![Step::Serve(Script::Normal)]);
    let clock = ManualClock::new();
    let link = MachineLink::spawn(
        machine,
        LinkDeps {
            pins,
            connector: connector.clone(),
            clock: clock.clone(),
        },
        LinkConfig::default(),
    );

    let state = reaches(&link, |state| matches!(state, LinkState::PinMismatch(_))).await;

    assert_eq!(state, LinkState::PinMismatch(PinProblem::KeyringMismatch));
    assert_eq!(connector.opened(), 0, "ssh was never started");
    assert_eq!(
        clock.sleeps(),
        Vec::<Duration>::new(),
        "no retry is scheduled"
    );
    link.shutdown().await;
}

#[tokio::test]
async fn a_pin_tampered_with_while_retrying_stops_the_next_attempt() {
    let fixture = start(vec![Step::CannotStart("down"), Step::Serve(Script::Normal)]);
    reaches(&fixture.link, is_unreachable).await;

    fixture
        .keyring
        .overwrite("machine-link-pin:machine-1", "tampered");
    fixture.clock.release();

    let state = reaches(&fixture.link, |state| {
        matches!(state, LinkState::PinMismatch(_))
    })
    .await;
    assert_eq!(state, LinkState::PinMismatch(PinProblem::KeyringMismatch));
    assert_eq!(
        fixture.connector.opened(),
        1,
        "the second attempt never started ssh"
    );
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn a_refused_host_key_is_a_pin_mismatch_and_is_not_retried() {
    let fixture = start(vec![
        Step::SshEnds(ExitReport {
            code: Some(255),
            stderr: "Host key verification failed.\n".to_string(),
        }),
        Step::Serve(Script::Normal),
    ]);

    let state = reaches(&fixture.link, |state| {
        matches!(state, LinkState::PinMismatch(_))
    })
    .await;

    assert_eq!(state, LinkState::PinMismatch(PinProblem::HostKeyRejected));
    assert_eq!(fixture.clock.sleeps(), Vec::<Duration>::new());
    assert_eq!(fixture.connector.opened(), 1);
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn a_server_without_an_ed25519_host_key_stops_the_link_with_its_own_state() {
    let fixture = start(vec![
        Step::SshEnds(ExitReport {
            code: Some(255),
            stderr: "Unable to negotiate with 192.0.2.10 port 22: no matching host key type found. Their offer: ssh-rsa\n".to_string(),
        }),
        Step::Serve(Script::Normal),
    ]);

    let state = reaches(&fixture.link, |state| {
        matches!(state, LinkState::PinMismatch(_))
    })
    .await;

    assert_eq!(
        state,
        LinkState::PinMismatch(PinProblem::HostKeyTypeUnsupported)
    );
    assert_eq!(fixture.clock.sleeps(), Vec::<Duration>::new());
    assert_eq!(fixture.connector.opened(), 1);
    fixture.link.shutdown().await;
}

#[test]
fn the_default_keepalive_is_below_the_daemons_default_idle_timeout() {
    let interval = LinkConfig::default()
        .keepalive_interval
        .expect("keepalive is on by default");

    assert!(interval < DAEMON_DEFAULT_IDLE_TIMEOUT);
    assert_eq!(interval, Duration::from_secs(300));
}

#[test]
fn the_keepalive_follows_the_idle_timeout_the_daemon_is_configured_with() {
    assert_eq!(
        LinkConfig::for_daemon_idle_timeout(Duration::from_secs(60)).keepalive_interval,
        Some(Duration::from_secs(20))
    );
    assert_eq!(
        LinkConfig::for_daemon_idle_timeout(Duration::ZERO).keepalive_interval,
        Some(MIN_KEEPALIVE),
        "never a busy loop"
    );
}

#[tokio::test]
async fn another_ssh_failure_is_unreachable_with_what_ssh_said() {
    let fixture = start(vec![Step::SshEnds(ExitReport {
        code: Some(255),
        stderr: "ssh: connect to host vps.example.com port 22: Connection refused\n".to_string(),
    })]);

    let state = reaches(&fixture.link, is_unreachable).await;

    let LinkState::Unreachable { reason, .. } = state else {
        panic!("not unreachable");
    };
    assert_eq!(
        reason,
        UnreachableReason::Ssh {
            exit_code: Some(255),
            detail: "ssh: connect to host vps.example.com port 22: Connection refused".to_string(),
        }
    );
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn a_server_with_another_protocol_version_is_unreachable_not_connected() {
    let fixture = start(vec![Step::Serve(Script::WrongVersion(1))]);

    let state = reaches(&fixture.link, is_unreachable).await;

    let LinkState::Unreachable { reason, .. } = state else {
        panic!("not unreachable");
    };
    assert!(
        matches!(&reason, UnreachableReason::Handshake(text) if text.contains("version 1")),
        "{reason:?}"
    );
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn requests_fail_while_the_machine_is_not_connected() {
    let fixture = start(vec![Step::CannotStart("down")]);
    reaches(&fixture.link, is_unreachable).await;

    let error = fixture
        .link
        .request(OperatorOp::ListProfiles)
        .await
        .expect_err("not connected");

    assert_eq!(error, LinkError::NotConnected);
    fixture.link.shutdown().await;
}

#[test]
fn a_request_a_closed_connection_did_not_take_was_never_sent() {
    assert_eq!(
        never_sent(ClientError::Closed("gone".to_string())),
        LinkError::NotConnected
    );
}

#[tokio::test]
async fn a_request_the_machine_received_and_never_answered_is_not_reported_as_unsent() {
    let fixture = start(vec![Step::Serve(Script::DeafAfterHello)]);
    reaches(&fixture.link, LinkState::is_connected).await;
    let (log, server) = fixture.connector.server(0);
    let received = || {
        log.requests()
            .iter()
            .any(|request| matches!(request.op, OperatorOp::ListProfiles))
    };

    let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            fixture.link.request_noticed(OperatorOp::ListProfiles),
            async {
                while !received() {
                    tokio::task::yield_now().await;
                }
                server.abort();
            }
        )
    })
    .await
    .expect("the request ends with the connection");

    assert!(
        matches!(result, Err(LinkError::Client(ClientError::Closed(_)))),
        "{result:?}"
    );
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn shutting_down_during_the_backoff_ends_in_stopped() {
    let fixture = start(vec![Step::CannotStart("down")]);
    let mut receiver = fixture.link.subscribe();
    reaches(&fixture.link, is_unreachable).await;

    fixture.link.shutdown().await;

    assert_eq!(*receiver.borrow_and_update(), LinkState::Stopped);
}

#[tokio::test]
async fn shutting_down_a_connected_link_ends_in_stopped_and_drops_the_connection() {
    let fixture = start(vec![Step::Serve(Script::Normal)]);
    reaches(&fixture.link, LinkState::is_connected).await;
    let mut receiver = fixture.link.subscribe();

    fixture.link.shutdown().await;

    assert_eq!(*receiver.borrow_and_update(), LinkState::Stopped);
}

#[tokio::test(start_paused = true)]
async fn a_connected_link_probes_the_server_so_an_idle_connection_stays_open() {
    let directory = tempfile::tempdir().expect("temp dir");
    let keyring = FakeKeyring::new();
    let pins = Arc::new(new_pin_store(
        directory.path().join("pins"),
        keyring.clone(),
    ));
    let machine = pinned_machine(&pins);
    let connector = ScriptedConnector::new(vec![Step::Serve(Script::Normal)]);
    let link = MachineLink::spawn(
        machine,
        LinkDeps {
            pins,
            connector: connector.clone(),
            clock: Arc::new(TokioClock),
        },
        LinkConfig {
            keepalive_interval: Some(Duration::from_secs(60)),
            ..LinkConfig::default()
        },
    );
    reaches(&link, LinkState::is_connected).await;

    tokio::time::sleep(Duration::from_secs(150)).await;

    let probes = connector
        .server(0)
        .0
        .requests()
        .iter()
        .filter(|request| matches!(request.op, OperatorOp::ListPendingApprovals))
        .count();
    assert_eq!(probes, 2);
    assert!(link.state().is_connected());
    link.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn a_server_that_stops_answering_is_dropped_and_retried() {
    let directory = tempfile::tempdir().expect("temp dir");
    let keyring = FakeKeyring::new();
    let pins = Arc::new(new_pin_store(
        directory.path().join("pins"),
        keyring.clone(),
    ));
    let machine = pinned_machine(&pins);
    let connector = ScriptedConnector::new(vec![Step::Serve(Script::DeafAfterHello)]);
    let link = MachineLink::spawn(
        machine,
        LinkDeps {
            pins,
            connector,
            clock: Arc::new(TokioClock),
        },
        LinkConfig {
            keepalive_interval: Some(Duration::from_secs(60)),
            keepalive_timeout: Duration::from_secs(10),
            ..LinkConfig::default()
        },
    );
    reaches(&link, LinkState::is_connected).await;

    let state = reaches_within(&link, Duration::from_secs(300), is_unreachable).await;

    let LinkState::Unreachable { reason, .. } = state else {
        panic!("expected unreachable, got {state:?}");
    };
    assert_eq!(
        reason,
        UnreachableReason::ConnectionLost("the server stopped answering".to_string())
    );
    link.shutdown().await;
}

#[tokio::test]
async fn a_link_shut_down_before_its_first_attempt_never_starts_ssh() {
    let fixture = start(vec![Step::Serve(Script::Normal)]);

    let connector = fixture.connector.clone();
    fixture.link.shutdown().await;

    assert_eq!(connector.opened(), 0);
}

#[test]
fn a_one_second_idle_timeout_gets_a_subsecond_keepalive() {
    let interval = LinkConfig::for_daemon_idle_timeout(Duration::from_secs(1))
        .keepalive_interval
        .expect("keepalive is on");

    assert!(interval < Duration::from_secs(1), "{interval:?}");
    assert!(interval > Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn a_probe_queued_behind_a_slow_request_does_not_drop_the_connection() {
    let directory = tempfile::tempdir().expect("temp dir");
    let pins = Arc::new(new_pin_store(
        directory.path().join("pins"),
        FakeKeyring::new(),
    ));
    let machine = pinned_machine(&pins);
    let connector = ScriptedConnector::new(vec![Step::Serve(Script::SlowFirstReply(
        Duration::from_secs(100),
    ))]);
    let link = Arc::new(MachineLink::spawn(
        machine,
        LinkDeps {
            pins,
            connector,
            clock: Arc::new(TokioClock),
        },
        LinkConfig {
            keepalive_interval: Some(Duration::from_secs(60)),
            keepalive_timeout: Duration::from_secs(10),
            ..LinkConfig::default()
        },
    ));
    reaches(&link, LinkState::is_connected).await;
    let slow = {
        let link = link.clone();
        tokio::spawn(async move { link.request(OperatorOp::ListProfiles).await })
    };

    tokio::time::sleep(Duration::from_secs(90)).await;

    assert!(
        link.state().is_connected(),
        "the probe is waiting its turn behind the request, not lost"
    );
    let reply = slow.await.expect("task");
    assert!(reply.is_ok(), "{reply:?}");
}

#[tokio::test(start_paused = true)]
async fn a_busy_connection_keeps_one_probe_outstanding_for_the_whole_request() {
    let directory = tempfile::tempdir().expect("temp dir");
    let pins = Arc::new(new_pin_store(
        directory.path().join("pins"),
        FakeKeyring::new(),
    ));
    let machine = pinned_machine(&pins);
    let connector = ScriptedConnector::new(vec![Step::Serve(Script::SlowFirstReply(
        Duration::from_secs(100),
    ))]);
    let link = Arc::new(MachineLink::spawn(
        machine,
        LinkDeps {
            pins,
            connector,
            clock: Arc::new(TokioClock),
        },
        LinkConfig {
            keepalive_interval: Some(Duration::from_secs(1)),
            keepalive_timeout: Duration::from_secs(1),
            ..LinkConfig::default()
        },
    ));
    reaches(&link, LinkState::is_connected).await;
    let slow = {
        let link = link.clone();
        tokio::spawn(async move { link.request(OperatorOp::ListProfiles).await })
    };

    tokio::time::sleep(Duration::from_secs(99)).await;

    assert!(
        link.state().is_connected(),
        "timed-out probes must not pile up abandoned slots while the request has budget left"
    );
    let reply = slow.await.expect("task");
    assert!(reply.is_ok(), "{reply:?}");
}

#[tokio::test(start_paused = true)]
async fn a_probe_reply_that_lands_at_the_deadline_keeps_the_connection() {
    let directory = tempfile::tempdir().expect("temp dir");
    let pins = Arc::new(new_pin_store(
        directory.path().join("pins"),
        FakeKeyring::new(),
    ));
    let machine = pinned_machine(&pins);
    let connector = ScriptedConnector::new(vec![Step::Serve(Script::SlowFirstReply(
        Duration::from_secs(10),
    ))]);
    let link = MachineLink::spawn(
        machine,
        LinkDeps {
            pins,
            connector,
            clock: Arc::new(TokioClock),
        },
        LinkConfig {
            keepalive_interval: Some(Duration::from_secs(60)),
            keepalive_timeout: Duration::from_secs(10),
            ..LinkConfig::default()
        },
    );
    reaches(&link, LinkState::is_connected).await;

    tokio::time::sleep(Duration::from_secs(75)).await;

    assert!(
        link.state().is_connected(),
        "the server answered the probe at the deadline, so the link is alive"
    );
    link.shutdown().await;
}

#[tokio::test]
async fn a_connected_link_reports_its_machines_store() {
    let fixture = start(vec![Step::Serve(Script::Normal)]);
    reaches(&fixture.link, LinkState::is_connected).await;

    let mut store = fixture.link.store();
    let view = tokio::time::timeout(
        Duration::from_secs(10),
        store.wait_for(|view| view.is_some()),
    )
    .await
    .expect("the status arrives")
    .expect("the link lives")
    .clone()
    .expect("a view");

    assert_eq!(view.state, dbflux_ipc::daemon_socket::StoreState::Locked);
    assert_eq!(view.unavailable_profiles, 3);
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn a_link_with_no_store_status_capability_never_asks() {
    let fixture = start(vec![Step::Serve(Script::Capabilities(vec![
        dbflux_ipc::daemon_socket::OperatorCapability::Sessions,
    ]))]);
    reaches(&fixture.link, LinkState::is_connected).await;

    fixture
        .link
        .request(OperatorOp::ListProfiles)
        .await
        .expect("reply");

    assert!(fixture.link.store().borrow().is_none());
    let (log, _) = fixture.connector.server(0);
    assert!(
        !log.requests()
            .iter()
            .any(|request| matches!(request.op, OperatorOp::StoreStatus))
    );
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn the_link_forwards_pushed_events_after_a_resync_marker() {
    let fixture = start(vec![Step::Serve(Script::EventsAroundReplies)]);
    let mut events = fixture.link.events();
    reaches(&fixture.link, LinkState::is_connected).await;

    fixture
        .link
        .request(OperatorOp::ListProfiles)
        .await
        .expect("reply");

    let mut seen = Vec::new();
    while seen.len() < 3 {
        let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .expect("an event")
            .expect("the stream lives");
        seen.push(event);
    }
    assert_eq!(seen[0], crate::events::LinkEvent::Resync);
    let sequences: Vec<u64> = seen
        .iter()
        .filter_map(|event| match event {
            crate::events::LinkEvent::Frame(frame) => Some(frame.sequence),
            crate::events::LinkEvent::Resync => None,
        })
        .collect();
    assert_eq!(sequences, vec![1, 3]);
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn the_store_view_is_cleared_when_the_connection_ends() {
    let fixture = start(vec![Step::Serve(Script::Normal)]);
    reaches(&fixture.link, LinkState::is_connected).await;
    let mut store = fixture.link.store();
    tokio::time::timeout(
        Duration::from_secs(10),
        store.wait_for(|view| view.is_some()),
    )
    .await
    .expect("the status arrives")
    .expect("the link lives");

    let (_, server) = fixture.connector.server(0);
    server.abort();

    reaches(&fixture.link, is_unreachable).await;
    assert!(fixture.link.store().borrow().is_none());
    fixture.link.shutdown().await;
}

/// On one thread the pushed event is read before the event pump first runs.
#[tokio::test]
async fn an_event_pushed_as_the_link_connects_is_not_dropped() {
    let fixture = start(vec![Step::Serve(Script::EventAfterHello)]);
    let mut events = fixture.link.events();

    let mut seen = Vec::new();
    while seen.len() < 2 {
        let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .expect("the resync and the pushed event both arrive")
            .expect("the stream lives");
        seen.push(event);
    }

    assert_eq!(seen[0], crate::events::LinkEvent::Resync);
    assert!(
        matches!(&seen[1], crate::events::LinkEvent::Frame(frame) if frame.sequence == 1),
        "{seen:?}"
    );
    fixture.link.shutdown().await;
}

#[tokio::test]
async fn the_first_follower_misses_nothing_sent_before_it_subscribed() {
    let fixture = start(vec![Step::Serve(Script::Normal)]);
    reaches(&fixture.link, LinkState::is_connected).await;
    let mut store = fixture.link.store();
    tokio::time::timeout(
        Duration::from_secs(10),
        store.wait_for(|view| view.is_some()),
    )
    .await
    .expect("the status arrives")
    .expect("the link lives");

    let mut events = fixture.link.events();

    assert_eq!(events.try_recv(), Ok(crate::events::LinkEvent::Resync));
    fixture.link.shutdown().await;
}
