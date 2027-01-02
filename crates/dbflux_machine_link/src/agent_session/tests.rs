use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use dbflux_ipc::daemon_socket::{ALL_CAPABILITIES, OperatorCapability, OperatorOp, error_code};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

use super::*;
use crate::backoff::TokioClock;
use crate::connector::ExitReport;
use crate::enrollment::{HostKeyScanner, ScanError};
use crate::fake_server::{AGENT_GREETING, Script, ServerLog, spawn};
use crate::host_key::{HostKey, blob_for_tests};
use crate::service::MachineLinks;
use crate::supervisor::LinkConfig;
use crate::test_support::{FakeKeyring, MemoryStore, new_pin_store, sample_fields};

struct FixedScanner(HostKey);

#[async_trait]
impl HostKeyScanner for FixedScanner {
    async fn scan(&self, _host: &str, _port: u16) -> Result<HostKey, ScanError> {
        Ok(self.0.clone())
    }
}

/// An `ssh` stand-in that records when it is ended.
struct FakeProcess {
    report: Option<ExitReport>,
    ended: Arc<AtomicBool>,
}

#[async_trait]
impl TransportProcess for FakeProcess {
    async fn finish(mut self: Box<Self>) -> Option<ExitReport> {
        self.report.take()
    }
}

impl Drop for FakeProcess {
    fn drop(&mut self) {
        self.ended.store(true, Ordering::SeqCst);
    }
}

struct FakeConnector {
    script: Option<Script>,
    stderr: &'static str,
    ended: Arc<AtomicBool>,
    log: Mutex<Option<Arc<ServerLog>>>,
    pin_file: Mutex<Option<PathBuf>>,
}

impl FakeConnector {
    fn serving(script: Script) -> Arc<Self> {
        Arc::new(Self {
            script: Some(script),
            stderr: "",
            ended: Arc::default(),
            log: Mutex::default(),
            pin_file: Mutex::default(),
        })
    }

    /// `ssh` ends before any byte arrives.
    fn failing(stderr: &'static str) -> Arc<Self> {
        Arc::new(Self {
            script: None,
            stderr,
            ended: Arc::default(),
            log: Mutex::default(),
            pin_file: Mutex::default(),
        })
    }

    fn log(&self) -> Arc<ServerLog> {
        self.log
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .expect("a server was started")
    }

    fn pin_file(&self) -> PathBuf {
        self.pin_file
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .expect("a transport was opened")
    }
}

#[async_trait]
impl Connector for FakeConnector {
    async fn open(&self, _machine: &MachineRecord, pin_file: &Path) -> Result<Transport, String> {
        *self.pin_file.lock().unwrap_or_else(PoisonError::into_inner) = Some(pin_file.to_owned());
        let process = Box::new(FakeProcess {
            report: Some(ExitReport {
                code: Some(255),
                stderr: self.stderr.to_string(),
            }),
            ended: self.ended.clone(),
        });
        let Some(script) = self.script.clone() else {
            return Ok(Transport {
                reader: Box::new(tokio::io::empty()),
                writer: Box::new(tokio::io::sink()),
                process,
            });
        };
        let (stream, log) = spawn(script);
        *self.log.lock().unwrap_or_else(PoisonError::into_inner) = Some(log);
        let (reader, writer) = tokio::io::split(stream);
        Ok(Transport {
            reader: Box::new(reader),
            writer: Box::new(writer),
            process,
        })
    }
}

struct Fixture {
    _directory: tempfile::TempDir,
    links: MachineLinks,
    connector: Arc<FakeConnector>,
    machine: String,
}

impl Fixture {
    async fn enrolled(connector: Arc<FakeConnector>) -> Self {
        let directory = tempfile::tempdir().expect("temp dir");
        let key = HostKey::from_base64(&blob_for_tests([4; 32])).expect("key");
        let links = MachineLinks::new(
            MemoryStore::new(),
            Arc::new(new_pin_store(
                directory.path().join("pins"),
                FakeKeyring::new(),
            )),
            Arc::new(FixedScanner(key)),
            connector.clone(),
            Arc::new(TokioClock),
            LinkConfig::default(),
        );
        let pending = links
            .begin_new_enrollment(sample_fields())
            .await
            .expect("begin");
        let shown = pending.fingerprint().to_string();
        let machine = pending.confirm(&shown).await.expect("confirm");
        Self {
            _directory: directory,
            links,
            connector,
            machine: machine.id().to_string(),
        }
    }

    async fn open(&self) -> Result<AgentStream, AgentSessionError> {
        self.links.open_agent_session(&self.machine, "claude").await
    }

    async fn refusal(&self) -> AgentSessionError {
        match self.open().await {
            Ok(_) => panic!("the session must not open"),
            Err(error) => error,
        }
    }
}

#[tokio::test]
async fn the_stream_carries_the_machines_mcp_bytes_from_the_first_one() {
    let fixture = Fixture::enrolled(FakeConnector::serving(Script::Normal)).await;

    let mut stream = BufReader::new(fixture.open().await.expect("open"));

    let mut line = String::new();
    stream.read_line(&mut line).await.expect("greeting");
    assert_eq!(line, AGENT_GREETING, "sent together with the answer");

    stream.write_all(b"{\"ping\":1}\n").await.expect("write");
    stream.flush().await.expect("flush");
    line.clear();
    stream.read_line(&mut line).await.expect("echo");
    assert_eq!(line, "{\"ping\":1}\n", "sent and read as it is");
}

#[tokio::test]
async fn it_declares_only_agent_sessions_and_names_the_client() {
    let fixture = Fixture::enrolled(FakeConnector::serving(Script::Normal)).await;

    let _stream = fixture.open().await.expect("open");

    let log = fixture.connector.log();
    assert_eq!(log.violations(), Vec::new());
    let ops: Vec<_> = log
        .requests()
        .into_iter()
        .map(|request| request.op)
        .collect();
    assert!(
        matches!(
            ops.as_slice(),
            [
                OperatorOp::Hello { capabilities, .. },
                OperatorOp::AgentSession { client },
            ] if capabilities == &[OperatorCapability::AgentSession] && client == "claude"
        ),
        "{ops:?}"
    );
}

#[tokio::test]
async fn an_older_machine_is_asked_for_nothing() {
    let older = ALL_CAPABILITIES
        .iter()
        .copied()
        .filter(|capability| *capability != OperatorCapability::AgentSession)
        .collect();
    let fixture = Fixture::enrolled(FakeConnector::serving(Script::Capabilities(older))).await;

    let error = fixture.refusal().await;

    assert_eq!(
        error,
        AgentSessionError::Client(ClientError::CapabilityUnavailable {
            capability: OperatorCapability::AgentSession,
        })
    );
    assert_eq!(
        fixture.connector.log().requests().len(),
        1,
        "only the hello"
    );
}

#[tokio::test]
async fn a_client_the_machine_does_not_trust_gets_its_reason() {
    let fixture = Fixture::enrolled(FakeConnector::serving(Script::RefuseAgent)).await;

    let error = fixture.refusal().await;

    assert!(
        matches!(&error, AgentSessionError::Refused { code, message }
            if code == error_code::UNTRUSTED_CLIENT && message == "not trusted"),
        "{error:?}"
    );
    assert!(fixture.connector.ended.load(Ordering::SeqCst));
}

#[tokio::test]
async fn a_session_started_for_another_client_is_not_used() {
    let fixture = Fixture::enrolled(FakeConnector::serving(Script::WrongAgent)).await;

    let error = fixture.refusal().await;

    assert!(
        matches!(&error, AgentSessionError::Client(ClientError::Protocol(_))),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_changed_host_key_is_a_pin_problem() {
    let connector = FakeConnector::failing("Host key verification failed.");
    let fixture = Fixture::enrolled(connector).await;

    let error = fixture.refusal().await;

    assert_eq!(error, AgentSessionError::Pin(PinProblem::HostKeyRejected));
}

#[tokio::test]
async fn an_ssh_failure_keeps_its_reason() {
    let connector = FakeConnector::failing("Permission denied (publickey).");
    let fixture = Fixture::enrolled(connector).await;

    let error = fixture.refusal().await;

    assert!(
        matches!(&error, AgentSessionError::Unreachable(UnreachableReason::Ssh { detail, .. })
            if detail.contains("Permission denied")),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_machine_that_is_not_enrolled_is_never_dialed() {
    let fixture = Fixture::enrolled(FakeConnector::serving(Script::Normal)).await;
    let unenrolled = fixture.links.add_machine(sample_fields()).expect("add");

    for (id, expected) in [
        (unenrolled.id(), LinksError::NotEnrolled),
        ("nobody", LinksError::UnknownMachine),
    ] {
        let error = fixture.links.open_agent_session(id, "claude").await.err();
        assert_eq!(error, Some(AgentSessionError::Machine(expected)));
    }
    assert!(
        fixture
            .connector
            .pin_file
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_none()
    );
}

#[tokio::test]
async fn it_opens_beside_the_supervised_link() {
    let fixture = Fixture::enrolled(FakeConnector::serving(Script::Normal)).await;
    let link = fixture.links.connect(&fixture.machine).expect("connect");
    let mut state = link.subscribe();
    tokio::time::timeout(
        Duration::from_secs(10),
        state.wait_for(|state| state.is_connected()),
    )
    .await
    .expect("in time")
    .expect("the link lives");

    let stream = fixture.open().await;

    assert!(stream.is_ok());
    assert!(link.state().is_connected());
    link.shutdown().await;
}

#[tokio::test]
async fn dropping_the_stream_ends_ssh_and_removes_its_pin_copy() {
    let fixture = Fixture::enrolled(FakeConnector::serving(Script::Normal)).await;
    let stream = fixture.open().await.expect("open");
    let pin_file = fixture.connector.pin_file();
    assert!(pin_file.exists(), "`ssh` may still read it");
    assert!(!fixture.connector.ended.load(Ordering::SeqCst));

    drop(stream);

    assert!(fixture.connector.ended.load(Ordering::SeqCst));
    assert!(!pin_file.exists());
}
