//! An operator server a test scripts, behind the `test-support` feature: UI
//! tests link a machine to it and drive a copy, an unlock or an approval
//! through the real client, the real link and the daemon's own handshake.
//!
//! [`ScriptedMachine`] answers each request with what its responder returns
//! and pushes the events a test hands it, numbered as a daemon numbers them.
//! [`ScriptedConnector`] opens a new connection to the same machine every
//! time the link connects, so a reconnect finds the machine as it left it.

#![allow(
    clippy::expect_used,
    reason = "test support: a fixture that cannot be built fails the test that asked for it"
)]

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use dbflux_ipc::daemon_socket::{
    ALL_CAPABILITIES, Handshake, OPERATOR_PROTOCOL_VERSION, OperatorCapability, OperatorEvent,
    OperatorEventFrame, OperatorOp, OperatorReply, OperatorRequest, OperatorResponse, error_code,
};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::sync::mpsc;

/// The id a scripted machine hands out in its hello.
pub const SCRIPTED_SERVER_ID: &str = "7a1e4d2c-8b3f-4c5d-a6e7-0f1a2b3c4d5e";

use crate::backoff::TokioClock;
use crate::connector::{Connector, Transport, TransportProcess};
use crate::enrollment::{HostKeyScanner, ScanError};
use crate::host_key::HostKey;
use crate::record::{EnrollmentState, MachineRecord, MachineStore, NewMachine};
use crate::service::MachineLinks;
use crate::supervisor::LinkConfig;
use crate::test_support::{FakeKeyring, MemoryStore, new_pin_store};

/// What a machine answers to one request.
pub type Responder = Arc<dyn Fn(&OperatorOp) -> OperatorReply + Send + Sync>;

/// Whether a request's reply is held back.
pub type Holds = fn(&OperatorOp) -> bool;

/// What a connection writes besides the replies to the requests it reads.
#[derive(Clone)]
enum Push {
    Event(OperatorEvent),
    Reply(OperatorResponse),
}

/// A request whose reply a test is holding back. Weak, so a held request does
/// not keep its connection open after [`ScriptedMachine::drop_connections`].
struct HeldRequest {
    id: u64,
    connection: mpsc::WeakUnboundedSender<Push>,
}

struct Inner {
    responder: Mutex<Responder>,
    requests: Mutex<Vec<OperatorOp>>,
    pushers: Mutex<Vec<mpsc::UnboundedSender<Push>>>,
    holding: Mutex<Option<Holds>>,
    held: Mutex<Vec<HeldRequest>>,
    capabilities: Vec<OperatorCapability>,
    egress_mode: Mutex<Option<dbflux_core::DaemonEgressMode>>,
}

/// A machine whose answers a test controls.
#[derive(Clone)]
pub struct ScriptedMachine {
    inner: Arc<Inner>,
}

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl ScriptedMachine {
    /// A machine that advertises every capability and answers each request
    /// with `responder`.
    pub fn new(responder: impl Fn(&OperatorOp) -> OperatorReply + Send + Sync + 'static) -> Self {
        Self::with_capabilities(ALL_CAPABILITIES.to_vec(), responder)
    }

    pub fn with_capabilities(
        capabilities: Vec<OperatorCapability>,
        responder: impl Fn(&OperatorOp) -> OperatorReply + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                responder: Mutex::new(Arc::new(responder)),
                requests: Mutex::new(Vec::new()),
                pushers: Mutex::new(Vec::new()),
                holding: Mutex::new(None),
                held: Mutex::new(Vec::new()),
                capabilities,
                egress_mode: Mutex::new(None),
            }),
        }
    }

    /// Changes how the machine answers from now on.
    pub fn answer_with(
        &self,
        responder: impl Fn(&OperatorOp) -> OperatorReply + Send + Sync + 'static,
    ) {
        *locked(&self.inner.responder) = Arc::new(responder);
    }

    /// Changes the egress mode the next hello reports.
    pub fn report_egress_mode(&self, mode: Option<dbflux_core::DaemonEgressMode>) {
        *locked(&self.inner.egress_mode) = mode;
    }

    /// Every request the machine received, in order, hello excluded.
    pub fn requests(&self) -> Vec<OperatorOp> {
        locked(&self.inner.requests).clone()
    }

    /// Pushes an event on every open connection.
    pub fn push(&self, event: OperatorEvent) {
        locked(&self.inner.pushers)
            .retain(|pusher| pusher.send(Push::Event(event.clone())).is_ok());
    }

    /// Leaves the requests `matches` accepts unanswered until
    /// [`Self::release`], while the connection goes on serving the others.
    pub fn hold(&self, matches: Holds) {
        *locked(&self.inner.holding) = Some(matches);
    }

    /// Answers every held request with `reply`.
    pub fn release(&self, reply: OperatorReply) {
        for held in locked(&self.inner.held).drain(..) {
            if let Some(connection) = held.connection.upgrade() {
                let response = OperatorResponse {
                    id: held.id,
                    reply: reply.clone(),
                };
                if connection.send(Push::Reply(response)).is_err() {
                    log::debug!("the held connection ended before its reply");
                }
            }
        }
    }

    /// Ends every open connection, as a dropped link or a restarted daemon
    /// does. The machine keeps accepting new ones.
    pub fn drop_connections(&self) {
        locked(&self.inner.pushers).clear();
    }

    pub fn connector(&self) -> Arc<ScriptedConnector> {
        Arc::new(ScriptedConnector {
            machine: self.clone(),
        })
    }

    fn connect(&self) -> tokio::io::DuplexStream {
        let (client_end, server_end) = tokio::io::duplex(1024 * 1024);
        let (pusher, events) = mpsc::unbounded_channel();
        let held_pusher = pusher.downgrade();
        locked(&self.inner.pushers).push(pusher);
        tokio::spawn(serve(self.inner.clone(), server_end, events, held_pusher));
        client_end
    }
}

async fn serve(
    inner: Arc<Inner>,
    stream: tokio::io::DuplexStream,
    mut events: mpsc::UnboundedReceiver<Push>,
    this_connection: mpsc::WeakUnboundedSender<Push>,
) {
    let (reader, mut writer) = tokio::io::split(stream);
    let mut lines = BufReader::new(reader).lines();
    let mut handshake = Handshake::new("scripted-nonce".to_string());
    let mut sequence = 0_u64;

    loop {
        tokio::select! {
            line = lines.next_line() => {
                let Ok(Some(line)) = line else { return };
                let Ok(request) = serde_json::from_str::<OperatorRequest>(&line) else { return };
                if handshake.accept(&request).is_err() {
                    return;
                }
                let reply = match &request.op {
                    OperatorOp::Hello { .. } => OperatorReply::Hello {
                        protocol_version: OPERATOR_PROTOCOL_VERSION,
                        server_version: "9.9.9-scripted".to_string(),
                        session_nonce: "scripted-nonce".to_string(),
                        capabilities: inner.capabilities.clone(),
                        server_id: Some(SCRIPTED_SERVER_ID.to_string()),
                        egress_mode: locked(&inner.egress_mode)
                            .map(|mode| mode.as_str().to_string()),
                    },
                    op => {
                        let held = locked(&inner.holding).is_some_and(|holds| holds(op));
                        if held {
                            locked(&inner.held).push(HeldRequest {
                                id: request.id,
                                connection: this_connection.clone(),
                            });
                        }
                        // Recorded last: a test that sees it may release it.
                        locked(&inner.requests).push(op.clone());
                        if held {
                            continue;
                        }
                        let responder = locked(&inner.responder).clone();
                        responder(op)
                    }
                };
                let response = OperatorResponse { id: request.id, reply };
                if write_line(&mut writer, &response).await.is_err() {
                    return;
                }
            }
            event = events.recv() => {
                let written = match event {
                    Some(Push::Event(event)) => {
                        sequence += 1;
                        let frame = OperatorEventFrame::new(sequence, 0, event);
                        write_line(&mut writer, &frame).await
                    }
                    Some(Push::Reply(response)) => write_line(&mut writer, &response).await,
                    None => return,
                };
                if written.is_err() {
                    return;
                }
            }
        }
    }
}

async fn write_line(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    value: &impl serde::Serialize,
) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(value).map_err(std::io::Error::other)?;
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await
}

/// A reply that answers every request a test did not script with an error.
pub fn unscripted(op: &OperatorOp) -> OperatorReply {
    OperatorReply::Error {
        code: error_code::INTERNAL.to_string(),
        message: format!("the scripted machine has no answer for {op:?}"),
        confirmation: None,
        file_kind: None,
    }
}

struct NoProcess;

#[async_trait]
impl TransportProcess for NoProcess {
    async fn finish(self: Box<Self>) -> Option<crate::connector::ExitReport> {
        None
    }
}

/// Opens a connection to a [`ScriptedMachine`].
pub struct ScriptedConnector {
    machine: ScriptedMachine,
}

#[async_trait]
impl Connector for ScriptedConnector {
    async fn open(&self, _machine: &MachineRecord, _pin_file: &Path) -> Result<Transport, String> {
        let (reader, writer) = tokio::io::split(self.machine.connect());
        Ok(Transport {
            reader: Box::new(reader),
            writer: Box::new(writer),
            process: Box::new(NoProcess),
        })
    }
}

/// An `ssh-ed25519` key every fleet machine is pinned to.
const FLEET_KEY: &str = "AAAAC3NzaC1lZDI1NTE5AAAAIAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8g";

struct NoScan;

#[async_trait]
impl HostKeyScanner for NoScan {
    async fn scan(&self, _host: &str, _port: u16) -> Result<HostKey, ScanError> {
        Err(ScanError::NoEd25519Key)
    }
}

/// Routes each machine's link to the scripted machine of its host.
struct RoutedConnector {
    by_host: HashMap<String, ScriptedMachine>,
}

#[async_trait]
impl Connector for RoutedConnector {
    async fn open(&self, machine: &MachineRecord, _pin_file: &Path) -> Result<Transport, String> {
        let scripted = self
            .by_host
            .get(machine.host())
            .ok_or_else(|| format!("no scripted machine at {}", machine.host()))?;
        let (reader, writer) = tokio::io::split(scripted.connect());
        Ok(Transport {
            reader: Box::new(reader),
            writer: Box::new(writer),
            process: Box::new(NoProcess),
        })
    }
}

/// Linked machines over scripted servers: every record is enrolled and
/// pinned, so `MachinesHost::connect` brings its link up.
pub struct Fleet {
    pub links: Arc<MachineLinks>,
    pub records: Vec<MachineRecord>,
}

/// One machine per `(name, scripted)` pair, in `directory`.
pub fn fleet(directory: &Path, machines: &[(&str, &ScriptedMachine)]) -> Fleet {
    let keyring = FakeKeyring::new();
    let pins = Arc::new(new_pin_store(directory.join("pins"), keyring));
    let store = MemoryStore::new();
    let key = HostKey::from_base64(FLEET_KEY).expect("the fleet key is valid");
    let mut records = Vec::new();
    let mut by_host = HashMap::new();

    for (index, (name, scripted)) in machines.iter().enumerate() {
        let host = format!("203.0.113.{}", 10 + index);
        let record = MachineRecord::restore(
            format!("machine-{index}"),
            NewMachine {
                display_name: (*name).to_string(),
                host: host.clone(),
                port: 22,
                user: "dbflux-operator".to_string(),
                identity_file: None,
                remote_socket_path: crate::record::DEFAULT_REMOTE_SOCKET.to_string(),
            },
            Some(key.fingerprint()),
            EnrollmentState::Pinned,
        )
        .expect("a fleet record is valid");
        pins.write(&record, &key).expect("the fleet pin is written");
        store.upsert(&record).expect("the fleet record is stored");
        by_host.insert(host, (*scripted).clone());
        records.push(record);
    }

    let links = MachineLinks::new(
        store,
        pins,
        Arc::new(NoScan),
        Arc::new(RoutedConnector { by_host }),
        Arc::new(TokioClock),
        LinkConfig::default(),
    );
    Fleet {
        links: Arc::new(links),
        records,
    }
}
