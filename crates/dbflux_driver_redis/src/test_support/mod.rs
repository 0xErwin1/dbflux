//! A fake Redis server and stream dialers for the provided-stream tests.
//!
//! The server speaks RESP2 over TLS valid for [`REAL_HOST`] only (or in
//! clear), answers the handful of commands the driver sends while connecting
//! and the key operations the tests run, and reports each session's SNI and
//! each command it received.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::{DbError, ProvidedStream, StreamDialer, TransportKind, TransportRoute};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use uuid::Uuid;

/// The only name the test certificate is valid for.
pub(crate) const REAL_HOST: &str = "db.tunnel.test";

/// How long the server holds a `BLPOP` before it answers.
pub(crate) const BLPOP_DELAY: Duration = Duration::from_millis(2500);

struct Pki {
    root_pem: String,
    leaf_der: Vec<u8>,
    leaf_secret_der: Vec<u8>,
}

/// A root and a leaf certificate for [`REAL_HOST`], generated once per run: a
/// CA certificate cannot serve as the end entity the client verifies.
fn pki() -> &'static Pki {
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
    static PKI: std::sync::OnceLock<Pki> = std::sync::OnceLock::new();
    PKI.get_or_init(|| {
        let root_pair = KeyPair::generate().expect("root pair");
        let mut root_params = CertificateParams::new(Vec::<String>::new()).expect("params");
        root_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        root_params
            .distinguished_name
            .push(DnType::CommonName, "DBFlux Redis test root");
        let root = root_params.self_signed(&root_pair).expect("root");
        let issuer = Issuer::new(root_params, root_pair);
        let leaf_pair = KeyPair::generate().expect("leaf pair");
        let leaf = CertificateParams::new(vec![REAL_HOST.to_string()])
            .expect("params")
            .signed_by(&leaf_pair, &issuer)
            .expect("leaf");
        Pki {
            root_pem: root.pem(),
            leaf_der: leaf.der().to_vec(),
            leaf_secret_der: leaf_pair.serialize_der(),
        }
    })
}

/// The PEM of the root that vouches for the server certificate.
pub(crate) fn root_pem() -> &'static str {
    &pki().root_pem
}

/// A root certificate file removed on drop.
pub(crate) struct RootFile(std::path::PathBuf);

impl RootFile {
    pub(crate) fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("dbflux-redis-transport-{}.pem", Uuid::new_v4()));
        std::fs::write(&path, root_pem()).expect("write the root certificate");
        Self(path)
    }

    pub(crate) fn path(&self) -> &str {
        self.0.to_str().expect("utf-8 path")
    }
}

impl Drop for RootFile {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).ok();
    }
}

/// What the server reports about a session when it begins.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SessionSeen {
    pub(crate) sni: Option<String>,
    pub(crate) tls: bool,
}

/// What the server pretends to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Deployment {
    Standalone,
    Cluster,
    Sentinel,
}

/// The shape of the fake server.
#[derive(Debug, Clone)]
pub(crate) struct Options {
    pub(crate) tls: bool,
    /// The password `AUTH` must carry; `None` accepts everything.
    pub(crate) password: Option<&'static str>,
    pub(crate) deployment: Deployment,
    /// How long `PING` takes to be answered.
    pub(crate) ping_delay: Duration,
    /// The master a Sentinel deployment reports as `mymaster`.
    pub(crate) master_port: Option<u16>,
}

impl Options {
    pub(crate) fn tls() -> Self {
        Self {
            tls: true,
            password: None,
            deployment: Deployment::Standalone,
            ping_delay: Duration::ZERO,
            master_port: None,
        }
    }

    pub(crate) fn plain() -> Self {
        Self {
            tls: false,
            ..Self::tls()
        }
    }
}

pub(crate) struct FakeRedis {
    pub(crate) port: u16,
    sessions: Receiver<SessionSeen>,
    commands: Arc<Mutex<Vec<Vec<String>>>>,
    closed: Receiver<()>,
}

impl FakeRedis {
    pub(crate) fn start(options: Options) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (sender, sessions) = mpsc::channel();
        let (closed_sender, closed) = mpsc::channel();
        let commands: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
        let store: Arc<Mutex<HashMap<String, String>>> = Arc::default();
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(pki().leaf_der.clone())],
                PrivateKeyDer::from(PrivatePkcs8KeyDer::from(pki().leaf_secret_der.clone())),
            )
            .expect("server certificate"),
        );
        let served_commands = Arc::clone(&commands);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let sender = sender.clone();
                let config = Arc::clone(&config);
                let commands = Arc::clone(&served_commands);
                let store = Arc::clone(&store);
                let options = options.clone();
                let closed = closed_sender.clone();
                std::thread::spawn(move || {
                    serve(stream, &options, config, &sender, commands, store);
                    closed.send(()).ok();
                });
            }
        });
        Self {
            port,
            sessions,
            commands,
            closed,
        }
    }

    /// Waits for a session to end, well before the server's read timeout.
    pub(crate) fn wait_until_closed(&self) {
        self.closed
            .recv_timeout(Duration::from_secs(5))
            .expect("the client kept the session open");
    }

    pub(crate) fn next_session(&self) -> SessionSeen {
        self.sessions
            .recv_timeout(Duration::from_secs(5))
            .expect("the server saw no session in time")
    }

    pub(crate) fn commands(&self) -> Vec<Vec<String>> {
        self.commands.lock().unwrap().clone()
    }

    pub(crate) fn names(&self) -> Vec<String> {
        self.commands()
            .into_iter()
            .map(|command| command[0].to_ascii_uppercase())
            .collect()
    }
}

fn serve(
    stream: TcpStream,
    options: &Options,
    config: Arc<rustls::ServerConfig>,
    sender: &mpsc::Sender<SessionSeen>,
    commands: Arc<Mutex<Vec<Vec<String>>>>,
    store: Arc<Mutex<HashMap<String, String>>>,
) {
    stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
    if options.tls {
        let Ok(connection) = rustls::ServerConnection::new(config) else {
            return;
        };
        let mut session = rustls::StreamOwned::new(connection, stream);
        while session.conn.is_handshaking() {
            if session.conn.complete_io(&mut session.sock).is_err() {
                return;
            }
        }
        let sni = session.conn.server_name().map(str::to_string);
        sender.send(SessionSeen { sni, tls: true }).ok();
        serve_commands(session, options, &commands, &store);
    } else {
        sender
            .send(SessionSeen {
                sni: None,
                tls: false,
            })
            .ok();
        serve_commands(stream, options, &commands, &store);
    }
}

fn serve_commands<S: Read + Write>(
    stream: S,
    options: &Options,
    commands: &Mutex<Vec<Vec<String>>>,
    store: &Mutex<HashMap<String, String>>,
) {
    let mut reader = BufReader::new(stream);
    let mut authenticated = options.password.is_none();
    while let Some(command) = read_command(&mut reader) {
        commands.lock().unwrap().push(command.clone());
        let reply = answer(&command, options, &mut authenticated, store);
        let stream = reader.get_mut();
        if stream.write_all(&reply).is_err() || stream.flush().is_err() {
            return;
        }
    }
}

fn read_line<S: Read>(reader: &mut BufReader<S>) -> Option<String> {
    let mut line = String::new();
    if reader.read_line(&mut line).ok()? == 0 {
        return None;
    }
    Some(line.trim_end_matches(['\r', '\n']).to_string())
}

fn read_command<S: Read>(reader: &mut BufReader<S>) -> Option<Vec<String>> {
    let header = read_line(reader)?;
    let count: usize = header.strip_prefix('*')?.parse().ok()?;
    let mut parts = Vec::with_capacity(count);
    for _ in 0..count {
        let length_line = read_line(reader)?;
        let length: usize = length_line.strip_prefix('$')?.parse().ok()?;
        let mut payload = vec![0_u8; length + 2];
        reader.read_exact(&mut payload).ok()?;
        payload.truncate(length);
        parts.push(String::from_utf8_lossy(&payload).into_owned());
    }
    Some(parts)
}

fn bulk(text: &str) -> Vec<u8> {
    format!("${}\r\n{text}\r\n", text.len()).into_bytes()
}

fn sentinel_masters(master_port: Option<u16>) -> Vec<u8> {
    let Some(port) = master_port else {
        return b"*0\r\n".to_vec();
    };
    let port = port.to_string();
    let fields = [
        "name",
        "mymaster",
        "ip",
        "127.0.0.1",
        "port",
        &port,
        "flags",
        "master",
    ];
    let mut reply = format!("*1\r\n*{}\r\n", fields.len()).into_bytes();
    for field in fields {
        reply.extend(bulk(field));
    }
    reply
}

fn answer(
    command: &[String],
    options: &Options,
    authenticated: &mut bool,
    store: &Mutex<HashMap<String, String>>,
) -> Vec<u8> {
    let name = command[0].to_ascii_uppercase();
    if name == "AUTH" {
        let supplied = command.last().map(String::as_str);
        return if options.password.is_none() || supplied == options.password {
            *authenticated = true;
            b"+OK\r\n".to_vec()
        } else {
            b"-WRONGPASS invalid username-password pair or user is disabled.\r\n".to_vec()
        };
    }
    if !*authenticated {
        return b"-NOAUTH Authentication required.\r\n".to_vec();
    }
    match name.as_str() {
        "PING" => {
            std::thread::sleep(options.ping_delay);
            b"+PONG\r\n".to_vec()
        }
        "SENTINEL" => sentinel_masters(options.master_port),
        "BLPOP" => {
            std::thread::sleep(BLPOP_DELAY);
            b"*-1\r\n".to_vec()
        }
        "SELECT" | "CLIENT" if name == "SELECT" || command[1].eq_ignore_ascii_case("SETNAME") => {
            b"+OK\r\n".to_vec()
        }
        "ROLE" => match options.deployment {
            Deployment::Sentinel => b"*2\r\n$8\r\nsentinel\r\n*1\r\n$8\r\nmymaster\r\n".to_vec(),
            _ => b"*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n".to_vec(),
        },
        "INFO" => {
            let enabled = u8::from(options.deployment == Deployment::Cluster);
            bulk(&format!("# Cluster\r\ncluster_enabled:{enabled}\r\n"))
        }
        "SET" => {
            store
                .lock()
                .unwrap()
                .insert(command[1].clone(), command[2].clone());
            b"+OK\r\n".to_vec()
        }
        "GET" => match store.lock().unwrap().get(&command[1]) {
            Some(value) => bulk(value),
            None => b"$-1\r\n".to_vec(),
        },
        "TYPE" => {
            if store.lock().unwrap().contains_key(&command[1]) {
                b"+string\r\n".to_vec()
            } else {
                b"+none\r\n".to_vec()
            }
        }
        "SCAN" => {
            let mut keys: Vec<String> = store.lock().unwrap().keys().cloned().collect();
            keys.sort();
            let mut reply = format!("*2\r\n$1\r\n0\r\n*{}\r\n", keys.len()).into_bytes();
            for key in keys {
                reply.extend(bulk(&key));
            }
            reply
        }
        "DBSIZE" => format!(":{}\r\n", store.lock().unwrap().len()).into_bytes(),
        "PTTL" | "TTL" => b":-1\r\n".to_vec(),
        _ => format!("-ERR unknown command '{}'\r\n", command[0]).into_bytes(),
    }
}

/// Dials the fake server whatever the target, and remembers the target the
/// driver asked for.
pub(crate) struct LoopbackDialer {
    port: u16,
    kind: TransportKind,
    asked: Mutex<Vec<(String, u16)>>,
}

impl LoopbackDialer {
    pub(crate) fn new(port: u16, kind: TransportKind) -> Arc<Self> {
        Arc::new(Self {
            port,
            kind,
            asked: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn asked(&self) -> Vec<(String, u16)> {
        self.asked.lock().unwrap().clone()
    }
}

impl StreamDialer for LoopbackDialer {
    #[expect(
        clippy::unwrap_in_result,
        reason = "test dialer: mutex poisoning makes the fixture's recorded state untrustworthy, \
            so aborting the test is intentional"
    )]
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        self.asked.lock().unwrap().push((host.to_string(), port));
        TcpStream::connect(("127.0.0.1", self.port))
            .map(ProvidedStream::Tcp)
            .map_err(|error| DbError::connection_failed(error.to_string()))
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: self.kind,
            via: "test hop".to_string(),
        }
    }
}

/// Hands the driver one end of a socket pair, the way the SSH channel bridge
/// does, with the other end relayed to the fake server.
#[cfg(unix)]
pub(crate) struct SocketPairDialer {
    port: u16,
    kind: TransportKind,
    asked: Mutex<Vec<(String, u16)>>,
}

#[cfg(unix)]
impl SocketPairDialer {
    pub(crate) fn new(port: u16, kind: TransportKind) -> Arc<Self> {
        Arc::new(Self {
            port,
            kind,
            asked: Mutex::new(Vec::new()),
        })
    }

    pub(crate) fn asked(&self) -> Vec<(String, u16)> {
        self.asked.lock().unwrap().clone()
    }
}

#[cfg(unix)]
impl StreamDialer for SocketPairDialer {
    #[expect(
        clippy::unwrap_in_result,
        reason = "test dialer: mutex poisoning makes the fixture's recorded state untrustworthy, \
            so aborting the test is intentional"
    )]
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        self.asked.lock().unwrap().push((host.to_string(), port));
        let upstream = TcpStream::connect(("127.0.0.1", self.port))
            .map_err(|error| DbError::connection_failed(error.to_string()))?;
        let (ours, theirs) = std::os::unix::net::UnixStream::pair()
            .map_err(|error| DbError::connection_failed(error.to_string()))?;
        let (mut ours_in, mut ours_out) = (ours.try_clone().unwrap(), ours);
        let (mut upstream_in, mut upstream_out) = (upstream.try_clone().unwrap(), upstream);
        std::thread::spawn(move || {
            std::io::copy(&mut ours_in, &mut upstream_out).ok();
            upstream_out.shutdown(std::net::Shutdown::Write).ok();
        });
        std::thread::spawn(move || {
            std::io::copy(&mut upstream_in, &mut ours_out).ok();
            ours_out.shutdown(std::net::Shutdown::Write).ok();
        });
        Ok(ProvidedStream::Unix(theirs))
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: self.kind,
            via: "test socket pair".to_string(),
        }
    }
}

/// A dialer whose far end never answers: the stream stays open and silent.
#[cfg(unix)]
pub(crate) struct SilentDialer {
    held: Mutex<Vec<std::os::unix::net::UnixStream>>,
}

#[cfg(unix)]
impl SilentDialer {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            held: Mutex::new(Vec::new()),
        })
    }
}

#[cfg(unix)]
impl StreamDialer for SilentDialer {
    #[expect(
        clippy::unwrap_in_result,
        reason = "test dialer: mutex poisoning aborts the test intentionally"
    )]
    fn dial(&self, _host: &str, _port: u16) -> Result<ProvidedStream, DbError> {
        let (ours, theirs) = std::os::unix::net::UnixStream::pair()
            .map_err(|error| DbError::connection_failed(error.to_string()))?;
        self.held.lock().unwrap().push(theirs);
        Ok(ProvidedStream::Unix(ours))
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: TransportKind::Proxy,
            via: "silent test hop".to_string(),
        }
    }
}

/// Installs the process-wide crypto provider the way the binaries do. The
/// redis crate's own TLS (the desktop path) builds its configuration from the
/// process default, and this test binary has two providers in its tree, so
/// none can be picked automatically.
pub(crate) fn install_default_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        rustls::crypto::ring::default_provider()
            .install_default()
            .ok();
    });
}
