//! The fake server and the dialer shared by the transport unit tests and the
//! no-listener integration test.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, FormValues, ProvidedStream, StreamDialer,
    TransportKind, TransportRoute,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use uuid::Uuid;

use super::{RedshiftDriver, STRICT_EGRESS_TLS_SETTING, TUNNEL_TEST_CERT_PEM, TUNNEL_TEST_KEY_PEM};

/// The only name the test certificate is valid for.
pub(super) const REAL_HOST: &str = "db.tunnel.test";

/// A root certificate file removed on drop.
pub(super) struct RootFile(std::path::PathBuf);

impl RootFile {
    pub(super) fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("dbflux-redshift-transport-{}.pem", Uuid::new_v4()));
        std::fs::write(&path, TUNNEL_TEST_CERT_PEM).expect("write the root certificate");
        Self(path)
    }

    pub(super) fn path(&self) -> &str {
        self.0.to_str().expect("utf-8 path")
    }
}

impl Drop for RootFile {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).ok();
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Seen {
    Session {
        sni: Option<String>,
        tls: bool,
    },
    Cancel {
        process: u32,
        key: u32,
        sni: Option<String>,
    },
    /// A `pg_sleep` statement arrived and is being held until a cancel does.
    Held,
}

/// A PostgreSQL-protocol server (Redshift speaks it) that answers every connection: a session (startup
/// answered with authentication OK, backend key 1/2 and ready for query) or a
/// cancel request, over TLS valid for [`REAL_HOST`] only, or in clear.
pub(super) struct FakePostgres {
    pub(super) port: u16,
    pub(super) seen: Receiver<Seen>,
}

/// Whether a cancel request reached the server, and the wait for it.
pub(super) type CancelSignal = Arc<(Mutex<bool>, std::sync::Condvar)>;

impl FakePostgres {
    pub(super) fn start(tls: bool) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (sender, seen) = mpsc::channel();
        let cancelled: CancelSignal = Arc::default();
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![
                    CertificateDer::from_pem_slice(TUNNEL_TEST_CERT_PEM.as_bytes()).expect("cert"),
                ],
                PrivateKeyDer::from_pem_slice(TUNNEL_TEST_KEY_PEM.as_bytes()).expect("key"),
            )
            .expect("server certificate"),
        );
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let sender = sender.clone();
                let config = Arc::clone(&config);
                let cancelled = Arc::clone(&cancelled);
                std::thread::spawn(move || serve(stream, tls, config, &sender, &cancelled));
            }
        });
        Self { port, seen }
    }

    pub(super) fn next(&self) -> Seen {
        self.seen
            .recv_timeout(Duration::from_secs(5))
            .expect("the server saw nothing in time")
    }
}

pub(super) fn serve(
    mut stream: TcpStream,
    tls: bool,
    config: Arc<rustls::ServerConfig>,
    sender: &mpsc::Sender<Seen>,
    cancelled: &CancelSignal,
) {
    stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
    let mut head = [0_u8; 8];
    if stream.read_exact(&mut head).is_err() {
        return;
    }
    let code = u32::from_be_bytes([head[4], head[5], head[6], head[7]]);
    if code == 80_877_103 {
        if !tls {
            stream.write_all(b"N").ok();
            return serve_packets(&mut stream, None, sender, cancelled, false);
        }
        stream.write_all(b"S").ok();
        let Ok(connection) = rustls::ServerConnection::new(config) else {
            return;
        };
        let mut session = rustls::StreamOwned::new(connection, stream);
        // Reading drives the handshake; the name is known afterwards.
        let mut first = [0_u8; 4];
        if session.read_exact(&mut first).is_err() {
            return;
        }
        let sni = session.conn.server_name().map(str::to_string);
        serve_after_first_word(&mut session, first, &[], sni, sender, cancelled, true);
        return;
    }
    // No TLS negotiation: `head` is the start of the first packet.
    let first = [head[0], head[1], head[2], head[3]];
    serve_after_first_word(
        &mut stream,
        first,
        &head[4..],
        None,
        sender,
        cancelled,
        false,
    );
}

pub(super) fn serve_packets<S: Read + Write>(
    stream: &mut S,
    sni: Option<String>,
    sender: &mpsc::Sender<Seen>,
    cancelled: &CancelSignal,
    tls: bool,
) {
    let mut first = [0_u8; 4];
    if stream.read_exact(&mut first).is_err() {
        return;
    }
    serve_after_first_word(stream, first, &[], sni, sender, cancelled, tls);
}

/// `first` is the length word of the next packet.
pub(super) fn serve_after_first_word<S: Read + Write>(
    stream: &mut S,
    first: [u8; 4],
    already_read: &[u8],
    sni: Option<String>,
    sender: &mpsc::Sender<Seen>,
    cancelled: &CancelSignal,
    tls: bool,
) {
    let length = u32::from_be_bytes(first) as usize;
    if !(8..=10_000).contains(&length) {
        return;
    }
    let mut body = already_read.to_vec();
    body.resize(length - 4, 0);
    if stream.read_exact(&mut body[already_read.len()..]).is_err() {
        return;
    }
    let code = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    if code == 80_877_102 {
        let process = u32::from_be_bytes([body[4], body[5], body[6], body[7]]);
        let key = u32::from_be_bytes([body[8], body[9], body[10], body[11]]);
        sender.send(Seen::Cancel { process, key, sni }).ok();
        let (flag, signal) = &**cancelled;
        *flag.lock().unwrap() = true;
        signal.notify_all();
        return;
    }
    sender.send(Seen::Session { sni, tls }).ok();
    // AuthenticationOk, BackendKeyData (process 1, key 2), ReadyForQuery.
    stream
        .write_all(b"R\0\0\0\x08\0\0\0\0K\0\0\0\x0c\0\0\0\x01\0\0\0\x02Z\0\0\0\x05I")
        .ok();
    stream.flush().ok();
    // A statement is refused with an error and the session stays usable; one
    // that sleeps is held until a cancel request arrives, then fails the way
    // a cancelled statement does.
    let mut skipping_to_sync = false;
    loop {
        let mut kind = [0_u8; 1];
        if stream.read_exact(&mut kind).is_err() {
            return;
        }
        let mut size = [0_u8; 4];
        if stream.read_exact(&mut size).is_err() {
            return;
        }
        let length = u32::from_be_bytes(size) as usize;
        let mut payload = vec![0_u8; length.saturating_sub(4)];
        if stream.read_exact(&mut payload).is_err() || kind[0] == b'X' {
            return;
        }
        let mut reply = Vec::new();
        match kind[0] {
            b'Q' | b'P' if !skipping_to_sync => {
                let sleeping = payload.windows(8).any(|window| window == b"pg_sleep");
                let message: &[u8] = if sleeping {
                    sender.send(Seen::Held).ok();
                    let (flag, signal) = &**cancelled;
                    let held = flag.lock().unwrap();
                    let (_held, _timeout) = signal
                        .wait_timeout_while(held, Duration::from_secs(10), |cancelled| !*cancelled)
                        .unwrap();
                    b"SERROR\0C57014\0Mcanceling statement due to user request\0\0"
                } else {
                    b"SERROR\0C0A000\0Mnot served here\0\0"
                };
                reply.push(b'E');
                reply.extend_from_slice(&((message.len() + 4) as u32).to_be_bytes());
                reply.extend_from_slice(message);
                if kind[0] == b'Q' {
                    reply.extend_from_slice(b"Z\0\0\0\x05I");
                } else {
                    skipping_to_sync = true;
                }
            }
            b'S' => {
                skipping_to_sync = false;
                reply.extend_from_slice(b"Z\0\0\0\x05I");
            }
            _ => {}
        }
        if !reply.is_empty() && (stream.write_all(&reply).is_err() || stream.flush().is_err()) {
            return;
        }
    }
}

/// Dials the fake server whatever the target, and remembers the target the
/// driver asked for.
pub(super) struct LoopbackDialer {
    pub(super) port: u16,
    pub(super) kind: TransportKind,
    pub(super) asked: Mutex<Vec<(String, u16)>>,
}

impl LoopbackDialer {
    pub(super) fn new(port: u16, kind: TransportKind) -> Arc<Self> {
        Arc::new(Self {
            port,
            kind,
            asked: Mutex::new(Vec::new()),
        })
    }

    pub(super) fn asked(&self) -> Vec<(String, u16)> {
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

pub(super) fn form_profile(
    host: &str,
    ssl_mode: &str,
    root: Option<&str>,
    strict: bool,
) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "transport",
        DbConfig::Redshift {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 5439,
            user: "app".to_string(),
            database: "app".to_string(),
            ssl_mode: Some(ssl_mode.to_string()),
            ssl_root_cert_path: root.map(str::to_string),
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    );
    if strict {
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            "true".to_string(),
        )]));
    }
    profile
}

pub(super) fn connect(
    profile: &ConnectionProfile,
    dialer: &Arc<LoopbackDialer>,
) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
    RedshiftDriver::new().connect_with_transport(profile, None, None, dialer.clone())
}
