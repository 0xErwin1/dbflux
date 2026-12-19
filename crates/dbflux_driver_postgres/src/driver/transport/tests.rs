//! PostgreSQL over a provided stream (C1', C6): TLS is verified against the
//! real host through the stream, a cancel travels the same hop, strict egress
//! decides before anything is dialled, and no listening socket appears.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, FormValues, ProvidedStream,
    SshAuthMethod, SshTunnelConfig, StreamDialer, TransportKind, TransportRoute,
    own_listening_tcp_sockets,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use uuid::Uuid;

use crate::PostgresDriver;
use crate::tls::egress::{STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING};
use crate::tls::test_identity::{TUNNEL_TEST_CERT_PEM, TUNNEL_TEST_KEY_PEM};

/// The only name the test certificate is valid for.
const REAL_HOST: &str = "db.tunnel.test";

/// A root certificate file removed on drop.
struct RootFile(std::path::PathBuf);

impl RootFile {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("dbflux-pg-transport-{}.pem", Uuid::new_v4()));
        std::fs::write(&path, TUNNEL_TEST_CERT_PEM).expect("write the root certificate");
        Self(path)
    }

    fn path(&self) -> &str {
        self.0.to_str().expect("utf-8 path")
    }
}

impl Drop for RootFile {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0).ok();
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Seen {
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

/// A PostgreSQL server that answers every connection: a session (startup
/// answered with authentication OK, backend key 1/2 and ready for query) or a
/// cancel request, over TLS valid for [`REAL_HOST`] only, or in clear.
struct FakePostgres {
    port: u16,
    seen: Receiver<Seen>,
}

/// Whether a cancel request reached the server, and the wait for it.
type CancelSignal = Arc<(Mutex<bool>, std::sync::Condvar)>;

impl FakePostgres {
    fn start(tls: bool) -> Self {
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

    fn next(&self) -> Seen {
        self.seen
            .recv_timeout(Duration::from_secs(5))
            .expect("the server saw nothing in time")
    }
}

fn serve(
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

fn serve_packets<S: Read + Write>(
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
fn serve_after_first_word<S: Read + Write>(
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
struct LoopbackDialer {
    port: u16,
    kind: TransportKind,
    asked: Mutex<Vec<(String, u16)>>,
}

impl LoopbackDialer {
    fn new(port: u16, kind: TransportKind) -> Arc<Self> {
        Arc::new(Self {
            port,
            kind,
            asked: Mutex::new(Vec::new()),
        })
    }

    fn asked(&self) -> Vec<(String, u16)> {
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
struct SocketPairDialer {
    port: u16,
    kind: TransportKind,
    asked: Mutex<Vec<(String, u16)>>,
}

#[cfg(unix)]
impl SocketPairDialer {
    fn new(port: u16, kind: TransportKind) -> Arc<Self> {
        Arc::new(Self {
            port,
            kind,
            asked: Mutex::new(Vec::new()),
        })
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

fn form_profile(host: &str, ssl_mode: &str, root: Option<&str>, strict: bool) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "transport",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 5432,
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

fn uri_profile(uri: &str, strict: bool) -> ConnectionProfile {
    let mut profile = form_profile("", "prefer", None, strict);
    profile.config = DbConfig::Postgres {
        use_uri: true,
        uri: Some(uri.to_string()),
        host: String::new(),
        port: 5432,
        user: String::new(),
        database: String::new(),
        ssl_mode: None,
        ssl_root_cert_path: None,
        ssl_client_cert_path: None,
        ssl_client_key_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
    };
    profile
}

fn connect(
    profile: &ConnectionProfile,
    dialer: &Arc<LoopbackDialer>,
) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
    PostgresDriver::new().connect_with_transport(profile, None, None, dialer.clone())
}

fn refusal(result: Result<Box<dyn dbflux_core::Connection>, DbError>) -> String {
    match result {
        Ok(_) => panic!("the connection was expected to be refused"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn the_driver_advertises_the_provided_stream_capability() {
    assert!(
        PostgresDriver::new()
            .metadata()
            .capabilities
            .contains(DriverCapabilities::PROVIDED_STREAM)
    );
}

#[test]
fn verify_full_through_a_provided_stream_verifies_the_real_host_and_sends_its_sni() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "verify-full", Some(root.path()), true);

    connect(&profile, &dialer).expect("verify-full against the real host name connects");

    assert_eq!(dialer.asked(), vec![(REAL_HOST.to_string(), 5432)]);
    assert_eq!(
        server.next(),
        Seen::Session {
            sni: Some(REAL_HOST.to_string()),
            tls: true
        },
        "the TLS ClientHello names the database host, not the hop"
    );
}

#[test]
fn a_certificate_that_is_not_valid_for_the_real_host_is_refused() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    // The stream leads to the server whose certificate is for db.tunnel.test.
    let profile = form_profile("other.example", "verify-full", Some(root.path()), true);

    let message = refusal(connect(&profile, &dialer));

    assert!(
        message.contains("certificate") || message.contains("other.example"),
        "{message}"
    );
}

#[test]
fn a_certificate_the_roots_do_not_vouch_for_is_refused() {
    let server = FakePostgres::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "verify-full", None, true);

    let message = refusal(connect(&profile, &dialer));

    assert!(message.to_lowercase().contains("certificate"), "{message}");
}

#[test]
fn strict_egress_refuses_an_unverified_mode_before_anything_is_dialled() {
    let server = FakePostgres::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let message = refusal(connect(
        &form_profile(REAL_HOST, "require", None, true),
        &dialer,
    ));

    assert!(message.contains("verify-full"), "{message}");
    assert!(dialer.asked().is_empty(), "no stream was requested");
}

#[test]
fn a_proxy_never_gets_the_bastion_loopback_exception() {
    let server = FakePostgres::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile("127.0.0.1", "disable", None, true);
    profile.connection_settings.as_mut().unwrap().insert(
        TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    );

    refusal(connect(&profile, &dialer));

    assert!(dialer.asked().is_empty());
}

#[test]
fn an_ssh_tunnel_to_the_bastions_own_loopback_may_run_without_tls() {
    let server = FakePostgres::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::SshTunnel);
    let mut profile = form_profile("127.0.0.1", "disable", None, true);
    profile.connection_settings.as_mut().unwrap().insert(
        TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    );

    connect(&profile, &dialer).expect("the C1' exception applies through an SSH tunnel");

    assert_eq!(
        server.next(),
        Seen::Session {
            sni: None,
            tls: false
        }
    );
}

#[test]
fn a_non_strict_plaintext_session_runs_over_the_stream() {
    let server = FakePostgres::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    connect(&form_profile(REAL_HOST, "disable", None, false), &dialer).expect("connects");

    assert_eq!(
        server.next(),
        Seen::Session {
            sni: None,
            tls: false
        }
    );
}

#[test]
fn a_uri_profile_dials_the_one_host_it_names() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let uri = format!(
        "postgres://app@{REAL_HOST}:6543/app?sslmode=verify-full&sslrootcert={}",
        root.path()
    );

    connect(&uri_profile(&uri, true), &dialer).expect("the URI form connects");

    assert_eq!(dialer.asked(), vec![(REAL_HOST.to_string(), 6543)]);
    assert_eq!(
        server.next(),
        Seen::Session {
            sni: Some(REAL_HOST.to_string()),
            tls: true
        }
    );
}

#[test]
fn a_uri_that_names_several_hosts_cannot_go_through_one_stream() {
    let server = FakePostgres::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let message = refusal(connect(
        &uri_profile(
            "postgres://app@a.example:5432,b.example:5432/app?sslmode=verify-full",
            true,
        ),
        &dialer,
    ));

    assert!(message.contains("several hosts"), "{message}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn a_profile_that_still_names_a_tunnel_is_refused() {
    let server = FakePostgres::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile(REAL_HOST, "verify-full", None, true);
    if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
        *ssh_tunnel = Some(SshTunnelConfig {
            host: "bastion".to_string(),
            port: 22,
            user: "ops".to_string(),
            auth_method: SshAuthMethod::Password,
            ssh_config_host: None,
        });
    }

    let message = refusal(connect(&profile, &dialer));

    assert!(message.contains("SSH tunnel"), "{message}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn a_cancel_travels_the_same_hop_over_a_stream_of_its_own() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "verify-full", Some(root.path()), true);
    let connection = connect(&profile, &dialer).expect("connects");
    assert!(matches!(server.next(), Seen::Session { .. }));
    let handle = connection.cancel_handle();

    std::thread::scope(|scope| {
        let running = scope
            .spawn(|| connection.execute(&dbflux_core::QueryRequest::new("SELECT pg_sleep(30)")));
        assert_eq!(
            server.next(),
            Seen::Held,
            "the statement is running on the server"
        );

        handle.cancel().expect("the cancel is sent");

        assert_eq!(
            server.next(),
            Seen::Cancel {
                process: 1,
                key: 2,
                sni: Some(REAL_HOST.to_string())
            },
            "the cancel is a verified TLS connection to the real host, over a new stream"
        );
        let outcome = running.join().expect("the statement thread");
        assert!(outcome.is_err(), "the statement ends cancelled");
    });
    assert_eq!(
        dialer.asked(),
        vec![(REAL_HOST.to_string(), 5432), (REAL_HOST.to_string(), 5432)],
        "the session and the cancel each asked the dialer"
    );
}

#[test]
fn connecting_through_a_stream_binds_no_listening_socket() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile(REAL_HOST, "verify-full", Some(root.path()), true);
    let before = own_listening_tcp_sockets();

    let connection = connect(&profile, &dialer).expect("connects");

    assert_eq!(
        own_listening_tcp_sockets(),
        before,
        "the daemon path opens no local listener"
    );
    drop(connection);
}

#[cfg(unix)]
#[test]
fn verify_full_over_a_socket_pair_verifies_the_real_host_and_cancels_over_one_too() {
    let server = FakePostgres::start(true);
    let root = RootFile::new();
    let dialer = SocketPairDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile(REAL_HOST, "verify-full", Some(root.path()), true);
    let connection = PostgresDriver::new()
        .connect_with_transport(&profile, None, None, dialer.clone())
        .expect("verify-full over a socket pair connects");

    assert_eq!(
        server.next(),
        Seen::Session {
            sni: Some(REAL_HOST.to_string()),
            tls: true
        },
        "the ClientHello names the database host over an SSH-style stream too"
    );
    let handle = connection.cancel_handle();
    std::thread::scope(|scope| {
        let running = scope
            .spawn(|| connection.execute(&dbflux_core::QueryRequest::new("SELECT pg_sleep(30)")));
        assert_eq!(server.next(), Seen::Held);
        handle.cancel().expect("the cancel is sent");
        assert!(matches!(server.next(), Seen::Cancel { sni: Some(_), .. }));
        assert!(running.join().expect("the statement thread").is_err());
    });
    assert_eq!(dialer.asked.lock().unwrap().len(), 2);
}
