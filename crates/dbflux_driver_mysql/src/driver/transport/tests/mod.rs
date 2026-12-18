//! MySQL and MariaDB over a provided stream (C1', C6): the certificate is
//! verified against the real host through the stream, a `KILL QUERY` travels
//! the same hop, strict egress decides before anything is dialled, and no
//! listening socket appears.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod identity;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DbKind, DriverCapabilities, FormValues,
    ProvidedStream, SshAuthMethod, SshTunnelConfig, StreamDialer, TransportKind, TransportRoute,
    own_listening_tcp_sockets,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};

use super::super::egress_tls::{STRICT_EGRESS_TLS_SETTING, TUNNEL_LOOPBACK_EXCEPTION_SETTING};
use crate::MysqlDriver;
use identity::{TUNNEL_TEST_CERT_PEM, TUNNEL_TEST_KEY_PEM, TUNNEL_TEST_LEAF_PEM};

/// The only name the test certificate is valid for.
const REAL_HOST: &str = "db.tunnel.test";

/// A root certificate file removed on drop.
struct RootFile(std::path::PathBuf);

impl RootFile {
    fn new() -> Self {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "dbflux-mysql-transport-{}-{unique}.pem",
            std::process::id()
        ));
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
    /// A session finished its handshake.
    Session { sni: Option<String>, tls: bool },
    /// A `KILL QUERY` arrived, on a session with this SNI.
    Kill {
        statement: String,
        sni: Option<String>,
    },
    /// A `SLEEP` statement arrived and is held until a kill does.
    Held,
}

type KillSignal = Arc<(Mutex<bool>, Condvar)>;

/// A MySQL server that answers every connection: the handshake (with TLS
/// valid for [`REAL_HOST`] only, or in clear), the queries a driver runs
/// while connecting, `KILL`, and a statement held until a `KILL` arrives.
struct FakeMysql {
    port: u16,
    seen: Receiver<Seen>,
}

impl FakeMysql {
    fn start(tls: bool) -> Self {
        // The application installs the process-wide provider at startup; the
        // client under test reads it, as it does in the daemon.
        static PROVIDER: std::sync::Once = std::sync::Once::new();
        PROVIDER.call_once(|| {
            if rustls::crypto::aws_lc_rs::default_provider()
                .install_default()
                .is_err()
            {
                eprintln!("a default crypto provider was already installed");
            }
        });
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (sender, seen) = mpsc::channel();
        let killed: KillSignal = Arc::default();
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![
                    CertificateDer::from_pem_slice(TUNNEL_TEST_LEAF_PEM.as_bytes()).expect("cert"),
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
                let killed = Arc::clone(&killed);
                std::thread::spawn(move || serve(stream, tls, config, &sender, &killed));
            }
        });
        Self { port, seen }
    }

    fn next(&self) -> Seen {
        self.seen
            .recv_timeout(Duration::from_secs(10))
            .expect("the server saw nothing in time")
    }
}

fn read_packet<S: Read>(stream: &mut S) -> Option<(u8, Vec<u8>)> {
    let mut header = [0_u8; 4];
    stream.read_exact(&mut header).ok()?;
    let length = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
    let mut payload = vec![0_u8; length];
    stream.read_exact(&mut payload).ok()?;
    Some((header[3], payload))
}

fn write_packet<S: Write>(stream: &mut S, sequence: u8, payload: &[u8]) -> bool {
    let length = (payload.len() as u32).to_le_bytes();
    let mut packet = vec![length[0], length[1], length[2], sequence];
    packet.extend_from_slice(payload);
    stream.write_all(&packet).is_ok() && stream.flush().is_ok()
}

fn handshake(tls: bool) -> Vec<u8> {
    // Long password, long flag, connect with db, protocol 41, transactions,
    // secure connection, and TLS when offered.
    let lower: u16 =
        0x0001 | 0x0004 | 0x0008 | 0x0200 | 0x2000 | 0x8000 | if tls { 0x0800 } else { 0 };
    // Plugin auth, connect attrs, lenenc client data.
    let upper: u16 = 0x0008 | 0x0010 | 0x0020;
    let mut payload = vec![10];
    payload.extend_from_slice(b"8.0.36-fake\0");
    payload.extend_from_slice(&7_u32.to_le_bytes());
    payload.extend_from_slice(b"abcdefgh");
    payload.push(0);
    payload.extend_from_slice(&lower.to_le_bytes());
    payload.push(0x2d);
    payload.extend_from_slice(&2_u16.to_le_bytes());
    payload.extend_from_slice(&upper.to_le_bytes());
    payload.push(21);
    payload.extend_from_slice(&[0; 10]);
    payload.extend_from_slice(b"ijklmnopqrst\0");
    payload.extend_from_slice(b"mysql_native_password\0");
    payload
}

const OK: &[u8] = &[0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00];

fn error_packet(code: u16, message: &str) -> Vec<u8> {
    let mut payload = vec![0xff];
    payload.extend_from_slice(&code.to_le_bytes());
    payload.extend_from_slice(b"#70100");
    payload.extend_from_slice(message.as_bytes());
    payload
}

/// A one-column, one-row text result.
fn write_result<S: Write>(stream: &mut S, value: &str) -> bool {
    let mut definition = Vec::new();
    for text in ["def", "", "", "", "c", "c"] {
        definition.push(text.len() as u8);
        definition.extend_from_slice(text.as_bytes());
    }
    definition.push(0x0c);
    definition.extend_from_slice(&[0x2d, 0x00]);
    definition.extend_from_slice(&64_u32.to_le_bytes());
    definition.push(0xfd);
    definition.extend_from_slice(&[0, 0, 0, 0, 0]);
    let mut row = vec![value.len() as u8];
    row.extend_from_slice(value.as_bytes());
    let end: &[u8] = &[0xfe, 0, 0, 0x02, 0];
    write_packet(stream, 1, &[1])
        && write_packet(stream, 2, &definition)
        && write_packet(stream, 3, end)
        && write_packet(stream, 4, &row)
        && write_packet(stream, 5, end)
}

fn serve(
    mut stream: TcpStream,
    tls: bool,
    config: Arc<rustls::ServerConfig>,
    sender: &mpsc::Sender<Seen>,
    killed: &KillSignal,
) {
    stream.set_read_timeout(Some(Duration::from_secs(15))).ok();
    if !write_packet(&mut stream, 0, &handshake(tls)) {
        return;
    }
    let Some((_, first)) = read_packet(&mut stream) else {
        return;
    };
    // A 32-byte reply is the SSL request: the real response follows in TLS.
    if tls && first.len() == 32 {
        let Ok(connection) = rustls::ServerConnection::new(config) else {
            return;
        };
        let mut session = rustls::StreamOwned::new(connection, stream);
        if read_packet(&mut session).is_none() {
            return;
        }
        let sni = session.conn.server_name().map(str::to_string);
        if !write_packet(&mut session, 3, OK) {
            return;
        }
        sender
            .send(Seen::Session {
                sni: sni.clone(),
                tls: true,
            })
            .ok();
        commands(&mut session, sni, sender, killed);
        return;
    }
    if !write_packet(&mut stream, 2, OK) {
        return;
    }
    sender
        .send(Seen::Session {
            sni: None,
            tls: false,
        })
        .ok();
    commands(&mut stream, None, sender, killed);
}

fn commands<S: Read + Write>(
    stream: &mut S,
    sni: Option<String>,
    sender: &mpsc::Sender<Seen>,
    killed: &KillSignal,
) {
    while let Some((_, payload)) = read_packet(stream) {
        let Some((&command, rest)) = payload.split_first() else {
            return;
        };
        let text = String::from_utf8_lossy(rest).into_owned();
        let kept_going = match command {
            0x01 => return,
            0x03 if text.contains("max_allowed_packet") => write_result(stream, "16777216"),
            0x03 if text.contains("CONNECTION_ID") => write_result(stream, "7"),
            0x03 if text.starts_with("KILL") => {
                sender
                    .send(Seen::Kill {
                        statement: text.clone(),
                        sni: sni.clone(),
                    })
                    .ok();
                let (flag, signal) = &**killed;
                *flag.lock().unwrap() = true;
                signal.notify_all();
                write_packet(stream, 1, OK)
            }
            // The driver prepares a statement before it runs it: a statement
            // with no columns and no parameters is answered with its id.
            0x16 => write_packet(stream, 1, &[0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
            // Closing a statement has no answer.
            0x19 => true,
            0x17 | 0x03 if text.contains("SLEEP") || command == 0x17 => {
                sender.send(Seen::Held).ok();
                let (flag, signal) = &**killed;
                let held = flag.lock().unwrap();
                let (_held, _timeout) = signal
                    .wait_timeout_while(held, Duration::from_secs(10), |killed| !*killed)
                    .unwrap();
                write_packet(
                    stream,
                    1,
                    &error_packet(1317, "Query execution was interrupted"),
                )
            }
            _ => write_packet(stream, 1, OK),
        };
        if !kept_going {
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
        DbConfig::MySQL {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 3306,
            user: "app".to_string(),
            database: Some("app".to_string()),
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

fn connect(
    profile: &ConnectionProfile,
    dialer: &Arc<LoopbackDialer>,
) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
    MysqlDriver::new(DbKind::MySQL).connect_with_transport(profile, None, None, dialer.clone())
}

fn refusal(result: Result<Box<dyn dbflux_core::Connection>, DbError>) -> String {
    match result {
        Ok(_) => panic!("the connection was expected to be refused"),
        Err(error) => error.to_string(),
    }
}

fn expect_sessions(server: &FakeMysql, count: usize) {
    for _ in 0..count {
        assert!(matches!(server.next(), Seen::Session { .. }));
    }
}

#[test]
fn both_drivers_advertise_the_provided_stream_capability() {
    for kind in [DbKind::MySQL, DbKind::MariaDB] {
        assert!(
            MysqlDriver::new(kind)
                .metadata()
                .capabilities
                .contains(DriverCapabilities::PROVIDED_STREAM),
            "{kind:?}"
        );
    }
}

#[test]
fn verify_identity_through_a_provided_stream_verifies_the_real_host_and_sends_its_sni() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", Some(root.path()), true);

    connect(&profile, &dialer).expect("VERIFY_IDENTITY against the real host name connects");

    assert_eq!(
        dialer.asked(),
        vec![(REAL_HOST.to_string(), 3306), (REAL_HOST.to_string(), 3306)],
        "the catalog and the query session each dial the real target"
    );
    for _ in 0..2 {
        assert_eq!(
            server.next(),
            Seen::Session {
                sni: Some(REAL_HOST.to_string()),
                tls: true
            },
            "the TLS ClientHello names the database host, not the hop"
        );
    }
}

#[test]
fn a_certificate_that_is_not_valid_for_the_real_host_is_refused() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile("other.example", "VERIFY_IDENTITY", Some(root.path()), true);

    let message = refusal(connect(&profile, &dialer));

    assert!(
        message.to_lowercase().contains("certificate")
            || message.contains("other.example")
            || message.contains("NotValidForName"),
        "{message}"
    );
    assert_eq!(dialer.asked().len(), 1, "no second session after a refusal");
}

#[test]
fn a_certificate_the_roots_do_not_vouch_for_is_refused() {
    let server = FakeMysql::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", None, true);

    let message = refusal(connect(&profile, &dialer));

    assert!(
        message.to_lowercase().contains("certificate") || message.contains("UnknownIssuer"),
        "{message}"
    );
}

#[test]
fn strict_egress_refuses_an_unverified_mode_before_anything_is_dialled() {
    let server = FakeMysql::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let message = refusal(connect(
        &form_profile(REAL_HOST, "REQUIRED", None, true),
        &dialer,
    ));

    assert!(message.contains("VERIFY_IDENTITY"), "{message}");
    assert!(dialer.asked().is_empty(), "no stream was requested");
}

#[test]
fn a_proxy_never_gets_the_bastion_loopback_exception() {
    let server = FakeMysql::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile("127.0.0.1", "DISABLED", None, true);
    profile.connection_settings.as_mut().unwrap().insert(
        TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    );

    refusal(connect(&profile, &dialer));

    assert!(dialer.asked().is_empty());
}

#[test]
fn an_ssh_tunnel_to_the_bastions_own_loopback_may_run_without_tls() {
    let server = FakeMysql::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::SshTunnel);
    let mut profile = form_profile("127.0.0.1", "DISABLED", None, true);
    profile.connection_settings.as_mut().unwrap().insert(
        TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    );

    connect(&profile, &dialer).expect("the C1' exception applies through an SSH tunnel");

    expect_sessions(&server, 2);
}

#[test]
fn a_non_strict_plaintext_session_runs_over_the_stream() {
    let server = FakeMysql::start(false);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    connect(&form_profile(REAL_HOST, "DISABLED", None, false), &dialer).expect("connects");

    assert_eq!(
        server.next(),
        Seen::Session {
            sni: None,
            tls: false
        }
    );
}

#[test]
fn a_uri_profile_cannot_go_through_a_provided_stream() {
    let server = FakeMysql::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile("", "PREFERRED", None, false);
    profile.config = DbConfig::MySQL {
        use_uri: true,
        uri: Some("mysql://app@db.tunnel.test:3306/app".to_string()),
        host: String::new(),
        port: 3306,
        user: String::new(),
        database: None,
        ssl_mode: None,
        ssl_root_cert_path: None,
        ssl_client_cert_path: None,
        ssl_client_key_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
    };

    let message = refusal(connect(&profile, &dialer));

    assert!(message.contains("URI"), "{message}");
    assert!(dialer.asked().is_empty());
}

#[test]
fn a_profile_that_still_names_a_tunnel_is_refused() {
    let server = FakeMysql::start(true);
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", None, true);
    if let DbConfig::MySQL { ssh_tunnel, .. } = &mut profile.config {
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
fn a_kill_query_travels_the_same_hop_over_a_session_of_its_own() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", Some(root.path()), true);
    let connection = connect(&profile, &dialer).expect("connects");
    expect_sessions(&server, 2);
    let handle = connection.cancel_handle();

    std::thread::scope(|scope| {
        let running =
            scope.spawn(|| connection.execute(&dbflux_core::QueryRequest::new("SELECT SLEEP(30)")));
        assert_eq!(
            server.next(),
            Seen::Held,
            "the statement is running on the server"
        );

        handle.cancel().expect("the kill is sent");

        assert!(
            matches!(server.next(), Seen::Session { .. }),
            "a session of its own"
        );
        assert_eq!(
            server.next(),
            Seen::Kill {
                statement: "KILL QUERY 7".to_string(),
                sni: Some(REAL_HOST.to_string())
            },
            "the kill is a verified TLS session with the real host"
        );
        let outcome = running.join().expect("the statement thread");
        assert!(outcome.is_err(), "the statement ends interrupted");
    });
    assert_eq!(
        dialer.asked().len(),
        3,
        "catalog, query and kill sessions each asked the dialer"
    );
}

#[test]
fn connecting_through_a_stream_binds_no_listening_socket() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", Some(root.path()), true);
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
fn verify_identity_over_a_socket_pair_is_secured_and_verified_against_the_real_host() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = SocketPairDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile(REAL_HOST, "VERIFY_IDENTITY", Some(root.path()), true);

    let connection = MysqlDriver::new(DbKind::MySQL)
        .connect_with_transport(&profile, None, None, dialer.clone())
        .expect("VERIFY_IDENTITY over a socket pair connects");

    // A local server socket is trusted and left in clear; a socket pair is a
    // hop, so TLS must have been applied.
    for _ in 0..2 {
        assert_eq!(
            server.next(),
            Seen::Session {
                sni: Some(REAL_HOST.to_string()),
                tls: true
            }
        );
    }
    drop(connection);
}

#[cfg(unix)]
#[test]
fn a_certificate_for_another_host_is_refused_over_a_socket_pair_too() {
    let server = FakeMysql::start(true);
    let root = RootFile::new();
    let dialer = SocketPairDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile("other.example", "VERIFY_IDENTITY", Some(root.path()), true);

    let result =
        MysqlDriver::new(DbKind::MySQL).connect_with_transport(&profile, None, None, dialer);

    assert!(
        result.is_err(),
        "a socket pair is never trusted without verification"
    );
}
