//! SQL Server over a provided stream (C1', C6): TLS is verified against the
//! real host through the stream, a reconnect and the `KILL` connection travel
//! the same hop, strict egress decides before anything is dialled, and no
//! listening socket appears.
//!
//! The fake server answers the TDS pre-login and runs the TLS handshake the
//! way SQL Server does (inside pre-login packets), then closes: that is
//! enough to see the ClientHello's server name and to watch a certificate
//! being refused, and the live suite covers the login that follows.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicI32};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(target_os = "linux")]
use dbflux_core::own_listening_tcp_sockets;
use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, FormValues, ProvidedStream,
    SshAuthMethod, SshTunnelConfig, StreamDialer, TransportKind, TransportRoute,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use uuid::Uuid;

use super::StreamRoute;
#[cfg(unix)]
use super::connect as connect_over_transport;
use crate::MssqlDriver;
use crate::driver::egress::STRICT_EGRESS_TLS_SETTING;
use crate::driver::{
    MssqlConnectParams, MssqlConnection, MssqlConnectionInner, build_runtime, build_tiberius_config,
};

/// The only name the test certificate is valid for.
const REAL_HOST: &str = "db.tunnel.test";

/// A root and a leaf certificate valid for [`REAL_HOST`] only, generated once.
struct Pki {
    root: String,
    leaf_der: Vec<u8>,
    leaf_secret_der: Vec<u8>,
}

fn pki() -> &'static Pki {
    use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair};
    static PKI: std::sync::OnceLock<Pki> = std::sync::OnceLock::new();
    PKI.get_or_init(|| {
        let root_pair = KeyPair::generate().expect("root pair");
        let mut root_params = CertificateParams::new(Vec::<String>::new()).expect("params");
        root_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        root_params
            .distinguished_name
            .push(DnType::CommonName, "DBFlux MSSQL test root");
        let root = root_params.self_signed(&root_pair).expect("root");
        let issuer = Issuer::new(root_params, root_pair);
        let leaf_pair = KeyPair::generate().expect("leaf pair");
        let leaf = CertificateParams::new(vec![REAL_HOST.to_string()])
            .expect("params")
            .signed_by(&leaf_pair, &issuer)
            .expect("leaf");
        Pki {
            root: root.pem(),
            leaf_der: leaf.der().to_vec(),
            leaf_secret_der: leaf_pair.serialize_der(),
        }
    })
}

/// A root certificate file removed on drop.
struct RootFile(std::path::PathBuf);

impl RootFile {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("dbflux-mssql-transport-{}.pem", Uuid::new_v4()));
        std::fs::write(&path, &pki().root).expect("write the root certificate");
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
    /// The TLS handshake completed; the ClientHello named `sni`.
    Handshake { sni: Option<String> },
    /// The client abandoned the handshake, for example over the certificate.
    Refused { sni: Option<String> },
}

/// A SQL Server stand-in: it answers the pre-login with encryption required,
/// runs the TLS handshake (valid for [`REAL_HOST`] only) and closes.
struct FakeSqlServer {
    port: u16,
    seen: Receiver<Seen>,
}

impl FakeSqlServer {
    fn start() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (sender, seen) = mpsc::channel();
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(pki().leaf_der.clone())],
                PrivateKeyDer::try_from(pki().leaf_secret_der.clone()).expect("key"),
            )
            .expect("server certificate"),
        );
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let sender = sender.clone();
                let config = Arc::clone(&config);
                std::thread::spawn(move || {
                    if let Some(seen) = serve(stream, config) {
                        sender.send(seen).ok();
                    }
                });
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

/// Reads and writes TDS pre-login packets around the TLS records, the way the
/// handshake is carried before the login.
struct TdsFrames {
    stream: TcpStream,
    buffered: Vec<u8>,
    position: usize,
    /// The client's last handshake flight can arrive as bare TLS records once
    /// its side has switched out of pre-login wrapping.
    bare: bool,
}

impl Read for TdsFrames {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.bare {
            let count = self.buffered.len() - self.position;
            if count > 0 {
                let count = count.min(buffer.len());
                buffer[..count].copy_from_slice(&self.buffered[self.position..][..count]);
                self.position += count;
                return Ok(count);
            }
            return self.stream.read(buffer);
        }
        if self.position == self.buffered.len() {
            let mut first = [0_u8; 1];
            self.stream.read_exact(&mut first)?;
            if first[0] != 0x12 {
                self.bare = true;
                self.buffered = first.to_vec();
                self.position = 0;
                return self.read(buffer);
            }
            let mut header = [0_u8; 7];
            self.stream.read_exact(&mut header)?;
            let length = usize::from(u16::from_be_bytes([header[1], header[2]]));
            self.buffered = vec![0_u8; length.saturating_sub(8)];
            self.stream.read_exact(&mut self.buffered)?;
            self.position = 0;
        }
        let available = &self.buffered[self.position..];
        let count = available.len().min(buffer.len());
        buffer[..count].copy_from_slice(&available[..count]);
        self.position += count;
        Ok(count)
    }
}

impl Write for TdsFrames {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        let length = u16::try_from(buffer.len() + 8)
            .map_err(|_| std::io::Error::other("a record fits a packet"))?;
        let mut packet = vec![0x12, 0x01];
        packet.extend_from_slice(&length.to_be_bytes());
        packet.extend_from_slice(&[0, 0, 1, 0]);
        packet.extend_from_slice(buffer);
        self.stream.write_all(&packet)?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.stream.flush()
    }
}

fn serve(mut stream: TcpStream, config: Arc<rustls::ServerConfig>) -> Option<Seen> {
    stream.set_read_timeout(Some(Duration::from_secs(10))).ok();
    let mut header = [0_u8; 8];
    stream.read_exact(&mut header).ok()?;
    let length = usize::from(u16::from_be_bytes([header[2], header[3]]));
    let mut prelogin = vec![0_u8; length.saturating_sub(8)];
    stream.read_exact(&mut prelogin).ok()?;

    // VERSION (6 bytes) and ENCRYPTION (1 byte: ENCRYPT_ON), then the data.
    let mut payload = vec![
        0x00, 0x00, 0x0b, 0x00, 0x06, 0x01, 0x00, 0x11, 0x00, 0x01, 0xff,
    ];
    payload.extend_from_slice(&[0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01]);
    let mut response = vec![0x04, 0x01];
    response.extend_from_slice(&u16::try_from(payload.len() + 8).ok()?.to_be_bytes());
    response.extend_from_slice(&[0, 0, 1, 0]);
    response.extend_from_slice(&payload);
    stream.write_all(&response).ok()?;

    let mut connection = rustls::ServerConnection::new(config).ok()?;
    let mut frames = TdsFrames {
        stream,
        buffered: Vec::new(),
        position: 0,
        bare: false,
    };
    loop {
        while connection.wants_write() {
            connection.write_tls(&mut frames).ok()?;
        }
        if !connection.is_handshaking() {
            let sni = connection.server_name().map(str::to_string);
            return Some(Seen::Handshake { sni });
        }
        let read = connection.read_tls(&mut frames);
        let sni = connection.server_name().map(str::to_string);
        if read.is_err() || matches!(read, Ok(0)) {
            return Some(Seen::Refused { sni });
        }
        if connection.process_new_packets().is_err() {
            while connection.wants_write() {
                connection.write_tls(&mut frames).ok();
            }
            return Some(Seen::Refused { sni });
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
    asked: Mutex<Vec<(String, u16)>>,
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
            kind: TransportKind::SshTunnel,
            via: "test socket pair".to_string(),
        }
    }
}

fn form_profile(host: &str, ssl_mode: &str, root: Option<&str>, strict: bool) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "transport",
        DbConfig::SqlServer {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 1433,
            user: "sa".to_string(),
            database: None,
            instance: None,
            ssl_mode: Some(ssl_mode.to_string()),
            trust_server_certificate: ssl_mode != "required",
            ssl_root_cert_path: root.map(str::to_string),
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
    let mut profile = form_profile("", "on", None, strict);
    profile.config = DbConfig::SqlServer {
        use_uri: true,
        uri: Some(uri.to_string()),
        host: String::new(),
        port: 1433,
        user: String::new(),
        database: None,
        instance: None,
        ssl_mode: Some("on".to_string()),
        trust_server_certificate: true,
        ssl_root_cert_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
    };
    profile
}

fn connect(
    profile: &ConnectionProfile,
    dialer: &Arc<LoopbackDialer>,
) -> Result<Box<dyn dbflux_core::Connection>, DbError> {
    MssqlDriver::new().connect_with_transport(profile, None, None, dialer.clone())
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
        MssqlDriver::new()
            .metadata()
            .capabilities
            .contains(DriverCapabilities::PROVIDED_STREAM)
    );
}

#[test]
fn required_through_a_provided_stream_verifies_the_real_host_and_sends_its_sni() {
    let server = FakeSqlServer::start();
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "required", Some(root.path()), true);

    // The fake closes after the handshake, so the login that follows fails;
    // what matters is that the handshake got through the verification.
    let message = refusal(connect(&profile, &dialer));

    assert_eq!(dialer.asked(), vec![(REAL_HOST.to_string(), 1433)]);
    assert_eq!(
        server.next(),
        Seen::Handshake {
            sni: Some(REAL_HOST.to_string())
        },
        "the TLS ClientHello names the database host, not the hop"
    );
    assert!(
        !message.to_lowercase().contains("certificate"),
        "the certificate was accepted: {message}"
    );
}

#[test]
fn a_certificate_that_is_not_valid_for_the_real_host_is_refused() {
    let server = FakeSqlServer::start();
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    // The stream leads to the server whose certificate is for db.tunnel.test.
    let profile = form_profile("other.example", "required", Some(root.path()), true);

    let message = refusal(connect(&profile, &dialer));

    assert!(message.to_lowercase().contains("certificate"), "{message}");
    assert_eq!(
        server.next(),
        Seen::Refused {
            sni: Some("other.example".to_string())
        },
        "the client walked away from the handshake"
    );
}

#[test]
fn a_certificate_the_roots_do_not_vouch_for_is_refused() {
    let server = FakeSqlServer::start();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let profile = form_profile(REAL_HOST, "required", None, true);

    let message = refusal(connect(&profile, &dialer));

    assert!(message.to_lowercase().contains("certificate"), "{message}");
}

#[test]
fn strict_egress_refuses_an_unverified_mode_before_anything_is_dialled() {
    let server = FakeSqlServer::start();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    for mode in ["on", "off", "disabled"] {
        let message = refusal(connect(&form_profile(REAL_HOST, mode, None, true), &dialer));
        assert!(message.contains("ssl_mode=required"), "{message}");
        assert!(message.contains(&format!("'{mode}'")), "{message}");
    }
    let mut trusting = form_profile(REAL_HOST, "required", None, true);
    if let DbConfig::SqlServer {
        trust_server_certificate,
        ..
    } = &mut trusting.config
    {
        *trust_server_certificate = true;
    }
    let message = refusal(connect(&trusting, &dialer));
    assert!(message.contains("without verifying it"), "{message}");
    assert!(dialer.asked().is_empty(), "no stream was requested");
}

#[test]
fn strict_egress_refuses_a_url_that_does_not_verify_before_anything_is_dialled() {
    let server = FakeSqlServer::start();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    for uri in [
        format!("sqlserver://sa:pw@{REAL_HOST}:1433/master"),
        format!("sqlserver://sa:pw@{REAL_HOST}:1433/master?encrypt=required&trust=true"),
        format!("Server={REAL_HOST};Encrypt=true;TrustServerCertificate=false"),
    ] {
        let message = refusal(connect(&uri_profile(&uri, true), &dialer));
        assert!(message.contains("strict egress"), "{uri}: {message}");
    }
    assert!(dialer.asked().is_empty(), "no stream was requested");
}

#[test]
fn a_url_profile_dials_the_one_host_and_port_it_names() {
    let server = FakeSqlServer::start();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let uri = format!("sqlserver://sa:pw@{REAL_HOST}:14330/master?encrypt=required");

    refusal(connect(&uri_profile(&uri, true), &dialer));

    assert_eq!(dialer.asked(), vec![(REAL_HOST.to_string(), 14330)]);
    // A URL has no CA parameter, so the system roots decide and do not vouch
    // for the test certificate: the connection is refused after the dial.
}

#[test]
fn a_named_instance_cannot_go_through_a_stream() {
    let server = FakeSqlServer::start();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let mut with_instance = form_profile(REAL_HOST, "required", None, true);
    if let DbConfig::SqlServer { instance, .. } = &mut with_instance.config {
        *instance = Some("SQLEXPRESS".to_string());
    }
    for profile in [
        with_instance,
        uri_profile(
            &format!("sqlserver://sa:pw@{REAL_HOST}\\SQLEXPRESS/master?encrypt=required"),
            true,
        ),
    ] {
        let message = refusal(connect(&profile, &dialer));
        assert!(message.contains("SQL Browser"), "{message}");
    }
    assert!(dialer.asked().is_empty());
}

#[test]
fn an_ado_string_cannot_go_through_a_stream_when_strict_egress_is_off() {
    let server = FakeSqlServer::start();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);

    let message = refusal(connect(
        &uri_profile(
            &format!("Server={REAL_HOST};User Id=sa;Encrypt=true"),
            false,
        ),
        &dialer,
    ));

    assert!(
        message.contains("sqlserver:// or mssql:// URL"),
        "{message}"
    );
    assert!(dialer.asked().is_empty());
}

#[test]
fn a_profile_that_still_names_a_tunnel_is_refused() {
    let server = FakeSqlServer::start();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let mut profile = form_profile(REAL_HOST, "required", None, true);
    if let DbConfig::SqlServer { ssh_tunnel, .. } = &mut profile.config {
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

/// A connection that was made over `dialer`'s hop, without the login the fake
/// server cannot answer, so its `KILL` connection can be watched.
fn connection_over(dialer: &Arc<LoopbackDialer>, root: &RootFile) -> MssqlConnection {
    let configuration = build_tiberius_config(&MssqlConnectParams {
        host: REAL_HOST,
        port: 1433,
        user: "sa",
        password: "",
        database: None,
        instance: None,
        ssl_mode: "required",
        trust_server_certificate: false,
        ssl_root_cert_path: Some(root.path()),
    });
    MssqlConnection {
        inner: Arc::new(Mutex::new(MssqlConnectionInner {
            client: None,
            runtime: build_runtime().expect("runtime"),
        })),
        current_database: Mutex::new(None),
        ssh_tunnel: None,
        route: Some(StreamRoute::new(
            dialer.clone(),
            REAL_HOST.to_string(),
            1433,
        )),
        cancelled: Arc::new(AtomicBool::new(false)),
        spid: Arc::new(AtomicI32::new(57)),
        reconnect_config: Arc::new(configuration),
        poisoned: Arc::new(AtomicBool::new(false)),
        recovery: Mutex::new(()),
    }
}

#[test]
fn the_kill_connection_travels_the_same_hop_and_verifies_the_real_host() {
    use dbflux_core::Connection as _;

    let server = FakeSqlServer::start();
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::Proxy);
    let connection = connection_over(&dialer, &root);

    connection
        .cancel_handle()
        .cancel()
        .expect("the cancel is armed");

    assert_eq!(
        dialer.asked(),
        vec![(REAL_HOST.to_string(), 1433)],
        "the KILL connection asked the dialer for the real host"
    );
    assert_eq!(
        server.next(),
        Seen::Handshake {
            sni: Some(REAL_HOST.to_string())
        },
        "the KILL connection verified the certificate against the real host"
    );
}

/// Set for the child process that runs the listener check on its own.
#[cfg(target_os = "linux")]
const ISOLATED_TEST_VARIABLE: &str = "DBFLUX_ISOLATED_LISTENER_TEST";

/// The set of listening sockets is process-wide and sibling tests bind their
/// own, so the check runs in a child process that holds only this test.
#[cfg(target_os = "linux")]
#[test]
fn connecting_through_a_stream_binds_no_listening_socket() {
    if std::env::var_os(ISOLATED_TEST_VARIABLE).is_none() {
        let name =
            "driver::transport::tests::connecting_through_a_stream_binds_no_listening_socket";
        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([name, "--exact", "--nocapture"])
            .env(ISOLATED_TEST_VARIABLE, "1")
            .output()
            .expect("run the test in its own process");
        // `--exact` with an unknown name runs nothing and still succeeds.
        assert!(
            output.status.success()
                && String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"),
            "the isolated run must pass exactly this test:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    let server = FakeSqlServer::start();
    let root = RootFile::new();
    let dialer = LoopbackDialer::new(server.port, TransportKind::SshTunnel);
    let profile = form_profile(REAL_HOST, "required", Some(root.path()), true);
    let before = own_listening_tcp_sockets();

    refusal(connect(&profile, &dialer));
    {
        use dbflux_core::Connection as _;
        connection_over(&dialer, &root)
            .cancel_handle()
            .cancel()
            .expect("the cancel is armed");
    }

    assert_eq!(
        own_listening_tcp_sockets(),
        before,
        "the daemon path opens no local listener"
    );
}

#[cfg(unix)]
#[test]
fn required_over_a_socket_pair_verifies_the_real_host() {
    let server = FakeSqlServer::start();
    let root = RootFile::new();
    let dialer = Arc::new(SocketPairDialer {
        port: server.port,
        asked: Mutex::new(Vec::new()),
    });
    let profile = form_profile(REAL_HOST, "required", Some(root.path()), true);

    let result = connect_over_transport(&profile, None, dialer.clone());

    assert!(result.is_err(), "the fake closes after the handshake");
    assert_eq!(
        server.next(),
        Seen::Handshake {
            sni: Some(REAL_HOST.to_string())
        },
        "the ClientHello names the database host over an SSH-style stream too"
    );
    assert_eq!(dialer.asked.lock().unwrap().len(), 1);
}
