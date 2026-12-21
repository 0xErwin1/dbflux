//! HTTPS proxies: verified TLS to the proxy, CONNECT inside it, and the
//! database's own TLS inside the tunnel.

use std::collections::HashSet;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use dbflux_core::{ProvidedStream, ProxyAuth, ProxyKind, StreamDialer};
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection};

use super::super::{PlatformRoots, ProxyDialer};
use super::{basic, error_text, profile, secret};

/// A test CA and what it signs.
struct Authority {
    certificate_pem: String,
    certificate: CertificateDer<'static>,
    issuer: Issuer<'static, KeyPair>,
}

fn authority(name: &str) -> Authority {
    let mut params = CertificateParams::new(Vec::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    params.distinguished_name.push(DnType::CommonName, name);
    let key = KeyPair::generate().unwrap();
    let certificate = params.self_signed(&key).unwrap();
    Authority {
        certificate_pem: certificate.pem(),
        certificate: certificate.der().clone(),
        issuer: Issuer::new(params, key),
    }
}

struct Identity {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

fn identity(authority: &Authority, host: &str) -> Identity {
    let params = CertificateParams::new(vec![host.to_string()]).unwrap();
    let key = KeyPair::generate().unwrap();
    let certificate = params.signed_by(&key, &authority.issuer).unwrap();
    Identity {
        chain: vec![certificate.der().clone()],
        key: PrivateKeyDer::try_from(key.serialize_der()).unwrap(),
    }
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn server_config(identity: Identity) -> Arc<ServerConfig> {
    Arc::new(
        ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(identity.chain, identity.key)
            .unwrap(),
    )
}

/// What the "driver" runs inside the tunnel: its own verified TLS.
fn database_client_config(trusted: &Authority) -> Arc<ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.add(trusted.certificate.clone()).unwrap();
    Arc::new(
        ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

/// A socket wrapper that keeps every byte that crossed it, to prove what the
/// network carries.
struct Recorder {
    inner: TcpStream,
    seen: Arc<Mutex<Vec<u8>>>,
}

impl Read for Recorder {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.inner.read(buffer)?;
        self.seen
            .lock()
            .unwrap()
            .extend_from_slice(&buffer[..count]);
        Ok(count)
    }
}

impl Write for Recorder {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        let count = self.inner.write(buffer)?;
        self.seen
            .lock()
            .unwrap()
            .extend_from_slice(&buffer[..count]);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// What the fake HTTPS proxy saw.
#[derive(Default)]
struct ProxyObservation {
    sni: Option<String>,
    request_head: String,
    wire: Vec<u8>,
    relayed_from_client: Vec<u8>,
}

/// What the fake database saw.
#[derive(Default)]
struct TargetObservation {
    sni: Option<String>,
    received: Vec<u8>,
}

/// A fake database: a TLS server that echoes `pong` to whatever it gets.
struct FakeTarget {
    port: u16,
    handle: JoinHandle<TargetObservation>,
}

impl FakeTarget {
    fn spawn(config: Arc<ServerConfig>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            let mut stream =
                rustls::StreamOwned::new(ServerConnection::new(config).unwrap(), socket);
            let mut observation = TargetObservation::default();
            let mut buffer = [0_u8; 64];
            let Ok(count) = stream.read(&mut buffer) else {
                observation.sni = stream.conn.server_name().map(str::to_string);
                return observation;
            };
            observation.sni = stream.conn.server_name().map(str::to_string);
            observation.received = buffer[..count].to_vec();
            stream.write_all(b"pong").unwrap();
            stream.flush().unwrap();
            stream.conn.send_close_notify();
            stream.flush().ok();
            observation
        });
        Self { port, handle }
    }

    fn finish(self) -> TargetObservation {
        self.handle.join().unwrap()
    }
}

/// A fake HTTPS proxy: TLS with `identity`, one CONNECT answered 200, then the
/// bytes are relayed to `target_port` whatever the CONNECT named.
struct FakeHttpsProxy {
    port: u16,
    handle: JoinHandle<ProxyObservation>,
}

impl FakeHttpsProxy {
    fn spawn(identity: Identity, target_port: u16, connections: usize) -> Self {
        let config = server_config(identity);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = thread::spawn(move || {
            let mut workers = Vec::new();
            for _ in 0..connections {
                let (socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let config = Arc::clone(&config);
                workers.push(thread::spawn(move || serve(socket, &config, target_port)));
            }
            // The first connection is the session; later ones are cancels.
            let mut observations: Vec<ProxyObservation> = workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect();
            observations.remove(0)
        });
        Self { port, handle }
    }

    fn finish(self) -> ProxyObservation {
        self.handle.join().unwrap()
    }
}

fn serve(socket: TcpStream, config: &Arc<ServerConfig>, target_port: u16) -> ProxyObservation {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorder = Recorder {
        inner: socket,
        seen: Arc::clone(&seen),
    };
    let mut stream =
        rustls::StreamOwned::new(ServerConnection::new(Arc::clone(config)).unwrap(), recorder);
    let mut observation = ProxyObservation::default();

    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read_exact(&mut byte).is_err() {
            observation.wire = seen.lock().unwrap().clone();
            return observation;
        }
        head.push(byte[0]);
    }
    observation.sni = stream.conn.server_name().map(str::to_string);
    observation.request_head = String::from_utf8(head).unwrap();
    stream
        .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
        .unwrap();
    stream.flush().unwrap();

    let target = TcpStream::connect(("127.0.0.1", target_port)).unwrap();
    let mut target_reader = target.try_clone().unwrap();
    let mut target_writer = target;
    // The relay: client bytes (the inner TLS) to the target and back.
    let mut buffer = [0_u8; 4096];
    stream
        .sock
        .inner
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    target_reader
        .set_read_timeout(Some(Duration::from_millis(50)))
        .unwrap();
    let mut idle = 0;
    while idle < 100 {
        let mut moved = false;
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => {
                observation
                    .relayed_from_client
                    .extend_from_slice(&buffer[..count]);
                target_writer.write_all(&buffer[..count]).unwrap();
                moved = true;
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) => {}
            Err(_) => break,
        }
        match target_reader.read(&mut buffer) {
            Ok(0) => {
                stream.conn.send_close_notify();
                stream.flush().ok();
                break;
            }
            Ok(count) => {
                stream.write_all(&buffer[..count]).unwrap();
                stream.flush().unwrap();
                moved = true;
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) => {}
            Err(_) => break,
        }
        idle = if moved { 0 } else { idle + 1 };
    }
    observation.wire = seen.lock().unwrap().clone();
    observation
}

/// The driver's side: TLS to `server_name` over the provided stream, one
/// request, one answer.
fn run_database_session(
    stream: ProvidedStream,
    config: Arc<ClientConfig>,
    server_name: &str,
) -> io::Result<Vec<u8>> {
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    let connection = ClientConnection::new(
        config,
        ServerName::try_from(server_name.to_string()).unwrap(),
    )
    .map_err(io::Error::other)?;
    let mut tls = rustls::StreamOwned::new(connection, stream);
    tls.write_all(b"ping")?;
    tls.flush()?;
    let mut answer = Vec::new();
    let mut buffer = [0_u8; 16];
    loop {
        match tls.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => answer.extend_from_slice(&buffer[..count]),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error),
        }
        if answer.len() >= 4 {
            break;
        }
    }
    Ok(answer)
}

fn https_profile(port: u16, auth: ProxyAuth) -> dbflux_core::ProxyProfile {
    let mut proxy = profile(ProxyKind::Https, port, auth);
    proxy.host = "localhost".to_string();
    proxy
}

struct Rig {
    proxy_authority: Authority,
    target_authority: Authority,
}

fn rig() -> Rig {
    Rig {
        proxy_authority: authority("proxy test CA"),
        target_authority: authority("database test CA"),
    }
}

// --- the tunnel -------------------------------------------------------------

#[test]
fn an_https_proxy_is_verified_and_the_database_tls_runs_inside_the_tunnel() {
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 1);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
        .unwrap();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    assert!(
        matches!(stream, ProvidedStream::Unix(_)),
        "the driver gets one end of a socket pair, not a TCP socket: {stream:?}"
    );
    let answer = run_database_session(
        stream,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();

    assert_eq!(answer, b"pong");
    let proxy_saw = proxy.finish();
    assert_eq!(
        proxy_saw.sni.as_deref(),
        Some("localhost"),
        "the proxy is dialled by its own host name"
    );
    assert!(
        proxy_saw
            .request_head
            .starts_with("CONNECT db.internal:5432 HTTP/1.1\r\n"),
        "{}",
        proxy_saw.request_head
    );
    let target_saw = target.finish();
    assert_eq!(
        target_saw.sni.as_deref(),
        Some("db.internal"),
        "the database sees its own ClientHello with its own name"
    );
    assert_eq!(target_saw.received, b"ping");
    assert_eq!(
        proxy_saw.relayed_from_client.first(),
        Some(&0x16),
        "what the proxy relays is the database's TLS handshake, not plaintext"
    );
    assert!(
        !proxy_saw
            .relayed_from_client
            .windows(4)
            .any(|window| window == b"ping"),
        "the database traffic stays encrypted for the proxy"
    );
}

#[test]
fn the_login_travels_inside_the_proxy_tls_and_never_on_the_wire() {
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 1);
    let dialer = ProxyDialer::from_profile(
        &https_profile(proxy.port, basic("user")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap()
    .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
    .unwrap();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    run_database_session(
        stream,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();

    let encoded = crate::base64_encode(b"user:hunter2-secret");
    let proxy_saw = proxy.finish();
    assert!(
        proxy_saw
            .request_head
            .contains(&format!("Proxy-Authorization: Basic {encoded}\r\n")),
        "the proxy gets the login once the TLS is up: {}",
        proxy_saw.request_head
    );
    let wire = String::from_utf8_lossy(&proxy_saw.wire);
    assert!(
        !wire.contains(&encoded)
            && !wire.contains("hunter2-secret")
            && !wire.contains("Proxy-Authorization"),
        "the login is not on the wire in clear"
    );
    target.finish();
}

#[test]
fn a_proxy_certificate_from_another_authority_is_refused_before_anything_is_sent() {
    let rig = rig();
    let stranger = authority("not the proxy CA");
    let proxy = FakeHttpsProxy::spawn(identity(&stranger, "localhost"), 9, 1);
    let dialer = ProxyDialer::from_profile(
        &https_profile(proxy.port, basic("user")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap()
    .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
    .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("certificate"), "{message}");
    assert!(
        message.contains("localhost"),
        "the proxy is named: {message}"
    );
    assert!(!message.contains("hunter2-secret"), "{message}");
    let proxy_saw = proxy.finish();
    assert!(
        proxy_saw.request_head.is_empty(),
        "no CONNECT, and so no login, reaches an unverified proxy"
    );
}

#[test]
fn a_certificate_for_another_host_name_is_refused() {
    let rig = rig();
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "other.example"), 9, 1);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
        .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("certificate"), "{message}");
    assert!(proxy.finish().request_head.is_empty());
}

#[test]
fn a_certificate_the_public_roots_do_not_vouch_for_is_refused_without_a_custom_ca() {
    let rig = rig();
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), 9, 1);
    let dialer =
        ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None).unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("certificate"), "{message}");
    assert!(proxy.finish().request_head.is_empty());
}

#[test]
fn an_https_proxy_is_verified_against_the_platform_roots_too() {
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 1);
    let platform = PlatformRoots::from_certificates(vec![rig.proxy_authority.certificate.clone()]);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_platform_roots(&platform)
        .unwrap();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    let answer = run_database_session(
        stream,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();

    assert_eq!(answer, b"pong");
    proxy.finish();
    target.finish();
}

#[test]
fn platform_roots_do_not_vouch_for_a_certificate_they_did_not_issue() {
    let rig = rig();
    let stranger = authority("not the proxy CA");
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), 9, 1);
    let platform = PlatformRoots::from_certificates(vec![stranger.certificate.clone()]);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_platform_roots(&platform)
        .unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("certificate"), "{message}");
    assert!(proxy.finish().request_head.is_empty());
}

#[test]
fn a_dialer_without_platform_roots_does_not_trust_the_platform_store() {
    // The daemon's dialer: the private authority is in no list it consults.
    let rig = rig();
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), 9, 1);
    let dialer =
        ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None).unwrap();

    assert!(dialer.dial("db.internal", 5432).is_err());
    assert!(proxy.finish().request_head.is_empty());
}

#[test]
fn a_bad_custom_ca_is_refused_when_it_is_given() {
    let error = ProxyDialer::from_profile(&https_profile(8443, ProxyAuth::None), None)
        .unwrap()
        .with_extra_root_certificates_pem(b"this is not a certificate")
        .unwrap_err();

    assert!(error_text(error).contains("certificate"));
}

#[test]
fn a_proxy_that_answers_the_tls_handshake_with_plain_http_is_refused() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let handle = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut buffer = [0_u8; 512];
        let _read = socket.read(&mut buffer);
        socket
            .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
            .ok();
    });
    let dialer = ProxyDialer::from_profile(&https_profile(port, ProxyAuth::None), None).unwrap();

    let message = error_text(dialer.dial("db.internal", 5432).unwrap_err());

    assert!(message.contains("localhost"), "{message}");
    handle.join().unwrap();
}

#[test]
fn a_cancel_dials_through_the_same_https_proxy_as_its_own_stream() {
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 2);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
        .unwrap();

    // The session's stream stays open while the cancel dials its own.
    let session = dialer.dial("db.internal", 5432).unwrap();
    let cancel = dialer.dial("db.internal", 5432).unwrap();
    drop(cancel);
    run_database_session(
        session,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();

    proxy.finish();
    target.finish();
}

// --- no listener ---------------------------------------------------------------

/// The ports this process listens on, from the kernel's socket tables and
/// this process's own descriptors.
fn listening_inodes() -> HashSet<u64> {
    let mut owned = HashSet::new();
    for entry in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
        if let Ok(target) = std::fs::read_link(entry.path())
            && let Some(inode) = target
                .to_string_lossy()
                .strip_prefix("socket:[")
                .and_then(|rest| rest.strip_suffix(']'))
                .and_then(|inode| inode.parse::<u64>().ok())
        {
            owned.insert(inode);
        }
    }
    let mut listening = HashSet::new();
    for table in ["/proc/net/tcp", "/proc/net/tcp6", "/proc/net/unix"] {
        let Ok(text) = std::fs::read_to_string(table) else {
            continue;
        };
        for line in text.lines().skip(1) {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let (state, inode) = if table.ends_with("unix") {
                // Num RefCount Protocol Flags Type St Inode Path
                (fields.get(5).copied(), fields.get(6).copied())
            } else {
                (fields.get(3).copied(), fields.get(9).copied())
            };
            let listens = if table.ends_with("unix") {
                // A listening unix socket carries the accept flag 0x10000.
                fields
                    .get(3)
                    .is_some_and(|flags| flags.trim_start_matches('0').starts_with("10000"))
                    && state.is_some()
            } else {
                state == Some("0A")
            };
            if let (true, Some(Ok(inode))) = (listens, inode.map(str::parse::<u64>))
                && owned.contains(&inode)
            {
                listening.insert(inode);
            }
        }
    }
    listening
}

#[test]
fn dialling_an_https_proxy_opens_no_listening_socket() {
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 1);
    let dialer = ProxyDialer::from_profile(&https_profile(proxy.port, ProxyAuth::None), None)
        .unwrap()
        .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
        .unwrap();
    let before = listening_inodes();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    let during = listening_inodes();
    run_database_session(
        stream,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();

    assert_eq!(
        before, during,
        "the dial opened a listening socket: before {before:?}, during {during:?}"
    );
    proxy.finish();
    target.finish();
}

// --- logs ------------------------------------------------------------------

#[test]
fn an_https_proxy_login_reaches_no_log_record() {
    super::capture::install();
    log::info!("capture-sentinel-https");
    let rig = rig();
    let target = FakeTarget::spawn(server_config(identity(
        &rig.target_authority,
        "db.internal",
    )));
    let proxy = FakeHttpsProxy::spawn(identity(&rig.proxy_authority, "localhost"), target.port, 1);
    let dialer = ProxyDialer::from_profile(
        &https_profile(proxy.port, basic("user-https")),
        Some(&secret("hunter2-https-secret")),
    )
    .unwrap()
    .with_extra_root_certificates_pem(rig.proxy_authority.certificate_pem.as_bytes())
    .unwrap();

    let stream = dialer.dial("db.internal", 5432).unwrap();
    run_database_session(
        stream,
        database_client_config(&rig.target_authority),
        "db.internal",
    )
    .unwrap();
    proxy.finish();
    target.finish();

    let encoded = crate::base64_encode(b"user-https:hunter2-https-secret");
    let records = super::capture::records();
    assert!(
        records
            .iter()
            .any(|record| record.contains("capture-sentinel-https")),
        "the capturing logger is installed"
    );
    for record in &records {
        assert!(!record.contains("hunter2-https-secret"), "{record}");
        assert!(!record.contains(&encoded), "{record}");
    }
    let route = dialer.route();
    assert_eq!(
        route.via,
        format!("HTTPS CONNECT proxy localhost:{}", proxy_port(&dialer))
    );
    assert!(!route.via.contains("hunter2") && !route.via.contains("user-https"));
}

fn proxy_port(dialer: &ProxyDialer) -> u16 {
    dialer.port
}

// --- daemon-mode refusals ---------------------------------------------------

#[test]
fn a_login_over_plain_http_is_refused_with_the_reason() {
    let error = ProxyDialer::from_profile(
        &profile(ProxyKind::Http, 3128, basic("alice-login")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap_err();

    let message = error_text(error);
    assert!(message.contains("'corp'"), "{message}");
    assert!(message.contains("clear"), "{message}");
    assert!(message.contains("HTTPS"), "{message}");
    assert!(
        !message.contains("alice-login") && !message.contains("hunter2"),
        "{message}"
    );
}

#[test]
fn a_login_over_socks5_is_refused_with_the_reason() {
    let error = ProxyDialer::from_profile(
        &profile(ProxyKind::Socks5, 1080, basic("alice-login")),
        Some(&secret("hunter2-secret")),
    )
    .unwrap_err();

    let message = error_text(error);
    assert!(message.contains("'corp'"), "{message}");
    assert!(message.contains("SOCKS5"), "{message}");
    assert!(message.contains("clear"), "{message}");
    assert!(
        !message.contains("alice-login") && !message.contains("hunter2"),
        "{message}"
    );
}

#[test]
fn a_refused_login_never_opens_a_connection_to_the_proxy() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();

    let outcome = ProxyDialer::from_profile(
        &profile(ProxyKind::Http, port, basic("user")),
        Some(&secret("pw")),
    );

    assert!(outcome.is_err());
    thread::sleep(Duration::from_millis(100));
    assert!(listener.accept().is_err(), "nothing connected to the proxy");
    let _unused = listener.as_raw_fd();
}
