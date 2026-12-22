//! The test CA, the fake HTTPS proxy and the fake database shared by the HTTPS
//! unit tests and the no-listener integration test.

use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use dbflux_core::ProvidedStream;
use rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection};

/// A test CA and what it signs.
pub(super) struct Authority {
    pub(super) certificate_pem: String,
    pub(super) certificate: CertificateDer<'static>,
    pub(super) issuer: Issuer<'static, KeyPair>,
}

pub(super) fn authority(name: &str) -> Authority {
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

pub(super) struct Identity {
    pub(super) chain: Vec<CertificateDer<'static>>,
    pub(super) key: PrivateKeyDer<'static>,
}

pub(super) fn identity(authority: &Authority, host: &str) -> Identity {
    let params = CertificateParams::new(vec![host.to_string()]).unwrap();
    let key = KeyPair::generate().unwrap();
    let certificate = params.signed_by(&key, &authority.issuer).unwrap();
    Identity {
        chain: vec![certificate.der().clone()],
        key: PrivateKeyDer::try_from(key.serialize_der()).unwrap(),
    }
}

pub(super) fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

pub(super) fn server_config(identity: Identity) -> Arc<ServerConfig> {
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
pub(super) fn database_client_config(trusted: &Authority) -> Arc<ClientConfig> {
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
pub(super) struct Recorder {
    pub(super) inner: TcpStream,
    pub(super) seen: Arc<Mutex<Vec<u8>>>,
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
pub(super) struct ProxyObservation {
    pub(super) sni: Option<String>,
    pub(super) request_head: String,
    pub(super) wire: Vec<u8>,
    pub(super) relayed_from_client: Vec<u8>,
}

/// What the fake database saw.
#[derive(Default)]
pub(super) struct TargetObservation {
    pub(super) sni: Option<String>,
    pub(super) received: Vec<u8>,
}

/// A fake database: a TLS server that echoes `pong` to whatever it gets.
pub(super) struct FakeTarget {
    pub(super) port: u16,
    pub(super) handle: JoinHandle<TargetObservation>,
}

impl FakeTarget {
    pub(super) fn spawn(config: Arc<ServerConfig>) -> Self {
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

    pub(super) fn finish(self) -> TargetObservation {
        self.handle.join().unwrap()
    }
}

/// A fake HTTPS proxy: TLS with `identity`, one CONNECT answered 200, then the
/// bytes are relayed to `target_port` whatever the CONNECT named.
pub(super) struct FakeHttpsProxy {
    pub(super) port: u16,
    pub(super) handle: JoinHandle<ProxyObservation>,
}

impl FakeHttpsProxy {
    pub(super) fn spawn(identity: Identity, target_port: u16, connections: usize) -> Self {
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

    pub(super) fn finish(self) -> ProxyObservation {
        self.handle.join().unwrap()
    }
}

pub(super) fn serve(
    socket: TcpStream,
    config: &Arc<ServerConfig>,
    target_port: u16,
) -> ProxyObservation {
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
pub(super) fn run_database_session(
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
