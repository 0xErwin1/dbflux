//! Test support: a TLS + HTTP/1.1 server that runs on a stream the test hands
//! it. A socket pair has no address, so no listening socket exists for it.
//! Compiled for this crate's tests and, with the `test-support` feature, for
//! the tests of the crates that build on the connector.
#![allow(clippy::expect_used, clippy::unwrap_used, clippy::unwrap_in_result)]

use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use dbflux_core::{DbError, ProvidedStream, StreamDialer, TransportKind, TransportRoute};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose,
};
use rustls::ServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::LazyConfigAcceptor;

pub struct Authority {
    params: CertificateParams,
    key: KeyPair,
    pub pem: String,
}

impl Default for Authority {
    fn default() -> Self {
        Self::new()
    }
}

impl Authority {
    pub fn new() -> Self {
        let key = KeyPair::generate().expect("authority key");
        let mut params = CertificateParams::new(Vec::new()).expect("authority params");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let issued = params.self_signed(&key).expect("authority certificate");
        Self {
            params,
            key,
            pem: Certificate::pem(&issued),
        }
    }

    /// A server identity for `names`, signed by this authority.
    pub fn issue(&self, names: &[&str]) -> Identity {
        let leaf_key = KeyPair::generate().expect("leaf key");
        let params = CertificateParams::new(
            names
                .iter()
                .map(|name| name.to_string())
                .collect::<Vec<_>>(),
        )
        .expect("leaf params");
        let issuer = Issuer::from_params(&self.params, &self.key);
        let issued = params
            .signed_by(&leaf_key, &issuer)
            .expect("leaf certificate");
        Identity {
            certificate: issued.der().clone(),
            key: PrivatePkcs8KeyDer::from(leaf_key.serialize_der()),
        }
    }
}

pub struct Identity {
    certificate: CertificateDer<'static>,
    key: PrivatePkcs8KeyDer<'static>,
}

/// A request the server answered.
#[derive(Debug, Clone)]
pub struct Recorded {
    pub method: String,
    pub path: String,
    pub query: Option<String>,
    pub host: Option<String>,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

#[derive(Default)]
pub struct Observed {
    pub server_names: Vec<Option<String>>,
    pub requests: Vec<Recorded>,
}

/// Builds the answer to one request.
pub type Handler = Arc<dyn Fn(&Recorded) -> Response<Full<Bytes>> + Send + Sync>;

pub struct FakeServer {
    config: Arc<ServerConfig>,
    handler: Handler,
    pub observed: Arc<Mutex<Observed>>,
}

impl FakeServer {
    /// A server that answers `ok` to every request.
    pub fn new(identity: Identity) -> Self {
        Self::with_handler(
            identity,
            Arc::new(|_| Response::new(Full::new(Bytes::from("ok")))),
        )
    }

    pub fn with_handler(identity: Identity, handler: Handler) -> Self {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("protocol versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![identity.certificate],
                PrivateKeyDer::Pkcs8(identity.key),
            )
            .expect("server identity");
        Self {
            config: Arc::new(config),
            handler,
            observed: Arc::default(),
        }
    }

    /// Serves one connection on `stream` in the background.
    pub fn serve<S>(&self, stream: S)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let config = Arc::clone(&self.config);
        let observed = Arc::clone(&self.observed);
        let handler = Arc::clone(&self.handler);
        tokio::spawn(async move {
            // A client that refuses the certificate ends the handshake here;
            // the test reads the outcome from the client side.
            let _outcome = serve_connection(stream, config, observed, handler).await;
        });
    }
}

async fn serve_connection<S>(
    stream: S,
    config: Arc<ServerConfig>,
    observed: Arc<Mutex<Observed>>,
    handler: Handler,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let start = LazyConfigAcceptor::new(rustls::server::Acceptor::default(), stream).await?;
    let server_name = start.client_hello().server_name().map(str::to_string);
    observed
        .lock()
        .expect("observed")
        .server_names
        .push(server_name);
    let tls = start.into_stream(config).await?;
    let counter = Arc::clone(&observed);
    let service = service_fn(move |request: Request<Incoming>| {
        let counter = Arc::clone(&counter);
        let handler = Arc::clone(&handler);
        async move {
            let (parts, body) = request.into_parts();
            let body = body.collect().await.map(|bytes| bytes.to_bytes());
            let recorded = Recorded {
                method: parts.method.to_string(),
                path: parts.uri.path().to_string(),
                query: parts.uri.query().map(str::to_string),
                host: parts
                    .headers
                    .get("host")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string),
                headers: parts
                    .headers
                    .iter()
                    .map(|(name, value)| {
                        (
                            name.to_string(),
                            String::from_utf8_lossy(value.as_bytes()).into_owned(),
                        )
                    })
                    .collect(),
                body: body.map(|bytes| bytes.to_vec()).unwrap_or_default(),
            };
            let response = handler(&recorded);
            counter.lock().expect("observed").requests.push(recorded);
            Ok::<_, std::convert::Infallible>(response)
        }
    });
    hyper::server::conn::http1::Builder::new()
        .serve_connection(TokioIo::new(tls), service)
        .await
        .map_err(io::Error::other)
}

/// A dialer that answers every dial with one end of a socket pair whose other
/// end is served by `server`, and records what it was asked to dial.
pub struct PairDialer {
    server: Arc<FakeServer>,
    handle: tokio::runtime::Handle,
    pub dialed: Mutex<Vec<(String, u16)>>,
}

impl PairDialer {
    pub fn new(server: Arc<FakeServer>) -> Arc<Self> {
        Arc::new(Self {
            server,
            handle: tokio::runtime::Handle::current(),
            dialed: Mutex::default(),
        })
    }
}

impl StreamDialer for PairDialer {
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        self.dialed
            .lock()
            .expect("dialed")
            .push((host.to_string(), port));
        let (client, server) =
            connected_pair().map_err(|error| DbError::connection_failed(error.to_string()))?;
        let fake = Arc::clone(&self.server);
        self.handle.spawn(async move {
            if let Ok(stream) = server.into_tokio() {
                fake.serve(stream);
            }
        });
        Ok(client)
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: TransportKind::Proxy,
            via: "test pair".to_string(),
        }
    }
}

#[cfg(unix)]
type PairServerEnd = std::os::unix::net::UnixStream;
#[cfg(not(unix))]
type PairServerEnd = std::net::TcpStream;

#[cfg(unix)]
type PairTokioEnd = tokio::net::UnixStream;
#[cfg(not(unix))]
type PairTokioEnd = tokio::net::TcpStream;

trait IntoTokio {
    fn into_tokio(self) -> io::Result<PairTokioEnd>;
}

impl IntoTokio for PairServerEnd {
    fn into_tokio(self) -> io::Result<PairTokioEnd> {
        PairTokioEnd::from_std(self)
    }
}

/// Both ends of a connected socket: a unix socket pair where the platform has
/// one, a loopback TCP connection elsewhere. The second end is non-blocking.
#[cfg(unix)]
fn connected_pair() -> io::Result<(ProvidedStream, PairServerEnd)> {
    let (client, server) = std::os::unix::net::UnixStream::pair()?;
    server.set_nonblocking(true)?;
    Ok((ProvidedStream::Unix(client), server))
}

#[cfg(not(unix))]
fn connected_pair() -> io::Result<(ProvidedStream, PairServerEnd)> {
    let listener = std::net::TcpListener::bind(("127.0.0.1", 0))?;
    let client = std::net::TcpStream::connect(listener.local_addr()?)?;
    let (server, _) = listener.accept()?;
    server.set_nonblocking(true)?;
    Ok((ProvidedStream::Tcp(client), server))
}

/// A dialer that refuses, with the text the caller must see.
pub struct FailingDialer;

impl StreamDialer for FailingDialer {
    fn dial(&self, _host: &str, _port: u16) -> Result<ProvidedStream, DbError> {
        Err(DbError::connection_failed(
            "the bastion refused the channel",
        ))
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: TransportKind::SshTunnel,
            via: "test bastion".to_string(),
        }
    }
}

/// A TCP listener on loopback, for the direct route only. Abort the returned
/// task and await it to close the listener.
pub async fn listen(server: Arc<FakeServer>) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let accepting = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            server.serve(stream);
        }
    });
    (address, accepting)
}

/// An HTTP CONNECT proxy for live tests: it answers every `CONNECT host:port`
/// by terminating TLS with a certificate for `host` signed by [`Self::ca_pem`]
/// and forwarding the decrypted bytes to a fixed plain-text upstream (a
/// container that speaks only http). It records the targets it was asked for.
///
/// [`Self::start_https`] makes it an HTTPS proxy: the client first runs TLS to
/// the proxy itself (a certificate for `localhost` from the same authority),
/// and the CONNECT request and the tunnel travel inside that session.
pub struct TlsTerminatingProxy {
    port: u16,
    targets: Arc<Mutex<Vec<String>>>,
    authorizations: Arc<Mutex<Vec<Option<String>>>>,
    ca_pem: String,
    _runtime: tokio::runtime::Runtime,
}

impl TlsTerminatingProxy {
    /// A proxy whose authority is shared by every proxy this process starts
    /// this way, so a test can install it once with
    /// `install_process_authorities` and trust all of them.
    pub fn start(upstream_port: u16) -> Self {
        static SHARED: std::sync::OnceLock<Arc<Authority>> = std::sync::OnceLock::new();
        let authority = SHARED.get_or_init(|| Arc::new(Authority::new()));
        Self::start_with(Arc::clone(authority), upstream_port)
    }

    /// A proxy with an authority of its own, which nobody trusts unless the
    /// test adds it: for the tests that a certificate that does not verify is
    /// refused.
    pub fn start_untrusted(upstream_port: u16) -> Self {
        Self::start_with(Arc::new(Authority::new()), upstream_port)
    }

    /// An HTTPS proxy with an authority of its own, named `localhost`.
    pub fn start_https_untrusted(upstream_port: u16) -> Self {
        Self::start_inner(Arc::new(Authority::new()), upstream_port, true)
    }

    fn start_with(authority: Arc<Authority>, upstream_port: u16) -> Self {
        Self::start_inner(authority, upstream_port, false)
    }

    fn start_inner(authority: Arc<Authority>, upstream_port: u16, https_proxy: bool) -> Self {
        let runtime = tokio::runtime::Runtime::new().expect("proxy runtime");
        let ca_pem = authority.pem.clone();
        let targets: Arc<Mutex<Vec<String>>> = Arc::default();
        let authorizations: Arc<Mutex<Vec<Option<String>>>> = Arc::default();
        let listener = runtime
            .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
            .expect("bind the proxy");
        let port = listener.local_addr().expect("address").port();
        let seen = Arc::clone(&targets);
        let logins = Arc::clone(&authorizations);
        runtime.spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let authority = Arc::clone(&authority);
                let seen = Arc::clone(&seen);
                let logins = Arc::clone(&logins);
                tokio::spawn(async move {
                    let _outcome = relay(
                        client,
                        authority,
                        (seen, logins),
                        upstream_port,
                        https_proxy,
                    )
                    .await;
                });
            }
        });
        Self {
            port,
            targets,
            authorizations,
            ca_pem,
            _runtime: runtime,
        }
    }

    /// The proxy's own port on loopback.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The authority that signed every certificate the proxy presented.
    pub fn ca_pem(&self) -> &str {
        &self.ca_pem
    }

    /// The `host:port` targets of the CONNECT requests, in order.
    pub fn targets(&self) -> Vec<String> {
        self.targets.lock().expect("targets").clone()
    }

    /// The `Proxy-Authorization` value of each CONNECT request, in order
    /// (`None` when the request carried none).
    pub fn authorizations(&self) -> Vec<Option<String>> {
        self.authorizations.lock().expect("authorizations").clone()
    }
}

/// What the proxy records about each CONNECT: its target and its login.
type ConnectLog = (Arc<Mutex<Vec<String>>>, Arc<Mutex<Vec<Option<String>>>>);

async fn relay(
    client: tokio::net::TcpStream,
    authority: Arc<Authority>,
    seen: ConnectLog,
    upstream_port: u16,
    https_proxy: bool,
) -> io::Result<()> {
    if https_proxy {
        let own = FakeServer::new(authority.issue(&["localhost"]));
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::clone(&own.config));
        let session = acceptor.accept(client).await?;
        return connect_and_relay(session, authority, seen, upstream_port).await;
    }
    connect_and_relay(client, authority, seen, upstream_port).await
}

async fn connect_and_relay<S>(
    mut client: S,
    authority: Arc<Authority>,
    (seen, logins): ConnectLog,
    upstream_port: u16,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        client.read_exact(&mut byte).await?;
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let target = head
        .split_whitespace()
        .nth(1)
        .unwrap_or_default()
        .to_string();
    seen.lock().expect("targets").push(target.clone());
    let login = head
        .lines()
        .find_map(|line| line.strip_prefix("Proxy-Authorization: "))
        .map(str::to_string);
    logins.lock().expect("authorizations").push(login);
    let host = target
        .rsplit_once(':')
        .map_or(target.as_str(), |(host, _)| host);
    let identity = authority.issue(&[host]);
    let server = FakeServer::new(identity);
    client
        .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
        .await?;
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::clone(&server.config));
    let mut tls = acceptor.accept(client).await?;
    let mut upstream = tokio::net::TcpStream::connect(("127.0.0.1", upstream_port)).await?;
    tokio::io::copy_bidirectional(&mut tls, &mut upstream).await?;
    Ok(())
}

/// A response with `status`, `headers` and `body`, for a [`Handler`].
pub fn reply(status: u16, headers: &[(&str, &str)], body: &[u8]) -> Response<Full<Bytes>> {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    builder
        .body(Full::new(Bytes::copy_from_slice(body)))
        .expect("a valid response")
}

/// The authority every [`TlsHop`] of this process is signed by, installed as
/// the process-wide authority so the connectors of the process trust it. It
/// is shared because the process-wide authority can be installed only once.
pub fn shared_authority() -> &'static Authority {
    static SHARED: std::sync::OnceLock<Authority> = std::sync::OnceLock::new();
    SHARED.get_or_init(|| {
        let authority = Authority::new();
        crate::install_process_authorities(authority.pem.as_bytes())
            .expect("the shared authority installs");
        authority
    })
}

/// A hop for the driver tests: a dialer whose every stream is served by a TLS
/// server for `names` that answers with `handler`. Which authority signed the
/// certificate decides whether the process trusts it.
pub struct TlsHop {
    _runtime: tokio::runtime::Runtime,
    pub server: Arc<FakeServer>,
    pub dialer: Arc<PairDialer>,
}

impl TlsHop {
    /// A server whose certificate for `names` the process trusts.
    pub fn trusted(names: &[&str], handler: Handler) -> Self {
        Self::build(shared_authority(), names, handler)
    }

    /// A server whose certificate for `names` was signed by an authority
    /// nobody trusts.
    pub fn untrusted(names: &[&str], handler: Handler) -> Self {
        // The shared authority is installed first, so a test that mixes the
        // two cannot be fooled into trusting this one.
        shared_authority();
        Self::build(&Authority::new(), names, handler)
    }

    fn build(authority: &Authority, names: &[&str], handler: Handler) -> Self {
        let runtime = tokio::runtime::Runtime::new().expect("hop runtime");
        let server = Arc::new(FakeServer::with_handler(authority.issue(names), handler));
        let dialer = {
            let _guard = runtime.enter();
            PairDialer::new(Arc::clone(&server))
        };
        Self {
            _runtime: runtime,
            server,
            dialer,
        }
    }

    /// The `host:port` targets the hop was asked to dial.
    pub fn dialed(&self) -> Vec<(String, u16)> {
        self.dialer.dialed.lock().expect("dialed").clone()
    }

    /// The TLS server names the clients sent.
    pub fn server_names(&self) -> Vec<Option<String>> {
        self.server
            .observed
            .lock()
            .expect("observed")
            .server_names
            .clone()
    }

    /// The requests the server answered.
    pub fn requests(&self) -> Vec<Recorded> {
        self.server
            .observed
            .lock()
            .expect("observed")
            .requests
            .clone()
    }
}
