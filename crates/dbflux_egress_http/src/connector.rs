use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use dbflux_core::StreamDialer;
use hyper_util::client::legacy::connect::{Connected, Connection};
use hyper_util::rt::TokioIo;
use rustls::pki_types::ServerName;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::environment::{EnvironmentProxy, Hop};
use crate::stream::Transport;
use crate::{EgressHttpError, TlsSettings};

/// Where the bytes of a connection come from.
#[derive(Clone)]
pub enum Route {
    /// This process connects to the target itself.
    Direct,
    /// A hop (proxy or SSH channel) opens the stream. Nothing is ever bound.
    Through(Arc<dyn StreamDialer>),
    /// The proxy variables of the process (`HTTP_PROXY`, `HTTPS_PROXY`,
    /// `ALL_PROXY`, `NO_PROXY`) decide per target. For the desktop only: a
    /// daemon's hop is the profile's, never the environment's.
    Environment(Arc<EnvironmentProxy>),
}

/// A hyper connector (`tower_service::Service<Uri>`) that opens every
/// connection through a [`Route`] and runs verified TLS over it, with the
/// request's own host as the server name.
#[derive(Clone)]
pub struct ProvidedStreamConnector {
    route: Route,
    tls: Arc<rustls::ClientConfig>,
    connect_timeout: Option<Duration>,
    plain_http: bool,
}

impl fmt::Debug for ProvidedStreamConnector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("ProvidedStreamConnector")
    }
}

impl ProvidedStreamConnector {
    pub fn new(route: Route, tls: TlsSettings) -> Result<Self, EgressHttpError> {
        Ok(Self {
            route,
            tls: tls.client_config()?,
            connect_timeout: None,
            plain_http: false,
        })
    }

    /// Also connects to `http://` targets, without TLS. The strict default
    /// refuses them; this is the desktop's choice for a database it reaches
    /// on a trusted network, and a relaxed daemon's.
    pub fn allow_plain_http(mut self) -> Self {
        self.plain_http = true;
        self
    }

    /// Bounds the dial plus the TLS handshake of every connection.
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    async fn connect(self, uri: http::Uri) -> Result<EgressConnection, EgressHttpError> {
        let host = uri.host().ok_or(EgressHttpError::MissingHost)?;
        let https = match uri.scheme_str() {
            Some("https") => true,
            Some("http") if self.plain_http => false,
            _ => {
                return Err(EgressHttpError::PlainHttpRefused {
                    host: host.to_string(),
                });
            }
        };
        // `Uri::host` keeps the brackets of an IPv6 literal.
        let host = host
            .strip_prefix('[')
            .and_then(|inner| inner.strip_suffix(']'))
            .unwrap_or(host)
            .to_string();
        let port = uri.port_u16().unwrap_or(if https { 443 } else { 80 });

        let (transport, proxied) = self.open(https, host.clone(), port).await?;
        if !https {
            return Ok(EgressConnection {
                stream: TokioIo::new(Stream::Plain(transport)),
                http2: false,
                proxied,
            });
        }
        let server_name = ServerName::try_from(host.clone())
            .map_err(|_| EgressHttpError::InvalidServerName(host.clone()))?;
        let connector = TlsConnector::from(Arc::clone(&self.tls));
        let stream = connector
            .connect(server_name, transport)
            .await
            .map_err(EgressHttpError::Handshake)?;
        let http2 = stream.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
        Ok(EgressConnection {
            stream: TokioIo::new(Stream::Tls(Box::new(stream))),
            http2,
            proxied: false,
        })
    }

    /// Opens the transport to `host:port`. The flag says the stream goes to a
    /// forward proxy that expects the request in absolute form.
    async fn open(
        &self,
        https: bool,
        host: String,
        port: u16,
    ) -> Result<(Transport, bool), EgressHttpError> {
        match &self.route {
            Route::Direct => Ok((direct(&host, port).await?, false)),
            Route::Through(dialer) => Ok((dial(Arc::clone(dialer), host, port).await?, false)),
            Route::Environment(environment) => {
                match environment
                    .resolve(https, &host)
                    .map_err(|reason| EgressHttpError::Io(io::Error::other(reason)))?
                {
                    Hop::Direct => Ok((direct(&host, port).await?, false)),
                    Hop::Dial(dialer) => Ok((dial(dialer, host, port).await?, false)),
                    Hop::Forward { host, port, .. } => Ok((direct(&host, port).await?, true)),
                }
            }
        }
    }
}

async fn direct(host: &str, port: u16) -> Result<Transport, EgressHttpError> {
    let stream = tokio::net::TcpStream::connect((host, port))
        .await
        .map_err(EgressHttpError::Io)?;
    stream.set_nodelay(true).map_err(EgressHttpError::Io)?;
    Ok(Transport::Tcp(stream))
}

async fn dial(
    dialer: Arc<dyn StreamDialer>,
    host: String,
    port: u16,
) -> Result<Transport, EgressHttpError> {
    // A hop may establish an SSH session while it dials.
    let provided = tokio::task::spawn_blocking(move || dialer.dial(&host, port))
        .await
        .map_err(|error| {
            EgressHttpError::Io(io::Error::other(format!(
                "the dial task did not finish: {error}"
            )))
        })?
        .map_err(EgressHttpError::Dial)?;
    Transport::register(provided).map_err(EgressHttpError::Io)
}

impl tower_service::Service<http::Uri> for ProvidedStreamConnector {
    type Response = EgressConnection;
    type Error = EgressHttpError;
    type Future = Pin<Box<dyn Future<Output = Result<EgressConnection, EgressHttpError>> + Send>>;

    fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: http::Uri) -> Self::Future {
        let connector = self.clone();
        let timeout = self.connect_timeout;
        Box::pin(async move {
            match timeout {
                Some(limit) => tokio::time::timeout(limit, connector.connect(uri))
                    .await
                    .map_err(|_| EgressHttpError::TimedOut)?,
                None => connector.connect(uri).await,
            }
        })
    }
}

/// The stream of a connection: TLS over the routed stream, or the routed
/// stream itself when `http://` was allowed.
enum Stream {
    Tls(Box<TlsStream<Transport>>),
    Plain(Transport),
}

impl tokio::io::AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_read(context, buffer),
            Self::Plain(stream) => Pin::new(stream).poll_read(context, buffer),
        }
    }
}

impl tokio::io::AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write(context, buffer),
            Self::Plain(stream) => Pin::new(stream).poll_write(context, buffer),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(context),
            Self::Plain(stream) => Pin::new(stream).poll_flush(context),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(context),
            Self::Plain(stream) => Pin::new(stream).poll_shutdown(context),
        }
    }
}

/// A connection the connector opened: verified TLS over the routed stream, or
/// the plain routed stream when the connector allows `http://`.
pub struct EgressConnection {
    stream: TokioIo<Stream>,
    http2: bool,
    proxied: bool,
}

impl Connection for EgressConnection {
    fn connected(&self) -> Connected {
        let mut connected = Connected::new().proxy(self.proxied);
        if self.http2 {
            connected = connected.negotiated_h2();
        }
        connected
    }
}
impl hyper::rt::Read for EgressConnection {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: hyper::rt::ReadBufCursor<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(context, buffer)
    }
}

impl hyper::rt::Write for EgressConnection {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(context, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(context)
    }
}
