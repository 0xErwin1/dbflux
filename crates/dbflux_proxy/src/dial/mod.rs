//! Dialling through a proxy without a local listener (C1', C6).
//!
//! [`ProxyDialer`] opens a connected TCP stream to the proxy, runs the
//! HTTP CONNECT or SOCKS5 handshake for the real target on it, and hands the
//! stream over: the caller's protocol, TLS included, then runs end to end with
//! the target, and the proxy only relays bytes. Nothing binds a port.
//!
//! The handshake is bounded: one deadline covers the TCP connect, the proxy's
//! greeting and its answer, header lines and counts are capped, and a proxy
//! that never answers cannot hold a connect forever. The proxy's answer is
//! trusted for nothing but "the tunnel is open": a non-2xx status, a redirect
//! and an authentication scheme DBFlux does not speak (NTLM, Negotiate) all
//! refuse with the reason.
//!
//! An HTTPS proxy (TLS to the proxy itself) is dialled with verified TLS
//! (the public web roots plus an optional custom CA, the proxy's host name as
//! the server name, no way to switch verification off). The CONNECT request,
//! credentials included, travels inside that TLS, and the database's own TLS
//! then runs inside the tunnel. The TLS session to the proxy is bridged onto
//! one end of a Unix socket pair (see `bridge`), so a driver still receives a
//! [`ProvidedStream`] and nothing binds a port.
//!
//! A proxy login is only accepted over HTTPS: HTTP Basic and the SOCKS5
//! username/password method both send the password in clear on the hop to the
//! proxy, so a profile that pairs a login with either is refused.

#[cfg(unix)]
mod bridge;
mod http;
mod socks5;
#[cfg(test)]
mod tests;

use std::fmt;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{
    DbError, ProvidedStream, ProxyAuth, ProxyKind, ProxyProfile, StreamDialer, TransportKind,
    TransportRoute,
};
use rustls::pki_types::CertificateDer;
#[cfg(unix)]
use rustls::pki_types::ServerName;
use rustls::pki_types::pem::PemObject;
use rustls::{ClientConfig, RootCertStore};
#[cfg(unix)]
use rustls::{ClientConnection, StreamOwned};

/// How long the whole dial may take: connecting to the proxy plus its
/// handshake.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DialProtocol {
    HttpConnect,
    HttpsConnect,
    Socks5,
}

impl DialProtocol {
    fn label(self) -> &'static str {
        match self {
            Self::HttpConnect => "HTTP CONNECT",
            Self::HttpsConnect => "HTTPS CONNECT",
            Self::Socks5 => "SOCKS5",
        }
    }
}

/// Whether this platform can bridge the TLS session to an HTTPS proxy onto a
/// socket pair; only Unix has one a driver can take over.
const HTTPS_PROXY_SUPPORTED: bool = cfg!(unix);

/// The refusal for an HTTPS proxy where it cannot be dialled. There is no
/// fallback to a clear-text hop: the proxy is not contacted at all.
fn https_unavailable(host: &str, port: u16) -> DbError {
    DbError::connection_failed(format!(
        "the HTTPS proxy {host}:{port} cannot be used on this platform: dialling through an \
         HTTPS proxy needs a Unix socket pair, which is available on Unix only. Nothing was \
         sent to the proxy; use an HTTP or SOCKS5 proxy, or connect from a Unix host"
    ))
}

/// A stream the HTTP handshake runs over, with the socket whose timeouts
/// bound it.
trait HandshakeStream: Read + Write {
    fn socket(&self) -> &TcpStream;
}

impl HandshakeStream for &TcpStream {
    fn socket(&self) -> &TcpStream {
        self
    }
}

#[cfg(unix)]
impl HandshakeStream for StreamOwned<ClientConnection, TcpStream> {
    fn socket(&self) -> &TcpStream {
        &self.sock
    }
}

fn tls_provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    std::sync::Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn tls_config(roots: &RootCertStore) -> Result<std::sync::Arc<ClientConfig>, DbError> {
    let config = ClientConfig::builder_with_provider(tls_provider())
        .with_safe_default_protocol_versions()
        .map_err(|error| {
            DbError::connection_failed(format!("cannot set up TLS to the proxy: {error}"))
        })?
        .with_root_certificates(roots.clone())
        .with_no_client_auth();
    Ok(std::sync::Arc::new(config))
}

fn public_roots() -> RootCertStore {
    RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    }
}

/// The proxy's user name and password. Held as secrets so they are zeroized
/// when the dialer goes away and never reach a `Debug` line.
struct ProxyLogin {
    username: SecretString,
    password: SecretString,
}

/// Dials targets through one proxy.
pub struct ProxyDialer {
    protocol: DialProtocol,
    host: String,
    port: u16,
    login: Option<ProxyLogin>,
    handshake_timeout: Duration,
    roots: RootCertStore,
    tls: Option<std::sync::Arc<ClientConfig>>,
}

impl fmt::Debug for ProxyDialer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ProxyDialer")
            .field("protocol", &self.protocol)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("authenticated", &self.login.is_some())
            .finish()
    }
}

impl ProxyDialer {
    /// Builds a dialer from a saved proxy profile and its password.
    ///
    /// Refuses a proxy with no host or port 0, a Basic proxy without a
    /// password (sending the user name alone would only fail at the proxy with
    /// a less useful message), and a login over a hop that sends it in clear:
    /// plain HTTP and SOCKS5. Credentials travel only over HTTPS.
    pub fn from_profile(
        profile: &ProxyProfile,
        password: Option<&SecretString>,
    ) -> Result<Self, DbError> {
        Self::build(profile, password, false)
    }

    /// The test seam for the clear-text login paths the daemon refuses.
    #[cfg(test)]
    pub(crate) fn from_profile_allowing_clear_login(
        profile: &ProxyProfile,
        password: Option<&SecretString>,
    ) -> Result<Self, DbError> {
        Self::build(profile, password, true)
    }

    fn build(
        profile: &ProxyProfile,
        password: Option<&SecretString>,
        allow_clear_login: bool,
    ) -> Result<Self, DbError> {
        let protocol = match profile.kind {
            ProxyKind::Http => DialProtocol::HttpConnect,
            ProxyKind::Https => DialProtocol::HttpsConnect,
            ProxyKind::Socks5 => DialProtocol::Socks5,
        };
        if profile.host.trim().is_empty() || profile.port == 0 {
            return Err(DbError::InvalidProfile(format!(
                "the proxy '{}' has no usable host and port",
                profile.name
            )));
        }
        if !allow_clear_login && let Some(reason) = profile.clear_login_refusal() {
            return Err(DbError::NotSupported(reason));
        }
        let login = match &profile.auth {
            ProxyAuth::None => None,
            ProxyAuth::Basic { username } => {
                let password = password.ok_or_else(|| {
                    DbError::InvalidProfile(format!(
                        "the proxy '{}' needs a password for its login but no password was \
                         provided for it",
                        profile.name
                    ))
                })?;
                Some(ProxyLogin {
                    username: SecretString::from(username.clone()),
                    password: SecretString::from(password.expose_secret().to_string()),
                })
            }
        };
        Self {
            protocol,
            host: profile.host.clone(),
            port: profile.port,
            login,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            roots: public_roots(),
            tls: None,
        }
        .with_tls_config()
    }

    fn with_tls_config(mut self) -> Result<Self, DbError> {
        if self.protocol == DialProtocol::HttpsConnect {
            self.tls = Some(tls_config(&self.roots)?);
        }
        Ok(self)
    }

    /// Trusts `pem` (one or more CA certificates) in addition to the public
    /// roots when verifying an HTTPS proxy.
    pub fn with_extra_root_certificates_pem(mut self, pem: &[u8]) -> Result<Self, DbError> {
        let mut added = 0_usize;
        for certificate in CertificateDer::pem_slice_iter(pem) {
            let certificate = certificate.map_err(|error| {
                DbError::InvalidProfile(format!("the proxy CA certificate cannot be read: {error}"))
            })?;
            self.roots.add(certificate).map_err(|error| {
                DbError::InvalidProfile(format!("the proxy CA certificate is not usable: {error}"))
            })?;
            added += 1;
        }
        if added == 0 {
            return Err(DbError::InvalidProfile(
                "the proxy CA certificate holds no certificate".to_string(),
            ));
        }
        self.with_tls_config()
    }

    /// Replaces the handshake deadline.
    #[must_use]
    pub fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    fn connect_to_proxy(&self, deadline: Instant) -> Result<TcpStream, DbError> {
        let addresses: Vec<SocketAddr> = (self.host.as_str(), self.port)
            .to_socket_addrs()
            .map_err(|error| {
                DbError::connection_failed(format!(
                    "cannot resolve the proxy {}:{}: {error}",
                    self.host, self.port
                ))
            })?
            .collect();
        let mut last_error = None;
        for address in addresses {
            let remaining = remaining_time(deadline, &self.host, self.port)?;
            match TcpStream::connect_timeout(&address, remaining) {
                Ok(stream) => return Ok(stream),
                Err(error) => last_error = Some(error),
            }
        }
        Err(DbError::connection_failed(match last_error {
            Some(error) => format!(
                "cannot connect to the proxy {}:{}: {error}",
                self.host, self.port
            ),
            None => format!(
                "the proxy {}:{} resolves to no address",
                self.host, self.port
            ),
        }))
    }
}

/// The time left before `deadline`, or the timeout refusal.
fn remaining_time(deadline: Instant, host: &str, port: u16) -> Result<Duration, DbError> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
        .ok_or_else(|| {
            DbError::connection_failed(format!(
                "the proxy {host}:{port} did not finish its handshake in time"
            ))
        })
}

/// A target the handshake can carry: a host name or address and a port,
/// without anything that could end the request line or a SOCKS field early.
fn validate_target(host: &str, port: u16) -> Result<(), DbError> {
    let usable = !host.is_empty()
        && host.len() <= 253
        && host.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '-' | '_' | ':')
        });
    if !usable || port == 0 {
        return Err(DbError::InvalidProfile(format!(
            "'{host}:{port}' is not a target the proxy can be asked to connect to"
        )));
    }
    Ok(())
}

#[cfg(unix)]
impl ProxyDialer {
    /// TLS to the proxy, CONNECT inside it, then the session is bridged onto
    /// a socket pair.
    fn dial_https(
        &self,
        stream: TcpStream,
        host: &str,
        port: u16,
        deadline: Instant,
    ) -> Result<ProvidedStream, DbError> {
        let proxy = (self.host.as_str(), self.port);
        let config = self.tls.clone().ok_or_else(|| {
            DbError::connection_failed("TLS to the proxy is not set up".to_string())
        })?;
        let name = ServerName::try_from(self.host.clone()).map_err(|_| {
            DbError::InvalidProfile(format!(
                "'{}' is not a host name TLS can verify the proxy against",
                self.host
            ))
        })?;
        let connection = ClientConnection::new(config, name).map_err(|error| {
            DbError::connection_failed(format!(
                "cannot start TLS to the proxy {}:{}: {error}",
                self.host, self.port
            ))
        })?;
        let mut tls = StreamOwned::new(connection, stream);
        while tls.conn.is_handshaking() {
            http::set_timeouts(&tls.sock, deadline, proxy)?;
            let TlsProgress { sock, conn } = TlsProgress::split(&mut tls);
            conn.complete_io(sock).map_err(|error| {
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) || Instant::now() >= deadline
                {
                    return DbError::connection_failed(format!(
                        "the proxy {}:{} did not finish its handshake in time",
                        self.host, self.port
                    ));
                }
                DbError::connection_failed(format!(
                    "the TLS handshake with the proxy {}:{} failed, and nothing was sent to it \
                     (a proxy certificate that is not valid for {} or not issued by a trusted \
                     authority is refused): {error}",
                    self.host, self.port, self.host
                ))
            })?;
        }
        http::connect(&mut tls, host, port, self.login.as_ref(), deadline, proxy)?;

        let StreamOwned { conn, sock } = tls;
        sock.set_read_timeout(None).ok();
        sock.set_write_timeout(None).ok();
        let driver_end = bridge::spawn(conn, sock).map_err(|error| {
            DbError::connection_failed(format!(
                "cannot bridge the TLS session to the proxy {}:{}: {error}",
                self.host, self.port
            ))
        })?;
        Ok(ProvidedStream::Unix(driver_end))
    }
}

#[cfg(unix)]
struct TlsProgress<'a> {
    sock: &'a mut TcpStream,
    conn: &'a mut ClientConnection,
}

#[cfg(unix)]
impl<'a> TlsProgress<'a> {
    fn split(tls: &'a mut StreamOwned<ClientConnection, TcpStream>) -> Self {
        Self {
            sock: &mut tls.sock,
            conn: &mut tls.conn,
        }
    }
}

impl StreamDialer for ProxyDialer {
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        validate_target(host, port)?;
        if self.protocol == DialProtocol::HttpsConnect && !HTTPS_PROXY_SUPPORTED {
            return Err(https_unavailable(&self.host, self.port));
        }
        let deadline = Instant::now() + self.handshake_timeout;
        let stream = self.connect_to_proxy(deadline)?;
        stream.set_nodelay(true).ok();

        let proxy = (self.host.as_str(), self.port);
        match self.protocol {
            DialProtocol::HttpConnect => {
                http::connect(
                    &mut &stream,
                    host,
                    port,
                    self.login.as_ref(),
                    deadline,
                    proxy,
                )?;
                // The driver sets the timeouts its own protocol needs.
                stream.set_read_timeout(None).ok();
                stream.set_write_timeout(None).ok();
                Ok(ProvidedStream::Tcp(stream))
            }
            DialProtocol::Socks5 => {
                socks5::connect(&stream, host, port, self.login.as_ref(), deadline, proxy)?;
                stream.set_read_timeout(None).ok();
                stream.set_write_timeout(None).ok();
                Ok(ProvidedStream::Tcp(stream))
            }
            #[cfg(unix)]
            DialProtocol::HttpsConnect => self.dial_https(stream, host, port, deadline),
            #[cfg(not(unix))]
            DialProtocol::HttpsConnect => Err(https_unavailable(&self.host, self.port)),
        }
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: TransportKind::Proxy,
            via: format!(
                "{} proxy {}:{}",
                self.protocol.label(),
                self.host,
                self.port
            ),
        }
    }
}
