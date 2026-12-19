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
//! An HTTPS proxy (TLS to the proxy itself) is refused: the stream handed to
//! the driver is a connected socket, and a TLS layer to the proxy cannot be
//! part of a socket, so the hop would have to be pumped through a thread.
//! Use an HTTP or SOCKS5 proxy on a trusted path, or an SSH tunnel.

mod http;
mod socks5;
#[cfg(test)]
mod tests;

use std::fmt;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{
    DbError, ProvidedStream, ProxyAuth, ProxyKind, ProxyProfile, StreamDialer, TransportKind,
    TransportRoute,
};

/// How long the whole dial may take: connecting to the proxy plus its
/// handshake.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DialProtocol {
    HttpConnect,
    Socks5,
}

impl DialProtocol {
    fn label(self) -> &'static str {
        match self {
            Self::HttpConnect => "HTTP CONNECT",
            Self::Socks5 => "SOCKS5",
        }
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
    /// Refuses an HTTPS proxy, a proxy with no host or port 0, and a Basic
    /// proxy without a password: sending the user name alone would only fail
    /// at the proxy with a less useful message.
    pub fn from_profile(
        profile: &ProxyProfile,
        password: Option<&SecretString>,
    ) -> Result<Self, DbError> {
        let protocol = match profile.kind {
            ProxyKind::Http => DialProtocol::HttpConnect,
            ProxyKind::Socks5 => DialProtocol::Socks5,
            ProxyKind::Https => {
                return Err(DbError::NotSupported(format!(
                    "the proxy '{}' is an HTTPS proxy: the daemon hands the driver a connected \
                     socket and cannot wrap the hop to the proxy in TLS, so it dials HTTP \
                     CONNECT and SOCKS5 proxies only; use one of those on a trusted path, or an \
                     SSH tunnel",
                    profile.name
                )));
            }
        };
        if profile.host.trim().is_empty() || profile.port == 0 {
            return Err(DbError::InvalidProfile(format!(
                "the proxy '{}' has no usable host and port",
                profile.name
            )));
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
        Ok(Self {
            protocol,
            host: profile.host.clone(),
            port: profile.port,
            login,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
        })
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

impl StreamDialer for ProxyDialer {
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        validate_target(host, port)?;
        let deadline = Instant::now() + self.handshake_timeout;
        let stream = self.connect_to_proxy(deadline)?;
        stream.set_nodelay(true).ok();

        let proxy = (self.host.as_str(), self.port);
        let handshake = match self.protocol {
            DialProtocol::HttpConnect => {
                http::connect(&stream, host, port, self.login.as_ref(), deadline, proxy)
            }
            DialProtocol::Socks5 => {
                socks5::connect(&stream, host, port, self.login.as_ref(), deadline, proxy)
            }
        };
        handshake?;

        // The driver sets the timeouts its own protocol needs.
        stream.set_read_timeout(None).ok();
        stream.set_write_timeout(None).ok();
        Ok(ProvidedStream::Tcp(stream))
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
