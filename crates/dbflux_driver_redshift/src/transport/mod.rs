//! Redshift over a stream the caller provides (C1', C6).
//!
//! The daemon reaches a database through an SSH tunnel or a proxy without a
//! local listener, so the driver never dials: it asks the connection's
//! [`StreamDialer`] for a connected stream to the real host and runs the
//! protocol over it, TLS included. The TLS connector is built for the real
//! host name, so the certificate is verified against the database and not
//! against the hop. A cancel request opens its own stream the same way.

#[cfg(test)]
mod test_identity;
#[cfg(test)]
mod tests;

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use dbflux_core::OffRuntimeDrop;
use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{Connection, ConnectionProfile, DbError, ProvidedStream, StreamDialer};
use postgres::tls::MakeTlsConnect;
use postgres::{Client, Config, NoTls};
use postgres_native_tls::MakeTlsConnector;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::connect_limit::within;
use crate::connection::{
    RedshiftConnectParams, RedshiftConnection, RedshiftSslMode, RedshiftTlsCerts,
    build_base_config, build_tls_connector,
};
use crate::driver::{build_uri_config, extract_redshift_config};
use crate::egress::{EgressTlsPolicy, enforce_verified_tls};
use crate::error_formatter::{format_redshift_connection_error, format_redshift_uri_error};

/// The route a connection was made over: where to dial and what to ask the
/// dialer for. Kept by the connection, so a cancel travels the same way.
#[derive(Clone)]
pub(crate) struct StreamRoute {
    dialer: Arc<dyn StreamDialer>,
    host: String,
    port: u16,
}

impl StreamRoute {
    fn new(dialer: Arc<dyn StreamDialer>, host: String, port: u16) -> Self {
        Self { dialer, host, port }
    }

    fn open(&self) -> Result<RegisteredStream, DbError> {
        let stream = self.dialer.dial(&self.host, self.port)?;
        RegisteredStream::new(stream).map_err(|error| {
            DbError::connection_failed(format!("cannot use the provided stream: {error}"))
        })
    }

    /// Sends a cancel request for `token` over a stream of its own.
    pub(crate) fn cancel(
        &self,
        token: &postgres::CancelToken,
        tls: Option<&MakeTlsConnector>,
    ) -> Result<(), DbError> {
        let stream = self.open()?;
        let result = match tls {
            Some(tls) => {
                let mut tls = tls.clone();
                let connector =
                    MakeTlsConnect::<RegisteredStream>::make_tls_connect(&mut tls, &self.host)
                        .map_err(|error| {
                            DbError::QueryFailed(
                                format!("Failed to set up TLS for the cancel: {error}").into(),
                            )
                        })?;
                token.cancel_query_raw(stream, connector)
            }
            None => token.cancel_query_raw(stream, NoTls),
        };
        result.map_err(|error| {
            DbError::QueryFailed(format!("Failed to cancel query: {error}").into())
        })
    }
}

/// A [`ProvidedStream`] registered with the runtime of the connection on its
/// first poll. The synchronous client creates its runtime inside `connect_raw`
/// after the stream already exists, and a tokio socket must be registered
/// with the runtime that polls it.
pub(crate) struct RegisteredStream {
    state: StreamState,
}

enum StreamState {
    Unregistered(Option<ProvidedStream>),
    Tcp(tokio::net::TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl RegisteredStream {
    fn new(stream: ProvidedStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        stream.set_read_timeout(None)?;
        stream.set_write_timeout(None)?;
        Ok(Self {
            state: StreamState::Unregistered(Some(stream)),
        })
    }

    fn register(&mut self) -> io::Result<()> {
        let StreamState::Unregistered(slot) = &mut self.state else {
            return Ok(());
        };
        let Some(stream) = slot.take() else {
            return Err(io::Error::other("the provided stream was already taken"));
        };
        self.state = match stream {
            ProvidedStream::Tcp(stream) => {
                StreamState::Tcp(tokio::net::TcpStream::from_std(stream)?)
            }
            #[cfg(unix)]
            ProvidedStream::Unix(stream) => {
                StreamState::Unix(tokio::net::UnixStream::from_std(stream)?)
            }
        };
        Ok(())
    }
}

impl AsyncRead for RegisteredStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if let Err(error) = self.register() {
            return Poll::Ready(Err(error));
        }
        match &mut self.state {
            StreamState::Tcp(stream) => Pin::new(stream).poll_read(context, buffer),
            #[cfg(unix)]
            StreamState::Unix(stream) => Pin::new(stream).poll_read(context, buffer),
            StreamState::Unregistered(_) => Poll::Ready(Err(io::Error::other("unregistered"))),
        }
    }
}

impl AsyncWrite for RegisteredStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        if let Err(error) = self.register() {
            return Poll::Ready(Err(error));
        }
        match &mut self.state {
            StreamState::Tcp(stream) => Pin::new(stream).poll_write(context, buffer),
            #[cfg(unix)]
            StreamState::Unix(stream) => Pin::new(stream).poll_write(context, buffer),
            StreamState::Unregistered(_) => Poll::Ready(Err(io::Error::other("unregistered"))),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Err(error) = self.register() {
            return Poll::Ready(Err(error));
        }
        match &mut self.state {
            StreamState::Tcp(stream) => Pin::new(stream).poll_flush(context),
            #[cfg(unix)]
            StreamState::Unix(stream) => Pin::new(stream).poll_flush(context),
            StreamState::Unregistered(_) => Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Err(error) = self.register() {
            return Poll::Ready(Err(error));
        }
        match &mut self.state {
            StreamState::Tcp(stream) => Pin::new(stream).poll_shutdown(context),
            #[cfg(unix)]
            StreamState::Unix(stream) => Pin::new(stream).poll_shutdown(context),
            StreamState::Unregistered(_) => Poll::Ready(Ok(())),
        }
    }
}

/// The strict gate of a connection, without dialling anything.
pub(crate) fn preflight(profile: &ConnectionProfile) -> Result<(), DbError> {
    let policy = EgressTlsPolicy::from_profile(profile)?;
    let config = extract_redshift_config(&profile.config)?;
    if !config.use_uri {
        let ssl_mode = RedshiftSslMode::parse(&config.ssl_mode);
        return enforce_verified_tls(&policy, ssl_mode, &config.ssl_mode, &config.host)
            .map_err(DbError::from);
    }
    let (postgres_config, ssl_mode) = build_uri_config(config.uri.as_deref().unwrap_or(""), None)?;
    // The host only names the refusal; a URI that names several has none.
    let host = single_tcp_target(&postgres_config)
        .map(|(host, _)| host)
        .unwrap_or_default();
    enforce_verified_tls(&policy, ssl_mode, ssl_mode.name(), &host).map_err(DbError::from)
}

/// Connects `profile` through `dialer`.
pub(crate) fn connect(
    profile: &ConnectionProfile,
    password: Option<&SecretString>,
    dialer: Arc<dyn StreamDialer>,
) -> Result<Box<dyn Connection>, DbError> {
    let egress_policy = EgressTlsPolicy::from_profile(profile)?;
    let config = extract_redshift_config(&profile.config)?;
    if config.ssh_tunnel.is_some() {
        return Err(DbError::InvalidProfile(
            "the profile still names an SSH tunnel; the transport replaces it, so the caller \
             must take the tunnel out of the profile before connecting"
                .to_string(),
        ));
    }
    let password = password.map(ExposeSecret::expose_secret);

    let (client, cancel_tls, route) = if config.use_uri {
        connect_uri(
            config.uri.as_deref().unwrap_or(""),
            password,
            &config.tls_certs,
            &egress_policy,
            dialer,
        )?
    } else {
        connect_form(&config, password, &egress_policy, dialer)?
    };

    let cancel_token = client.cancel_token();
    log::info!(
        "[CONNECT] Redshift connection established through {}",
        route.dialer.route().via
    );

    Ok(Box::new(RedshiftConnection {
        client: Arc::new(std::sync::Mutex::new(OffRuntimeDrop::new(client))),
        ssh_tunnel: None,
        route: Some(route),
        cancel_tls,
        cancel_token,
        active_query: Arc::new(std::sync::RwLock::new(None)),
        cancelled: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    }))
}

type Established = (Client, Option<MakeTlsConnector>, StreamRoute);

fn connect_form(
    config: &crate::driver::ExtractedRedshiftConfig,
    password: Option<&str>,
    egress_policy: &EgressTlsPolicy,
    dialer: Arc<dyn StreamDialer>,
) -> Result<Established, DbError> {
    let ssl_mode = RedshiftSslMode::parse(&config.ssl_mode);
    enforce_verified_tls(egress_policy, ssl_mode, &config.ssl_mode, &config.host)
        .map_err(DbError::from)?;

    let postgres_config = build_base_config(
        &RedshiftConnectParams {
            host: &config.host,
            port: config.port,
            user: &config.user,
            password: password.unwrap_or(""),
            database: &config.database,
            ssl_mode: &config.ssl_mode,
            tls_certs: &config.tls_certs,
        },
        ssl_mode,
    );
    let route = StreamRoute::new(dialer, config.host.clone(), config.port);
    let (client, cancel_tls) = connect_over_route(
        &postgres_config,
        ssl_mode,
        &config.tls_certs,
        &route,
        |error| format_redshift_connection_error(error, &config.host, config.port),
    )?;
    Ok((client, cancel_tls, route))
}

fn connect_uri(
    base_uri: &str,
    password: Option<&str>,
    tls_certs: &RedshiftTlsCerts,
    egress_policy: &EgressTlsPolicy,
    dialer: Arc<dyn StreamDialer>,
) -> Result<Established, DbError> {
    let (postgres_config, ssl_mode) = build_uri_config(base_uri, password)?;
    let (host, port) = single_tcp_target(&postgres_config)?;
    enforce_verified_tls(egress_policy, ssl_mode, ssl_mode.name(), &host).map_err(DbError::from)?;

    let route = StreamRoute::new(dialer, host, port);
    let (client, cancel_tls) =
        connect_over_route(&postgres_config, ssl_mode, tls_certs, &route, |error| {
            format_redshift_uri_error(error, base_uri)
        })?;
    Ok((client, cancel_tls, route))
}

/// The one TCP host and port a URI names. A provided stream leads to one
/// target, so a URI that lists several hosts or a unix socket is refused.
fn single_tcp_target(config: &Config) -> Result<(String, u16), DbError> {
    match (config.get_hosts(), config.get_ports()) {
        ([postgres::config::Host::Tcp(host)], ports) if ports.len() <= 1 => {
            Ok((host.clone(), ports.first().copied().unwrap_or(5432)))
        }
        _ => Err(DbError::NotSupported(
            "a connection URI that names several hosts or a unix socket cannot go through a \
             provided stream; name the one host the stream leads to"
                .to_string(),
        )),
    }
}

/// Dials the route and negotiates, retrying without TLS only for `prefer`,
/// as the direct path does.
fn connect_over_route(
    config: &Config,
    ssl_mode: RedshiftSslMode,
    tls_certs: &RedshiftTlsCerts,
    route: &StreamRoute,
    map_error: impl Fn(&postgres::Error) -> DbError,
) -> Result<(Client, Option<MakeTlsConnector>), DbError> {
    // One provided stream is one attempt, and its host may not resolve here.
    let limit = config.get_connect_timeout().copied();
    let plaintext = || {
        let (config, stream) = (config.clone(), route.open()?);
        within(limit, move || config.connect_raw(stream, NoTls))?
            .map(|client| (client, None))
            .map_err(|error| map_error(&error))
    };
    if ssl_mode == RedshiftSslMode::Disable {
        return plaintext();
    }

    let tls = MakeTlsConnector::new(build_tls_connector(ssl_mode.tls_verification(), tls_certs)?);
    let stream = route.open()?;
    let connector =
        MakeTlsConnect::<RegisteredStream>::make_tls_connect(&mut tls.clone(), &route.host)
            .map_err(|error| DbError::connection_failed(format!("TLS setup failed: {error}")))?;
    let config = config.clone();
    match within(limit, move || config.connect_raw(stream, connector))? {
        Ok(client) => Ok((client, Some(tls))),
        Err(_) if ssl_mode == RedshiftSslMode::Prefer => plaintext(),
        Err(error) => Err(map_error(&error)),
    }
}
