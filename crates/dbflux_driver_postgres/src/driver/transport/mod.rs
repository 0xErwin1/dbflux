//! PostgreSQL over a stream the caller provides (C1', C6).
//!
//! The daemon reaches a database through an SSH tunnel or a proxy without a
//! local listener, so the driver never dials: it asks the connection's
//! [`StreamDialer`] for a connected stream to the real host and runs the
//! protocol over it, TLS included. The TLS connector is built for the real
//! host name, so the certificate is verified against the database and not
//! against the hop. A cancel request opens its own stream the same way.

#[cfg(test)]
mod tests;

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{ConnectionProfile, DbError, ProvidedStream, StreamDialer, TransportKind};
use postgres::tls::MakeTlsConnect;
use postgres::{Client, NoTls};
use postgres_native_tls::MakeTlsConnector;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::{
    METADATA, NoticeBuffer, OffRuntimeDrop, PgSslMode, PostgresConnectParams, PostgresConnection,
    client_config, connect_limit, extract_postgres_config, final_keyword_conn_string,
    format_pg_error, format_pg_uri_error, inject_password_into_pg_uri, is_tls_negotiation_failure,
    parse_pg_sslmode, percent_decode_parameter_name, with_client_identity, with_protocol_sslmode,
};
use crate::tls::egress::{
    EgressTlsPolicy, enforce_postgres_uri_form, enforce_stack_ssl_mode, enforce_verified_tls,
};
use crate::tls::{PgTlsFiles, build_tls_connector, take_uri_tls_files};

/// The route a connection was made over: where to dial and what to ask the
/// dialer for. Kept by the connection, so a cancel travels the same way.
#[derive(Clone)]
pub(super) struct StreamRoute {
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
    pub(super) fn cancel(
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
pub(super) struct RegisteredStream {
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
pub(super) fn preflight(profile: &ConnectionProfile) -> Result<(), DbError> {
    let policy = EgressTlsPolicy::from_profile(profile)?;
    let config = extract_postgres_config(&profile.config)?;
    if !config.use_uri {
        return enforce_verified_tls(&policy, &config.ssl_mode, &config.host, false)
            .map_err(DbError::from);
    }
    let uri = with_client_identity(config.uri.as_deref().unwrap_or(""));
    enforce_postgres_uri_form(&policy, &uri).map_err(DbError::from)?;
    let ssl_mode = parse_uri_ssl_mode(&uri);
    // The host only names the refusal; a URI that names several has none.
    let host = single_tcp_target(&take_uri_tls_files(&with_protocol_sslmode(&uri)).0)
        .map(|(host, _)| host)
        .unwrap_or_default();
    enforce_verified_tls(&policy, ssl_mode_name(ssl_mode), &host, false).map_err(DbError::from)
}

/// Connects `profile` through `dialer`.
pub(super) fn connect(
    profile: &ConnectionProfile,
    password: Option<&SecretString>,
    dialer: Arc<dyn StreamDialer>,
) -> Result<PostgresConnection, DbError> {
    let egress_policy = EgressTlsPolicy::from_profile(profile)?;
    if super::uses_rds_iam(profile) {
        return Err(DbError::NotSupported(
            "RDS IAM authentication cannot go through a provided stream".to_string(),
        ));
    }
    let config = extract_postgres_config(&profile.config)?;
    if config.ssh_tunnel.is_some() {
        return Err(DbError::InvalidProfile(
            "the profile still names an SSH tunnel; the transport replaces it, so the caller \
             must take the tunnel out of the profile before connecting"
                .to_string(),
        ));
    }
    let password = password.map(ExposeSecret::expose_secret);
    let via_tunnel = dialer.route().kind == TransportKind::SshTunnel;
    let notices = NoticeBuffer::default();

    let (client, cancel_tls, route) = if config.use_uri {
        connect_uri(
            config.uri.as_deref().unwrap_or(""),
            password,
            &egress_policy,
            dialer,
            via_tunnel,
            &notices,
        )?
    } else {
        connect_form(
            &PostgresConnectParams {
                host: &config.host,
                port: config.port,
                user: &config.user,
                password,
                database: &config.database,
                ssl_mode: &config.ssl_mode,
                tls_files: &config.tls_files,
                tunnel_local_port: None,
            },
            &egress_policy,
            dialer,
            via_tunnel,
            &notices,
        )?
    };

    let limit = match config.uri.as_deref() {
        Some(uri) if config.use_uri => {
            connect_limit::step_limit(&take_uri_tls_files(&with_protocol_sslmode(uri)).0)
        }
        _ => connect_limit::step_limit(""),
    };
    let cancel_token = client.cancel_token();
    let (client, selected_schema) = connect_limit::capture_selected_schema(client, limit)?;
    log::info!(
        "[CONNECT] PostgreSQL connection established through {}",
        route.dialer.route().via
    );

    Ok(PostgresConnection {
        metadata: &METADATA,
        client: Arc::new(std::sync::Mutex::new(OffRuntimeDrop::new(client))),
        notices,
        ssh_tunnel: None,
        route: Some(route),
        cancel_token,
        cancel_tls,
        active_query: Arc::new(std::sync::RwLock::new(None)),
        cancel_state: Arc::default(),
        selected_schema,
    })
}

type Established = (Client, Option<MakeTlsConnector>, StreamRoute);

fn connect_form(
    params: &PostgresConnectParams<'_>,
    egress_policy: &EgressTlsPolicy,
    dialer: Arc<dyn StreamDialer>,
    via_tunnel: bool,
    notices: &NoticeBuffer,
) -> Result<Established, DbError> {
    enforce_verified_tls(egress_policy, params.ssl_mode, params.host, via_tunnel)
        .map_err(DbError::from)?;
    let ssl_mode = parse_pg_sslmode(params.ssl_mode);
    let conn_string = final_keyword_conn_string(params, ssl_mode);
    enforce_stack_ssl_mode(egress_policy, &conn_string, ssl_mode.protocol_sslmode())
        .map_err(DbError::from)?;

    let route = StreamRoute::new(dialer, params.host.to_string(), params.port);
    let (client, cancel_tls) = connect_over_route(
        &conn_string,
        ssl_mode,
        params.tls_files,
        notices,
        &route,
        |error| format_pg_error(error, params.host, params.port),
    )?;
    Ok((client, cancel_tls, route))
}

fn connect_uri(
    base_uri: &str,
    password: Option<&str>,
    egress_policy: &EgressTlsPolicy,
    dialer: Arc<dyn StreamDialer>,
    via_tunnel: bool,
    notices: &NoticeBuffer,
) -> Result<Established, DbError> {
    let uri = with_client_identity(&inject_password_into_pg_uri(base_uri, password));
    enforce_postgres_uri_form(egress_policy, &uri).map_err(DbError::from)?;
    let ssl_mode = parse_uri_ssl_mode(&uri);
    let uri = with_protocol_sslmode(&uri);
    let (uri, tls_files) = take_uri_tls_files(&uri);
    enforce_stack_ssl_mode(egress_policy, &uri, ssl_mode.protocol_sslmode())
        .map_err(DbError::from)?;

    let (host, port) = single_tcp_target(&uri)?;
    enforce_verified_tls(egress_policy, ssl_mode_name(ssl_mode), &host, via_tunnel)
        .map_err(DbError::from)?;
    let route = StreamRoute::new(dialer, host, port);
    let (client, cancel_tls) =
        connect_over_route(&uri, ssl_mode, &tls_files, notices, &route, |error| {
            format_pg_uri_error(error, base_uri)
        })?;
    Ok((client, cancel_tls, route))
}

/// The `sslmode` a URI carries, as the connection stack will read it.
fn parse_uri_ssl_mode(uri: &str) -> PgSslMode {
    uri.split_once('?')
        .and_then(|(_, query)| {
            query
                .split('&')
                .filter_map(|pair| pair.split_once('='))
                .filter(|(name, _)| {
                    percent_decode_parameter_name(name).as_deref() == Some("sslmode")
                })
                .map(|(_, value)| parse_pg_sslmode(value))
                .next_back()
        })
        .unwrap_or(PgSslMode::Prefer)
}

fn ssl_mode_name(mode: PgSslMode) -> &'static str {
    match mode {
        PgSslMode::Disable => "disable",
        PgSslMode::Prefer => "prefer",
        PgSslMode::Require => "require",
        PgSslMode::VerifyCa => "verify-ca",
        PgSslMode::VerifyFull => "verify-full",
    }
}

/// The one TCP host and port a URI names. A provided stream leads to one
/// target, so a URI that lists several hosts or a unix socket is refused.
fn single_tcp_target(uri: &str) -> Result<(String, u16), DbError> {
    let config: postgres::Config = uri.parse().map_err(|error: postgres::Error| {
        DbError::InvalidProfile(format!("the connection URI cannot be read: {error}"))
    })?;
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

/// Dials the route and negotiates, retrying without TLS only for `prefer`
/// when the TLS negotiation itself failed.
fn connect_over_route(
    conn_string: &str,
    ssl_mode: PgSslMode,
    files: &PgTlsFiles,
    notices: &NoticeBuffer,
    route: &StreamRoute,
    map_error: impl Fn(&postgres::Error) -> DbError,
) -> Result<(Client, Option<MakeTlsConnector>), DbError> {
    let config = client_config(conn_string, notices).map_err(|error| map_error(&error))?;
    // One provided stream is one attempt, and its host may not resolve here.
    let limit = config.get_connect_timeout().copied();
    let plaintext = || {
        let stream = route.open()?;
        let config = config.clone();
        connect_limit::within(limit, move || config.connect_raw(stream, NoTls))?
            .map(|client| (client, None))
            .map_err(|error| map_error(&error))
    };
    if ssl_mode == PgSslMode::Disable {
        return plaintext();
    }

    let tls = MakeTlsConnector::new(build_tls_connector(ssl_mode.tls_verification(), files)?);
    let stream = route.open()?;
    let connector =
        MakeTlsConnect::<RegisteredStream>::make_tls_connect(&mut tls.clone(), &route.host)
            .map_err(|error| DbError::connection_failed(format!("TLS setup failed: {error}")))?;
    let config = config.clone();
    match connect_limit::within(limit, move || config.connect_raw(stream, connector))? {
        Ok(client) => Ok((client, Some(tls))),
        Err(error) if ssl_mode == PgSslMode::Prefer && is_tls_negotiation_failure(&error) => {
            log::info!("[SSL] TLS negotiation failed ({error}), retrying without TLS (prefer)");
            plaintext()
        }
        Err(error) => Err(map_error(&error)),
    }
}
