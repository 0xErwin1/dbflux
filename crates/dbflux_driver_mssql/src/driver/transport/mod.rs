//! SQL Server over a stream the caller provides (C1', C6).
//!
//! The daemon reaches a database through an SSH tunnel or a proxy without a
//! local listener, so the driver never dials: it asks the connection's
//! [`StreamDialer`] for a connected stream to the real host and runs the
//! protocol over it, TLS included. The client is configured with the real
//! host name, so the certificate is verified against the database and not
//! against the hop. A reconnect and the `KILL` connection that cancels a
//! statement open their streams the same way.

#[cfg(test)]
mod tests;

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{Connection, ConnectionProfile, DbError, ProvidedStream, StreamDialer};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;

use super::egress::{EgressTlsPolicy, enforce_verified_form, enforce_verified_uri};
use super::{
    MssqlConnectParams, build_mssql_connection, build_tiberius_config, enable_tcp_keepalive,
    establish_mssql_session, establish_session_mapping, extract_mssql_config,
    format_mssql_uri_error, inject_password_into_mssql_uri, parse_mssql_url,
    parse_uri_query_params, resolve_session_database, split_mssql_uri,
};

/// The route a connection was made over: where to dial and what to ask the
/// dialer for. Kept by the connection, so a reconnect and a cancel travel the
/// same way.
#[derive(Clone)]
pub(crate) struct StreamRoute {
    dialer: Arc<dyn StreamDialer>,
    host: String,
    port: u16,
}

impl StreamRoute {
    pub(crate) fn new(dialer: Arc<dyn StreamDialer>, host: String, port: u16) -> Self {
        Self { dialer, host, port }
    }

    /// Asks the dialer for a stream to the real host and registers it with
    /// the runtime that is running. The dial blocks the calling thread, which
    /// on a connection's own single-threaded runtime is the one thread that
    /// would otherwise be waiting for it.
    pub(crate) fn open_session_stream(&self) -> io::Result<SessionStream> {
        let stream = self
            .dialer
            .dial(&self.host, self.port)
            .map_err(|error| io::Error::other(error.to_string()))?;
        SessionStream::from_provided(stream)
    }

    fn via(&self) -> String {
        self.dialer.route().via
    }
}

/// The byte stream a session runs over: a socket of its own, or a
/// [`ProvidedStream`] registered with the runtime.
pub(crate) enum SessionStream {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl SessionStream {
    /// Must run inside the runtime that will poll the stream: a tokio socket
    /// is registered with the runtime it is created in.
    fn from_provided(stream: ProvidedStream) -> io::Result<Self> {
        stream.set_nonblocking(true)?;
        stream.set_read_timeout(None)?;
        stream.set_write_timeout(None)?;
        match stream {
            ProvidedStream::Tcp(tcp) => {
                tcp.set_nodelay(true)?;
                enable_tcp_keepalive(&tcp)?;
                Ok(Self::Tcp(TcpStream::from_std(tcp)?))
            }
            #[cfg(unix)]
            ProvidedStream::Unix(unix) => Ok(Self::Unix(tokio::net::UnixStream::from_std(unix)?)),
        }
    }
}

impl AsyncRead for SessionStream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_read(context, buffer),
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_read(context, buffer),
        }
    }
}

impl AsyncWrite for SessionStream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write(context, buffer),
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_write(context, buffer),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(context),
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_flush(context),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(context),
            #[cfg(unix)]
            Self::Unix(stream) => Pin::new(stream).poll_shutdown(context),
        }
    }
}

/// The strict gate of a connection, without dialling anything.
pub(crate) fn preflight(profile: &ConnectionProfile) -> Result<(), DbError> {
    let policy = EgressTlsPolicy::from_profile(profile)?;
    let config = extract_mssql_config(&profile.config)?;
    if config.use_uri {
        enforce_verified_uri(&policy, config.uri.as_deref().unwrap_or(""))
    } else {
        enforce_verified_form(
            &policy,
            &config.ssl_mode,
            config.trust_server_certificate,
            &config.host,
        )
    }
    .map_err(DbError::from)
}

/// Connects `profile` through `dialer`.
pub(crate) fn connect(
    profile: &ConnectionProfile,
    password: Option<&SecretString>,
    dialer: Arc<dyn StreamDialer>,
) -> Result<Box<dyn Connection>, DbError> {
    let egress_policy = EgressTlsPolicy::from_profile(profile)?;
    let config = extract_mssql_config(&profile.config)?;
    if config.ssh_tunnel.is_some() {
        return Err(DbError::InvalidProfile(
            "the profile still names an SSH tunnel; the transport replaces it, so the caller \
             must take the tunnel out of the profile before connecting"
                .to_string(),
        ));
    }
    let password = password.map(ExposeSecret::expose_secret);

    if config.use_uri {
        return connect_uri(
            config.uri.as_deref().unwrap_or(""),
            password,
            &egress_policy,
            dialer,
        );
    }
    enforce_verified_form(
        &egress_policy,
        &config.ssl_mode,
        config.trust_server_certificate,
        &config.host,
    )
    .map_err(DbError::from)?;
    if config
        .instance
        .as_deref()
        .is_some_and(|name| !name.is_empty())
    {
        return Err(named_instance_refusal());
    }

    let tiberius_config = build_tiberius_config(&MssqlConnectParams {
        host: &config.host,
        port: config.port,
        user: &config.user,
        password: password.unwrap_or(""),
        database: config.database.as_deref(),
        instance: None,
        ssl_mode: &config.ssl_mode,
        trust_server_certificate: config.trust_server_certificate,
        ssl_root_cert_path: config.ssl_root_cert_path.as_deref(),
    });
    let route = StreamRoute::new(dialer, config.host.clone(), config.port);
    let via = route.via();
    let established =
        establish_mssql_session(tiberius_config, &config.host, config.port, Some(route))?;
    log::info!(
        "[CONNECT] SQL Server connection established through {via} (spid: {})",
        established.spid
    );

    let database = resolve_session_database(established.database.clone(), config.database);
    Ok(Box::new(build_mssql_connection(
        established,
        database,
        None,
    )))
}

fn connect_uri(
    base_uri: &str,
    password: Option<&str>,
    egress_policy: &EgressTlsPolicy,
    dialer: Arc<dyn StreamDialer>,
) -> Result<Box<dyn Connection>, DbError> {
    let uri = inject_password_into_mssql_uri(base_uri, password);
    enforce_verified_uri(egress_policy, &uri).map_err(DbError::from)?;
    if !(uri.starts_with("sqlserver://") || uri.starts_with("mssql://")) {
        return Err(DbError::NotSupported(
            "an ADO.NET or JDBC connection string does not expose the one host and port a \
             provided stream leads to; use a sqlserver:// or mssql:// URL, or the host and port \
             fields"
                .to_string(),
        ));
    }
    let parsed = split_mssql_uri(&uri).map_err(|error| format_mssql_uri_error(&error, base_uri))?;
    let query = parse_uri_query_params(parsed.params);
    let instance = query
        .instance_from_query
        .or(parsed.instance_from_host)
        .filter(|name| !name.is_empty());
    if instance.is_some() {
        return Err(named_instance_refusal());
    }
    let host = parsed.host.to_string();
    let port = parsed.explicit_port.unwrap_or(1433);
    let tiberius_config =
        parse_mssql_url(&uri).map_err(|error| format_mssql_uri_error(&error, base_uri))?;

    let route = StreamRoute::new(dialer, host, port);
    let via = route.via();
    let established = establish_session_mapping(tiberius_config, Some(route), |error| {
        format_mssql_uri_error(error, base_uri)
    })?;
    log::info!(
        "[CONNECT] SQL Server connection established through {via} (spid: {})",
        established.spid
    );

    let database = established.database.clone();
    Ok(Box::new(build_mssql_connection(
        established,
        database,
        None,
    )))
}

fn named_instance_refusal() -> DbError {
    DbError::NotSupported(
        "a named SQL Server instance is found through the SQL Browser service over UDP, which \
         cannot go through a provided stream; give the instance's TCP port instead"
            .to_string(),
    )
}
