//! MySQL and MariaDB over a stream the caller provides (C1', C6).
//!
//! Each session the driver holds (the catalog one, the query one, and the one
//! a `KILL QUERY` is sent on) asks the connection's [`StreamDialer`] for a
//! stream to the real host and runs the protocol over it. The crate's `Opts`
//! still name the real host, so `VERIFY_IDENTITY` checks the certificate
//! against the database and not against the hop.

#[cfg(test)]
mod tests;

use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{
    Connection, ConnectionProfile, DbError, ProvidedStream, StreamDialer, TransportKind,
};
use mysql::prelude::*;
use mysql::{Conn, Opts};

use super::{
    MysqlConnection, MysqlDriver, QueryConnState, build_mysql_opts, egress_tls,
    extract_mysql_config, format_mysql_error, format_mysql_setup_error, initial_database_from_opts,
    is_tls_negotiation_failure, time_limits,
};

/// Where a session is dialled: the dialer and the real target. Kept by the
/// connection, so a cancel opens its session the same way.
#[derive(Clone)]
pub(super) struct StreamRoute {
    dialer: Arc<dyn StreamDialer>,
    host: String,
    port: u16,
}

impl StreamRoute {
    fn new(dialer: Arc<dyn StreamDialer>, host: &str, port: u16) -> Self {
        Self {
            dialer,
            host: host.to_string(),
            port,
        }
    }

    /// Opens a session with `opts` over a new stream. The opts' host is what
    /// the server certificate is verified against.
    pub(super) fn open(&self, opts: Opts) -> Result<Conn, DbError> {
        let stream = self.dialer.dial(&self.host, self.port)?;
        let opened = match stream {
            ProvidedStream::Tcp(stream) => Conn::new_with_tcp_stream(opts, stream),
            #[cfg(unix)]
            ProvidedStream::Unix(stream) => Conn::new_with_unix_stream(opts, stream),
        };
        opened.map_err(|error| format_mysql_error(&error, &self.host, self.port))
    }
}

/// An established session and the options it was made with.
struct Session {
    opts: Opts,
    conn: Conn,
}

/// Connects `profile` through `dialer`.
pub(super) fn connect(
    driver: &MysqlDriver,
    profile: &ConnectionProfile,
    password: Option<&SecretString>,
    dialer: Arc<dyn StreamDialer>,
) -> Result<Box<dyn Connection>, DbError> {
    let config = extract_mysql_config(&profile.config)?;
    let egress_policy = egress_tls::EgressTlsPolicy::from_profile(profile)?;
    if config.ssh_tunnel.is_some() {
        return Err(DbError::InvalidProfile(
            "the profile still names an SSH tunnel; the transport replaces it, so the caller \
             must take the tunnel out of the profile before connecting"
                .to_string(),
        ));
    }
    if config.use_uri {
        return Err(DbError::NotSupported(
            "a connection URI profile cannot go through a provided stream: the URI carries no \
             verified TLS settings, so copy the profile as host, port and ssl-mode fields"
                .to_string(),
        ));
    }
    let via_tunnel = dialer.route().kind == TransportKind::SshTunnel;
    egress_tls::enforce_verified_tls_over_stream(
        &egress_policy,
        &config.ssl_mode,
        &config.host,
        via_tunnel,
    )
    .map_err(DbError::from)?;

    let route = StreamRoute::new(dialer, &config.host, config.port);
    let password = password.map(ExposeSecret::expose_secret);
    log::info!(
        "Connecting to MySQL at {}:{} through {} (database: {:?}, ssl: {})",
        config.host,
        config.port,
        route.dialer.route().via,
        config.database,
        config.ssl_mode
    );

    let catalog = open_session(&route, &config, password, driver.connect_limit)?;
    time_limits::lift_read_timeout(&catalog.conn)?;
    log::info!("[CONNECT] Catalog connection established");
    let mut query = route.open(catalog.opts.clone())?;
    let query_connection_id: u64 = query
        .query_first("SELECT CONNECTION_ID()")
        .map_err(|error| format_mysql_setup_error(&error, &config.host, config.port))?
        .unwrap_or(0);
    time_limits::lift_read_timeout(&query)?;
    log::info!("[CONNECT] Query connection established (id: {query_connection_id})");

    let initial_database = initial_database_from_opts(&catalog.opts);
    Ok(Box::new(MysqlConnection {
        catalog_conn: Arc::new(Mutex::new(catalog.conn)),
        query_conn: Mutex::new(QueryConnState {
            conn: query,
            current_database: initial_database,
            table_locks_possible: false,
        }),
        ssh_catalog_tunnel: None,
        ssh_query_tunnel: None,
        route: Some(route),
        query_connection_id,
        kill_opts: catalog.opts,
        cancelled: Arc::new(AtomicBool::new(false)),
        kind: driver.kind,
    }))
}

/// Opens the first session. In `PREFERRED` mode TLS is tried first and the
/// session falls back to clear text only when the TLS negotiation itself
/// failed, as on a direct connection; every other mode runs as configured.
fn open_session(
    route: &StreamRoute,
    config: &super::ExtractedMysqlConfig,
    password: Option<&str>,
    connect_limit: Duration,
) -> Result<Session, DbError> {
    let build = |mode: &str| {
        time_limits::bounded(
            build_mysql_opts(
                &config.host,
                config.port,
                &config.user,
                config.database.as_deref(),
                password,
                mode,
                &config.ssl_paths,
            ),
            connect_limit,
        )
    };
    let attempt = |mode: &str| {
        let opts = build(mode);
        route.open(opts.clone()).map(|conn| Session { opts, conn })
    };
    if config.ssl_mode != "PREFERRED" {
        return attempt(&config.ssl_mode);
    }
    match first_attempt(route, build("PREFERRED")) {
        Ok(session) => Ok(session),
        Err(AttemptError::Negotiation(error)) => {
            log::info!("[SSL] TLS negotiation failed ({error}), falling back to non-SSL");
            attempt("DISABLED")
        }
        Err(AttemptError::Other(error)) => Err(error),
    }
}

enum AttemptError {
    /// The TLS negotiation failed, which `PREFERRED` answers with clear text.
    Negotiation(String),
    Other(DbError),
}

fn first_attempt(route: &StreamRoute, opts: Opts) -> Result<Session, AttemptError> {
    let stream = route
        .dialer
        .dial(&route.host, route.port)
        .map_err(AttemptError::Other)?;
    let opened = match stream {
        ProvidedStream::Tcp(stream) => Conn::new_with_tcp_stream(opts.clone(), stream),
        #[cfg(unix)]
        ProvidedStream::Unix(stream) => Conn::new_with_unix_stream(opts.clone(), stream),
    };
    match opened {
        Ok(conn) => Ok(Session { opts, conn }),
        Err(error) if is_tls_negotiation_failure(&error) => {
            Err(AttemptError::Negotiation(error.to_string()))
        }
        Err(error) => Err(AttemptError::Other(format_mysql_error(
            &error,
            &route.host,
            route.port,
        ))),
    }
}
