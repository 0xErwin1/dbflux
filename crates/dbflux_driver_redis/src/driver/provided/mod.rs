//! Redis over a stream the caller provides (C1', C6).
//!
//! The daemon reaches a database through a proxy or an SSH tunnel without a
//! local listener, so the driver never dials: it asks the connection's
//! [`StreamDialer`] for a connected stream to the real host and runs the
//! protocol over it, TLS included, with the real host name as the server name,
//! so the certificate is verified against the database and not against the
//! hop. The session is the synchronous [`ProvidedConnection`], which the
//! standalone code paths use like any other connection.
//!
//! Only the standalone topology goes through a stream: a Cluster discovers its
//! other nodes at run time and Sentinel resolves the master from a list of
//! Sentinels, so neither maps to the one host and port a stream leads to.

#[cfg(test)]
mod tests;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use dbflux_core::secrecy::{ExposeSecret, SecretString};
use dbflux_core::{Connection, ConnectionProfile, DbError, StreamDialer};
use redis::{ConnectionAddr, IntoConnectionInfo};
use rustls::pki_types::ServerName;

use super::{
    ExtractedRedisConfig, RedisConnection, RedisTlsCerts, RedisTlsConfig, authenticate,
    detect_topology, extract_redis_config, format_redis_error, redis_ssl_mode_to_config, select_db,
    set_client_name, unconfigured_sentinel_topology, uri_authority_has_credentials,
};
use crate::egress::{EgressTlsPolicy, StrictRefusal, enforce_strict};
use crate::link::{ClientIdentity, ProvidedConnection, StandaloneLink, client_config};
use crate::transport::{ConfiguredTopology, RedisTransport, TopologyProbe};

/// How long the TLS handshake and the session setup may take. The session
/// itself has no deadline afterwards, as a connection the redis crate opens
/// has none.
pub(super) const SETUP_TIMEOUT: Duration = Duration::from_secs(15);

/// Where a session goes and how it logs in.
struct Target {
    host: String,
    port: u16,
    tls: Option<Arc<rustls::ClientConfig>>,
    user: Option<String>,
    password: Option<String>,
    /// The database the URI selects, applied before the profile's own.
    uri_database: Option<i64>,
}

pub(super) fn connect(
    profile: &ConnectionProfile,
    password: Option<&SecretString>,
    dialer: Arc<dyn StreamDialer>,
) -> Result<Box<dyn Connection>, DbError> {
    connect_within(profile, password, dialer, SETUP_TIMEOUT)
}

pub(super) fn connect_within(
    profile: &ConnectionProfile,
    password: Option<&SecretString>,
    dialer: Arc<dyn StreamDialer>,
    timeout: Duration,
) -> Result<Box<dyn Connection>, DbError> {
    let policy = EgressTlsPolicy::from_profile(profile)?;
    enforce_strict(&policy, &profile.config).map_err(DbError::from)?;
    let config = extract_redis_config(&profile.config)?;
    if config.ssh_tunnel.is_some() {
        return Err(DbError::InvalidProfile(
            "the profile still names an SSH tunnel; the transport replaces it, so the caller \
             must take the tunnel out of the profile before connecting"
                .to_string(),
        ));
    }
    if config.topology != ConfiguredTopology::Standalone {
        return Err(topology_not_served());
    }

    let target = resolve_target(&config, password.map(ExposeSecret::expose_secret))?;
    let via = dialer.route().via;
    let stream = dialer.dial(&target.host, target.port)?;
    let tls = match target.tls.clone() {
        Some(client) => Some((client, server_name(&target.host)?)),
        None => None,
    };
    let mut session = ProvidedConnection::open(stream, tls, Some(timeout)).map_err(|error| {
        DbError::connection_failed(format!(
            "Redis session with {} through {via} could not be established: {error}",
            target.host
        ))
    })?;

    let format = |error: &redis::RedisError| format_redis_error(error, &target.host, target.port);
    authenticate(
        &mut session,
        target.user.as_deref(),
        target.password.as_deref(),
    )
    .map_err(|error| format(&error))?;
    if let Some(index) = target.uri_database.filter(|index| *index != 0) {
        redis::cmd("SELECT")
            .arg(index)
            .query::<String>(&mut session)
            .map_err(|error| format(&error))?;
    }
    match detect_topology(&mut session).map_err(|error| format(&error))? {
        TopologyProbe::Standalone => {}
        TopologyProbe::Cluster => return Err(detected(&policy, "Cluster", &target.host)),
        TopologyProbe::SentinelService => {
            return if policy.strict {
                Err(detected(&policy, "Sentinel", &target.host))
            } else {
                Err(unconfigured_sentinel_topology())
            };
        }
    }
    if let Some(index) = config.database {
        select_db(&mut session, index).map_err(|error| format(&error))?;
    }
    set_client_name(&mut session);
    redis::cmd("PING")
        .query::<String>(&mut session)
        .map_err(|error| format(&error))?;
    session.set_timeout(None).map_err(|error| {
        DbError::connection_failed(format!("Redis session could not leave setup: {error}"))
    })?;

    log::info!(
        "[CONNECT] Redis connection established to {} through {via}",
        target.host
    );
    Ok(Box::new(RedisConnection {
        connection: Arc::new(Mutex::new(RedisTransport::Standalone(Arc::new(
            Mutex::new(StandaloneLink::from(session)),
        )))),
        active_database: Mutex::new(config.database),
        _ssh_tunnel: None,
        _transport: Some(dialer),
    }))
}

/// Whether one provided stream can carry this profile: a standalone server,
/// over plain TCP or verified TLS.
pub(super) fn takes_stream(config: &dbflux_core::DbConfig) -> bool {
    // Read as declared, not through `extract_redis_config`: a configuration it
    // rejects must reach the connect that names why.
    let dbflux_core::DbConfig::Redis {
        use_uri,
        tls,
        ssl_mode,
        topology,
        ..
    } = config
    else {
        return true;
    };
    let standalone = matches!(
        topology.as_deref().map(str::trim),
        None | Some("") | Some("standalone")
    );
    // The legacy flag means TLS that trusts any certificate.
    let insecure = ssl_mode.as_deref().map_or(*tls, |mode| mode == "on");
    standalone && (*use_uri || !insecure)
}

fn topology_not_served() -> DbError {
    DbError::NotSupported(
        "a Redis Cluster or Sentinel topology cannot go through a provided stream: its other \
         nodes are found at run time, and a stream leads to the one host and port it was \
         asked for"
            .to_string(),
    )
}

/// The refusal for a server that is not the standalone the profile said.
fn detected(policy: &EgressTlsPolicy, topology: &'static str, host: &str) -> DbError {
    if policy.strict {
        return StrictRefusal::DetectedTopologyNotServed {
            topology,
            host: host.to_string(),
        }
        .into();
    }
    topology_not_served()
}

fn server_name(host: &str) -> Result<ServerName<'static>, DbError> {
    ServerName::try_from(host.to_string()).map_err(|_| {
        DbError::InvalidProfile(format!(
            "'{host}' is not a host name or address a server certificate can be verified against"
        ))
    })
}

/// Reads the host, port, TLS and credentials a profile describes.
fn resolve_target(
    config: &ExtractedRedisConfig,
    password: Option<&str>,
) -> Result<Target, DbError> {
    if config.use_uri {
        return resolve_uri_target(config, password);
    }
    let tls = redis_ssl_mode_to_config(
        config.ssl_mode.as_deref(),
        config.ssl_root_cert_path.as_deref(),
        config.ssl_client_cert_path.as_deref(),
        config.ssl_client_key_path.as_deref(),
    )
    .map_err(DbError::InvalidProfile)?;
    Ok(Target {
        host: config.host.clone(),
        port: config.port,
        tls: tls_client(&tls)?,
        user: config.user.clone(),
        password: password.map(str::to_string),
        uri_database: None,
    })
}

fn resolve_uri_target(
    config: &ExtractedRedisConfig,
    password: Option<&str>,
) -> Result<Target, DbError> {
    let uri = config.uri.as_deref().unwrap_or_default();
    let info = uri.into_connection_info().map_err(|error| {
        DbError::InvalidProfile(format!("The Redis URI cannot be read: {error}"))
    })?;
    let (host, port, secure, insecure) = match info.addr {
        ConnectionAddr::Tcp(host, port) => (host, port, false, false),
        ConnectionAddr::TcpTls {
            host,
            port,
            insecure,
            ..
        } => (host, port, true, insecure),
        _ => {
            return Err(DbError::NotSupported(
                "a Redis URI that is not a TCP connection cannot go through a provided stream"
                    .to_string(),
            ));
        }
    };
    if insecure {
        return Err(insecure_tls());
    }
    let tls = if secure {
        // A URI carries no certificates; the profile's own paths add them.
        let tls = redis_ssl_mode_to_config(
            Some("verify"),
            config.ssl_root_cert_path.as_deref(),
            config.ssl_client_cert_path.as_deref(),
            config.ssl_client_key_path.as_deref(),
        )
        .map_err(DbError::InvalidProfile)?;
        tls_client(&tls)?
    } else {
        None
    };
    let has_credentials = uri_authority_has_credentials(uri);
    let (user, password) = if has_credentials {
        (info.redis.username, info.redis.password)
    } else {
        (config.user.clone(), password.map(str::to_string))
    };
    Ok(Target {
        host,
        port,
        tls,
        user,
        password,
        uri_database: Some(info.redis.db),
    })
}

fn insecure_tls() -> DbError {
    DbError::NotSupported(
        "a provided stream carries plain TCP or TLS with the server certificate verified; \
         TLS that trusts any certificate is not available over it"
            .to_string(),
    )
}

fn tls_client(tls: &RedisTlsConfig) -> Result<Option<Arc<rustls::ClientConfig>>, DbError> {
    match tls {
        RedisTlsConfig::Plain => Ok(None),
        RedisTlsConfig::TlsInsecure => Err(insecure_tls()),
        RedisTlsConfig::TlsVerify(RedisTlsCerts {
            client_tls,
            root_cert,
        }) => client_config(
            root_cert.as_deref(),
            client_tls.as_ref().map(|files| ClientIdentity {
                certificate_pem: &files.client_cert,
                private_key_pem: &files.client_key,
            }),
        )
        .map(Some)
        .map_err(DbError::InvalidProfile),
    }
}
