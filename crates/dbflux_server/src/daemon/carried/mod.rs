//! The files a copy carried as content, at connect time (C5).
//!
//! A copy puts an SSH private key and TLS files into the encrypted store and
//! leaves the profile a store reference. When the profile connects, the
//! egress planner ([`super::transport`]) asks this module for the content:
//!
//! | Field | How the consumer receives it |
//! |---|---|
//! | SSH private key | in memory: `userauth_pubkey_memory`, never a file |
//! | Proxy CA certificate | in memory: a trust anchor of the proxy hop's TLS |
//! | TLS root CA, client certificate, client key | a path: the PostgreSQL, MySQL and SQL Server drivers take file paths, so the content is written to a private directory ([`files`]) for the life of the connection |
//!
//! A file the operator named on the server itself is opened by its resolved
//! path, after the [`local_path`] checks. Nothing here logs or prints content.

use std::io;
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use dbflux_core::{
    CarriedFileKind, ConnectionProfile, DbError, EgressFailure, ProvidedStream, StreamDialer,
    TransportKind, TransportRoute,
};
use secrecy::{ExposeSecret, SecretString};

use crate::store::{SecretStoreHandle, StoreError, secrets_locked_message};

pub(crate) mod files;
pub(crate) mod local_path;
#[cfg(test)]
mod tests;

pub(crate) use files::{CarriedRoot, MaterializedFiles};

const DIRECT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// The content a profile's store references hold, read for one connection.
#[derive(Default)]
pub(crate) struct CarriedContent {
    pub(crate) ssh_private_key: Option<SecretString>,
    /// Trusted in memory for the proxy hop, never written to a file.
    pub(crate) proxy_ca: Option<SecretString>,
    tls: Vec<(CarriedFileKind, SecretString)>,
}

impl CarriedContent {
    /// Reads what the profile references. A profile with no reference reads
    /// nothing, so a locked store refuses only the profiles that need it.
    pub(crate) fn load(
        store: &SecretStoreHandle,
        profile: &ConnectionProfile,
    ) -> Result<Self, EgressFailure> {
        let mut content = Self::default();
        for kind in CarriedFileKind::ALL {
            if !profile.value_refs.contains_key(kind.secret_name()) {
                continue;
            }
            let value = store
                .get(&profile.id.to_string(), kind.secret_name())
                .map_err(|error| match secrets_locked_message(&error) {
                    Some(refusal) => EgressFailure::SecretsLocked(refusal),
                    None => match error {
                        StoreError::NotFound { .. } => EgressFailure::Failed(format!(
                            "the store holds no '{}' for this profile, which it references",
                            kind.secret_name()
                        )),
                        other => EgressFailure::Failed(format!(
                            "cannot read the profile's '{}' from the store: {other}",
                            kind.secret_name()
                        )),
                    },
                })?;
            match kind {
                CarriedFileKind::SshPrivateKey => content.ssh_private_key = Some(value),
                CarriedFileKind::ProxyCa => content.proxy_ca = Some(value),
                tls => content.tls.push((tls, value)),
            }
        }
        Ok(content)
    }

    /// The profile to connect with: every carried TLS file written to a
    /// private directory and named by its path, and every path that stayed a
    /// server-local one checked again. Returns the files, which the caller
    /// keeps for as long as the connection lives.
    pub(crate) fn prepare(
        &self,
        profile: &ConnectionProfile,
        root: &CarriedRoot,
        directories: &local_path::DaemonDirectories,
    ) -> Result<(ConnectionProfile, Option<MaterializedFiles>), EgressFailure> {
        let mut prepared = self.with_checked_server_files(profile, directories)?;
        if self.tls.is_empty() {
            return Ok((prepared, None));
        }

        let wanted: Vec<(CarriedFileKind, &str)> = self
            .tls
            .iter()
            .map(|(kind, value)| (*kind, value.expose_secret()))
            .collect();
        let files = root.materialize(&wanted).map_err(EgressFailure::Failed)?;
        for (kind, path) in files.paths() {
            let named = path.to_str().ok_or_else(|| {
                EgressFailure::Failed("a carried file's path is not valid UTF-8".to_string())
            })?;
            if !prepared
                .config
                .set_carried_file_path(*kind, Some(named.to_string()))
            {
                return Err(EgressFailure::Unverifiable(format!(
                    "the profile's driver reads no {}, so the content it references has nowhere \
                     to go",
                    kind.secret_name()
                )));
            }
        }
        Ok((prepared, Some(files)))
    }

    /// The profile with every path that stayed a server-local one checked
    /// again and replaced, in memory only, by the file the check looked at, so
    /// that a link repointed afterwards is not followed.
    fn with_checked_server_files(
        &self,
        profile: &ConnectionProfile,
        directories: &local_path::DaemonDirectories,
    ) -> Result<ConnectionProfile, EgressFailure> {
        if let Some(parameter) = profile.config.uri_file_parameter() {
            return Err(EgressFailure::Unverifiable(format!(
                "the profile's connection URI names the file parameter '{parameter}', a path the \
                 daemon cannot check"
            )));
        }
        let mut checked = profile.clone();
        for kind in CarriedFileKind::ALL {
            let carried = match kind {
                CarriedFileKind::SshPrivateKey => self.ssh_private_key.is_some(),
                tls => self.tls.iter().any(|(held, _)| *held == tls),
            };
            if carried {
                continue;
            }
            let Some(path) = profile.config.carried_file_path(kind) else {
                continue;
            };
            let refused = |reason: String| {
                EgressFailure::Unverifiable(format!(
                    "the profile's {} {reason}",
                    kind.secret_name()
                ))
            };
            let resolved =
                local_path::validate_server_local(directories, kind, &path).map_err(refused)?;
            let resolved = resolved
                .to_str()
                .ok_or_else(|| refused(format!("'{path}' resolves to a path that is not UTF-8")))?;
            checked
                .config
                .set_carried_file_path(kind, Some(resolved.to_string()));
        }
        Ok(checked)
    }
}

/// Dials the target itself. A connection that has files to keep alive goes
/// through a dialer even when it has no hop, because the dialer is what the
/// connection holds for as long as it lives.
#[derive(Debug, Default)]
pub(crate) struct DirectDialer;

impl StreamDialer for DirectDialer {
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        let addresses = (host, port).to_socket_addrs().map_err(|error| {
            DbError::connection_failed(format!("cannot resolve {host}:{port}: {error}"))
        })?;
        let mut last: Option<io::Error> = None;
        for address in addresses {
            match TcpStream::connect_timeout(&address, DIRECT_CONNECT_TIMEOUT) {
                Ok(stream) => {
                    stream.set_nodelay(true).ok();
                    return Ok(ProvidedStream::Tcp(stream));
                }
                Err(error) => last = Some(error),
            }
        }
        Err(DbError::connection_failed(match last {
            Some(error) => format!("cannot connect to {host}:{port}: {error}"),
            None => format!("{host}:{port} resolved to no address"),
        }))
    }

    fn route(&self) -> TransportRoute {
        TransportRoute {
            kind: TransportKind::Direct,
            via: "direct".to_string(),
        }
    }
}

/// A dialer that keeps a connection's materialized files until the connection
/// drops it.
pub(crate) struct LeasedDialer {
    inner: Arc<dyn StreamDialer>,
    // Declared after `inner`, so the hop closes before its files go.
    _files: MaterializedFiles,
}

impl LeasedDialer {
    pub(crate) fn new(inner: Option<Arc<dyn StreamDialer>>, files: MaterializedFiles) -> Self {
        Self {
            inner: inner.unwrap_or_else(|| Arc::new(DirectDialer) as Arc<dyn StreamDialer>),
            _files: files,
        }
    }
}

impl std::fmt::Debug for LeasedDialer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("LeasedDialer")
            .field("route", &self.inner.route())
            .finish()
    }
}

impl StreamDialer for LeasedDialer {
    fn dial(&self, host: &str, port: u16) -> Result<ProvidedStream, DbError> {
        self.inner.dial(host, port)
    }

    fn route(&self) -> TransportRoute {
        self.inner.route()
    }

    fn failure(&self) -> Option<String> {
        self.inner.failure()
    }

    fn close(&self) {
        self.inner.close();
    }
}
