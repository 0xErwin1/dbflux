//! Files a connection names by path that a copy to a linked machine carries
//! as content (C5).
//!
//! A profile's SSH private key and TLS root CA, client certificate and client
//! key are paths on the computer that wrote the profile. Copied to a machine
//! they would be paths on a computer that does not have those files, so the
//! copy reads each file and sends its content as a secret named after the
//! file's kind; the machine keeps the content in its encrypted store and the
//! profile keeps a reference, not the path.
//!
//! This module is the one place that knows which profile fields are such
//! paths, so the desktop that reads them and the daemon that replaces them
//! agree on the list and no caller names a driver.

use std::path::{Path, PathBuf};

use super::profile::{DbConfig, SshAuthMethod, SshTunnelConfig};

#[cfg(test)]
mod tests;

/// The most a carried file may hold. It is the encrypted store's limit for one
/// entry, so a file that fits here fits the store.
pub const MAX_CARRIED_FILE_BYTES: usize = 64 * 1024;

/// A file a profile names that travels as content.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum CarriedFileKind {
    /// The private key an SSH tunnel authenticates with.
    SshPrivateKey,
    /// The client private key of mutual TLS.
    TlsClientKey,
    /// The client certificate of mutual TLS.
    TlsClientCert,
    /// The root CA the server's certificate chains to.
    TlsRootCa,
    /// The CA an HTTPS proxy's certificate chains to. The proxy names it, not
    /// the connection config, so no `DbConfig` accessor has a place for it.
    ProxyCa,
}

impl CarriedFileKind {
    pub const ALL: [CarriedFileKind; 5] = [
        Self::SshPrivateKey,
        Self::TlsClientKey,
        Self::TlsClientCert,
        Self::TlsRootCa,
        Self::ProxyCa,
    ];

    /// The name the content travels under as a copy secret and is kept under
    /// in the machine's store.
    pub fn secret_name(self) -> &'static str {
        match self {
            Self::SshPrivateKey => "ssh_private_key",
            Self::TlsClientKey => "tls_client_key",
            Self::TlsClientCert => "tls_client_cert",
            Self::TlsRootCa => "tls_root_ca",
            Self::ProxyCa => "proxy_ca",
        }
    }

    pub fn from_secret_name(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|kind| kind.secret_name() == name)
    }

    /// Whether the file holds a private key, which no other user may read.
    pub fn is_private_key(self) -> bool {
        matches!(self, Self::SshPrivateKey | Self::TlsClientKey)
    }
}

/// URI query parameters whose value is a file path.
const URI_FILE_PARAMETERS: [&str; 10] = [
    "sslrootcert",
    "sslcert",
    "sslkey",
    "ssl-ca",
    "ssl-cert",
    "ssl-key",
    "ssl_ca",
    "ssl_cert",
    "tlsCAFile",
    "tlsCertificateKeyFile",
];

fn query_file_parameter(uri: &str) -> Option<String> {
    // The `url` crate drops tabs and line breaks before it reads a key.
    let cleaned: String = uri
        .chars()
        .filter(|character| !matches!(character, '\t' | '\n' | '\r'))
        .collect();
    // `?` separates too: an unencoded one in a password would otherwise hide
    // the first real parameter.
    cleaned
        .split(['?', '&', ';'])
        .skip(1)
        .filter_map(|pair| pair.split_once('='))
        .map(|(key, _)| percent_decoded(key))
        .find(|key| {
            URI_FILE_PARAMETERS
                .iter()
                .any(|known| known.eq_ignore_ascii_case(key))
        })
}

/// ADO.NET and JDBC strings take the key quoted, braced or broken across lines.
fn connection_string_file_parameter(text: &str) -> Option<String> {
    let compact: String = text
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || *character == '=')
        .map(|character| character.to_ascii_lowercase())
        .collect();
    compact
        .contains("trustservercertificateca=")
        .then(|| "TrustServerCertificateCA".to_string())
}

fn percent_decoded(text: &str) -> String {
    let raw = text.as_bytes();
    let mut decoded = Vec::with_capacity(raw.len());
    let mut index = 0;
    while let Some(&byte) = raw.get(index) {
        let escaped = (byte == b'%')
            .then(|| raw.get(index + 1..index + 3))
            .flatten()
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        decoded.push(escaped.unwrap_or(byte));
        index += if escaped.is_some() { 3 } else { 1 };
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn non_blank(path: &str) -> Option<&str> {
    let trimmed = path.trim();
    (!trimmed.is_empty()).then_some(trimmed)
}

/// The root, client certificate and client key slots; a driver may read only some.
type TlsSlots<'a, T> = (Option<&'a T>, Option<&'a T>, Option<&'a T>);
type TlsSlotsMut<'a, T> = (Option<&'a mut T>, Option<&'a mut T>, Option<&'a mut T>);

/// No wildcard arm: a new `DbConfig` variant has to say which files it names.
macro_rules! tls_slots {
    ($config:expr) => {
        match $config {
            DbConfig::Postgres {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            }
            | DbConfig::MySQL {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            }
            | DbConfig::MongoDB {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            }
            | DbConfig::Redis {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            }
            | DbConfig::Redshift {
                ssl_root_cert_path,
                ssl_client_cert_path,
                ssl_client_key_path,
                ..
            } => (
                Some(ssl_root_cert_path),
                Some(ssl_client_cert_path),
                Some(ssl_client_key_path),
            ),
            DbConfig::SqlServer {
                ssl_root_cert_path, ..
            } => (Some(ssl_root_cert_path), None, None),
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::External { .. }
            | DbConfig::Presto { .. } => (None, None, None),
        }
    };
}

impl DbConfig {
    fn tls_file_slot(&self, kind: CarriedFileKind) -> Option<&Option<String>> {
        let (root, cert, key): TlsSlots<'_, Option<String>> = tls_slots!(self);
        match kind {
            CarriedFileKind::TlsRootCa => root,
            CarriedFileKind::TlsClientCert => cert,
            CarriedFileKind::TlsClientKey => key,
            CarriedFileKind::SshPrivateKey | CarriedFileKind::ProxyCa => None,
        }
    }

    fn tls_file_slot_mut(&mut self, kind: CarriedFileKind) -> Option<&mut Option<String>> {
        let (root, cert, key): TlsSlotsMut<'_, Option<String>> = tls_slots!(self);
        match kind {
            CarriedFileKind::TlsRootCa => root,
            CarriedFileKind::TlsClientCert => cert,
            CarriedFileKind::TlsClientKey => key,
            CarriedFileKind::SshPrivateKey | CarriedFileKind::ProxyCa => None,
        }
    }

    /// Whether the config has a place for a file of this kind: a TLS file slot
    /// for the TLS kinds, an inline tunnel that authenticates with a key for
    /// the SSH kind.
    pub fn supports_carried_file(&self, kind: CarriedFileKind) -> bool {
        match kind {
            CarriedFileKind::SshPrivateKey => self.ssh_tunnel().is_some_and(|tunnel| {
                matches!(tunnel.auth_method, SshAuthMethod::PrivateKey { .. })
            }),
            _ => self.tls_file_slot(kind).is_some(),
        }
    }

    /// The path the config names for a file of this kind, `None` when it names
    /// none or only blanks.
    pub fn carried_file_path(&self, kind: CarriedFileKind) -> Option<String> {
        match kind {
            CarriedFileKind::SshPrivateKey => self
                .ssh_tunnel()
                .and_then(SshTunnelConfig::private_key_path)
                .and_then(Path::to_str)
                .and_then(non_blank)
                .map(str::to_string),
            _ => self
                .tls_file_slot(kind)?
                .as_deref()
                .and_then(non_blank)
                .map(str::to_string),
        }
    }

    /// Sets, or with `None` clears, the path of a file of this kind. Returns
    /// whether the config has a place for it.
    pub fn set_carried_file_path(&mut self, kind: CarriedFileKind, path: Option<String>) -> bool {
        match kind {
            CarriedFileKind::SshPrivateKey => {
                let Some(tunnel) = self.ssh_tunnel_mut() else {
                    return false;
                };
                tunnel.set_private_key_path(path.map(PathBuf::from))
            }
            _ => {
                let Some(slot) = self.tls_file_slot_mut(kind) else {
                    return false;
                };
                *slot = path;
                true
            }
        }
    }

    /// The first parameter of the connection URI or string that names a file
    /// (`sslrootcert`, `ssl-ca`, `tlsCAFile`, ...). Such a path sits inside a
    /// string no field accessor reaches, so a copy and a connect refuse it.
    pub fn uri_file_parameter(&self) -> Option<String> {
        match self {
            DbConfig::Postgres { uri, .. }
            | DbConfig::MySQL { uri, .. }
            | DbConfig::MongoDB { uri, .. }
            | DbConfig::Redis { uri, .. }
            | DbConfig::Redshift { uri, .. } => query_file_parameter(uri.as_deref()?),
            DbConfig::SqlServer { uri, .. } => connection_string_file_parameter(uri.as_deref()?),
            DbConfig::SQLite { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::InfluxDB { .. }
            | DbConfig::S3 { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DuckDB { .. }
            | DbConfig::AwsSecrets { .. }
            | DbConfig::External { .. }
            | DbConfig::Presto { .. } => None,
        }
    }

    fn ssh_tunnel_mut(&mut self) -> Option<&mut SshTunnelConfig> {
        match self {
            DbConfig::Postgres { ssh_tunnel, .. }
            | DbConfig::MySQL { ssh_tunnel, .. }
            | DbConfig::MongoDB { ssh_tunnel, .. }
            | DbConfig::Redis { ssh_tunnel, .. }
            | DbConfig::SqlServer { ssh_tunnel, .. }
            | DbConfig::Redshift { ssh_tunnel, .. } => ssh_tunnel.as_mut(),
            _ => None,
        }
    }
}

impl SshTunnelConfig {
    /// The key file the tunnel authenticates with, when it names one.
    pub fn private_key_path(&self) -> Option<&Path> {
        match &self.auth_method {
            SshAuthMethod::PrivateKey { key_path } => key_path
                .as_deref()
                .filter(|path| path.to_str().is_none_or(|text| non_blank(text).is_some())),
            SshAuthMethod::Password => None,
        }
    }

    /// Sets the key file of a key-authenticated tunnel. Returns whether the
    /// tunnel authenticates with a key.
    pub fn set_private_key_path(&mut self, path: Option<PathBuf>) -> bool {
        match &mut self.auth_method {
            SshAuthMethod::PrivateKey { key_path } => {
                *key_path = path;
                true
            }
            SshAuthMethod::Password => false,
        }
    }

    /// Drops the key file the tunnel names. Returns whether it named one.
    pub fn clear_private_key_path(&mut self) -> bool {
        let named = self.private_key_path().is_some();
        self.set_private_key_path(None);
        named
    }
}
