//! Strict egress TLS for Redis (C1'): verified TLS only, standalone only.
//!
//! The policy is carried by the profile's `connection_settings` — the
//! connection parameters the headless/daemon path sets when it declares or
//! copies a profile. The desktop connection form never offers these keys, so
//! the desktop defaults (including `ssl_mode = off` and the legacy `tls`
//! flag) are unchanged.
//!
//! The driver's `ssl_mode` has three values: `off` (plain TCP), `on` (TLS that
//! trusts any certificate) and `verify` (TLS with the certificate chain and the
//! host name verified, against the system roots or a custom root CA). Strict
//! egress accepts `verify` only. A custom root CA is allowed, because it adds
//! trust anchors and removes no check. There is no bastion-loopback exception:
//! a driver that takes the gate always verifies.
//!
//! Strict egress serves the standalone topology only. A Cluster discovers its
//! other nodes at run time and Sentinel resolves the master from a list of
//! Sentinels; neither can be reached through the single stream a hop provides,
//! and a node found at run time cannot be verified against a name the operator
//! approved.

use dbflux_core::{ConnectionProfile, DbConfig, DbError};
use dbflux_ssh::{InvalidHostKeyPin, parse_host_key_pin};
use redis::{ConnectionAddr, IntoConnectionInfo};

#[cfg(test)]
mod tests;

/// `connection_settings` key that opts a profile into verified-TLS-only
/// egress (C1'). The headless/daemon path sets it to `"true"`; every
/// connection that would not verify the server then refuses.
pub const STRICT_EGRESS_TLS_SETTING: &str = "egress_tls";

/// `connection_settings` key that carries the pinned host key of the SSH
/// bastion (C1): a `SHA256:<base64>` fingerprint, as `ssh-keygen -lf` prints
/// it. When set, a tunnel the driver opens itself connects only to a bastion
/// that presents exactly that key. A malformed value refuses the connection.
///
/// Must stay identical to the other drivers' key.
pub const SSH_HOST_KEY_PIN_SETTING: &str = "ssh_host_key_pin";

/// The egress TLS policy one connection runs under.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct EgressTlsPolicy {
    /// Verified TLS only, standalone topology only.
    pub(crate) strict: bool,
}

/// A connection setting the egress policy reads, with a value it refuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum EgressSettingError {
    /// A flag whose value is neither `true` nor `false` in any case.
    NotBoolean { key: &'static str, value: String },
    /// A pinned SSH host key that is not a `SHA256:` fingerprint.
    MalformedHostKeyPin(InvalidHostKeyPin),
}

impl std::fmt::Display for EgressSettingError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EgressSettingError::NotBoolean { key, value } => write!(
                formatter,
                "the connection setting '{key}' must be 'true' or 'false' (in any case), but it \
                 is '{value}'"
            ),
            EgressSettingError::MalformedHostKeyPin(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for EgressSettingError {}

impl From<EgressSettingError> for DbError {
    fn from(error: EgressSettingError) -> Self {
        DbError::InvalidProfile(error.to_string())
    }
}

impl EgressTlsPolicy {
    /// Reads the policy from the profile's connection settings. An absent key
    /// keeps the desktop default. A flag that is present must be `true` or
    /// `false` in any case: any other spelling refuses the connection instead
    /// of silently staying non-strict.
    pub(crate) fn from_profile(profile: &ConnectionProfile) -> Result<Self, EgressSettingError> {
        let strict = match profile
            .connection_settings
            .as_ref()
            .and_then(|settings| settings.get(STRICT_EGRESS_TLS_SETTING))
        {
            None => false,
            Some(value) if value.eq_ignore_ascii_case("true") => true,
            Some(value) if value.eq_ignore_ascii_case("false") => false,
            Some(value) => {
                return Err(EgressSettingError::NotBoolean {
                    key: STRICT_EGRESS_TLS_SETTING,
                    value: value.clone(),
                });
            }
        };
        Ok(Self { strict })
    }
}

/// The pinned SSH host key the profile carries, in canonical form, or `None`
/// when it carries none.
pub(crate) fn host_key_pin_from_profile(
    profile: &ConnectionProfile,
) -> Result<Option<String>, EgressSettingError> {
    profile
        .connection_settings
        .as_ref()
        .and_then(|settings| settings.get(SSH_HOST_KEY_PIN_SETTING))
        .map(|value| {
            parse_host_key_pin(SSH_HOST_KEY_PIN_SETTING, value)
                .map_err(EgressSettingError::MalformedHostKeyPin)
        })
        .transpose()
}

/// Why strict egress refused a connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StrictRefusal {
    /// The connection would not verify the server.
    UnverifiedTls {
        /// What the connection would have used.
        mode: String,
        /// The database host the refusal names.
        host: String,
    },
    /// The topology is not standalone.
    TopologyNotServed {
        /// `Cluster` or `Sentinel`.
        topology: &'static str,
        /// The database host the refusal names.
        host: String,
    },
    /// The server at the address turned out to be a cluster or a Sentinel,
    /// whatever the profile said.
    DetectedTopologyNotServed {
        /// `Cluster` or `Sentinel`.
        topology: &'static str,
        /// The database host the refusal names.
        host: String,
    },
}

impl std::fmt::Display for StrictRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StrictRefusal::UnverifiedTls { mode, host } => write!(
                formatter,
                "strict egress requires ssl_mode=verify (TLS with the server certificate and \
                 host name verified) for host {host}, but the connection uses {mode}"
            ),
            StrictRefusal::TopologyNotServed { topology, host } => write!(
                formatter,
                "strict egress serves standalone Redis only: the {topology} topology of host \
                 {host} is refused, because its other nodes are discovered at run time and \
                 cannot be dialled through the one stream the daemon provides or verified one \
                 by one"
            ),
            StrictRefusal::DetectedTopologyNotServed { topology, host } => write!(
                formatter,
                "strict egress serves standalone Redis only: the server at host {host} is a \
                 {topology} deployment, which is refused in daemon mode"
            ),
        }
    }
}

impl std::error::Error for StrictRefusal {}

impl From<StrictRefusal> for DbError {
    fn from(refusal: StrictRefusal) -> Self {
        DbError::connection_failed(refusal.to_string())
    }
}

/// Enforces the strict egress policy (C1') for a connection made from
/// `config`, before anything is dialled.
///
/// Returns `Ok(())` for every non-strict profile (the desktop default) and for
/// a configuration that is not Redis, which the connect path rejects itself.
pub(crate) fn enforce_strict(
    policy: &EgressTlsPolicy,
    config: &DbConfig,
) -> Result<(), StrictRefusal> {
    if !policy.strict {
        return Ok(());
    }
    let DbConfig::Redis {
        use_uri,
        uri,
        host,
        tls,
        ssl_mode,
        topology,
        ..
    } = config
    else {
        return Ok(());
    };

    let shown_host = if *use_uri {
        uri.as_deref().map(uri_host).unwrap_or_default()
    } else {
        host.clone()
    };

    match topology.as_deref().map(str::trim) {
        Some("cluster") => {
            return Err(StrictRefusal::TopologyNotServed {
                topology: "Cluster",
                host: shown_host,
            });
        }
        Some("sentinel") => {
            return Err(StrictRefusal::TopologyNotServed {
                topology: "Sentinel",
                host: shown_host,
            });
        }
        _ => {}
    }

    if *use_uri {
        return enforce_verified_uri(uri.as_deref().unwrap_or(""), &shown_host);
    }

    match (ssl_mode.as_deref(), *tls) {
        (Some("verify"), _) => Ok(()),
        (Some(mode), _) => Err(StrictRefusal::UnverifiedTls {
            mode: format!("ssl_mode '{mode}'"),
            host: shown_host,
        }),
        (None, enabled) => Err(StrictRefusal::UnverifiedTls {
            mode: format!(
                "the legacy tls flag ({}), which never verifies the server",
                if enabled {
                    "TLS that trusts any certificate"
                } else {
                    "no TLS"
                }
            ),
            host: shown_host,
        }),
    }
}

/// A URI connects over TLS with verification only as `rediss://` without the
/// `#insecure` fragment.
fn enforce_verified_uri(uri: &str, host: &str) -> Result<(), StrictRefusal> {
    let refuse = |mode: &str| {
        Err(StrictRefusal::UnverifiedTls {
            mode: mode.to_string(),
            host: host.to_string(),
        })
    };
    let Ok(info) = uri.into_connection_info() else {
        return refuse("a URI that cannot be read");
    };
    match info.addr {
        ConnectionAddr::TcpTls {
            insecure: false, ..
        } => Ok(()),
        ConnectionAddr::TcpTls { insecure: true, .. } => {
            refuse("a rediss:// URI with the #insecure fragment, which trusts any certificate")
        }
        ConnectionAddr::Tcp(..) => refuse("a redis:// URI, which uses no TLS"),
        _ => refuse("a URI that is not a TCP connection over TLS"),
    }
}

/// The host a URI names, for a refusal message. Empty when it cannot be read.
fn uri_host(uri: &str) -> String {
    uri.into_connection_info()
        .map(|info| match info.addr {
            ConnectionAddr::Tcp(host, _) | ConnectionAddr::TcpTls { host, .. } => host,
            _ => String::new(),
        })
        .unwrap_or_default()
}
