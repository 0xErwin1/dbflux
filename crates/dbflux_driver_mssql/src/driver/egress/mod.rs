//! Strict egress TLS for SQL Server (C1'): encryption required, with the
//! server certificate and its host name verified.
//!
//! The policy is carried by the profile's `connection_settings` — the
//! connection parameters the headless/daemon path sets when it declares or
//! copies a profile. The desktop connection form never offers these keys, so
//! the desktop default (`on`, which trusts a self-signed certificate) is
//! unchanged.
//!
//! The driver's `ssl_mode` has three values: `off` (login only), `on`
//! (encrypted, any certificate) and `required` (encrypted, certificate
//! verified). Strict egress accepts `required` with `trust_server_certificate`
//! off, nothing else; a custom root CA is allowed, because it adds trust
//! anchors and removes no check. There is no bastion-loopback exception: a
//! driver that takes the gate always verifies.

use dbflux_core::{ConnectionProfile, DbError};
use dbflux_ssh::{InvalidHostKeyPin, parse_host_key_pin};
use tiberius::EncryptionLevel;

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
    /// Verified TLS only: `ssl_mode = required` without trusting the
    /// certificate is the single accepted configuration.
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
pub(crate) enum StrictTlsRefusal {
    /// The connection would not require encryption.
    EncryptionNotRequired {
        /// The mode the connection would have used.
        mode: String,
        /// The database host the refusal names.
        host: String,
    },
    /// The connection would accept any server certificate.
    CertificateTrusted {
        /// The database host the refusal names.
        host: String,
        /// Where the trust was asked for.
        by: &'static str,
    },
    /// An ADO.NET or JDBC connection string, whose `Encrypt` and
    /// `TrustServerCertificate` values the driver cannot read back from the
    /// parsed configuration.
    UnreadableConnectionString,
}

impl std::fmt::Display for StrictTlsRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StrictTlsRefusal::EncryptionNotRequired { mode, host } => write!(
                formatter,
                "strict egress requires ssl_mode=required (encryption with the server \
                 certificate verified) for host {host}, but the connection uses '{mode}'"
            ),
            StrictTlsRefusal::CertificateTrusted { host, by } => write!(
                formatter,
                "strict egress requires the server certificate of host {host} to be verified, \
                 but the connection trusts it without verifying it ({by})"
            ),
            StrictTlsRefusal::UnreadableConnectionString => formatter.write_str(
                "strict egress requires ssl_mode=required with the server certificate verified, \
                 and only a sqlserver:// or mssql:// URL can be checked against it: an ADO.NET \
                 or JDBC connection string in the URI field is refused",
            ),
        }
    }
}

impl std::error::Error for StrictTlsRefusal {}

impl From<StrictTlsRefusal> for DbError {
    fn from(refusal: StrictTlsRefusal) -> Self {
        DbError::connection_failed(refusal.to_string())
    }
}

/// Enforces the strict egress policy (C1') for a connection built from the
/// profile's fields.
///
/// `ssl_mode` is compared exactly, as the connect path reads it: any value
/// other than `required` runs as `on` or `off`, so a spelling such as
/// `Required` is refused here as the mode it really is.
///
/// Returns `Ok(())` for every non-strict profile (the desktop default).
pub(crate) fn enforce_verified_form(
    policy: &EgressTlsPolicy,
    ssl_mode: &str,
    trust_server_certificate: bool,
    host: &str,
) -> Result<(), StrictTlsRefusal> {
    if !policy.strict {
        return Ok(());
    }
    if ssl_mode != "required" {
        return Err(StrictTlsRefusal::EncryptionNotRequired {
            mode: ssl_mode.to_string(),
            host: host.to_string(),
        });
    }
    if trust_server_certificate {
        return Err(StrictTlsRefusal::CertificateTrusted {
            host: host.to_string(),
            by: "trust_server_certificate",
        });
    }
    Ok(())
}

/// Enforces the strict egress policy (C1') for a connection made from a URI.
///
/// A `sqlserver://` or `mssql://` URL is read with the parser the connect
/// path uses, so the gate and the connection agree on what the text says. An
/// ADO.NET or JDBC string is parsed by the underlying client into a
/// configuration that exposes neither value, so strict egress takes only the
/// URL form.
pub(crate) fn enforce_verified_uri(
    policy: &EgressTlsPolicy,
    uri: &str,
) -> Result<(), StrictTlsRefusal> {
    if !policy.strict {
        return Ok(());
    }
    if !(uri.starts_with("sqlserver://") || uri.starts_with("mssql://")) {
        return Err(StrictTlsRefusal::UnreadableConnectionString);
    }
    // A URL the connect path cannot read fails there with its own error.
    let Ok(parsed) = super::split_mssql_uri(uri) else {
        return Ok(());
    };
    let query = super::parse_uri_query_params(parsed.params);
    if query.encryption != EncryptionLevel::Required {
        return Err(StrictTlsRefusal::EncryptionNotRequired {
            mode: match query.encryption {
                EncryptionLevel::Off | EncryptionLevel::NotSupported => "off",
                _ => "on",
            }
            .to_string(),
            host: parsed.host.to_string(),
        });
    }
    if query.trust_cert_override == Some(true) {
        return Err(StrictTlsRefusal::CertificateTrusted {
            host: parsed.host.to_string(),
            by: "the trust parameter of the URI",
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
