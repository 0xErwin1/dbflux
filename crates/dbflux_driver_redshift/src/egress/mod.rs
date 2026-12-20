//! Strict egress TLS for Redshift (C1'): verified TLS on every egress
//! connection, `verify-full` only.
//!
//! The policy is carried by the profile's `connection_settings` — the
//! connection parameters the headless/daemon path sets when it declares or
//! copies a profile. The desktop connection form never offers these keys, so
//! the desktop default (libpq sslmode semantics) is unchanged.
//!
//! Unlike PostgreSQL there is no bastion-loopback exception: Redshift is a
//! managed cluster, so a tunnel never ends on the bastion's own loopback and
//! every egress verifies the cluster's certificate.

use dbflux_core::{ConnectionProfile, DbError};
use dbflux_ssh::{InvalidHostKeyPin, parse_host_key_pin};

use crate::connection::RedshiftSslMode;

/// `connection_settings` key that opts a profile into verified-TLS-only
/// egress (C1'). The headless/daemon path sets it to `"true"`; every sslmode
/// other than `verify-full` then refuses the connection.
pub const STRICT_EGRESS_TLS_SETTING: &str = "egress_tls";

/// `connection_settings` key that carries the pinned host key of the SSH
/// bastion (C1): a `SHA256:<base64>` fingerprint, as `ssh-keygen -lf` prints
/// it. When set, a tunnel the driver opens itself connects only to a bastion
/// that presents exactly that key. A malformed value refuses the connection.
///
/// Must stay identical to the PostgreSQL and MySQL drivers' key.
pub const SSH_HOST_KEY_PIN_SETTING: &str = "ssh_host_key_pin";

/// The egress TLS policy one connection runs under.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct EgressTlsPolicy {
    /// Verified TLS only: `verify-full` is the single accepted sslmode.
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
pub(crate) struct StrictTlsRefusal {
    /// The sslmode the connection would have used, as the profile or the URI
    /// declared it (`prefer` when it declared none).
    pub(crate) mode: String,
    /// The database host the refusal names.
    pub(crate) host: String,
}

impl std::fmt::Display for StrictTlsRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "strict egress requires sslmode=verify-full for host {}, but the connection uses '{}'",
            self.host, self.mode
        )
    }
}

impl std::error::Error for StrictTlsRefusal {}

impl From<StrictTlsRefusal> for DbError {
    fn from(refusal: StrictTlsRefusal) -> Self {
        DbError::connection_failed(refusal.to_string())
    }
}

/// Enforces the strict egress policy (C1') for one connection attempt.
///
/// `mode` is what the connection will actually run, read with the same parser
/// the connect path uses, so an unknown or misspelled value (which that parser
/// reads as `prefer`) is refused here as the mode it really is. `declared` is
/// the text the profile or URI carried, for the message.
///
/// Returns `Ok(())` for every non-strict profile (the desktop default).
pub(crate) fn enforce_verified_tls(
    policy: &EgressTlsPolicy,
    mode: RedshiftSslMode,
    declared: &str,
    db_host: &str,
) -> Result<(), StrictTlsRefusal> {
    if !policy.strict || mode == RedshiftSslMode::VerifyFull {
        return Ok(());
    }
    Err(StrictTlsRefusal {
        mode: declared.to_string(),
        host: db_host.to_string(),
    })
}

#[cfg(test)]
mod tests;
