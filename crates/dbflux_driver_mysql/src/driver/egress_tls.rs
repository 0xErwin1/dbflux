//! Strict egress TLS for MySQL/MariaDB (C1'): verified TLS on every egress
//! connection, `VERIFY_IDENTITY` only, with the bastion-loopback exception
//! as the single documented opt-in.
//!
//! The policy is carried by the profile's `connection_settings` — the
//! connection parameters the headless/daemon path sets when it declares or
//! copies a profile. The desktop connection form never offers these keys,
//! so the desktop default (the profile's ssl-mode as configured) is
//! unchanged.
//!
//! Known limitation: the MySQL client verifies the hostname of the address
//! it dials, so `VERIFY_IDENTITY` through an SSH tunnel verifies the
//! tunnel's loopback listener rather than the profile's host. The
//! bastion-loopback exception is the supported tunnel configuration; a
//! server certificate would need to cover the loopback name otherwise.

use dbflux_core::{ConnectionProfile, DbError};

/// `connection_settings` key that opts a profile into verified-TLS-only
/// egress (C1'). The headless/daemon path sets it to `"true"`; every ssl
/// mode other than `VERIFY_IDENTITY` then refuses the connection.
///
/// Must stay identical to the PostgreSQL driver's key: the daemon sets one
/// key on a profile regardless of its driver.
pub const STRICT_EGRESS_TLS_SETTING: &str = "egress_tls";

/// `connection_settings` key that explicitly requests the bastion-loopback
/// exception (C1'): a pinned-key SSH tunnel whose database target is the
/// bastion's own loopback, so no unencrypted network hop remains after the
/// SSH channel. Never taken by accident — only when set, only through a
/// tunnel, and only for a loopback target.
///
/// Must stay identical to the PostgreSQL driver's key.
pub const TUNNEL_LOOPBACK_EXCEPTION_SETTING: &str = "egress_tunnel_loopback";

/// The egress TLS policy one connection runs under.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct EgressTlsPolicy {
    /// Verified TLS only: `VERIFY_IDENTITY` is the single accepted mode.
    pub(crate) strict: bool,
    /// The bastion-loopback exception was explicitly requested.
    pub(crate) allow_tunnel_loopback: bool,
}

impl EgressTlsPolicy {
    /// Reads the policy from the profile's connection settings. Absent keys
    /// keep the desktop default: the profile's ssl mode as configured.
    pub(crate) fn from_profile(profile: &ConnectionProfile) -> Self {
        let enabled = |key: &str| {
            profile
                .connection_settings
                .as_ref()
                .and_then(|settings| settings.get(key))
                .is_some_and(|value| value == "true")
        };
        Self {
            strict: enabled(STRICT_EGRESS_TLS_SETTING),
            allow_tunnel_loopback: enabled(TUNNEL_LOOPBACK_EXCEPTION_SETTING),
        }
    }
}

/// Why strict egress refused a connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum MysqlStrictRefusal {
    /// The ssl mode is not `VERIFY_IDENTITY`.
    UnverifiedSslMode {
        /// The ssl mode the connection would have used.
        mode: String,
        /// The database host the refusal names.
        host: String,
        /// Why the bastion-loopback exception, when requested, did not apply.
        exception: Option<LoopbackExceptionMiss>,
    },
    /// A URI profile cannot configure TLS in this driver, so strict egress
    /// refuses it outright.
    UriProfilesCarryNoTls {
        /// The host the refusal names.
        host: String,
    },
}

/// Why the bastion-loopback exception did not apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LoopbackExceptionMiss {
    /// The profile has no SSH tunnel.
    NoTunnel,
    /// The tunnel target is not the bastion's own loopback.
    NonLoopbackTarget { target: String },
}

impl std::fmt::Display for MysqlStrictRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            MysqlStrictRefusal::UnverifiedSslMode {
                mode,
                host,
                exception,
            } => {
                write!(
                    f,
                    "strict egress requires ssl-mode=VERIFY_IDENTITY for host {host}, but the \
                     connection uses '{mode}'"
                )?;
                match exception {
                    None => Ok(()),
                    Some(LoopbackExceptionMiss::NoTunnel) => write!(
                        f,
                        "; the bastion-loopback exception is requested, but the profile has \
                         no SSH tunnel"
                    ),
                    Some(LoopbackExceptionMiss::NonLoopbackTarget { target }) => write!(
                        f,
                        "; the bastion-loopback exception is requested, but {target} is not \
                         the bastion's own loopback"
                    ),
                }
            }
            MysqlStrictRefusal::UriProfilesCarryNoTls { host } => write!(
                f,
                "strict egress requires ssl-mode=VERIFY_IDENTITY, but a URI profile cannot \
                 configure TLS in the MySQL driver (host {host})"
            ),
        }
    }
}

impl std::error::Error for MysqlStrictRefusal {}

impl From<MysqlStrictRefusal> for DbError {
    fn from(refusal: MysqlStrictRefusal) -> Self {
        DbError::connection_failed(refusal.to_string())
    }
}

/// Whether `host` names the bastion's own loopback (C1'): the tunnel target
/// that leaves no network hop after the SSH channel. `localhost` counts
/// because the bastion resolves it on its own loopback.
pub(crate) fn is_bastion_loopback(host: &str) -> bool {
    host == "127.0.0.1" || host == "::1" || host.eq_ignore_ascii_case("localhost")
}

/// Enforces the strict egress policy (C1') for one connection attempt.
///
/// Only `VERIFY_IDENTITY` connects — `PREFERRED`, `REQUIRED` and unknown
/// modes accept invalid certificates, `DISABLED` uses no TLS at all, and
/// `VERIFY_CA` skips the hostname check. The single exception is the bastion
/// loopback: when the caller explicitly requested it, the connection goes
/// through a tunnel, and the tunnel's database target is the bastion's own
/// loopback, the profile's ssl mode is honored as configured — no
/// unencrypted network hop remains after the SSH channel. The exception is
/// never taken by accident.
///
/// Returns `Ok(())` for every non-strict profile (the desktop default).
pub(crate) fn enforce_verified_tls(
    policy: &EgressTlsPolicy,
    ssl_mode: &str,
    db_host: &str,
    via_tunnel: bool,
) -> Result<(), MysqlStrictRefusal> {
    if !policy.strict || ssl_mode.eq_ignore_ascii_case("VERIFY_IDENTITY") {
        return Ok(());
    }

    if policy.allow_tunnel_loopback {
        if !via_tunnel {
            return Err(MysqlStrictRefusal::UnverifiedSslMode {
                mode: ssl_mode.to_string(),
                host: db_host.to_string(),
                exception: Some(LoopbackExceptionMiss::NoTunnel),
            });
        }
        if is_bastion_loopback(db_host) {
            // The exception, explicitly requested and applicable.
            return Ok(());
        }
        return Err(MysqlStrictRefusal::UnverifiedSslMode {
            mode: ssl_mode.to_string(),
            host: db_host.to_string(),
            exception: Some(LoopbackExceptionMiss::NonLoopbackTarget {
                target: db_host.to_string(),
            }),
        });
    }

    Err(MysqlStrictRefusal::UnverifiedSslMode {
        mode: ssl_mode.to_string(),
        host: db_host.to_string(),
        exception: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use dbflux_core::{DbConfig, FormValues};

    const STRICT: EgressTlsPolicy = EgressTlsPolicy {
        strict: true,
        allow_tunnel_loopback: false,
    };

    fn strict_with_loopback() -> EgressTlsPolicy {
        EgressTlsPolicy {
            strict: true,
            allow_tunnel_loopback: true,
        }
    }

    fn refusal(mode: &str, host: &str) -> MysqlStrictRefusal {
        MysqlStrictRefusal::UnverifiedSslMode {
            mode: mode.to_string(),
            host: host.to_string(),
            exception: None,
        }
    }

    #[test]
    fn a_non_strict_profile_keeps_its_configured_mode() {
        let policy = EgressTlsPolicy::default();
        for mode in [
            "DISABLED",
            "PREFERRED",
            "REQUIRED",
            "VERIFY_CA",
            "VERIFY_IDENTITY",
        ] {
            assert_eq!(
                enforce_verified_tls(&policy, mode, "db.internal", false),
                Ok(()),
                "the desktop default must not refuse {mode}"
            );
        }
    }

    #[test]
    fn strict_accepts_verify_identity_directly_and_through_a_tunnel() {
        assert_eq!(
            enforce_verified_tls(&STRICT, "VERIFY_IDENTITY", "db.internal", false),
            Ok(())
        );
        assert_eq!(
            enforce_verified_tls(&STRICT, "VERIFY_IDENTITY", "db.internal", true),
            Ok(())
        );
        assert_eq!(
            enforce_verified_tls(&STRICT, "verify_identity", "db.internal", false),
            Ok(()),
            "the mode comparison is case-insensitive"
        );
    }

    #[test]
    fn strict_refuses_every_mode_that_does_not_verify_the_hostname() {
        for mode in [
            "DISABLED",
            "PREFERRED",
            "REQUIRED",
            "VERIFY_CA",
            "SOMETHING_ELSE",
        ] {
            assert_eq!(
                enforce_verified_tls(&STRICT, mode, "db.internal", false),
                Err(refusal(mode, "db.internal")),
                "strict egress must refuse ssl mode {mode}"
            );
        }
    }

    #[test]
    fn the_refusal_message_names_the_mode_the_host_and_the_exception_miss() {
        let message = enforce_verified_tls(&STRICT, "PREFERRED", "db.internal", false)
            .expect_err("PREFERRED must refuse")
            .to_string();
        assert!(
            message.contains("ssl-mode=VERIFY_IDENTITY") && message.contains("db.internal"),
            "the refusal must name the required mode and the host: {message}"
        );
        assert!(
            message.contains("'PREFERRED'"),
            "the refusal must name the refused mode: {message}"
        );

        let no_tunnel =
            enforce_verified_tls(&strict_with_loopback(), "PREFERRED", "db.internal", false)
                .expect_err("the exception cannot apply without a tunnel")
                .to_string();
        assert!(
            no_tunnel.contains("no SSH tunnel"),
            "the refusal must explain why the exception did not apply: {no_tunnel}"
        );

        let non_loopback =
            enforce_verified_tls(&strict_with_loopback(), "PREFERRED", "db.internal", true)
                .expect_err("the exception cannot apply to a non-loopback target")
                .to_string();
        assert!(
            non_loopback.contains("db.internal is not the bastion's own loopback"),
            "the refusal must name the non-loopback target: {non_loopback}"
        );
    }

    #[test]
    fn the_loopback_exception_is_only_taken_when_explicitly_requested() {
        // Not requested: every loopback target still requires VERIFY_IDENTITY.
        for target in ["127.0.0.1", "::1", "localhost"] {
            assert_eq!(
                enforce_verified_tls(&STRICT, "DISABLED", target, true),
                Err(refusal("DISABLED", target)),
                "a loopback target alone must not take the exception for {target}"
            );
        }

        // Requested and applicable: the configured mode is honored.
        for target in ["127.0.0.1", "::1", "localhost"] {
            assert_eq!(
                enforce_verified_tls(&strict_with_loopback(), "DISABLED", target, true),
                Ok(()),
                "the explicit exception must let {target} honor its configured mode"
            );
        }

        // Requested but the target is not the bastion's own loopback.
        assert_eq!(
            enforce_verified_tls(&strict_with_loopback(), "DISABLED", "db.internal", true),
            Err(MysqlStrictRefusal::UnverifiedSslMode {
                mode: "DISABLED".to_string(),
                host: "db.internal".to_string(),
                exception: Some(LoopbackExceptionMiss::NonLoopbackTarget {
                    target: "db.internal".to_string(),
                }),
            })
        );

        // Requested, loopback, but no tunnel.
        assert_eq!(
            enforce_verified_tls(&strict_with_loopback(), "DISABLED", "127.0.0.1", false),
            Err(MysqlStrictRefusal::UnverifiedSslMode {
                mode: "DISABLED".to_string(),
                host: "127.0.0.1".to_string(),
                exception: Some(LoopbackExceptionMiss::NoTunnel),
            })
        );
    }

    #[test]
    fn the_policy_is_read_from_the_connection_settings_the_headless_path_sets() {
        let mut profile = ConnectionProfile::new("egress", DbConfig::default_mysql());
        assert_eq!(
            EgressTlsPolicy::from_profile(&profile),
            EgressTlsPolicy::default(),
            "a desktop profile keeps the default policy"
        );

        profile.connection_settings = Some(FormValues::from([
            (STRICT_EGRESS_TLS_SETTING.to_string(), "true".to_string()),
            (
                TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
                "true".to_string(),
            ),
        ]));
        assert_eq!(
            EgressTlsPolicy::from_profile(&profile),
            EgressTlsPolicy {
                strict: true,
                allow_tunnel_loopback: true,
            }
        );

        // A key set to anything but "true" does not opt in.
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            "false".to_string(),
        )]));
        assert_eq!(
            EgressTlsPolicy::from_profile(&profile),
            EgressTlsPolicy::default()
        );
    }
}
