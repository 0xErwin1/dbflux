//! Strict egress TLS for PostgreSQL (C1'): verified TLS on every egress
//! connection, `verify-full` only, with the bastion-loopback exception as
//! the single documented opt-in.
//!
//! The policy is carried by the profile's `connection_settings` — the
//! connection parameters the headless/daemon path sets when it declares or
//! copies a profile. The desktop connection form never offers these keys,
//! so the desktop default (libpq sslmode semantics) is unchanged.

use dbflux_core::{ConnectionProfile, DbError};
use dbflux_ssh::{InvalidHostKeyPin, parse_host_key_pin};

/// `connection_settings` key that opts a profile into verified-TLS-only
/// egress (C1'). The headless/daemon path sets it to `"true"`; every sslmode
/// other than `verify-full` then refuses the connection.
pub const STRICT_EGRESS_TLS_SETTING: &str = "egress_tls";

/// `connection_settings` key that explicitly requests the bastion-loopback
/// exception (C1'): a pinned-key SSH tunnel whose database target is the
/// bastion's own loopback, so no unencrypted network hop remains after the
/// SSH channel. Never taken by accident — only when set, only through a
/// tunnel, and only for a loopback target.
pub const TUNNEL_LOOPBACK_EXCEPTION_SETTING: &str = "egress_tunnel_loopback";

/// `connection_settings` key that carries the pinned host key of the SSH
/// bastion (C1): a `SHA256:<base64>` fingerprint, as `ssh-keygen -lf` prints
/// it. When set, the tunnel connects only to a bastion that presents exactly
/// that key — an unknown host with a matching pin is recorded as an explicit
/// decision, any other key refuses. Absent, the recorded keys decide, as on
/// the desktop. A malformed value refuses the connection.
///
/// Must stay identical to the MySQL driver's key.
pub const SSH_HOST_KEY_PIN_SETTING: &str = "ssh_host_key_pin";

/// The egress TLS policy one connection runs under.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct EgressTlsPolicy {
    /// Verified TLS only: `verify-full` is the single accepted sslmode.
    pub(crate) strict: bool,
    /// The bastion-loopback exception was explicitly requested.
    pub(crate) allow_tunnel_loopback: bool,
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
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EgressSettingError::NotBoolean { key, value } => write!(
                f,
                "the connection setting '{key}' must be 'true' or 'false' (in any case), but it \
                 is '{value}'"
            ),
            EgressSettingError::MalformedHostKeyPin(error) => error.fmt(f),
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
    /// Reads the policy from the profile's connection settings. Absent keys
    /// keep the desktop default: libpq sslmode semantics, no exception. A
    /// flag that is present must be `true` or `false` in any case: any other
    /// spelling refuses the connection instead of silently staying
    /// non-strict.
    pub(crate) fn from_profile(profile: &ConnectionProfile) -> Result<Self, EgressSettingError> {
        Ok(Self {
            strict: boolean_setting(profile, STRICT_EGRESS_TLS_SETTING)?,
            allow_tunnel_loopback: boolean_setting(profile, TUNNEL_LOOPBACK_EXCEPTION_SETTING)?,
        })
    }
}

fn boolean_setting(
    profile: &ConnectionProfile,
    key: &'static str,
) -> Result<bool, EgressSettingError> {
    let Some(value) = profile
        .connection_settings
        .as_ref()
        .and_then(|settings| settings.get(key))
    else {
        return Ok(false);
    };

    if value.eq_ignore_ascii_case("true") {
        Ok(true)
    } else if value.eq_ignore_ascii_case("false") {
        Ok(false)
    } else {
        Err(EgressSettingError::NotBoolean {
            key,
            value: value.clone(),
        })
    }
}

/// The pinned SSH host key the profile carries, in canonical form, or `None`
/// when it carries none. The tunnel then requires exactly that key from the
/// bastion; without it the recorded keys decide, as on the desktop.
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
    /// The sslmode is not `verify-full`.
    UnverifiedSslMode {
        /// The sslmode the connection would have used.
        mode: String,
        /// The database host the refusal names.
        host: String,
        /// Why the bastion-loopback exception, when requested, did not apply.
        exception: Option<LoopbackExceptionMiss>,
    },
    /// The URI field holds something that is not a `postgres://` or
    /// `postgresql://` URI.
    NotAPostgresUri,
    /// The connection stack reads the final connection string with a
    /// different `sslmode` than the one the gate granted.
    StackReadsAnotherSslMode {
        /// The mode the connection stack would run.
        stack_mode: &'static str,
        /// The mode the gate expected the stack to run.
        expected_mode: String,
    },
    /// The connection stack cannot parse the final connection string.
    UnparseableConnectionString,
}

/// Why the bastion-loopback exception did not apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LoopbackExceptionMiss {
    /// The profile has no SSH tunnel.
    NoTunnel,
    /// The tunnel target is not the bastion's own loopback.
    NonLoopbackTarget { target: String },
}

impl std::fmt::Display for StrictTlsRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StrictTlsRefusal::UnverifiedSslMode {
                mode,
                host,
                exception,
            } => {
                write!(
                    f,
                    "strict egress requires sslmode=verify-full for host {host}, but the \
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
            StrictTlsRefusal::NotAPostgresUri => write!(
                f,
                "strict egress requires sslmode=verify-full, and only a postgres:// or \
                 postgresql:// URI can be checked against it: a keyword connection string \
                 in the URI field is refused"
            ),
            StrictTlsRefusal::StackReadsAnotherSslMode {
                stack_mode,
                expected_mode,
            } => write!(
                f,
                "strict egress requires sslmode=verify-full, but the PostgreSQL client would \
                 run the connection with sslmode '{stack_mode}' instead of '{expected_mode}': \
                 the connection string declares a different mode than the one it is read with \
                 (check the password and the query for a stray '?', '&' or '@')"
            ),
            StrictTlsRefusal::UnparseableConnectionString => write!(
                f,
                "strict egress requires sslmode=verify-full, but the PostgreSQL client cannot \
                 parse the connection string, so the mode it would run cannot be checked"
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

/// Whether `host` names the bastion's own loopback (C1'): the tunnel target
/// that leaves no network hop after the SSH channel. `localhost` counts
/// because the bastion resolves it on its own loopback.
pub(crate) fn is_bastion_loopback(host: &str) -> bool {
    host == "127.0.0.1" || host == "::1" || host.eq_ignore_ascii_case("localhost")
}

/// Enforces the strict egress policy (C1') for one connection attempt.
///
/// Only `verify-full` connects. The single exception is the bastion loopback:
/// when the caller explicitly requested it, the connection goes through a
/// tunnel, and the tunnel's database target is the bastion's own loopback,
/// the profile's sslmode is honored as configured — no unencrypted network
/// hop remains after the SSH channel. The exception is never taken by
/// accident: a missing key, a missing tunnel or a non-loopback target each
/// leave the `verify-full` requirement in force.
///
/// Returns `Ok(())` for every non-strict profile (the desktop default).
pub(crate) fn enforce_verified_tls(
    policy: &EgressTlsPolicy,
    ssl_mode: &str,
    db_host: &str,
    via_tunnel: bool,
) -> Result<(), StrictTlsRefusal> {
    if !policy.strict || ssl_mode.eq_ignore_ascii_case("verify-full") {
        return Ok(());
    }

    if policy.allow_tunnel_loopback {
        if !via_tunnel {
            return Err(StrictTlsRefusal::UnverifiedSslMode {
                mode: ssl_mode.to_string(),
                host: db_host.to_string(),
                exception: Some(LoopbackExceptionMiss::NoTunnel),
            });
        }
        if is_bastion_loopback(db_host) {
            // The exception, explicitly requested and applicable.
            return Ok(());
        }
        return Err(StrictTlsRefusal::UnverifiedSslMode {
            mode: ssl_mode.to_string(),
            host: db_host.to_string(),
            exception: Some(LoopbackExceptionMiss::NonLoopbackTarget {
                target: db_host.to_string(),
            }),
        });
    }

    Err(StrictTlsRefusal::UnverifiedSslMode {
        mode: ssl_mode.to_string(),
        host: db_host.to_string(),
        exception: None,
    })
}

/// Requires a `postgres://` or `postgresql://` URI under strict egress. The
/// connection stack also accepts a libpq keyword string in the same field,
/// whose parameters live in a different grammar than the URI query the gate
/// reads, so strict egress takes only the form the gate can check.
pub(crate) fn enforce_postgres_uri_form(
    policy: &EgressTlsPolicy,
    uri: &str,
) -> Result<(), StrictTlsRefusal> {
    if !policy.strict || uri.starts_with("postgres://") || uri.starts_with("postgresql://") {
        return Ok(());
    }
    Err(StrictTlsRefusal::NotAPostgresUri)
}

/// Requires the connection stack to read `conn_string` with the `sslmode`
/// the gate granted.
///
/// The gate reads the mode out of the text it is given, and the stack reads
/// the same text with its own grammar: credentials run to the first `@`, a
/// keyword string has no query at all. They can disagree, and then the
/// connection runs with a weaker mode than the one the gate approved. This
/// check closes that gap by asking the stack itself, on the final string it
/// is about to connect with, and refusing when its answer differs from
/// `expected_stack_mode` (`disable`, `prefer` or `require`: the stack has
/// no verify modes, those map to `require` plus a verifying TLS connector).
///
/// Non-strict profiles are not checked: the desktop default is unchanged.
pub(crate) fn enforce_stack_ssl_mode(
    policy: &EgressTlsPolicy,
    conn_string: &str,
    expected_stack_mode: &str,
) -> Result<(), StrictTlsRefusal> {
    if !policy.strict {
        return Ok(());
    }

    let config = conn_string
        .parse::<postgres::Config>()
        .map_err(|_| StrictTlsRefusal::UnparseableConnectionString)?;
    let stack_mode = stack_ssl_mode_name(config.get_ssl_mode());

    if stack_mode == expected_stack_mode {
        Ok(())
    } else {
        Err(StrictTlsRefusal::StackReadsAnotherSslMode {
            stack_mode,
            expected_mode: expected_stack_mode.to_string(),
        })
    }
}

/// The libpq spelling of the stack's `sslmode`. The enum is non-exhaustive,
/// so a mode this driver does not know reads as `unknown` and never matches.
fn stack_ssl_mode_name(mode: postgres::config::SslMode) -> &'static str {
    match mode {
        postgres::config::SslMode::Disable => "disable",
        postgres::config::SslMode::Prefer => "prefer",
        postgres::config::SslMode::Require => "require",
        _ => "unknown",
    }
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

    fn refusal(mode: &str, host: &str) -> StrictTlsRefusal {
        StrictTlsRefusal::UnverifiedSslMode {
            mode: mode.to_string(),
            host: host.to_string(),
            exception: None,
        }
    }

    #[test]
    fn a_non_strict_profile_keeps_libpq_semantics_for_every_mode() {
        let policy = EgressTlsPolicy::default();
        for mode in ["disable", "allow", "prefer", "require", "verify-ca"] {
            assert_eq!(
                enforce_verified_tls(&policy, mode, "db.internal", false),
                Ok(()),
                "the desktop default must not refuse {mode}"
            );
        }
    }

    #[test]
    fn strict_accepts_verify_full_directly_and_through_a_tunnel() {
        assert_eq!(
            enforce_verified_tls(&STRICT, "verify-full", "db.internal", false),
            Ok(())
        );
        assert_eq!(
            enforce_verified_tls(&STRICT, "verify-full", "db.internal", true),
            Ok(())
        );
        assert_eq!(
            enforce_verified_tls(&STRICT, "VERIFY-FULL", "db.internal", false),
            Ok(()),
            "the mode comparison is case-insensitive"
        );
    }

    #[test]
    fn strict_refuses_every_other_mode_with_the_mode_and_host_named() {
        for mode in ["disable", "allow", "prefer", "require", "verify-ca"] {
            assert_eq!(
                enforce_verified_tls(&STRICT, mode, "db.internal", false),
                Err(refusal(mode, "db.internal")),
                "strict egress must refuse sslmode {mode}"
            );
        }
    }

    #[test]
    fn the_refusal_message_names_the_mode_the_host_and_the_exception_miss() {
        let message = enforce_verified_tls(&STRICT, "prefer", "db.internal", false)
            .expect_err("prefer must refuse")
            .to_string();
        assert!(
            message.contains("sslmode=verify-full") && message.contains("db.internal"),
            "the refusal must name the required mode and the host: {message}"
        );
        assert!(
            message.contains("'prefer'"),
            "the refusal must name the refused mode: {message}"
        );

        let no_tunnel =
            enforce_verified_tls(&strict_with_loopback(), "prefer", "db.internal", false)
                .expect_err("the exception cannot apply without a tunnel")
                .to_string();
        assert!(
            no_tunnel.contains("no SSH tunnel"),
            "the refusal must explain why the exception did not apply: {no_tunnel}"
        );

        let non_loopback =
            enforce_verified_tls(&strict_with_loopback(), "prefer", "db.internal", true)
                .expect_err("the exception cannot apply to a non-loopback target")
                .to_string();
        assert!(
            non_loopback.contains("db.internal is not the bastion's own loopback"),
            "the refusal must name the non-loopback target: {non_loopback}"
        );
    }

    #[test]
    fn the_loopback_exception_is_only_taken_when_explicitly_requested() {
        // Not requested: every loopback target still requires verify-full.
        for target in ["127.0.0.1", "::1", "localhost"] {
            assert_eq!(
                enforce_verified_tls(&STRICT, "disable", target, true),
                Err(refusal("disable", target)),
                "a loopback target alone must not take the exception for {target}"
            );
        }

        // Requested and applicable: the configured mode is honored.
        for target in ["127.0.0.1", "::1", "localhost"] {
            assert_eq!(
                enforce_verified_tls(&strict_with_loopback(), "disable", target, true),
                Ok(()),
                "the explicit exception must let {target} honor its configured mode"
            );
        }

        // Requested but the target is not the bastion's own loopback.
        assert_eq!(
            enforce_verified_tls(&strict_with_loopback(), "disable", "db.internal", true),
            Err(StrictTlsRefusal::UnverifiedSslMode {
                mode: "disable".to_string(),
                host: "db.internal".to_string(),
                exception: Some(LoopbackExceptionMiss::NonLoopbackTarget {
                    target: "db.internal".to_string(),
                }),
            })
        );

        // Requested, loopback, but no tunnel.
        assert_eq!(
            enforce_verified_tls(&strict_with_loopback(), "disable", "127.0.0.1", false),
            Err(StrictTlsRefusal::UnverifiedSslMode {
                mode: "disable".to_string(),
                host: "127.0.0.1".to_string(),
                exception: Some(LoopbackExceptionMiss::NoTunnel),
            })
        );
    }

    #[test]
    fn the_policy_is_read_from_the_connection_settings_the_headless_path_sets() {
        let mut profile = ConnectionProfile::new("egress", DbConfig::default_postgres());
        assert_eq!(
            EgressTlsPolicy::from_profile(&profile),
            Ok(EgressTlsPolicy::default()),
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
            Ok(EgressTlsPolicy {
                strict: true,
                allow_tunnel_loopback: true,
            })
        );

        // An explicit `false` stays off, in any case.
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            "False".to_string(),
        )]));
        assert_eq!(
            EgressTlsPolicy::from_profile(&profile),
            Ok(EgressTlsPolicy::default())
        );

        // Any other value refuses, naming the key and the value.
        profile.connection_settings = Some(FormValues::from([(
            TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
            "yes".to_string(),
        )]));
        assert_eq!(
            EgressTlsPolicy::from_profile(&profile),
            Err(EgressSettingError::NotBoolean {
                key: TUNNEL_LOOPBACK_EXCEPTION_SETTING,
                value: "yes".to_string(),
            })
        );
    }

    #[test]
    fn a_non_strict_policy_never_inspects_the_connection_string() {
        let policy = EgressTlsPolicy::default();
        assert_eq!(
            enforce_postgres_uri_form(&policy, "host=db sslmode=disable"),
            Ok(())
        );
        assert_eq!(
            enforce_stack_ssl_mode(&policy, "host=db sslmode=disable", "require"),
            Ok(()),
            "the desktop default keeps reading strings the way it always did"
        );
    }

    #[test]
    fn strict_egress_takes_only_postgres_uris() {
        for uri in ["postgres://app@db/app", "postgresql://app@db/app"] {
            assert_eq!(enforce_postgres_uri_form(&STRICT, uri), Ok(()), "{uri}");
        }
        for text in [
            "host=db user=app sslmode=disable",
            "",
            "POSTGRES://app@db/app",
            " postgres://app@db/app",
            "mysql://app@db/app",
        ] {
            assert_eq!(
                enforce_postgres_uri_form(&STRICT, text),
                Err(StrictTlsRefusal::NotAPostgresUri),
                "{text:?} must be refused"
            );
        }
    }

    #[test]
    fn the_stack_mode_check_names_the_mode_the_stack_would_run() {
        let message = enforce_stack_ssl_mode(
            &STRICT,
            "postgres://app:pa?sslmode=require&x=@db/app?sslmode=disable",
            "require",
        )
        .expect_err("the stack reads disable here")
        .to_string();
        assert!(
            message.contains("'disable'") && message.contains("'require'"),
            "the refusal must name both modes: {message}"
        );
        assert!(
            !message.contains("pa?"),
            "the refusal must not echo the connection string: {message}"
        );

        assert_eq!(
            enforce_stack_ssl_mode(&STRICT, "postgres://[", "require"),
            Err(StrictTlsRefusal::UnparseableConnectionString)
        );
    }

    #[test]
    fn the_tunnel_exception_form_reads_back_as_the_mode_it_granted() {
        let tunneled = "host=db.internal hostaddr=127.0.0.1 port=5432 user=app dbname=app \
                        connect_timeout=30 sslmode=disable";
        assert_eq!(enforce_stack_ssl_mode(&STRICT, tunneled, "disable"), Ok(()));
        assert!(enforce_stack_ssl_mode(&STRICT, tunneled, "require").is_err());
    }

    #[test]
    fn the_host_key_pin_is_read_in_canonical_form_or_refused() {
        const PIN: &str = "SHA256:3z9hmASpL9tAVxktxD3XSOp3itxSvEmM6AUkwBS4ERk";
        let mut profile = ConnectionProfile::new("pin", DbConfig::default_postgres());
        assert_eq!(host_key_pin_from_profile(&profile), Ok(None));

        profile.connection_settings = Some(FormValues::from([(
            SSH_HOST_KEY_PIN_SETTING.to_string(),
            format!("  sha256:{}\n", PIN.trim_start_matches("SHA256:")),
        )]));
        assert_eq!(
            host_key_pin_from_profile(&profile),
            Ok(Some(PIN.to_string()))
        );

        profile.connection_settings = Some(FormValues::from([(
            SSH_HOST_KEY_PIN_SETTING.to_string(),
            "SHA256:nope".to_string(),
        )]));
        let error = host_key_pin_from_profile(&profile).expect_err("a malformed pin refuses");
        assert!(matches!(error, EgressSettingError::MalformedHostKeyPin(_)));
        let message = DbError::from(error).to_string();
        assert!(
            message.contains("'ssh_host_key_pin'") && message.contains("'SHA256:nope'"),
            "{message}"
        );
    }
}
