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

    let no_tunnel = enforce_verified_tls(&strict_with_loopback(), "prefer", "db.internal", false)
        .expect_err("the exception cannot apply without a tunnel")
        .to_string();
    assert!(
        no_tunnel.contains("no SSH tunnel"),
        "the refusal must explain why the exception did not apply: {no_tunnel}"
    );

    let non_loopback = enforce_verified_tls(&strict_with_loopback(), "prefer", "db.internal", true)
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
