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
fn strict_accepts_verify_identity_on_a_direct_connection() {
    assert_eq!(
        enforce_verified_tls(&STRICT, "VERIFY_IDENTITY", "db.internal", false),
        Ok(())
    );
    assert_eq!(
        enforce_verified_tls(&STRICT, "verify_identity", "db.internal", false),
        Ok(()),
        "the mode comparison is case-insensitive"
    );
}

#[test]
fn strict_refuses_verify_identity_through_a_tunnel_unless_the_exception_applies() {
    let cannot_verify = Err(MysqlStrictRefusal::TunnelCannotVerifyHost {
        host: "db.internal".to_string(),
    });
    assert_eq!(
        enforce_verified_tls(&STRICT, "VERIFY_IDENTITY", "db.internal", true),
        cannot_verify,
        "the client would verify the loopback listener, not the database host"
    );
    assert_eq!(
        enforce_verified_tls(
            &strict_with_loopback(),
            "VERIFY_IDENTITY",
            "db.internal",
            true
        ),
        cannot_verify,
        "a requested exception does not cover a non-loopback target"
    );
    assert_eq!(
        enforce_verified_tls(&STRICT, "VERIFY_IDENTITY", "127.0.0.1", true),
        Err(MysqlStrictRefusal::TunnelCannotVerifyHost {
            host: "127.0.0.1".to_string(),
        }),
        "a loopback target alone does not take the exception"
    );
    assert_eq!(
        enforce_verified_tls(
            &strict_with_loopback(),
            "VERIFY_IDENTITY",
            "127.0.0.1",
            true
        ),
        Ok(()),
        "the explicit exception applies"
    );

    let message = enforce_verified_tls(&STRICT, "VERIFY_IDENTITY", "db.internal", true)
        .expect_err("refused")
        .to_string();
    assert!(
        message.contains("db.internal")
            && message.contains("cannot verify")
            && message.contains("bastion's own loopback"),
        "the refusal must name the host and the supported configuration: {message}"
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
