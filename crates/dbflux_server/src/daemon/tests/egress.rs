//! The daemon's strict egress rules (C1', F3): which profiles are served and
//! what each one is hardened with.

use dbflux_core::{ConnectionProfile, DbConfig, FormValues, SshAuthMethod, SshTunnelConfig};

use crate::daemon::egress::{check_available, harden_profile};

const STRICT_KEY: &str = dbflux_driver_postgres::driver::STRICT_EGRESS_TLS_SETTING;
const EXCEPTION_KEY: &str = dbflux_driver_postgres::driver::TUNNEL_LOOPBACK_EXCEPTION_SETTING;

fn postgres(host: &str) -> ConnectionProfile {
    ConnectionProfile::new(
        "pg",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 5432,
            user: "app".to_string(),
            database: "app".to_string(),
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: None,
            ssh_tunnel_profile_id: None,
        },
    )
}

fn tunnel() -> SshTunnelConfig {
    SshTunnelConfig {
        host: "bastion.example.com".to_string(),
        port: 22,
        user: "op".to_string(),
        auth_method: SshAuthMethod::Password,
        ssh_config_host: None,
    }
}

/// A Redis profile: a driver with no strict gate.
fn redis(host: &str, through_tunnel: bool, exception: bool) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "cache",
        DbConfig::Redis {
            use_uri: false,
            uri: None,
            host: host.to_string(),
            port: 6379,
            user: None,
            database: None,
            tls: false,
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: through_tunnel.then(tunnel),
            ssh_tunnel_profile_id: None,
            topology: None,
            sentinel_master_name: None,
            additional_nodes: None,
        },
    );
    if exception {
        profile.connection_settings = Some(FormValues::from([(
            EXCEPTION_KEY.to_string(),
            "true".to_string(),
        )]));
    }
    profile
}

#[test]
fn a_postgres_profile_is_hardened_with_the_drivers_own_strict_setting() {
    let mut profile = postgres("db.example.com");
    harden_profile(&mut profile).expect("a postgres profile is served");

    let settings = profile.connection_settings.as_ref().expect("settings");
    assert_eq!(settings.get(STRICT_KEY).map(String::as_str), Some("true"));
}

#[test]
fn a_profile_that_switched_the_gate_off_is_hardened_anyway() {
    let mut profile = postgres("db.example.com");
    profile.connection_settings = Some(FormValues::from([(
        STRICT_KEY.to_string(),
        "false".to_string(),
    )]));

    harden_profile(&mut profile).expect("a postgres profile is served");

    assert_eq!(
        profile
            .connection_settings
            .as_ref()
            .and_then(|settings| settings.get(STRICT_KEY))
            .map(String::as_str),
        Some("true"),
        "the daemon's gate is not the profile's to turn off"
    );
}

#[test]
fn a_driver_without_a_strict_gate_is_refused_naming_the_driver() {
    let mut profile = redis("cache.example.com", false, false);
    let refusal = harden_profile(&mut profile).expect_err("redis has no strict gate");

    let message = refusal.to_string();
    assert!(message.contains("'redis'"), "{message}");
    assert!(
        message.contains("postgres"),
        "names what is served: {message}"
    );
}

#[test]
fn the_bastion_loopback_exception_is_taken_only_when_requested_and_shaped_for_it() {
    // Requested, through a tunnel, to the bastion's own loopback: allowed.
    for host in ["127.0.0.1", "::1", "localhost", "LOCALHOST"] {
        assert!(
            check_available(&redis(host, true, true)).is_ok(),
            "{host} through a tunnel with the flag is the exception"
        );
    }

    // Each missing part leaves the refusal in force.
    assert!(
        check_available(&redis("127.0.0.1", true, false)).is_err(),
        "no flag: never taken by accident"
    );
    assert!(
        check_available(&redis("127.0.0.1", false, true)).is_err(),
        "no tunnel: the loopback would be the daemon's own"
    );
    assert!(
        check_available(&redis("cache.example.com", true, true)).is_err(),
        "a target past the bastion is a network hop"
    );
}
