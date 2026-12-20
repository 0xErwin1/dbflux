//! The daemon's strict egress rules (C1', F3): which profiles are served and
//! what each one is hardened with.

use dbflux_core::{
    ConnectionProfile, DbConfig, FormValues, SshAuthMethod, SshTunnelConfig, ValueRef,
};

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

/// A profile of a driver with no strict gate and no provided-stream
/// transport: MongoDB, direct, with no settings.
fn ungated(host: &str) -> ConnectionProfile {
    let mut profile = mongodb(host, false, None);
    profile.config.assign_ssh_tunnel(None, None);
    profile.connection_settings = None;
    profile
}

/// A Redis profile.
#[cfg(feature = "redis")]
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
fn the_refusal_names_only_routes_that_work_for_the_driver() {
    // MongoDB has no strict gate and no provided-stream transport: the loopback
    // SSH tunnel would be refused at the hop check, so it is not suggested.
    let refusal = check_available(&ungated("cache.example.com"))
        .expect_err("mongodb has no strict gate")
        .routed_through(&registry());
    let message = refusal.to_string();
    assert!(message.contains("'mongodb'"), "{message}");
    assert!(!message.contains("SSH tunnel"), "{message}");
    assert!(!message.contains(EXCEPTION_KEY), "{message}");
    assert!(message.contains("no route serves it"), "{message}");

    // Before the registry is consulted the message claims no route either.
    let unsettled = check_available(&ungated("cache.example.com"))
        .expect_err("mongodb has no strict gate")
        .to_string();
    assert!(!unsettled.contains("SSH tunnel"), "{unsettled}");

    // A driver that does run over a provided stream is told the route.
    let mut serving =
        check_available(&ungated("cache.example.com")).expect_err("mongodb has no strict gate");
    serving.tunnel_route = Some(true);
    let message = serving.to_string();
    assert!(message.contains("SSH tunnel"), "{message}");
    assert!(message.contains(EXCEPTION_KEY), "{message}");
}

#[test]
fn a_driver_without_a_strict_gate_is_refused_naming_the_driver() {
    let mut profile = ungated("cache.example.com");
    let refusal = harden_profile(&mut profile).expect_err("mongodb has no strict gate");

    let message = refusal.to_string();
    assert!(message.contains("'mongodb'"), "{message}");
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
            check_available(&mongodb(host, false, None)).is_ok(),
            "{host} through a tunnel with the flag is the exception"
        );
    }

    // Each missing part leaves the refusal in force, starting from the
    // fixture that is accepted and changing only that part.
    let mut without_flag = mongodb("127.0.0.1", false, None);
    without_flag.connection_settings = None;
    assert!(
        check_available(&without_flag).is_err(),
        "no flag: never taken by accident"
    );

    let mut without_tunnel = mongodb("127.0.0.1", false, None);
    if let DbConfig::MongoDB { ssh_tunnel, .. } = &mut without_tunnel.config {
        *ssh_tunnel = None;
    }
    assert!(
        check_available(&without_tunnel).is_err(),
        "no tunnel: the loopback would be the daemon's own"
    );

    assert!(
        check_available(&mongodb("docs.example.com", false, None)).is_err(),
        "a target past the bastion is a network hop"
    );

    let mut flag_not_true = mongodb("127.0.0.1", false, None);
    flag_not_true.connection_settings = Some(FormValues::from([(
        EXCEPTION_KEY.to_string(),
        "false".to_string(),
    )]));
    assert!(
        check_available(&flag_not_true).is_err(),
        "only 'true' requests the exception"
    );
}

#[test]
fn the_loopback_exception_is_refused_when_value_resolution_can_replace_the_host() {
    let mut profile = mongodb("127.0.0.1", false, None);
    assert!(check_available(&profile).is_ok());

    profile
        .value_refs
        .insert("host".to_string(), ValueRef::literal("docs.example.com"));

    assert!(
        check_available(&profile).is_err(),
        "the host the driver dials is not the one the profile names"
    );
}

#[test]
fn a_value_ref_that_leaves_the_host_alone_keeps_the_exception() {
    let mut profile = mongodb("127.0.0.1", false, None);
    profile
        .value_refs
        .insert("user".to_string(), ValueRef::literal("app"));

    assert!(check_available(&profile).is_ok());
}

#[test]
fn a_strict_gated_driver_never_keeps_the_drivers_own_loopback_waiver() {
    let mut profile = postgres("127.0.0.1");
    if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
        *ssh_tunnel = Some(tunnel());
    }
    profile.connection_settings = Some(FormValues::from([(
        EXCEPTION_KEY.to_string(),
        "true".to_string(),
    )]));

    harden_profile(&mut profile).expect("a postgres profile is served");

    let settings = profile.connection_settings.as_ref().expect("settings");
    assert_eq!(settings.get(STRICT_KEY).map(String::as_str), Some("true"));
    assert_eq!(
        settings.get(EXCEPTION_KEY),
        None,
        "the daemon's exception is for drivers without a gate; the gate's own waiver is off"
    );
}

fn mongodb(host: &str, use_uri: bool, uri: Option<&str>) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "docs",
        DbConfig::MongoDB {
            use_uri,
            uri: uri.map(str::to_string),
            host: host.to_string(),
            port: 27017,
            user: None,
            database: None,
            auth_database: None,
            ssl_mode: None,
            ssl_root_cert_path: None,
            ssl_client_cert_path: None,
            ssl_client_key_path: None,
            ssh_tunnel: Some(tunnel()),
            ssh_tunnel_profile_id: None,
        },
    );
    profile.connection_settings = Some(FormValues::from([(
        EXCEPTION_KEY.to_string(),
        "true".to_string(),
    )]));
    profile
}

#[test]
fn the_loopback_exception_is_refused_for_mongodb_uris_and_host_lists() {
    assert!(check_available(&mongodb("127.0.0.1", false, None)).is_ok());
    for uri in [
        "mongodb://127.0.0.1:27017,evil.example.com:27017/?replicaSet=rs0",
        "mongodb+srv://cluster.example.com/db",
        "mongodb://127.0.0.1:27017",
    ] {
        assert!(
            check_available(&mongodb("127.0.0.1", true, Some(uri))).is_err(),
            "{uri}"
        );
    }
    assert!(
        check_available(&mongodb("127.0.0.1,evil.example.com", false, None)).is_err(),
        "a host list in the host field"
    );
}

#[test]
fn the_loopback_exception_is_refused_for_a_uri_that_can_name_other_hosts() {
    let profile = mongodb(
        "127.0.0.1",
        true,
        Some("mongodb://127.0.0.1/?replicaSet=rs0"),
    );
    assert!(check_available(&profile).is_err());

    // A driver with a strict gate is served, whatever its URI names: the gate
    // verifies every host the URI can dial, and the exception does not apply.
    let mut config = dbflux_core::DbConfig::default_sqlserver();
    if let DbConfig::SqlServer { use_uri, uri, .. } = &mut config {
        *use_uri = true;
        *uri = Some("sqlserver://127.0.0.1;failoverPartner=evil.example.com".to_string());
    }
    let profile = ConnectionProfile::new("ms", config);
    #[cfg(feature = "mssql")]
    assert!(check_available(&profile).is_ok());
    #[cfg(not(feature = "mssql"))]
    assert!(check_available(&profile).is_err());
}

#[test]
fn hardening_leaves_the_pinned_bastion_key_intact() {
    const PIN_KEY: &str = dbflux_driver_postgres::driver::SSH_HOST_KEY_PIN_SETTING;
    const PIN: &str = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    let mut profile = postgres("db.example.com");
    if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
        *ssh_tunnel = Some(tunnel());
    }
    profile.connection_settings = Some(FormValues::from([
        (PIN_KEY.to_string(), PIN.to_string()),
        (EXCEPTION_KEY.to_string(), "true".to_string()),
    ]));

    harden_profile(&mut profile).expect("a pinned postgres profile is served");

    let settings = profile.connection_settings.as_ref().expect("settings");
    assert_eq!(settings.get(PIN_KEY).map(String::as_str), Some(PIN));
    assert_eq!(settings.get(STRICT_KEY).map(String::as_str), Some("true"));
    assert_eq!(
        settings.get(EXCEPTION_KEY),
        None,
        "the waiver is still stripped"
    );
}

/// The drivers this build registers that can run over a provided stream.
fn registry() -> std::collections::HashMap<String, std::sync::Arc<dyn dbflux_core::DbDriver>> {
    let mut drivers: std::collections::HashMap<String, std::sync::Arc<dyn dbflux_core::DbDriver>> =
        std::collections::HashMap::new();
    drivers.insert(
        "postgres".to_string(),
        std::sync::Arc::new(dbflux_driver_postgres::PostgresDriver::new()),
    );
    #[cfg(feature = "redshift")]
    drivers.insert(
        "redshift".to_string(),
        std::sync::Arc::new(dbflux_driver_redshift::RedshiftDriver::new()),
    );
    #[cfg(feature = "mssql")]
    drivers.insert(
        "mssql".to_string(),
        std::sync::Arc::new(dbflux_driver_mssql::MssqlDriver::new()),
    );
    #[cfg(feature = "redis")]
    drivers.insert(
        "redis".to_string(),
        std::sync::Arc::new(dbflux_driver_redis::RedisDriver::new()),
    );
    drivers
}

fn through_proxy(mut profile: ConnectionProfile) -> ConnectionProfile {
    let proxy_id = uuid::Uuid::new_v4();
    profile.proxy_profile_id = Some(proxy_id);
    profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
        proxy_profile_id: proxy_id,
    });
    profile
}

#[test]
fn a_profile_with_no_hop_always_passes_the_hop_check() {
    use crate::daemon::egress::check_hop_egress;

    assert_eq!(
        check_hop_egress(&registry(), &postgres("db.example.com")),
        Ok(())
    );
    assert_eq!(
        check_hop_egress(&registry(), &ungated("cache.example.com")),
        Ok(()),
        "a direct profile of any driver is not the hop check's business"
    );
}

#[test]
fn a_driver_that_takes_a_provided_stream_is_served_through_a_proxy_or_a_tunnel() {
    use crate::daemon::egress::check_hop_egress;

    assert_eq!(
        check_hop_egress(&registry(), &through_proxy(postgres("db.example.com"))),
        Ok(())
    );
    let mut tunnelled = postgres("db.example.com");
    tunnelled.config.assign_ssh_tunnel(Some(tunnel()), None);
    assert_eq!(check_hop_egress(&registry(), &tunnelled), Ok(()));
}

#[test]
fn a_driver_that_cannot_take_a_stream_is_refused_through_a_proxy_and_through_a_tunnel() {
    use crate::daemon::egress::{HopRefusal, check_hop_egress};

    let proxied = through_proxy(ungated("cache.example.com"));
    let refusal = check_hop_egress(&registry(), &proxied).expect_err("mongodb has no stream");
    let message = refusal.to_string();
    assert!(message.contains("'mongodb'"), "{message}");
    assert!(message.contains("a proxy"), "{message}");
    assert!(message.contains("local port"), "{message}");
    assert!(
        message.contains("postgres"),
        "names what is served: {message}"
    );

    // The bastion-loopback exception relaxes TLS only; it never lets a driver
    // open a listener.
    let tunnelled = mongodb("127.0.0.1", false, None);
    assert!(
        check_available(&tunnelled).is_ok(),
        "the exception is about TLS and still applies"
    );
    assert!(matches!(
        check_hop_egress(&registry(), &tunnelled),
        Err(HopRefusal::DriverCannotTakeStream {
            hop: "an SSH tunnel",
            ..
        })
    ));
}

#[test]
fn a_profile_that_names_a_proxy_and_a_tunnel_is_ambiguous_whatever_its_driver() {
    use crate::daemon::egress::{HopRefusal, check_hop_egress};

    let mut both = through_proxy(postgres("db.example.com"));
    both.config.assign_ssh_tunnel(Some(tunnel()), None);

    assert_eq!(
        check_hop_egress(&registry(), &both),
        Err(HopRefusal::Ambiguous)
    );
    assert!(
        HopRefusal::Ambiguous.to_string().contains("ambiguous"),
        "the reason says why"
    );
}

#[test]
fn a_saved_tunnel_reference_counts_as_a_tunnel() {
    use crate::daemon::egress::{HopRefusal, check_hop_egress};

    let mut referenced = through_proxy(postgres("db.example.com"));
    referenced.access_kind = Some(dbflux_core::AccessKind::Ssh {
        ssh_tunnel_profile_id: uuid::Uuid::new_v4(),
    });
    referenced.proxy_profile_id = None;
    assert_eq!(check_hop_egress(&registry(), &referenced), Ok(()));

    referenced.proxy_profile_id = Some(uuid::Uuid::new_v4());
    assert_eq!(
        check_hop_egress(&registry(), &referenced),
        Err(HopRefusal::Ambiguous)
    );
}

// ---------------------------------------------------------------------------
// Redshift and SQL Server: the second and third drivers with the strict gate
// ---------------------------------------------------------------------------

#[cfg(feature = "redshift")]
mod redshift_gate {
    use super::*;

    const REDSHIFT_STRICT_KEY: &str = dbflux_driver_redshift::driver::STRICT_EGRESS_TLS_SETTING;
    const REDSHIFT_PIN_KEY: &str = dbflux_driver_redshift::driver::SSH_HOST_KEY_PIN_SETTING;

    fn redshift() -> ConnectionProfile {
        ConnectionProfile::new("rs", DbConfig::default_redshift())
    }

    #[test]
    fn a_redshift_profile_is_served_and_hardened_with_the_drivers_own_strict_setting() {
        let mut profile = redshift();
        check_available(&profile).expect("redshift has a strict gate");

        harden_profile(&mut profile).expect("a redshift profile is served");

        let settings = profile.connection_settings.as_ref().expect("settings");
        assert_eq!(
            settings.get(REDSHIFT_STRICT_KEY).map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn a_redshift_profile_that_switched_the_gate_off_or_kept_a_waiver_is_hardened_anyway() {
        let mut profile = redshift();
        profile.connection_settings = Some(FormValues::from([
            (REDSHIFT_STRICT_KEY.to_string(), "false".to_string()),
            (EXCEPTION_KEY.to_string(), "true".to_string()),
        ]));

        harden_profile(&mut profile).expect("a redshift profile is served");

        let settings = profile.connection_settings.as_ref().expect("settings");
        assert_eq!(
            settings.get(REDSHIFT_STRICT_KEY).map(String::as_str),
            Some("true")
        );
        assert_eq!(settings.get(EXCEPTION_KEY), None, "the waiver is stripped");
    }

    #[test]
    fn a_redshift_profile_is_served_through_a_proxy_and_a_tunnel_and_keeps_its_pin() {
        use crate::daemon::egress::{check_hop_egress, host_key_pin_setting_of};

        assert_eq!(
            check_hop_egress(&registry(), &through_proxy(redshift())),
            Ok(())
        );
        let mut tunnelled = redshift();
        tunnelled.config.assign_ssh_tunnel(Some(tunnel()), None);
        assert_eq!(check_hop_egress(&registry(), &tunnelled), Ok(()));

        assert_eq!(host_key_pin_setting_of("redshift"), Some(REDSHIFT_PIN_KEY));
        assert_eq!(
            REDSHIFT_PIN_KEY,
            crate::daemon::egress::HOST_KEY_PIN_SETTING
        );
    }
}

#[cfg(feature = "mssql")]
mod mssql_gate {
    use super::*;

    const MSSQL_STRICT_KEY: &str = dbflux_driver_mssql::driver::STRICT_EGRESS_TLS_SETTING;
    const MSSQL_PIN_KEY: &str = dbflux_driver_mssql::driver::SSH_HOST_KEY_PIN_SETTING;

    fn mssql() -> ConnectionProfile {
        ConnectionProfile::new("ms", DbConfig::default_sqlserver())
    }

    #[test]
    fn a_sql_server_profile_is_served_and_hardened_with_the_drivers_own_strict_setting() {
        let mut profile = mssql();
        check_available(&profile).expect("sql server has a strict gate");

        harden_profile(&mut profile).expect("a sql server profile is served");

        let settings = profile.connection_settings.as_ref().expect("settings");
        assert_eq!(
            settings.get(MSSQL_STRICT_KEY).map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn a_sql_server_profile_that_switched_the_gate_off_or_kept_a_waiver_is_hardened_anyway() {
        let mut profile = mssql();
        profile.connection_settings = Some(FormValues::from([
            (MSSQL_STRICT_KEY.to_string(), "false".to_string()),
            (EXCEPTION_KEY.to_string(), "true".to_string()),
        ]));

        harden_profile(&mut profile).expect("a sql server profile is served");

        let settings = profile.connection_settings.as_ref().expect("settings");
        assert_eq!(
            settings.get(MSSQL_STRICT_KEY).map(String::as_str),
            Some("true")
        );
        assert_eq!(settings.get(EXCEPTION_KEY), None, "the waiver is stripped");
    }

    #[test]
    fn a_sql_server_profile_is_served_through_a_proxy_and_a_tunnel_and_keeps_its_pin() {
        use crate::daemon::egress::{check_hop_egress, host_key_pin_setting_of};

        assert_eq!(
            check_hop_egress(&registry(), &through_proxy(mssql())),
            Ok(())
        );
        let mut tunnelled = mssql();
        tunnelled.config.assign_ssh_tunnel(Some(tunnel()), None);
        assert_eq!(check_hop_egress(&registry(), &tunnelled), Ok(()));

        assert_eq!(host_key_pin_setting_of("mssql"), Some(MSSQL_PIN_KEY));
        assert_eq!(MSSQL_PIN_KEY, crate::daemon::egress::HOST_KEY_PIN_SETTING);
    }
}

#[cfg(all(feature = "redshift", feature = "mssql", feature = "redis"))]
#[test]
fn the_refusal_names_every_gated_driver_the_build_serves() {
    let mut profile = ungated("cache.example.com");
    let message = harden_profile(&mut profile)
        .expect_err("mongodb has no strict gate")
        .to_string();

    for driver in ["postgres", "redshift", "mssql", "redis"] {
        assert!(message.contains(driver), "{driver}: {message}");
    }
}

// ---------------------------------------------------------------------------
// Redis: the fourth driver with the strict gate (standalone only)
// ---------------------------------------------------------------------------

#[cfg(feature = "redis")]
mod redis_gate {
    use super::*;

    const REDIS_STRICT_KEY: &str = dbflux_driver_redis::driver::STRICT_EGRESS_TLS_SETTING;
    const REDIS_PIN_KEY: &str = dbflux_driver_redis::driver::SSH_HOST_KEY_PIN_SETTING;

    #[test]
    fn a_redis_profile_is_served_and_hardened_with_the_drivers_own_strict_setting() {
        let mut profile = redis("cache.example.com", false, false);
        check_available(&profile).expect("redis has a strict gate");

        harden_profile(&mut profile).expect("a redis profile is served");

        let settings = profile.connection_settings.as_ref().expect("settings");
        assert_eq!(
            settings.get(REDIS_STRICT_KEY).map(String::as_str),
            Some("true")
        );
        assert_eq!(REDIS_STRICT_KEY, STRICT_KEY, "one key for every driver");
    }

    #[test]
    fn a_redis_profile_that_switched_the_gate_off_or_kept_a_waiver_is_hardened_anyway() {
        let mut profile = redis("127.0.0.1", true, true);
        profile.connection_settings = Some(FormValues::from([
            (REDIS_STRICT_KEY.to_string(), "false".to_string()),
            (EXCEPTION_KEY.to_string(), "true".to_string()),
        ]));

        harden_profile(&mut profile).expect("a redis profile is served");

        let settings = profile.connection_settings.as_ref().expect("settings");
        assert_eq!(
            settings.get(REDIS_STRICT_KEY).map(String::as_str),
            Some("true")
        );
        assert_eq!(settings.get(EXCEPTION_KEY), None, "the waiver is stripped");
    }

    #[test]
    fn a_redis_profile_is_served_through_a_proxy_and_a_tunnel_and_keeps_its_pin() {
        use crate::daemon::egress::{check_hop_egress, host_key_pin_setting_of};

        assert_eq!(
            check_hop_egress(
                &registry(),
                &through_proxy(redis("cache.example.com", false, false))
            ),
            Ok(())
        );
        assert_eq!(
            check_hop_egress(&registry(), &redis("cache.example.com", true, false)),
            Ok(())
        );

        assert_eq!(host_key_pin_setting_of("redis"), Some(REDIS_PIN_KEY));
        assert_eq!(REDIS_PIN_KEY, crate::daemon::egress::HOST_KEY_PIN_SETTING);
    }

    #[test]
    fn a_redis_host_profile_names_its_one_host_as_the_hop_target_and_the_others_name_none() {
        use crate::daemon::egress::dial_target;

        for topology in [None, Some(""), Some("standalone"), Some(" standalone ")] {
            let mut profile = redis("cache.example.com", false, false);
            if let DbConfig::Redis { topology: slot, .. } = &mut profile.config {
                *slot = topology.map(str::to_string);
            }
            assert_eq!(
                dial_target(&profile.config),
                Some("cache.example.com"),
                "{topology:?}"
            );
        }

        for topology in ["cluster", "sentinel"] {
            let mut profile = redis("cache.example.com", false, false);
            if let DbConfig::Redis { topology: slot, .. } = &mut profile.config {
                *slot = Some(topology.to_string());
            }
            assert_eq!(dial_target(&profile.config), None, "{topology}");
        }

        let mut by_uri = redis("cache.example.com", false, false);
        if let DbConfig::Redis { use_uri, uri, .. } = &mut by_uri.config {
            *use_uri = true;
            *uri = Some("rediss://cache.example.com:6380/0".to_string());
        }
        assert_eq!(
            dial_target(&by_uri.config),
            None,
            "a URI names its own hosts"
        );
    }

    #[test]
    fn other_drivers_keep_the_core_rule_for_the_hop_target() {
        use crate::daemon::egress::dial_target;

        assert_eq!(
            dial_target(&postgres("db.example.com").config),
            Some("db.example.com")
        );
        let mut by_uri = postgres("db.example.com");
        if let DbConfig::Postgres { use_uri, .. } = &mut by_uri.config {
            *use_uri = true;
        }
        assert_eq!(dial_target(&by_uri.config), None);
    }

    #[test]
    fn a_hardened_cluster_or_sentinel_profile_is_refused_by_the_driver_naming_the_mode() {
        use dbflux_core::DbDriver;

        for (topology, name) in [("cluster", "Cluster"), ("sentinel", "Sentinel")] {
            let mut profile = redis("127.0.0.1", false, false);
            if let DbConfig::Redis {
                topology: slot,
                sentinel_master_name,
                ssl_mode,
                port,
                ..
            } = &mut profile.config
            {
                *slot = Some(topology.to_string());
                *sentinel_master_name = Some("mymaster".to_string());
                *ssl_mode = Some("verify".to_string());
                *port = 1;
            }
            harden_profile(&mut profile).expect("served: the driver decides the topology");

            let error = dbflux_driver_redis::RedisDriver::new()
                .connect_with_secrets(&profile, None, None)
                .err()
                .expect("strict egress refuses the topology");

            let message = error.to_string();
            assert!(message.contains("strict egress"), "{message}");
            assert!(message.contains(name), "{message}");
        }
    }

    #[test]
    fn a_hardened_redis_profile_without_verified_tls_is_refused_before_dialling() {
        use dbflux_core::DbDriver;

        let mut profile = redis("127.0.0.1", false, false);
        if let DbConfig::Redis { ssl_mode, port, .. } = &mut profile.config {
            *ssl_mode = Some("on".to_string());
            *port = 1;
        }
        harden_profile(&mut profile).expect("served");

        let message = dbflux_driver_redis::RedisDriver::new()
            .connect_with_secrets(&profile, None, None)
            .err()
            .expect("an insecure mode is refused")
            .to_string();

        assert!(message.contains("strict egress"), "{message}");
        assert!(message.contains("ssl_mode=verify"), "{message}");
    }
}
