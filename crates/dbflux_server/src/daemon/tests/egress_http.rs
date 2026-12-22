//! The HTTP drivers (Trino, Presto, InfluxDB, ClickHouse, Turso) under the daemon's
//! strict egress (C1', C6): each is hardened with its own gate, and each takes
//! a proxy or an SSH hop as a provided stream.

#![cfg(any(
    feature = "trino",
    feature = "presto",
    feature = "influxdb",
    feature = "clickhouse",
    feature = "turso"
))]

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_core::{ConnectionProfile, DbConfig, DbDriver, FormValues};

use crate::daemon::egress::{check_available, check_hop_egress, harden_profile};

/// A profile of each HTTP driver this build serves, with the driver's own
/// constant for the gate. Each driver is behind its own feature, so the list
/// is built one push at a time.
#[allow(clippy::vec_init_then_push)]
fn http_profiles() -> Vec<(&'static str, ConnectionProfile, &'static str)> {
    let mut profiles = Vec::new();
    #[cfg(feature = "trino")]
    profiles.push((
        "trino",
        ConnectionProfile::new(
            "warehouse",
            DbConfig::Trino {
                url: "https://trino.example.com:8443".to_string(),
                user: "alice".to_string(),
                catalog: None,
                schema: None,
                request_timeout_seconds: None,
            },
        ),
        dbflux_driver_trino::STRICT_EGRESS_TLS_SETTING,
    ));
    #[cfg(feature = "presto")]
    profiles.push((
        "presto",
        ConnectionProfile::new(
            "warehouse",
            DbConfig::Presto {
                url: "https://presto.example.com:8443".to_string(),
                user: "alice".to_string(),
                catalog: None,
                schema: None,
                request_timeout_seconds: None,
            },
        ),
        dbflux_driver_presto::STRICT_EGRESS_TLS_SETTING,
    ));
    #[cfg(feature = "influxdb")]
    profiles.push((
        "influxdb",
        ConnectionProfile::new(
            "metrics",
            DbConfig::InfluxDB {
                version: dbflux_core::InfluxVersion::V2,
                url: "https://influx.example.com:8086".to_string(),
                org: Some("org".to_string()),
                default_bucket: None,
                retention_policy: None,
                user: None,
                request_timeout_seconds: None,
            },
        ),
        dbflux_driver_influxdb::STRICT_EGRESS_TLS_SETTING,
    ));
    #[cfg(feature = "clickhouse")]
    profiles.push((
        "clickhouse",
        ConnectionProfile::new(
            "events",
            DbConfig::ClickHouse {
                url: "https://clickhouse.example.com:8443".to_string(),
                user: "default".to_string(),
                database: "default".to_string(),
                request_timeout_seconds: None,
            },
        ),
        dbflux_driver_clickhouse::STRICT_EGRESS_TLS_SETTING,
    ));
    #[cfg(feature = "turso")]
    profiles.push((
        "turso",
        ConnectionProfile::new(
            "edge",
            DbConfig::Turso {
                url: "libsql://edge-org.turso.io".to_string(),
            },
        ),
        dbflux_driver_turso::STRICT_EGRESS_TLS_SETTING,
    ));
    profiles
}

fn registry() -> HashMap<String, Arc<dyn DbDriver>> {
    let mut drivers: HashMap<String, Arc<dyn DbDriver>> = HashMap::new();
    #[cfg(feature = "trino")]
    drivers.insert(
        "trino".to_string(),
        Arc::new(dbflux_driver_trino::TrinoDriver::new()),
    );
    #[cfg(feature = "presto")]
    drivers.insert(
        "presto".to_string(),
        Arc::new(dbflux_driver_presto::PrestoDriver::new()),
    );
    #[cfg(feature = "influxdb")]
    drivers.insert(
        "influxdb".to_string(),
        Arc::new(dbflux_driver_influxdb::InfluxDriver::new()),
    );
    #[cfg(feature = "clickhouse")]
    drivers.insert(
        "clickhouse".to_string(),
        Arc::new(dbflux_driver_clickhouse::ClickHouseDriver::new()),
    );
    #[cfg(feature = "turso")]
    drivers.insert(
        "turso".to_string(),
        Arc::new(dbflux_driver_turso::TursoDriver::new()),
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
fn every_http_driver_uses_the_one_gate_key_the_daemon_sets() {
    for (driver, _, key) in http_profiles() {
        assert_eq!(key, "egress_tls", "{driver}");
    }
}

#[test]
fn an_http_profile_is_served_and_hardened_with_its_drivers_own_setting() {
    for (driver, mut profile, key) in http_profiles() {
        check_available(&profile)
            .unwrap_or_else(|refusal| panic!("{driver} is served in daemon mode: {refusal}"));
        harden_profile(&mut profile).unwrap_or_else(|refusal| panic!("{driver}: {refusal}"));

        let settings = profile.connection_settings.as_ref().expect("settings");
        assert_eq!(
            settings.get(key).map(String::as_str),
            Some("true"),
            "{driver}"
        );
    }
}

#[test]
fn an_http_profile_that_switched_the_gate_off_is_hardened_anyway() {
    for (driver, mut profile, key) in http_profiles() {
        profile.connection_settings =
            Some(FormValues::from([(key.to_string(), "false".to_string())]));

        harden_profile(&mut profile).expect("served");

        assert_eq!(
            profile
                .connection_settings
                .as_ref()
                .and_then(|settings| settings.get(key))
                .map(String::as_str),
            Some("true"),
            "{driver}: the daemon's gate is not the profile's to turn off"
        );
    }
}

#[test]
fn a_hardened_http_profile_refuses_plain_http_in_the_driver_itself() {
    let drivers = registry();
    for (driver, mut profile, _) in http_profiles() {
        match &mut profile.config {
            #[cfg(feature = "trino")]
            DbConfig::Trino { url, .. } => *url = "http://trino.example.com:8080".to_string(),
            #[cfg(feature = "presto")]
            DbConfig::Presto { url, .. } => *url = "http://presto.example.com:8080".to_string(),
            #[cfg(feature = "influxdb")]
            DbConfig::InfluxDB { url, .. } => *url = "http://influx.example.com:8086".to_string(),
            #[cfg(feature = "clickhouse")]
            DbConfig::ClickHouse { url, .. } => {
                *url = "http://clickhouse.example.com:8123".to_string()
            }
            #[cfg(feature = "turso")]
            DbConfig::Turso { url } => *url = "http://edge-org.turso.io".to_string(),
            _ => unreachable!("{driver}"),
        }
        harden_profile(&mut profile).expect("served");

        let error = drivers[driver]
            .connect_with_secrets(&profile, None, None)
            .err()
            .unwrap_or_else(|| panic!("{driver} must refuse http under the gate"));

        assert!(error.to_string().contains("https://"), "{driver}: {error}");
    }
}

#[test]
fn an_http_driver_takes_a_proxy_as_a_provided_stream() {
    let drivers = registry();
    for (driver, profile, _) in http_profiles() {
        assert_eq!(
            check_hop_egress(&drivers, &through_proxy(profile)),
            Ok(()),
            "{driver} runs over a provided stream"
        );
    }
}

#[test]
fn an_http_driver_takes_a_saved_ssh_hop_as_a_provided_stream() {
    let drivers = registry();
    for (driver, mut profile, _) in http_profiles() {
        profile.access_kind = Some(dbflux_core::AccessKind::Ssh {
            ssh_tunnel_profile_id: uuid::Uuid::new_v4(),
        });
        assert_eq!(
            check_hop_egress(&drivers, &profile),
            Ok(()),
            "{driver} runs over a provided stream"
        );
    }
}

#[test]
fn the_refusal_for_a_driver_without_a_gate_lists_the_http_drivers() {
    let mongo = ConnectionProfile::new(
        "documents",
        DbConfig::External {
            kind: dbflux_core::DbKind::MongoDB,
            values: FormValues::new(),
        },
    );
    let message = check_available(&mongo).expect_err("no gate").to_string();
    for (driver, _, _) in http_profiles() {
        assert!(message.contains(driver), "{driver}: {message}");
    }
}
