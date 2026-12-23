//! Relaxed egress: the daemon's configuration and what it admits.

use std::collections::HashMap;
use std::sync::Arc;

use dbflux_core::{ConnectionProfile, DaemonEgressMode, DbConfig, DbDriver, FormValues};

use super::{ConfigFixture, other_uid, valid_config_with_agents};
use crate::daemon::config::DaemonStartupError;
use crate::daemon::egress::{admit_profile, check_hop_egress_in, check_served};
use dbflux_ipc::daemon_socket::current_uid;

fn drivers() -> HashMap<String, Arc<dyn DbDriver>> {
    let mut drivers: HashMap<String, Arc<dyn DbDriver>> = HashMap::new();
    drivers.insert(
        "postgres".to_string(),
        Arc::new(dbflux_driver_postgres::PostgresDriver::new()),
    );
    drivers.insert(
        "mongodb".to_string(),
        Arc::new(dbflux_driver_mongodb::MongoDriver::new()),
    );
    #[cfg(feature = "redis")]
    drivers.insert(
        "redis".to_string(),
        Arc::new(dbflux_driver_redis::RedisDriver::new()),
    );
    drivers
}

fn config_with(line: &str) -> String {
    let daemon = current_uid();
    let operator = other_uid(daemon);
    let body = valid_config_with_agents(operator, &[(other_uid(operator), "agent")]);
    format!("{line}\n{body}")
}

#[test]
fn the_egress_key_is_strict_when_absent_and_reads_both_modes() {
    let fixture = ConfigFixture::new();
    for (line, mode) in [
        ("", DaemonEgressMode::Strict),
        ("egress = \"strict\"", DaemonEgressMode::Strict),
        ("egress = \"relaxed\"", DaemonEgressMode::Relaxed),
    ] {
        let settings = fixture.load(&config_with(line)).expect("accepted");
        assert_eq!(settings.egress_mode(), mode, "{line}");
    }
}

#[test]
fn an_unknown_egress_mode_is_refused_with_the_two_it_knows() {
    let fixture = ConfigFixture::new();

    let error = fixture
        .load(&config_with("egress = \"open\""))
        .expect_err("an unknown mode must not start the daemon");

    assert!(
        matches!(&error, DaemonStartupError::UnknownEgressMode { value } if value == "open"),
        "{error:?}"
    );
    let message = error.to_string();
    assert!(message.contains("\"strict\""), "{message}");
    assert!(message.contains("\"relaxed\""), "{message}");
}

#[test]
fn relaxed_admits_a_profile_as_it_names_itself_and_drops_the_gate_a_strict_copy_kept() {
    let mut profile = ConnectionProfile::new("pg", DbConfig::default_postgres());
    profile.connection_settings = Some(FormValues::from([
        ("egress_tls".to_string(), "true".to_string()),
        ("kept".to_string(), "yes".to_string()),
    ]));
    let config = profile.config.clone();

    admit_profile(&drivers(), &mut profile, DaemonEgressMode::Relaxed).expect("served");

    assert_eq!(profile.config, config, "the mode it names, including none");
    let settings = profile.connection_settings.as_ref().expect("settings");
    assert!(!settings.contains_key("egress_tls"));
    assert_eq!(settings.get("kept").map(String::as_str), Some("yes"));

    admit_profile(&drivers(), &mut profile, DaemonEgressMode::Strict).expect("served");
    let settings = profile.connection_settings.as_ref().expect("settings");
    assert_eq!(settings.get("egress_tls").map(String::as_str), Some("true"));
}

#[test]
fn relaxed_serves_mongodb_and_redis_cluster_which_strict_refuses() {
    let drivers = drivers();
    let mongodb = ConnectionProfile::new("docs", DbConfig::default_mongodb());
    assert!(check_served(&drivers, &mongodb, DaemonEgressMode::Strict).is_err());
    assert_eq!(
        check_served(&drivers, &mongodb, DaemonEgressMode::Relaxed),
        Ok(())
    );
    let mut tunnelled = mongodb;
    tunnelled.proxy_profile_id = Some(uuid::Uuid::new_v4());
    assert!(check_hop_egress_in(&drivers, &tunnelled, DaemonEgressMode::Strict).is_err());
    assert_eq!(
        check_hop_egress_in(&drivers, &tunnelled, DaemonEgressMode::Relaxed),
        Ok(())
    );

    #[cfg(feature = "redis")]
    {
        let mut config = DbConfig::default_redis();
        if let DbConfig::Redis { topology, .. } = &mut config {
            *topology = Some("cluster".to_string());
        }
        let cluster = ConnectionProfile::new("cache", config);
        assert_eq!(
            check_served(&drivers, &cluster, DaemonEgressMode::Relaxed),
            Ok(())
        );
    }
}

#[test]
fn relaxed_still_refuses_a_file_path_driver() {
    let sqlite = ConnectionProfile::new("file", DbConfig::default_sqlite());

    let reason = check_served(&drivers(), &sqlite, DaemonEgressMode::Relaxed)
        .expect_err("no file-path driver is served");

    assert!(reason.contains("sqlite"), "{reason}");
}

fn mongodb_with_host(value: &str) -> ConnectionProfile {
    let mut config = DbConfig::default_mongodb();
    if let DbConfig::MongoDB { host, .. } = &mut config {
        *host = value.to_string();
    }
    ConnectionProfile::new("docs", config)
}

#[test]
fn a_mongodb_host_that_would_end_the_uri_host_is_refused_on_arrival_in_both_modes() {
    for host in [
        "db.internal/?tlsCAFile=/etc/passwd&x=",
        "db.internal?tls=false",
        "a&b",
        "user@db.internal",
        "db.internal#x",
        "db internal",
        "db.internal\n",
    ] {
        for mode in [DaemonEgressMode::Strict, DaemonEgressMode::Relaxed] {
            let reason = admit_profile(&drivers(), &mut mongodb_with_host(host), mode)
                .expect_err("refused on arrival");
            assert!(reason.contains("'host'"), "{host:?} {mode:?}: {reason}");
        }
    }
    admit_profile(
        &drivers(),
        &mut mongodb_with_host("db-1.internal"),
        DaemonEgressMode::Relaxed,
    )
    .expect("a host name");
}

#[test]
fn the_real_sqlite_driver_is_refused_in_relaxed_on_arrival() {
    let mut drivers = drivers();
    drivers.insert(
        "sqlite".to_string(),
        Arc::new(dbflux_driver_sqlite::SqliteDriver::new()),
    );
    let mut sqlite = ConnectionProfile::new("file", DbConfig::default_sqlite());

    let reason = admit_profile(&drivers, &mut sqlite, DaemonEgressMode::Relaxed)
        .expect_err("a file path on the server is not served");

    assert!(
        reason.contains("does not serve the driver 'sqlite'"),
        "{reason}"
    );
}
