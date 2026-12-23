use super::*;
use crate::{
    AccessKind, ConnectionProfile, DatabaseCategory, DbConfig, DbDriver, DbError, DbKind,
    DriverCapabilities, DriverFormDef, DriverKey, DriverMetadata, DriverMetadataBuilder,
    FormValues, QueryLanguage,
};

struct Driver(DriverMetadata);

impl DbDriver for Driver {
    fn kind(&self) -> DbKind {
        DbKind::Postgres
    }

    fn metadata(&self) -> &DriverMetadata {
        &self.0
    }

    fn driver_key(&self) -> DriverKey {
        "builtin:test".into()
    }

    fn form_definition(&self) -> &DriverFormDef {
        unreachable!("the daemon egress rules never read the form")
    }

    fn build_config(&self, _values: &FormValues) -> Result<DbConfig, DbError> {
        unreachable!("the daemon egress rules never build a config")
    }

    fn extract_values(&self, _config: &DbConfig) -> FormValues {
        FormValues::new()
    }

    fn connect_with_secrets(
        &self,
        _profile: &ConnectionProfile,
        _password: Option<&secrecy::SecretString>,
        _ssh_secret: Option<&secrecy::SecretString>,
    ) -> Result<Box<dyn crate::Connection>, DbError> {
        unreachable!("the daemon egress rules never connect")
    }

    fn test_connection(&self, _profile: &ConnectionProfile) -> Result<(), DbError> {
        Ok(())
    }
}

fn driver(capabilities: DriverCapabilities) -> Driver {
    Driver(
        DriverMetadataBuilder::new(
            "test",
            "Test",
            DatabaseCategory::Relational,
            QueryLanguage::Sql,
        )
        .capabilities(capabilities)
        .build(),
    )
}

fn profile() -> ConnectionProfile {
    ConnectionProfile::new("p", DbConfig::default_postgres())
}

fn proxied() -> ConnectionProfile {
    let mut profile = profile();
    profile.proxy_profile_id = Some(uuid::Uuid::new_v4());
    profile
}

const BOTH: [DaemonEgressMode; 2] = [DaemonEgressMode::Strict, DaemonEgressMode::Relaxed];

#[test]
fn the_mode_is_strict_by_default_and_parses_only_its_two_names() {
    assert_eq!(DaemonEgressMode::default(), DaemonEgressMode::Strict);
    for mode in BOTH {
        assert_eq!(DaemonEgressMode::parse(mode.as_str()), Some(mode));
    }
    for other in ["", "Strict", "loose", "true"] {
        assert_eq!(DaemonEgressMode::parse(other), None, "{other}");
    }
}

#[test]
fn a_driver_that_declares_nothing_is_refused_in_both_modes_and_names_the_mode() {
    let plain = driver(DriverCapabilities::empty());
    for mode in BOTH {
        let reason = plain
            .daemon_egress_refusal(&profile(), mode)
            .expect("refused");
        assert!(reason.contains(mode.as_str()), "{reason}");
    }
}

#[test]
fn a_relaxed_only_driver_is_refused_in_strict_and_served_in_relaxed() {
    let allowed = driver(DriverCapabilities::empty());
    let reason = relaxed_only_refusal(&allowed, &profile(), DaemonEgressMode::Strict)
        .expect("refused in strict");
    assert!(reason.contains("strict mode"), "{reason}");
    assert_eq!(
        relaxed_only_refusal(&allowed, &profile(), DaemonEgressMode::Relaxed),
        None
    );
    assert_eq!(
        relaxed_only_refusal(&allowed, &proxied(), DaemonEgressMode::Relaxed),
        None
    );
}

#[test]
fn a_hop_on_a_driver_without_streams_is_refused_in_strict_only() {
    let plain = driver(DriverCapabilities::empty());
    let reason = gated_refusal(&plain, &proxied(), DaemonEgressMode::Strict, |_| Ok(()))
        .expect("strict opens no listener");
    assert!(reason.contains("strict mode"), "{reason}");
    assert_eq!(
        gated_refusal(&plain, &proxied(), DaemonEgressMode::Relaxed, |_| Ok(())),
        None
    );

    let streaming = driver(DriverCapabilities::PROVIDED_STREAM);
    assert_eq!(
        gated_refusal(&streaming, &proxied(), DaemonEgressMode::Strict, |_| Ok(())),
        None
    );
}

#[test]
fn a_proxy_with_a_tunnel_is_refused_in_both_modes() {
    let streaming = driver(DriverCapabilities::PROVIDED_STREAM);
    let mut both = proxied();
    both.access_kind = Some(AccessKind::Ssh {
        ssh_tunnel_profile_id: uuid::Uuid::new_v4(),
    });
    for mode in BOTH {
        assert!(gated_refusal(&streaming, &both, mode, |_| Ok(())).is_some());
    }
}

#[test]
fn a_gate_runs_on_the_hardened_profile_in_strict_and_never_in_relaxed() {
    let gated = driver(DriverCapabilities::PROVIDED_STREAM);
    let mut waived = profile();
    waived.connection_settings = Some(FormValues::from([(
        TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
        "true".to_string(),
    )]));

    let refusal = gated_refusal(&gated, &waived, DaemonEgressMode::Strict, |hardened| {
        let settings = hardened.connection_settings.as_ref().expect("settings");
        assert_eq!(
            settings.get(STRICT_EGRESS_TLS_SETTING).map(String::as_str),
            Some("true")
        );
        assert!(!settings.contains_key(TUNNEL_LOOPBACK_EXCEPTION_SETTING));
        Err(DbError::connection_failed("the gate said no".to_string()))
    });
    assert!(refusal.expect("refused").contains("the gate said no"));

    let relaxed = gated_refusal(&gated, &waived, DaemonEgressMode::Relaxed, |_| {
        panic!("relaxed runs no gate")
    });
    assert_eq!(relaxed, None);
}

#[test]
fn lifting_the_gate_removes_only_the_strict_setting() {
    let mut profile = profile();
    profile.connection_settings = Some(FormValues::from([
        (STRICT_EGRESS_TLS_SETTING.to_string(), "true".to_string()),
        ("kept".to_string(), "value".to_string()),
    ]));
    lift_verified_tls(&mut profile);
    let settings = profile.connection_settings.expect("settings");
    assert!(!settings.contains_key(STRICT_EGRESS_TLS_SETTING));
    assert_eq!(settings.get("kept").map(String::as_str), Some("value"));
}

#[test]
fn a_listener_stands_in_for_one_host_or_a_redis_seed_and_never_for_a_uri() {
    let mut redis = DbConfig::default_redis();
    if let DbConfig::Redis { topology, .. } = &mut redis {
        *topology = Some("cluster".to_string());
    }
    assert!(listener_target(&redis).is_some());
    assert!(listener_target(&DbConfig::default_mongodb()).is_some());

    let mut uri = DbConfig::default_mongodb();
    if let DbConfig::MongoDB { use_uri, .. } = &mut uri {
        *use_uri = true;
    }
    assert_eq!(listener_target(&uri), None);
}
