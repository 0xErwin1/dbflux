//! Strict egress for Redis (C1'): verified TLS and the standalone topology
//! are the only accepted configuration; the desktop default is unchanged.

use dbflux_core::{ConnectionProfile, DbConfig, DbDriver, FormValues};

use super::{
    EgressTlsPolicy, SSH_HOST_KEY_PIN_SETTING, STRICT_EGRESS_TLS_SETTING, StrictRefusal,
    enforce_strict, host_key_pin_from_profile,
};
use crate::RedisDriver;

const HOST: &str = "cache.example.com";

fn form(ssl_mode: Option<&str>, tls: bool, topology: Option<&str>) -> DbConfig {
    DbConfig::Redis {
        use_uri: false,
        uri: None,
        host: HOST.to_string(),
        port: 6379,
        user: None,
        database: None,
        tls,
        ssl_mode: ssl_mode.map(str::to_string),
        ssl_root_cert_path: None,
        ssl_client_cert_path: None,
        ssl_client_key_path: None,
        ssh_tunnel: None,
        ssh_tunnel_profile_id: None,
        topology: topology.map(str::to_string),
        sentinel_master_name: topology
            .filter(|value| *value == "sentinel")
            .map(|_| "mymaster".to_string()),
        additional_nodes: None,
    }
}

fn uri(text: &str) -> DbConfig {
    let mut config = form(None, false, None);
    if let DbConfig::Redis {
        use_uri, uri: slot, ..
    } = &mut config
    {
        *use_uri = true;
        *slot = Some(text.to_string());
    }
    config
}

fn profile(config: DbConfig, setting: Option<&str>) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new("cache", config);
    if let Some(value) = setting {
        profile.connection_settings = Some(FormValues::from([(
            STRICT_EGRESS_TLS_SETTING.to_string(),
            value.to_string(),
        )]));
    }
    profile
}

fn strict() -> EgressTlsPolicy {
    EgressTlsPolicy { strict: true }
}

fn refusal(config: &DbConfig) -> String {
    enforce_strict(&strict(), config)
        .expect_err("strict egress refuses this configuration")
        .to_string()
}

#[test]
fn the_policy_reads_the_strict_setting_in_any_case_and_refuses_other_spellings() {
    for (value, expected) in [("true", true), ("TRUE", true), ("false", false)] {
        let policy = EgressTlsPolicy::from_profile(&profile(form(None, false, None), Some(value)))
            .expect("a boolean");
        assert_eq!(policy.strict, expected, "{value}");
    }
    assert!(
        !EgressTlsPolicy::from_profile(&profile(form(None, false, None), None))
            .expect("absent")
            .strict
    );

    let error = EgressTlsPolicy::from_profile(&profile(form(None, false, None), Some("yes")))
        .expect_err("a spelling that is not a boolean refuses");
    assert!(error.to_string().contains("egress_tls"), "{error}");
    assert!(error.to_string().contains("'yes'"), "{error}");
}

#[test]
fn strict_accepts_verify_whatever_the_root_or_client_certificates() {
    let mut config = form(Some("verify"), false, None);
    enforce_strict(&strict(), &config).expect("verify is the accepted mode");

    if let DbConfig::Redis {
        ssl_root_cert_path,
        ssl_client_cert_path,
        ssl_client_key_path,
        ..
    } = &mut config
    {
        *ssl_root_cert_path = Some("/etc/ssl/corp-ca.pem".to_string());
        *ssl_client_cert_path = Some("/etc/ssl/client.pem".to_string());
        *ssl_client_key_path = Some("/etc/ssl/client.key".to_string());
    }
    enforce_strict(&strict(), &config).expect("a custom root CA only adds trust anchors");
}

#[test]
fn strict_refuses_off_on_and_unknown_modes_naming_the_mode_and_the_host() {
    for mode in ["off", "on", "", "Verify", "verify-full", "required"] {
        let message = refusal(&form(Some(mode), false, None));
        assert!(message.contains("strict egress"), "{message}");
        assert!(message.contains("ssl_mode=verify"), "{message}");
        assert!(message.contains(&format!("'{mode}'")), "{message}");
        assert!(message.contains(HOST), "{message}");
    }
}

#[test]
fn strict_refuses_the_legacy_tls_flag_because_it_never_verifies() {
    for enabled in [true, false] {
        let message = refusal(&form(None, enabled, None));
        assert!(message.contains("legacy tls flag"), "{message}");
        assert!(message.contains(HOST), "{message}");
    }
}

#[test]
fn strict_refuses_a_uri_that_is_not_verified_rediss() {
    for (text, expected) in [
        ("redis://cache.example.com:6379/0", "redis:// URI"),
        (
            "rediss://cache.example.com:6379/0#insecure",
            "#insecure fragment",
        ),
        ("redis+unix:///var/run/redis.sock", "not a TCP connection"),
        ("not a uri", "cannot be read"),
    ] {
        let message = refusal(&uri(text));
        assert!(message.contains("strict egress"), "{text}: {message}");
        assert!(message.contains(expected), "{text}: {message}");
    }
    enforce_strict(&strict(), &uri("rediss://cache.example.com:6380/2"))
        .expect("a verified rediss URI is accepted");
}

#[test]
fn strict_refuses_cluster_and_sentinel_naming_the_topology_and_the_mode() {
    for (topology, name) in [("cluster", "Cluster"), ("sentinel", "Sentinel")] {
        // Even with verified TLS: the topology alone refuses.
        let message = refusal(&form(Some("verify"), false, Some(topology)));
        assert!(message.contains("strict egress"), "{message}");
        assert!(message.contains(name), "{message}");
        assert!(message.contains("standalone"), "{message}");
        assert!(message.contains(HOST), "{message}");

        let mut by_uri = uri("rediss://cache.example.com:6380/0");
        if let DbConfig::Redis { topology: slot, .. } = &mut by_uri {
            *slot = Some(topology.to_string());
        }
        assert!(refusal(&by_uri).contains(name));
    }
    let standalone = form(Some("verify"), false, Some("standalone"));
    enforce_strict(&strict(), &standalone).expect("an explicit standalone topology is served");
}

#[test]
fn the_desktop_default_is_unchanged_by_the_policy() {
    let policy = EgressTlsPolicy::default();
    for config in [
        form(Some("off"), false, None),
        form(Some("on"), false, None),
        form(None, true, None),
        form(Some("verify"), false, Some("cluster")),
        uri("redis://cache.example.com:6379/0"),
    ] {
        enforce_strict(&policy, &config).expect("a non-strict profile is never refused here");
    }
}

#[test]
fn the_host_key_pin_is_read_validated_and_canonical() {
    let mut pinned = profile(form(None, false, None), None);
    assert_eq!(host_key_pin_from_profile(&pinned).expect("none"), None);

    pinned.connection_settings = Some(FormValues::from([(
        SSH_HOST_KEY_PIN_SETTING.to_string(),
        "garbage".to_string(),
    )]));
    let error = host_key_pin_from_profile(&pinned).expect_err("a malformed pin refuses");
    assert!(error.to_string().contains("ssh_host_key_pin"), "{error}");
}

fn connect_error(profile: &ConnectionProfile) -> String {
    match RedisDriver::new().connect_with_secrets(profile, None, None) {
        Ok(_) => panic!("the connection was expected to be refused"),
        Err(error) => error.to_string(),
    }
}

#[test]
fn the_driver_refuses_every_insecure_strict_profile_before_dialling() {
    // Port 1 on loopback has no listener: a connect attempt would fail with a
    // connection error, so a message naming strict egress proves the refusal
    // came first.
    let mut insecure = form(Some("on"), false, None);
    if let DbConfig::Redis { host, port, .. } = &mut insecure {
        *host = "127.0.0.1".to_string();
        *port = 1;
    }
    let mut cluster = insecure.clone();
    if let DbConfig::Redis { topology, .. } = &mut cluster {
        *topology = Some("cluster".to_string());
    }
    for config in [
        insecure,
        cluster,
        uri("redis://127.0.0.1:1/0"),
        uri("rediss://127.0.0.1:1/0#insecure"),
    ] {
        let message = connect_error(&profile(config, Some("true")));
        assert!(message.contains("strict egress"), "{message}");
    }
}

#[test]
fn the_driver_refuses_a_malformed_strict_setting_instead_of_staying_open() {
    let mut config = form(Some("on"), false, None);
    if let DbConfig::Redis { host, port, .. } = &mut config {
        *host = "127.0.0.1".to_string();
        *port = 1;
    }
    let message = connect_error(&profile(config, Some("maybe")));
    assert!(message.contains("egress_tls"), "{message}");
}

#[test]
fn a_non_strict_profile_still_fails_with_its_own_connection_error() {
    let mut config = form(Some("off"), false, None);
    if let DbConfig::Redis { host, port, .. } = &mut config {
        *host = "127.0.0.1".to_string();
        *port = 1;
    }
    let message = connect_error(&profile(config, None));
    assert!(!message.contains("strict egress"), "{message}");
}

#[test]
fn strict_refusal_variants_render_the_mode_and_host() {
    let refusal = StrictRefusal::DetectedTopologyNotServed {
        topology: "Cluster",
        host: HOST.to_string(),
    };
    assert!(refusal.to_string().contains("Cluster"));
    assert!(refusal.to_string().contains("strict egress"));
}
