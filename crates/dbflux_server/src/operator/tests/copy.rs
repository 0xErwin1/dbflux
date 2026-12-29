//! Moved from the module's inline tests.

use dbflux_core::{ConnectionProfile, ValueRef};
use dbflux_ipc::daemon_socket::{OperatorSecret, SecretValue};
use uuid::Uuid;

use crate::operator::copy::*;
use crate::operator::inline_access::{InlineAccess, PROXY_SECRET_ENTRY};
use crate::store::STORE_PROVIDER_ID;
use dbflux_core::{DbConfig, SshAuthMethod, SshTunnelConfig};

fn postgres_profile() -> ConnectionProfile {
    ConnectionProfile::new(
        "copied",
        DbConfig::Postgres {
            use_uri: false,
            uri: None,
            host: "db.example.com".to_string(),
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

fn secret(field: &str, value: &str) -> OperatorSecret {
    OperatorSecret {
        field: field.to_string(),
        value: SecretValue::new(value),
    }
}

fn tunnel() -> SshTunnelConfig {
    SshTunnelConfig {
        host: "bastion.example.com".to_string(),
        port: 22,
        user: "op".to_string(),
        auth_method: SshAuthMethod::PrivateKey { key_path: None },
        ssh_config_host: None,
    }
}

#[test]
fn hooks_and_hook_bindings_are_stripped_and_the_id_is_new() {
    let mut profile = postgres_profile();
    profile.hooks = Some(dbflux_core::ConnectionHooks::default());
    profile.hook_bindings = Some(dbflux_core::ConnectionHookBindings::default());
    let source = profile.id;

    let normalized = normalize_copied_profile(profile, vec![secret("password", "v")], None)
        .expect("a plain profile with its password is accepted");

    assert_eq!(normalized.profile.hooks, None, "hooks never migrate (M7)");
    assert_eq!(
        normalized.profile.hook_bindings, None,
        "hook bindings never migrate (M7)"
    );
    assert_ne!(normalized.profile.id, source, "the copy is a new profile");
    assert!(!normalized.profile.save_password);
}

#[test]
fn a_copied_secret_becomes_a_store_ref_and_a_store_entry() {
    let profile = postgres_profile();

    let normalized = normalize_copied_profile(profile, vec![secret("password", "s3cret")], None)
        .expect("the password is accepted");

    assert_eq!(
        normalized.profile.value_refs.get("password"),
        Some(&ValueRef::Secret {
            provider: STORE_PROVIDER_ID.to_string(),
            locator: format!("{}/password", normalized.profile.id),
            json_key: None,
        }),
        "the field resolves through the daemon's store"
    );
    assert_eq!(normalized.store_entries.len(), 1);
    assert_eq!(normalized.store_entries[0].name, "password");
    assert_eq!(normalized.store_entries[0].value.expose(), "s3cret");
}

#[test]
fn an_ssh_secret_is_a_store_entry_but_not_a_value_ref() {
    let profile = postgres_profile();

    let normalized = normalize_copied_profile(profile, vec![secret("ssh_secret", "v")], None)
        .expect("the ssh secret is accepted");

    assert!(
        !normalized.profile.value_refs.contains_key("ssh_secret"),
        "the tunnel password is a connect parameter, not a config field"
    );
    assert_eq!(normalized.store_entries[0].name, SSH_SECRET_ENTRY);
}

#[test]
fn a_literal_password_is_moved_into_the_encrypted_store() {
    let mut profile = postgres_profile();
    profile.value_refs.insert(
        "password".to_string(),
        ValueRef::literal("plain-text-password"),
    );
    profile
        .value_refs
        .insert("host".to_string(), ValueRef::literal("db.internal"));

    let normalized = normalize_copied_profile(profile, vec![], None)
        .expect("a literal password is moved, not kept in the profile database");

    assert_eq!(
        normalized.profile.value_refs.get("host"),
        Some(&ValueRef::literal("db.internal")),
        "an ordinary literal stays"
    );
    assert_eq!(
        normalized.profile.value_refs.get("password"),
        Some(&ValueRef::Secret {
            provider: STORE_PROVIDER_ID.to_string(),
            locator: format!("{}/password", normalized.profile.id),
            json_key: None,
        }),
        "the password resolves through the store"
    );
    let entry = normalized
        .store_entries
        .iter()
        .find(|entry| entry.name == "password")
        .expect("the moved password's entry");
    assert_eq!(entry.value.expose(), "plain-text-password");
}

#[test]
fn a_sent_secret_wins_over_the_literal_password() {
    let mut profile = postgres_profile();
    profile.value_refs.insert(
        "password".to_string(),
        ValueRef::literal("the-stale-literal"),
    );

    let normalized =
        normalize_copied_profile(profile, vec![secret("password", "the-sent-secret")], None)
            .expect("the sent secret replaces the literal");

    let entries: Vec<_> = normalized
        .store_entries
        .iter()
        .filter(|entry| entry.name == "password")
        .collect();
    assert_eq!(entries.len(), 1, "one entry, not one per source");
    assert_eq!(entries[0].value.expose(), "the-sent-secret");
    assert_eq!(
        normalized.profile.value_refs.get("password"),
        Some(&ValueRef::Secret {
            provider: STORE_PROVIDER_ID.to_string(),
            locator: format!("{}/password", normalized.profile.id),
            json_key: None,
        })
    );
}

#[test]
fn an_ssh_config_alias_is_refused_even_without_a_pin_to_check() {
    let mut profile = postgres_profile();
    if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
        let mut config = tunnel();
        config.ssh_config_host = Some("bastion-alias".to_string());
        *ssh_tunnel = Some(config);
    }

    // Without a pin there is nothing to refuse about the key itself; the
    // alias is the problem, because the daemon resolves SSH config
    // against its own machine.
    let reason = normalize_copied_profile(profile, vec![], None)
        .expect_err("an alias the daemon cannot resolve is refused, pin or no pin");

    assert!(
        reason.contains("SSH config"),
        "the refusal names the source: {reason}"
    );
}

const PIN_KEY: &str = dbflux_driver_postgres::driver::SSH_HOST_KEY_PIN_SETTING;
const VALID_PIN: &str = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

fn tunnelled_profile() -> ConnectionProfile {
    let mut profile = postgres_profile();
    if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
        *ssh_tunnel = Some(tunnel());
    }
    profile
}

fn pin_of(profile: &ConnectionProfile) -> Option<&str> {
    profile
        .connection_settings
        .as_ref()
        .and_then(|settings| settings.get(PIN_KEY))
        .map(String::as_str)
}

#[test]
fn a_pin_in_the_connection_settings_travels_with_the_copy() {
    let mut profile = tunnelled_profile();
    profile.connection_settings = Some(dbflux_core::FormValues::from([(
        PIN_KEY.to_string(),
        format!("  {}  ", VALID_PIN.replacen("SHA256", "sha256", 1)),
    )]));

    let normalized = normalize_copied_profile(profile, vec![], None)
        .expect("a tunnel that carries a valid pin is copied");

    assert_eq!(
        pin_of(&normalized.profile),
        Some(VALID_PIN),
        "the pin is kept, in the canonical form the driver compares"
    );
}

#[test]
fn a_pin_sent_beside_the_profile_becomes_the_connection_setting() {
    let normalized = normalize_copied_profile(tunnelled_profile(), vec![], Some(VALID_PIN))
        .expect("a valid pin for a tunnel is carried");

    assert_eq!(pin_of(&normalized.profile), Some(VALID_PIN));
}

#[test]
fn a_pin_beside_the_profile_that_disagrees_with_the_setting_is_refused() {
    let mut profile = tunnelled_profile();
    profile.connection_settings = Some(dbflux_core::FormValues::from([(
        PIN_KEY.to_string(),
        format!("SHA256:{}A", "B".repeat(42)),
    )]));

    let reason = normalize_copied_profile(profile, vec![], Some(VALID_PIN))
        .expect_err("two different pins for one tunnel are refused");

    assert!(reason.contains("two different"), "{reason}");
    assert!(reason.contains(PIN_KEY), "{reason}");
}

#[test]
fn a_malformed_pin_is_refused_naming_the_key() {
    for malformed in ["AAAAC3Nza...", "SHA256:short", "MD5:ab:cd"] {
        let mut profile = tunnelled_profile();
        profile.connection_settings = Some(dbflux_core::FormValues::from([(
            PIN_KEY.to_string(),
            malformed.to_string(),
        )]));
        let reason = normalize_copied_profile(profile, vec![], None)
            .expect_err("a malformed pin is refused");
        assert!(reason.contains(&format!("'{PIN_KEY}'")), "{reason}");
        assert!(reason.contains(malformed), "{reason}");
    }

    let reason = normalize_copied_profile(tunnelled_profile(), vec![], Some("AAAAC3Nza..."))
        .expect_err("a malformed pin beside the profile is refused");
    assert!(reason.contains("AAAAC3Nza..."), "{reason}");
    assert!(reason.contains("bastion_host_key"), "{reason}");
    assert!(
        !reason.contains("connection setting"),
        "a frame field is not a connection setting: {reason}"
    );
}

#[test]
fn a_tunnel_without_a_pin_is_copied_without_inventing_one() {
    let normalized = normalize_copied_profile(tunnelled_profile(), vec![], None)
        .expect("an unpinned tunnel is copied; the daemon refuses an unknown host at connect");

    assert_eq!(pin_of(&normalized.profile), None);
}

#[test]
fn a_pin_for_a_profile_without_a_tunnel_is_refused() {
    let mut profile = postgres_profile();
    profile.connection_settings = Some(dbflux_core::FormValues::from([(
        PIN_KEY.to_string(),
        VALID_PIN.to_string(),
    )]));

    let reason = normalize_copied_profile(profile, vec![], None)
        .expect_err("a pin setting with nothing to pin is refused");

    assert!(reason.contains("no SSH tunnel"), "{reason}");
}

#[test]
fn a_pin_for_a_uri_profile_that_bypasses_its_tunnel_is_refused() {
    for (setting, bastion_key) in [(Some(VALID_PIN), None), (None, Some(VALID_PIN))] {
        let mut profile = tunnelled_profile();
        if let DbConfig::Postgres { use_uri, uri, .. } = &mut profile.config {
            *use_uri = true;
            *uri = Some("postgresql://app@db.example.com/app?sslmode=verify-full".to_string());
        }
        if let Some(pin) = setting {
            profile = with_pin_setting(profile, pin);
        }

        let reason = normalize_copied_profile(profile, vec![], bastion_key)
            .expect_err("a pin the URI connect path would never check is refused");

        assert!(reason.contains("URI"), "{reason}");
    }
}

#[test]
fn a_uri_profile_with_a_tunnel_but_no_pin_is_still_copied() {
    let mut profile = tunnelled_profile();
    if let DbConfig::Postgres { use_uri, uri, .. } = &mut profile.config {
        *use_uri = true;
        *uri = Some("postgresql://app@db.example.com/app".to_string());
    }

    normalize_copied_profile(profile, vec![], None).expect("no pin, nothing to bypass");
}

#[test]
fn a_bastion_key_without_a_tunnel_is_refused() {
    let profile = postgres_profile();

    let reason = normalize_copied_profile(profile, vec![], Some("AAAAC3Nza..."))
        .expect_err("a key with nothing to pin is refused");

    assert!(
        reason.contains("no SSH tunnel"),
        "the refusal says what is missing: {reason}"
    );
}

#[test]
fn a_tunnel_password_must_arrive_as_a_secret() {
    let mut profile = postgres_profile();
    if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
        let mut config = tunnel();
        config.auth_method = SshAuthMethod::Password;
        *ssh_tunnel = Some(config);
    }

    let reason = normalize_copied_profile(profile, vec![], None)
        .expect_err("a password tunnel without its password is refused");

    assert!(
        reason.contains(SSH_SECRET_ENTRY),
        "the refusal names where the password belongs: {reason}"
    );
}

#[test]
fn an_ssh_config_alias_tunnel_is_refused() {
    let mut profile = postgres_profile();
    if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
        let mut config = tunnel();
        config.ssh_config_host = Some("bastion-alias".to_string());
        *ssh_tunnel = Some(config);
    }

    let reason = normalize_copied_profile(profile, vec![], Some("key"))
        .expect_err("an alias the daemon cannot resolve is refused");

    assert!(
        reason.contains("SSH config"),
        "the refusal names the source: {reason}"
    );
}

#[test]
fn env_dotenv_and_file_references_are_refused_naming_the_source() {
    for (field, value_ref, named) in [
        (
            "password",
            ValueRef::env("DB_PASSWORD"),
            "environment variable 'DB_PASSWORD'",
        ),
        (
            "password",
            ValueRef::dotenv("/home/op/.env", "DB_PASSWORD"),
            "dotenv file '/home/op/.env'",
        ),
        (
            "password",
            ValueRef::file("/home/op/secret", None),
            "file '/home/op/secret'",
        ),
        (
            "password",
            ValueRef::Secret {
                provider: "keyring".to_string(),
                locator: "elsewhere".to_string(),
                json_key: None,
            },
            "secret provider 'keyring'",
        ),
    ] {
        let mut profile = postgres_profile();
        profile.value_refs.insert(field.to_string(), value_ref);

        let reason = normalize_copied_profile(profile, vec![], None)
            .expect_err("a ref outside the daemon is refused");

        assert!(
            reason.contains(field),
            "the refusal names the field: {reason}"
        );
        assert!(
            reason.contains(named),
            "the refusal names the source: {reason}"
        );
    }
}

#[test]
fn cross_profile_references_are_refused() {
    let mut profile = postgres_profile();
    profile.auth_profile_id = Some(Uuid::new_v4());
    assert!(
        normalize_copied_profile(profile, vec![], None)
            .expect_err("an auth profile reference is refused")
            .contains("auth profile"),
        "the refusal names the reference"
    );

    let mut profile = postgres_profile();
    profile.access_kind = Some(dbflux_core::AccessKind::Ssh {
        ssh_tunnel_profile_id: Uuid::new_v4(),
    });
    assert!(
        normalize_copied_profile(profile, vec![], None)
            .expect_err("a tunnel profile reference is refused")
            .contains("SSH tunnel"),
        "the refusal names the reference"
    );

    let mut profile = postgres_profile();
    if let DbConfig::Postgres {
        ssh_tunnel_profile_id,
        ..
    } = &mut profile.config
    {
        *ssh_tunnel_profile_id = Some(Uuid::new_v4());
    }
    assert!(
        normalize_copied_profile(profile, vec![], None)
            .expect_err("a config tunnel profile reference is refused")
            .contains("tunnel profile"),
        "the refusal names the reference"
    );
}

#[test]
fn a_literal_ref_without_a_matching_secret_is_kept() {
    let mut profile = postgres_profile();
    profile
        .value_refs
        .insert("host".to_string(), ValueRef::literal("db.internal"));

    let normalized = normalize_copied_profile(profile, vec![], None)
        .expect("a literal the desktop declares as no secret is kept");

    assert_eq!(
        normalized.profile.value_refs.get("host"),
        Some(&ValueRef::literal("db.internal"))
    );
}

#[test]
fn a_secret_field_must_be_a_storable_name() {
    let profile = postgres_profile();

    let reason = normalize_copied_profile(profile, vec![secret("a/b", "v")], None)
        .expect_err("a field with a slash cannot be a locator");

    assert!(
        reason.contains("must not contain '/'"),
        "the refusal names the rule: {reason}"
    );
}

#[test]
fn a_store_locator_naming_another_profile_is_refused_like_every_stored_reference() {
    // The C5 binding the daemon enforces for the profiles it loads at startup
    // holds for a copy too: the only values a copy brings are the ones sent
    // as `secrets`, which the daemon binds to the new id itself. A reference
    // that arrives already pointing at the store — at another profile's
    // entries, or at the copied profile's own source id — is refused.
    for names_its_own_id in [false, true] {
        let mut profile = postgres_profile();
        let locator = if names_its_own_id {
            format!("{}/password", profile.id)
        } else {
            format!("{}/password", Uuid::new_v4())
        };
        profile.value_refs.insert(
            "password".to_string(),
            ValueRef::Secret {
                provider: STORE_PROVIDER_ID.to_string(),
                locator: locator.clone(),
                json_key: None,
            },
        );

        let reason = normalize_copied_profile(profile, vec![], None)
            .expect_err("a store reference a copy carries is refused");

        assert!(reason.contains("password"), "names the field: {reason}");
        assert!(
            reason.contains(&format!("locator '{locator}'")),
            "names the locator: {reason}"
        );
    }
}

#[test]
fn parameter_and_auth_references_are_refused() {
    for (value_ref, named) in [
        (
            ValueRef::Parameter {
                provider: "aws-ssm".to_string(),
                name: "/prod/db".to_string(),
                json_key: None,
            },
            "parameter provider 'aws-ssm'",
        ),
        (
            ValueRef::Auth {
                field: "token".to_string(),
            },
            "auth field 'token'",
        ),
    ] {
        let mut profile = postgres_profile();
        profile.value_refs.insert("password".to_string(), value_ref);

        let reason = normalize_copied_profile(profile, vec![], None)
            .expect_err("a ref outside the daemon is refused");

        assert!(reason.contains(named), "{reason}");
    }
}

#[test]
fn a_pin_for_a_driver_that_does_not_enforce_it_is_refused() {
    let mut profile = ConnectionProfile::new("docs", DbConfig::default_mongodb());
    profile.config.assign_ssh_tunnel(Some(tunnel()), None);
    profile.connection_settings = None;

    let reason = normalize_copied_profile(profile, vec![], Some(VALID_PIN))
        .expect_err("a pin nothing enforces is refused, not carried");

    assert!(reason.contains("does not enforce"), "{reason}");
}

fn redis_profile(through_tunnel: bool) -> ConnectionProfile {
    ConnectionProfile::new(
        "cache",
        DbConfig::Redis {
            use_uri: false,
            uri: None,
            host: "cache.example.com".to_string(),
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
    )
}

fn with_pin_setting(mut profile: ConnectionProfile, pin: &str) -> ConnectionProfile {
    profile.connection_settings = Some(dbflux_core::FormValues::from([(
        PIN_KEY.to_string(),
        pin.to_string(),
    )]));
    profile
}

#[test]
fn a_pin_in_the_setting_of_a_driver_that_does_not_enforce_it_is_refused() {
    let mut profile = ConnectionProfile::new("docs", DbConfig::default_mongodb());
    profile.config.assign_ssh_tunnel(Some(tunnel()), None);
    let profile = with_pin_setting(profile, VALID_PIN);

    let reason = normalize_copied_profile(profile, vec![], None)
        .expect_err("a pin nothing enforces is refused, whichever way it arrives");

    assert!(reason.contains("does not enforce"), "{reason}");
}

#[cfg(feature = "redis")]
#[test]
fn a_redis_profile_that_connects_through_a_uri_cannot_carry_a_pin() {
    let mut profile = ConnectionProfile::new("cache", DbConfig::default_redis());
    if let DbConfig::Redis { use_uri, uri, .. } = &mut profile.config {
        *use_uri = true;
        *uri = Some("rediss://cache.example.com:6380/0".to_string());
    }
    profile.config.assign_ssh_tunnel(Some(tunnel()), None);

    let reason = normalize_copied_profile(profile, vec![], Some(VALID_PIN))
        .expect_err("a pin the URI path would never check is refused");

    assert!(reason.contains("URI"), "{reason}");
}

#[cfg(feature = "redis")]
#[test]
fn a_cluster_or_sentinel_redis_profile_cannot_carry_a_pin_and_the_reason_is_the_topology() {
    for (topology, name) in [("cluster", "Cluster"), ("sentinel", "Sentinel")] {
        let mut profile = ConnectionProfile::new("cache", DbConfig::default_redis());
        if let DbConfig::Redis {
            topology: slot,
            sentinel_master_name,
            ..
        } = &mut profile.config
        {
            *slot = Some(topology.to_string());
            *sentinel_master_name = Some("mymaster".to_string());
        }
        profile.config.assign_ssh_tunnel(Some(tunnel()), None);

        let reason = normalize_copied_profile(profile, vec![], Some(VALID_PIN))
            .expect_err("a topology that dials other nodes cannot be pinned");

        assert!(reason.contains(name), "{reason}");
        assert!(reason.contains("standalone Redis only"), "{reason}");
        assert!(!reason.contains("URI"), "{reason}");
    }
}

#[cfg(feature = "redis")]
#[test]
fn a_standalone_redis_profile_with_extra_nodes_cannot_carry_a_pin_either() {
    let mut profile = ConnectionProfile::new("cache", DbConfig::default_redis());
    if let DbConfig::Redis {
        additional_nodes, ..
    } = &mut profile.config
    {
        *additional_nodes = Some("10.0.0.2:6379".to_string());
    }
    profile.config.assign_ssh_tunnel(Some(tunnel()), None);

    let reason = normalize_copied_profile(profile, vec![], Some(VALID_PIN))
        .expect_err("extra nodes are more than the one host a tunnel leads to");

    assert!(reason.contains("standalone Redis only"), "{reason}");
    assert!(reason.contains("additional"), "{reason}");
}

#[cfg(feature = "redis")]
#[test]
fn a_standalone_host_mode_redis_profile_carries_its_pin() {
    let mut profile = ConnectionProfile::new("cache", DbConfig::default_redis());
    profile.config.assign_ssh_tunnel(Some(tunnel()), None);

    let normalized = normalize_copied_profile(profile, vec![], Some(VALID_PIN))
        .expect("the one host a tunnel leads to can be pinned");

    assert_eq!(pin_of(&normalized.profile), Some(VALID_PIN));
}

#[test]
fn a_garbage_pin_without_a_tunnel_is_refused_for_every_driver() {
    let profile = with_pin_setting(redis_profile(false), "garbage");

    let reason = normalize_copied_profile(profile, vec![], None)
        .expect_err("a pin with nothing to bind to is refused");

    assert!(reason.contains("no SSH tunnel"), "{reason}");
}

#[test]
fn a_mongodb_profile_with_a_pin_setting_is_refused_as_documented() {
    let mut profile = ConnectionProfile::new(
        "docs",
        DbConfig::MongoDB {
            use_uri: false,
            uri: None,
            host: "127.0.0.1".to_string(),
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
    profile.connection_settings = Some(dbflux_core::FormValues::from([
        (PIN_KEY.to_string(), VALID_PIN.to_string()),
        (
            dbflux_driver_postgres::driver::TUNNEL_LOOPBACK_EXCEPTION_SETTING.to_string(),
            "true".to_string(),
        ),
    ]));

    let reason = normalize_copied_profile(profile, vec![], None)
        .expect_err("nothing enforces a pin on this driver, so it is refused");

    assert!(reason.contains("does not enforce"), "{reason}");
}

#[test]
fn the_same_pin_in_two_spellings_is_one_pin() {
    let profile = with_pin_setting(
        tunnelled_profile(),
        &format!("  {}  ", VALID_PIN.replacen("SHA256", "sha256", 1)),
    );

    let normalized = normalize_copied_profile(profile, vec![], Some(VALID_PIN))
        .expect("two spellings of one pin do not contradict");

    assert_eq!(pin_of(&normalized.profile), Some(VALID_PIN));
}

#[test]
fn a_padded_or_wrong_length_pin_is_refused() {
    let wrong_length = format!("SHA256:{}", "A".repeat(44));
    let padded = format!("{VALID_PIN}=");
    for malformed in [padded.as_str(), wrong_length.as_str()] {
        let profile = with_pin_setting(tunnelled_profile(), malformed);
        normalize_copied_profile(profile, vec![], None)
            .expect_err("a pin that is not a canonical 32-byte digest is refused");
        normalize_copied_profile(tunnelled_profile(), vec![], Some(malformed))
            .expect_err("the same holds beside the profile");
    }
}

#[test]
fn a_copied_pin_survives_the_daemons_hardening() {
    let normalized = normalize_copied_profile(tunnelled_profile(), vec![], Some(VALID_PIN))
        .expect("a valid pin is carried");
    let mut profile = normalized.profile;

    crate::daemon::egress::harden_profile(&mut profile).expect("a postgres profile is served");

    assert_eq!(pin_of(&profile), Some(VALID_PIN));
}

/// Redshift, SQL Server and Redis enforce the pinned bastion key the way
/// PostgreSQL does, so a copy carries the pin and refuses it where it would never be read.
#[cfg(any(feature = "redshift", feature = "mssql", feature = "redis"))]
fn pin_enforcing_configs() -> Vec<(&'static str, DbConfig)> {
    let mut configs: Vec<(&'static str, DbConfig)> = Vec::new();
    #[cfg(feature = "redshift")]
    configs.extend([("redshift", DbConfig::default_redshift())]);
    #[cfg(feature = "mssql")]
    configs.extend([("mssql", DbConfig::default_sqlserver())]);
    #[cfg(feature = "redis")]
    configs.extend([("redis", DbConfig::default_redis())]);
    configs
}

#[cfg(any(feature = "redshift", feature = "mssql", feature = "redis"))]
#[test]
fn a_pin_for_redshift_sql_server_and_redis_travels_with_the_copy() {
    for (driver, config) in pin_enforcing_configs() {
        let mut profile = ConnectionProfile::new("copied", config);
        profile.config.assign_ssh_tunnel(Some(tunnel()), None);
        profile.connection_settings = Some(dbflux_core::FormValues::from([(
            PIN_KEY.to_string(),
            VALID_PIN.to_string(),
        )]));

        let normalized = normalize_copied_profile(profile, vec![], None)
            .unwrap_or_else(|reason| panic!("{driver} enforces the pin: {reason}"));

        assert_eq!(pin_of(&normalized.profile), Some(VALID_PIN), "{driver}");
    }
}

#[cfg(any(feature = "redshift", feature = "mssql", feature = "redis"))]
#[test]
fn the_pin_key_of_redshift_sql_server_and_redis_is_the_shared_one() {
    #[cfg(feature = "redshift")]
    assert_eq!(
        dbflux_driver_redshift::driver::SSH_HOST_KEY_PIN_SETTING,
        PIN_KEY
    );
    #[cfg(feature = "mssql")]
    assert_eq!(
        dbflux_driver_mssql::driver::SSH_HOST_KEY_PIN_SETTING,
        PIN_KEY
    );
    #[cfg(feature = "redis")]
    assert_eq!(
        dbflux_driver_redis::driver::SSH_HOST_KEY_PIN_SETTING,
        PIN_KEY
    );
}

#[test]
fn the_shared_pin_key_is_the_one_the_drivers_read() {
    assert_eq!(crate::daemon::egress::HOST_KEY_PIN_SETTING, PIN_KEY);
    #[cfg(feature = "mysql")]
    assert_eq!(
        crate::daemon::egress::HOST_KEY_PIN_SETTING,
        dbflux_driver_mysql::driver::SSH_HOST_KEY_PIN_SETTING
    );
}

// ---------------------------------------------------------------------------
// Saved SSH tunnel and proxy profiles carried inline (copy_inline_access)
// ---------------------------------------------------------------------------

fn saved_tunnel() -> dbflux_core::SshTunnelProfile {
    dbflux_core::SshTunnelProfile::new("bastion", tunnel())
}

fn saved_proxy() -> dbflux_core::ProxyProfile {
    let mut proxy = dbflux_core::ProxyProfile::new("corp", dbflux_core::ProxyKind::Socks5);
    proxy.host = "proxy.corp.example".to_string();
    proxy
}

/// A profile that reaches its database through the saved tunnel `saved`, the
/// way the desktop models it: the access kind and the config both name it.
fn profile_through(saved: &dbflux_core::SshTunnelProfile) -> ConnectionProfile {
    let mut profile = postgres_profile();
    profile.access_kind = Some(dbflux_core::AccessKind::Ssh {
        ssh_tunnel_profile_id: saved.id,
    });
    profile.config.assign_ssh_tunnel(None, Some(saved.id));
    profile
}

fn declared(
    ssh_tunnel: Option<dbflux_core::SshTunnelProfile>,
    proxy: Option<dbflux_core::ProxyProfile>,
) -> InlineAccess {
    InlineAccess {
        ssh_tunnel,
        proxy,
        declared: true,
        auth_profile: None,
        managed_access: false,
    }
}

#[test]
fn a_saved_tunnel_is_stored_as_the_copys_inline_tunnel() {
    let saved = saved_tunnel();
    let profile = profile_through(&saved);

    let normalized = normalize_with_inline_access(
        profile,
        vec![],
        None,
        declared(Some(saved.clone()), None),
        &Default::default(),
    )
    .expect("a saved tunnel the profile references is carried inline");

    assert_eq!(
        normalized.profile.config.ssh_tunnel(),
        Some(&saved.config),
        "the tunnel travels with the profile as its own"
    );
    assert_eq!(normalized.profile.config.ssh_tunnel_profile_id(), None);
    assert!(
        matches!(
            normalized.profile.access_kind,
            None | Some(dbflux_core::AccessKind::Direct)
        ),
        "{:?}: nothing references another profile any more",
        normalized.profile.access_kind
    );
}

#[test]
fn a_saved_tunnel_meets_the_inline_tunnels_password_rule() {
    let mut saved = saved_tunnel();
    saved.config.auth_method = SshAuthMethod::Password;
    let profile = profile_through(&saved);

    let refusal = normalize_with_inline_access(
        profile.clone(),
        vec![],
        None,
        declared(Some(saved.clone()), None),
        &Default::default(),
    )
    .expect_err("a password tunnel without its password is refused like an inline one");
    assert!(
        refusal.reason.contains(SSH_SECRET_ENTRY),
        "{}",
        refusal.reason
    );

    let normalized = normalize_with_inline_access(
        profile,
        vec![secret(SSH_SECRET_ENTRY, "tunnel-password")],
        None,
        declared(Some(saved), None),
        &Default::default(),
    )
    .expect("the password travels as the ssh_secret entry");
    assert_eq!(normalized.store_entries.len(), 1);
    assert_eq!(normalized.store_entries[0].name, SSH_SECRET_ENTRY);
}

#[test]
fn a_saved_tunnel_that_is_an_ssh_config_alias_is_refused() {
    let mut saved = saved_tunnel();
    saved.config.ssh_config_host = Some("bastion-alias".to_string());
    let profile = profile_through(&saved);

    let refusal = normalize_with_inline_access(
        profile,
        vec![],
        None,
        declared(Some(saved), None),
        &Default::default(),
    )
    .expect_err("the daemon cannot resolve the desktop's SSH config");

    assert!(refusal.reason.contains("SSH config"), "{}", refusal.reason);
}

#[test]
fn a_saved_tunnel_carries_the_bastion_pin_like_an_inline_one() {
    let saved = saved_tunnel();
    let profile = profile_through(&saved);

    let normalized = normalize_with_inline_access(
        profile,
        vec![],
        Some(VALID_PIN),
        declared(Some(saved), None),
        &Default::default(),
    )
    .expect("a pinned saved tunnel is accepted");

    assert_eq!(
        normalized
            .profile
            .connection_settings
            .as_ref()
            .and_then(|settings| settings.get("ssh_host_key_pin"))
            .map(String::as_str),
        Some(VALID_PIN),
        "the pin lands where the driver reads it"
    );
}

#[test]
fn a_saved_tunnel_the_profile_does_not_reference_is_refused() {
    let saved = saved_tunnel();
    let profile = postgres_profile();

    let refusal = normalize_with_inline_access(
        profile,
        vec![],
        None,
        declared(Some(saved), None),
        &Default::default(),
    )
    .expect_err("a tunnel nothing references is not stored");

    assert!(
        refusal.reason.contains("no profile") || refusal.reason.contains("does not reference"),
        "{}",
        refusal.reason
    );
}

#[test]
fn a_saved_tunnel_that_is_not_the_one_referenced_is_refused() {
    let saved = saved_tunnel();
    let other = saved_tunnel();
    let profile = profile_through(&other);

    let refusal = normalize_with_inline_access(
        profile,
        vec![],
        None,
        declared(Some(saved), None),
        &Default::default(),
    )
    .expect_err("the carried tunnel must be the referenced one");

    assert!(
        refusal.reason.contains(&other.id.to_string()),
        "{}",
        refusal.reason
    );
}

#[test]
fn a_reference_to_a_saved_tunnel_that_was_not_carried_is_refused_naming_it() {
    let saved = saved_tunnel();
    let profile = profile_through(&saved);

    let refusal = normalize_with_inline_access(
        profile,
        vec![],
        None,
        declared(None, None),
        &Default::default(),
    )
    .expect_err("a reference with nothing carried is refused");

    assert_eq!(
        refusal.code,
        dbflux_ipc::daemon_socket::error_code::FORBIDDEN_REFERENCE
    );
    assert!(
        refusal.reason.contains(&saved.id.to_string()),
        "{}",
        refusal.reason
    );
    assert!(refusal.reason.contains("not carried"), "{}", refusal.reason);
}

fn profile_through_proxy(saved: &dbflux_core::ProxyProfile) -> ConnectionProfile {
    let mut profile = postgres_profile();
    profile.proxy_profile_id = Some(saved.id);
    profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
        proxy_profile_id: saved.id,
    });
    profile
}

#[test]
fn a_saved_proxy_is_kept_with_the_copy_under_a_fresh_id() {
    let saved = saved_proxy();
    let profile = profile_through_proxy(&saved);

    let normalized = normalize_with_inline_access(
        profile,
        vec![],
        None,
        declared(None, Some(saved.clone())),
        &Default::default(),
    )
    .expect("a saved proxy the profile references is carried");

    let kept = normalized.proxy.expect("the proxy travels with the copy");
    assert_ne!(kept.id, saved.id, "the daemon keeps it under its own id");
    assert_eq!(kept.host, "proxy.corp.example");
    assert_eq!(kept.kind, dbflux_core::ProxyKind::Socks5);
    assert!(!kept.save_secret, "no keyring on the daemon");
    assert_eq!(normalized.profile.proxy_profile_id, Some(kept.id));
    assert_eq!(
        normalized.profile.access_kind,
        Some(dbflux_core::AccessKind::Proxy {
            proxy_profile_id: kept.id
        })
    );
}

#[test]
fn a_saved_proxys_password_goes_to_the_store_and_is_never_a_value_ref() {
    let mut saved = saved_proxy();
    saved.kind = dbflux_core::ProxyKind::Https;
    saved.auth = dbflux_core::ProxyAuth::Basic {
        username: "svc".to_string(),
    };
    let profile = profile_through_proxy(&saved);

    let refusal = normalize_with_inline_access(
        profile.clone(),
        vec![],
        None,
        declared(None, Some(saved.clone())),
        &Default::default(),
    )
    .expect_err("an authenticated proxy needs its password");
    assert!(
        refusal.reason.contains(PROXY_SECRET_ENTRY),
        "{}",
        refusal.reason
    );

    let normalized = normalize_with_inline_access(
        profile,
        vec![secret(PROXY_SECRET_ENTRY, "proxy-pass")],
        None,
        declared(None, Some(saved)),
        &Default::default(),
    )
    .expect("the password travels as proxy_secret");
    assert_eq!(normalized.store_entries.len(), 1);
    assert_eq!(normalized.store_entries[0].name, PROXY_SECRET_ENTRY);
    assert!(
        !normalized
            .profile
            .value_refs
            .contains_key(PROXY_SECRET_ENTRY),
        "a connect parameter, not a config field"
    );
}

#[test]
fn a_login_over_http_or_socks5_is_refused_at_copy_time_and_nothing_is_kept() {
    for kind in [dbflux_core::ProxyKind::Http, dbflux_core::ProxyKind::Socks5] {
        let mut saved = saved_proxy();
        saved.kind = kind;
        saved.auth = dbflux_core::ProxyAuth::Basic {
            username: "svc-login".to_string(),
        };
        let profile = profile_through_proxy(&saved);

        let refusal = normalize_with_inline_access(
            profile,
            vec![secret(PROXY_SECRET_ENTRY, "proxy-pass")],
            None,
            declared(None, Some(saved)),
            &Default::default(),
        )
        .expect_err("a login in clear is refused");

        assert!(refusal.reason.contains("clear"), "{}", refusal.reason);
        assert!(refusal.reason.contains("HTTPS"), "{}", refusal.reason);
        assert!(refusal.reason.contains(kind.label()), "{}", refusal.reason);
        assert!(
            !refusal.reason.contains("svc-login") && !refusal.reason.contains("proxy-pass"),
            "{}",
            refusal.reason
        );
    }
}

#[test]
fn a_proxy_without_a_login_is_kept_whatever_its_scheme() {
    for kind in [dbflux_core::ProxyKind::Http, dbflux_core::ProxyKind::Socks5] {
        let mut saved = saved_proxy();
        saved.kind = kind;
        let profile = profile_through_proxy(&saved);

        normalize_with_inline_access(
            profile,
            vec![],
            None,
            declared(None, Some(saved)),
            &Default::default(),
        )
        .expect("no login, nothing travels in clear");
    }
}

#[test]
fn a_saved_proxy_the_daemon_cannot_keep_is_refused_with_its_reason() {
    for (change, expected) in [
        (
            (|proxy: &mut dbflux_core::ProxyProfile| proxy.host = String::new()) as fn(&mut _),
            "usable host",
        ),
        (|proxy| proxy.host = "bad host/x".to_string(), "usable host"),
        (|proxy| proxy.port = 0, "port 0"),
        (|proxy| proxy.enabled = false, "disabled"),
        (
            |proxy| proxy.no_proxy = Some("a\nb".to_string()),
            "no-proxy",
        ),
    ] {
        let mut saved = saved_proxy();
        change(&mut saved);
        let profile = profile_through_proxy(&saved);

        let refusal = normalize_with_inline_access(
            profile,
            vec![],
            None,
            declared(None, Some(saved)),
            &Default::default(),
        )
        .expect_err("the proxy is not one the daemon keeps");

        assert!(
            refusal.reason.contains(expected),
            "{expected}: {}",
            refusal.reason
        );
    }
}

#[test]
fn a_proxy_password_without_a_proxy_is_refused_for_a_declared_client() {
    let refusal = normalize_with_inline_access(
        postgres_profile(),
        vec![secret(PROXY_SECRET_ENTRY, "x")],
        None,
        declared(None, None),
        &Default::default(),
    )
    .expect_err("a password for nothing");

    assert!(refusal.reason.contains("no proxy"), "{}", refusal.reason);
}

#[test]
fn a_saved_proxy_nothing_references_is_refused() {
    let saved = saved_proxy();

    let refusal = normalize_with_inline_access(
        postgres_profile(),
        vec![],
        None,
        declared(None, Some(saved)),
        &Default::default(),
    )
    .expect_err("a proxy nothing references is not stored");

    assert!(
        refusal.reason.contains("does not reference"),
        "{}",
        refusal.reason
    );
}

#[test]
fn a_reference_to_a_saved_proxy_that_was_not_carried_is_refused_naming_it() {
    let saved = saved_proxy();
    let profile = profile_through_proxy(&saved);

    let refusal = normalize_with_inline_access(
        profile,
        vec![],
        None,
        declared(None, None),
        &Default::default(),
    )
    .expect_err("a reference with nothing carried is refused");

    assert_eq!(
        refusal.code,
        dbflux_ipc::daemon_socket::error_code::FORBIDDEN_REFERENCE
    );
    assert!(
        refusal.reason.contains(&saved.id.to_string()),
        "{}",
        refusal.reason
    );
    assert!(
        refusal.reason.contains("proxy_profile"),
        "{}",
        refusal.reason
    );
}

#[test]
fn auth_profiles_and_managed_access_stay_refused_with_a_declared_client() {
    let mut profile = postgres_profile();
    profile.auth_profile_id = Some(Uuid::new_v4());
    let refusal = normalize_with_inline_access(
        profile,
        vec![],
        None,
        declared(None, None),
        &Default::default(),
    )
    .expect_err("an auth profile is another local object");
    assert!(
        refusal.reason.contains("auth profile"),
        "{}",
        refusal.reason
    );

    let mut profile = postgres_profile();
    profile.access_kind = Some(dbflux_core::AccessKind::Managed {
        provider: "aws-ssm".to_string(),
        params: Default::default(),
    });
    let refusal = normalize_with_inline_access(
        profile,
        vec![],
        None,
        declared(None, None),
        &Default::default(),
    )
    .expect_err("managed access is not served");
    assert!(
        refusal.reason.contains("managed access"),
        "{}",
        refusal.reason
    );
}

#[test]
fn a_client_that_did_not_declare_the_capability_keeps_the_old_refusals() {
    let saved = saved_tunnel();
    let profile = profile_through(&saved);

    let reason = normalize_copied_profile(profile, vec![], None)
        .expect_err("without the capability a tunnel profile reference is refused as before");

    assert!(
        reason.contains("reference to another profile the daemon does not have"),
        "{reason}"
    );
}

#[test]
fn a_relaxed_copy_binds_a_pinned_key_to_the_tunnel_the_daemon_opens_for_any_driver() {
    let mut mongodb = ConnectionProfile::new("docs", DbConfig::default_mongodb());
    mongodb.config.assign_ssh_tunnel(
        Some(dbflux_core::SshTunnelConfig {
            host: "bastion.example.com".to_string(),
            port: 22,
            user: "ops".to_string(),
            auth_method: dbflux_core::SshAuthMethod::PrivateKey { key_path: None },
            ssh_config_host: None,
        }),
        None,
    );
    let copy = |mode| {
        crate::operator::copy::normalize_copy_in(
            mode,
            mongodb.clone(),
            Vec::new(),
            Some("SHA256:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU"),
            Default::default(),
            &Default::default(),
            &Default::default(),
        )
    };

    assert!(copy(dbflux_core::DaemonEgressMode::Strict).is_err());
    let relaxed = copy(dbflux_core::DaemonEgressMode::Relaxed).expect("accepted");
    let settings = relaxed.profile.connection_settings.expect("settings");
    assert!(settings.contains_key("ssh_host_key_pin"));
}
