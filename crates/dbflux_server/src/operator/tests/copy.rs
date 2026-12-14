//! Moved from the module's inline tests.

use dbflux_core::{ConnectionProfile, ValueRef};
use dbflux_ipc::daemon_socket::{OperatorSecret, SecretValue};
use uuid::Uuid;

use crate::operator::copy::*;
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
fn an_ssh_config_alias_is_refused_without_a_pinned_key() {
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
        "SHA256:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB".to_string(),
    )]));

    let reason = normalize_copied_profile(profile, vec![], Some(VALID_PIN))
        .expect_err("two different pins for one tunnel are refused");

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
    let mut profile = ConnectionProfile::new(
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
            ssh_tunnel: Some(tunnel()),
            ssh_tunnel_profile_id: None,
            topology: None,
            sentinel_master_name: None,
            additional_nodes: None,
        },
    );
    profile.connection_settings = None;

    let reason = normalize_copied_profile(profile, vec![], Some(VALID_PIN))
        .expect_err("a pin nothing enforces is refused, not carried");

    assert!(reason.contains("does not enforce"), "{reason}");
}
