//! Copying a profile from the desktop into the daemon (T6, C5, C1, M7).
//!
//! A copy arrives as the desktop's `ConnectionProfile`, the secret values it
//! resolved, and — when the profile reaches its database through a bastion —
//! the pinned host key the desktop verified. The daemon does not trust any of
//! it as it stands: the profile is normalized before anything is written.
//!
//! - Hooks and hook bindings are stripped, never migrated: a hook is a command
//!   and running the desktop's commands on the server is a decision the
//!   operator makes explicitly, never one a copy implies (M7).
//! - Value refs that reach outside the daemon are refused, naming the field
//!   and the source: an environment variable, a dotenv file, an arbitrary
//!   file, another secret provider's locator, a parameter provider or an auth
//!   field all point at a machine the daemon is not (C5).
//! - References to other profiles are refused: an auth profile, a proxy
//!   profile, a tunnel profile or managed access name a profile the daemon
//!   does not have. An inline SSH tunnel is carried, because it holds its own
//!   host, port and user.
//! - Every secret the desktop sends is written into the encrypted store bound
//!   to the new profile id, and the profile's refs are rewritten to resolve
//!   through the store, so the copy never depends on the desktop's keyring.
//! - The pinned bastion host key is written as a store entry bound to the new
//!   profile id and the bastion's host, so the egress path (T5) can refuse
//!   every key but the one the desktop verified (C1).

use dbflux_core::{ConnectionProfile, ValueRef};
use uuid::Uuid;

use dbflux_ipc::daemon_socket::{OperatorSecret, SecretValue};

use crate::store::STORE_PROVIDER_ID;

/// The store entry name carrying an SSH tunnel's password or key passphrase.
/// It is a connect-time parameter, not a driver config field, so it never
/// becomes a value ref: the connect path reads it from the store directly.
pub(crate) const SSH_SECRET_ENTRY: &str = "ssh_secret";

/// The prefix of the store entry name carrying a pinned bastion host key; the
/// bastion's host completes it, so the key is bound to the profile and the
/// host it was verified against.
pub(crate) const BASTION_KEY_PREFIX: &str = "ssh-host-key/";

/// One entry the copy writes into the encrypted store, bound to the new
/// profile id by the store itself.
#[derive(Debug)]
pub(crate) struct StoreEntry {
    pub name: String,
    pub value: SecretValue,
}

/// A normalized copy: the profile as the daemon will store it, and the secrets
/// to write into the encrypted store first. Its `Debug` never carries a
/// secret: the values render `[REDACTED]`.
#[derive(Debug)]
pub(crate) struct NormalizedCopy {
    pub profile: ConnectionProfile,
    pub store_entries: Vec<StoreEntry>,
    /// Whether a pinned bastion host key is among the entries.
    pub carries_bastion_key: bool,
}

/// Normalizes one copied profile, refusing everything the daemon will not
/// accept as it stands. The refusal names the field and the source so the
/// desktop can say what to fix.
///
/// The profile's id becomes a fresh one, so the caller reads the source id
/// before calling this.
pub(crate) fn normalize_copied_profile(
    mut profile: ConnectionProfile,
    secrets: Vec<OperatorSecret>,
    bastion_host_key: Option<&str>,
) -> Result<NormalizedCopy, String> {
    // Cross-profile references name profiles the daemon does not have.
    if let Some(auth) = profile.auth_profile_id {
        return Err(format!(
            "the profile uses an auth profile ({auth}), which is a reference to another \
             profile the daemon does not have; connect without it or configure \
             authentication on the daemon"
        ));
    }
    if let Some(proxy) = profile.proxy_profile_id {
        return Err(format!(
            "the profile uses a proxy profile ({proxy}), which is a reference to another \
             profile the daemon does not have"
        ));
    }
    match profile.access_kind {
        None | Some(dbflux_core::AccessKind::Direct) => {}
        Some(dbflux_core::AccessKind::Ssh { .. }) => {
            return Err(
                "the profile reaches its database through an SSH tunnel profile, which is a \
                 reference to another profile the daemon does not have; copy the tunnel's \
                 host, port and user into the connection instead"
                    .to_string(),
            );
        }
        Some(dbflux_core::AccessKind::Proxy { .. }) => {
            return Err(
                "the profile reaches its database through a proxy profile, which is a \
                 reference to another profile the daemon does not have"
                    .to_string(),
            );
        }
        Some(dbflux_core::AccessKind::Managed { .. }) => {
            return Err(
                "the profile uses managed access, which the daemon does not serve".to_string(),
            );
        }
    }
    if let Some(tunnel) = profile.config.ssh_tunnel_profile_id() {
        return Err(format!(
            "the profile's SSH tunnel is the tunnel profile {tunnel}, which is a reference \
             to another profile the daemon does not have; copy the tunnel's host, port and \
             user into the connection instead"
        ));
    }

    // Value refs that reach outside the daemon's two allowed sources (C5).
    for (field, value_ref) in &profile.value_refs {
        let reason = match value_ref {
            ValueRef::Env { key } => {
                format!("the environment variable '{key}' of the daemon's process")
            }
            ValueRef::Dotenv { path, key } => {
                format!("the dotenv file '{path}' (key '{key}') of the desktop")
            }
            ValueRef::File { path, .. } => {
                format!("the file '{path}', which is a path on the desktop")
            }
            ValueRef::Secret {
                provider, locator, ..
            } => format!(
                "the secret provider '{provider}' (locator '{locator}'), which the daemon \
                 does not share with the desktop"
            ),
            ValueRef::Parameter { provider, name, .. } => format!(
                "the parameter provider '{provider}' (name '{name}'), which the daemon does \
                 not share with the desktop"
            ),
            ValueRef::Auth { field } => {
                format!("the auth field '{field}' of the desktop's auth profile")
            }
            ValueRef::Literal { .. } => continue,
        };
        return Err(format!(
            "the field '{field}' resolves through {reason}; send the value as a secret \
             instead, so the daemon can keep it in its encrypted store"
        ));
    }

    // The secrets become store entries bound to the new profile id; their
    // fields must be storable names.
    let mut store_entries: Vec<StoreEntry> = Vec::new();
    for secret in secrets {
        if secret.field.is_empty() {
            return Err("a copied secret has no field name".to_string());
        }
        if secret.field.contains('/') {
            return Err(format!(
                "the copied secret's field name '{}' must not contain '/'; it becomes the \
                 store entry's name",
                secret.field
            ));
        }
        store_entries.push(StoreEntry {
            name: secret.field,
            value: secret.value,
        });
    }

    // A pinned bastion host key is carried only for a tunnel it can be bound
    // to (C1).
    let carries_bastion_key = bastion_host_key.is_some();
    if let Some(key) = bastion_host_key {
        let Some(tunnel) = profile.config.ssh_tunnel() else {
            return Err(
                "a pinned bastion host key arrived for a profile with no SSH tunnel to bind \
                 it to; the key would pin nothing"
                    .to_string(),
            );
        };
        if tunnel.ssh_config_host.is_some() {
            return Err(
                "the SSH tunnel is an alias into the desktop's SSH config, which the daemon \
                 cannot resolve; copy the tunnel's host, port and user into the connection"
                    .to_string(),
            );
        }
        if key.is_empty() {
            return Err("the pinned bastion host key is empty".to_string());
        }
        store_entries.push(StoreEntry {
            name: format!("{BASTION_KEY_PREFIX}{}", tunnel.host),
            value: SecretValue::new(key),
        });
    }

    // A tunnel that authenticates with a password needs that password in the
    // store, or the copied profile can never connect.
    if let Some(tunnel) = profile.config.ssh_tunnel()
        && matches!(tunnel.auth_method, dbflux_core::SshAuthMethod::Password)
        && !store_entries
            .iter()
            .any(|entry| entry.name == SSH_SECRET_ENTRY)
    {
        return Err(format!(
            "the SSH tunnel '{}' authenticates with a password; send it as the \
             '{SSH_SECRET_ENTRY}' secret so the daemon can keep it in its encrypted store",
            tunnel.host
        ));
    }

    // The copy is a new profile on the daemon: its own id, no hooks (M7), and
    // the store — never the desktop's keyring — as the source of its secrets.
    profile.id = Uuid::new_v4();
    profile.hooks = None;
    profile.hook_bindings = None;
    profile.save_password = false;

    for entry in &store_entries {
        if entry.name == SSH_SECRET_ENTRY {
            // A connect-time parameter, not a config field: no value ref.
            continue;
        }
        profile.value_refs.insert(
            entry.name.clone(),
            ValueRef::Secret {
                provider: STORE_PROVIDER_ID.to_string(),
                locator: format!("{}/{}", profile.id, entry.name),
                json_key: None,
            },
        );
    }

    Ok(NormalizedCopy {
        profile,
        store_entries,
        carries_bastion_key,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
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

        let normalized =
            normalize_copied_profile(profile, vec![secret("password", "s3cret")], None)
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
    fn a_pinned_bastion_key_is_bound_to_the_new_profile_and_the_bastion_host() {
        let mut profile = postgres_profile();
        if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
            *ssh_tunnel = Some(tunnel());
        }

        let normalized = normalize_copied_profile(profile, vec![], Some("AAAAC3Nza..."))
            .expect("the pinned key is carried");

        assert!(normalized.carries_bastion_key);
        let entry = &normalized.store_entries[0];
        assert_eq!(
            entry.name,
            format!("{BASTION_KEY_PREFIX}bastion.example.com"),
            "the entry names the host it pins"
        );
        assert_eq!(entry.value.expose(), "AAAAC3Nza...");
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
}
