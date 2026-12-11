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
//!   through the store, so the copy never depends on the desktop's keyring. A
//!   literal `password` moves into the store too: the daemon's profile
//!   database keeps literals in the clear, and a password is never that.
//! - A pinned bastion host key is refused, not carried: the daemon's connect
//!   path cannot enforce it yet, and a pin that is stored but ignored would
//!   report a verification that never happens. When the enforcement path
//!   exists, the pin will land as a store entry bound to the new profile id
//!   and the bastion's host (C1).

use dbflux_core::{ConnectionProfile, ValueRef};
use uuid::Uuid;

use dbflux_ipc::daemon_socket::{OperatorSecret, SecretValue};

use crate::store::STORE_PROVIDER_ID;

/// The store entry name carrying an SSH tunnel's password or key passphrase.
/// It is a connect-time parameter, not a driver config field, so it never
/// becomes a value ref: the connect path reads it from the store directly.
pub(crate) const SSH_SECRET_ENTRY: &str = "ssh_secret";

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
}

/// Normalizes one copied profile, refusing everything the daemon will not
/// accept as it stands. The refusal names the field and the source so the
/// desktop can say what to fix.
///
/// The profile's id becomes a fresh one, so the caller reads the source id
/// before calling this. The work is staged — references validated to the end
/// before any entry is constructed, then the profile rewritten from the
/// validated list — so a refusal leaves nothing half-built behind it.
pub(crate) fn normalize_copied_profile(
    mut profile: ConnectionProfile,
    secrets: Vec<OperatorSecret>,
    bastion_host_key: Option<&str>,
) -> Result<NormalizedCopy, String> {
    refuse_cross_profile_references(&profile)?;
    refuse_outside_value_refs(&profile)?;

    let mut store_entries = collect_store_entries(secrets)?;
    validate_tunnel(&profile, &store_entries, bastion_host_key)?;

    // A literal password never reaches the profile database: the desktop's
    // config loader would persist it in the clear. It moves into the store
    // unless the operator sent a replacement for it.
    move_literal_password_into_the_store(&profile, &mut store_entries);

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
    })
}

/// Cross-profile references name profiles the daemon does not have.
fn refuse_cross_profile_references(profile: &ConnectionProfile) -> Result<(), String> {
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
    Ok(())
}

/// Value refs that reach outside the daemon's two allowed sources (C5).
fn refuse_outside_value_refs(profile: &ConnectionProfile) -> Result<(), String> {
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
    Ok(())
}

/// The secrets become store entries bound to the new profile id; their fields
/// must be storable names.
fn collect_store_entries(secrets: Vec<OperatorSecret>) -> Result<Vec<StoreEntry>, String> {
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
    Ok(store_entries)
}

/// The tunnel the copy carries must be one the daemon can dial itself, and a
/// pinned bastion host key must be one the daemon can enforce.
fn validate_tunnel(
    profile: &ConnectionProfile,
    store_entries: &[StoreEntry],
    bastion_host_key: Option<&str>,
) -> Result<(), String> {
    let tunnel = profile.config.ssh_tunnel();

    // A pin with nothing to bind to is refused before anything else about it.
    if bastion_host_key.is_some() && tunnel.is_none() {
        return Err(
            "a pinned bastion host key arrived for a profile with no SSH tunnel to bind \
             it to; the key would pin nothing"
                .to_string(),
        );
    }

    // An alias is refused with or without a pin: the daemon resolves SSH
    // config against its own machine, where the desktop's alias means
    // nothing.
    if tunnel.is_some_and(|tunnel| tunnel.ssh_config_host.is_some()) {
        return Err(
            "the SSH tunnel is an alias into the desktop's SSH config, which the daemon \
             cannot resolve; copy the tunnel's host, port and user into the connection"
                .to_string(),
        );
    }

    // A pin is refused outright: the daemon's connect path cannot enforce it
    // yet — the Postgres resolver drops the field and the SSH layer falls
    // back to its own known-hosts check — so carrying it would report a
    // verification that never happens.
    if bastion_host_key.is_some() {
        return Err(
            "the daemon cannot enforce a pinned bastion host key yet: its connect path \
             would fall back to its own known-hosts check and report the pin as verified. \
             Copy the tunnel without the pin, or wait for the daemon to enforce pins"
                .to_string(),
        );
    }

    // A tunnel that authenticates with a password needs that password in the
    // store, or the copied profile can never connect.
    if let Some(tunnel) = tunnel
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
    Ok(())
}

/// Moves a literal `password` into the store, unless the operator sent a
/// replacement for it: the daemon's profile database keeps literals in the
/// clear, and a password is never a literal the daemon should store.
fn move_literal_password_into_the_store(
    profile: &ConnectionProfile,
    store_entries: &mut Vec<StoreEntry>,
) {
    if store_entries.iter().any(|entry| entry.name == "password") {
        return;
    }
    if let Some(ValueRef::Literal { value }) = profile.value_refs.get("password") {
        store_entries.push(StoreEntry {
            name: "password".to_string(),
            value: SecretValue::new(value.clone()),
        });
    }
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

    #[test]
    fn a_pinned_bastion_key_is_refused_until_the_daemon_enforces_it() {
        let mut profile = postgres_profile();
        if let DbConfig::Postgres { ssh_tunnel, .. } = &mut profile.config {
            *ssh_tunnel = Some(tunnel());
        }

        // The pin has no enforcement path yet: the Postgres resolver drops
        // fields it does not recognize, so a carried pin would be reported as
        // verified while the tunnel actually falls back to known-hosts.
        // Carrying it silently is worse than refusing it.
        let reason = normalize_copied_profile(profile, vec![], Some("AAAAC3Nza..."))
            .expect_err("a pin the daemon cannot enforce is refused, not carried");

        assert!(
            reason.contains("cannot enforce"),
            "the refusal names what is missing: {reason}"
        );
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
