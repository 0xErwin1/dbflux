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
//!   host, port and user, and so are the saved tunnel and proxy a client that
//!   declared `copy_inline_access` sends with the copy ([`super::inline_access`]).
//! - Every secret the desktop sends is written into the encrypted store bound
//!   to the new profile id, and the profile's refs are rewritten to resolve
//!   through the store, so the copy never depends on the desktop's keyring. A
//!   literal `password` moves into the store too: the daemon's profile
//!   database keeps literals in the clear, and a password is never that.
//! - The files a profile names by path (the SSH private key, the TLS root CA,
//!   client certificate and client key) travel as content: each arrives as a
//!   secret named after its kind, goes into the store, and the stored profile
//!   keeps a store reference and no path of the desktop ([`super::carry`]). A
//!   path with no content beside it is a file on the server itself, kept only
//!   when the server can trust it. The CA of a carried HTTPS proxy travels the
//!   same two ways.
//! - A pinned bastion host key is carried as the connection setting
//!   `ssh_host_key_pin`, which the PostgreSQL, MySQL/MariaDB, Redshift, SQL Server and Redis drivers hand
//!   to the SSH layer: the tunnel connects only to a bastion presenting that
//!   key (C1). The pin may arrive in that setting of the profile or beside it
//!   in the copy frame; both are validated with the SSH layer's own parser and
//!   a malformed or contradicting pin refuses the copy. A pin for a driver
//!   that does not enforce it is refused, because it would report a
//!   verification that never happens. A tunnel copied without a pin is
//!   accepted: the SSH layer refuses an unknown host, so the copy connects
//!   only when the daemon's own known-hosts already holds the bastion's key.

use dbflux_core::{ConnectionProfile, DbConfig, ValueRef};
use uuid::Uuid;

use dbflux_ipc::daemon_socket::{OperatorSecret, SecretValue};

use dbflux_core::DaemonEgressMode;
use dbflux_core::daemon_egress::listener_target;
use dbflux_ssh::parse_host_key_pin;

use super::carry::{carry_files, carry_proxy_ca};
use super::inline_access::{
    CopyRefusal, InlineAccess, inline_carried_tunnel, is_connect_parameter, match_carried_access,
    refuse_cross_profile_references, take_carried_proxy,
};
use crate::daemon::carried::local_path::DaemonDirectories;
use crate::daemon::egress::{HOST_KEY_PIN_SETTING, host_key_pin_setting_of};
use crate::store::STORE_PROVIDER_ID;

/// The copy frame's field that carries a pin beside the profile, as a refusal
/// names it.
const BASTION_HOST_KEY_FIELD: &str = "bastion_host_key";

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
    /// The saved proxy the copy carries, under the id the profile now
    /// references; it is stored with the profile.
    pub proxy: Option<dbflux_core::ProxyProfile>,
}

/// Normalizes one copied profile, refusing everything the daemon will not
/// accept as it stands. The refusal names the field and the source so the
/// desktop can say what to fix.
///
/// The profile's id becomes a fresh one, so the caller reads the source id
/// before calling this. The work is staged — references validated to the end
/// before any entry is constructed, then the profile rewritten from the
/// validated list — so a refusal leaves nothing half-built behind it.
#[cfg(test)]
pub(crate) fn normalize_copied_profile(
    profile: ConnectionProfile,
    secrets: Vec<OperatorSecret>,
    bastion_host_key: Option<&str>,
) -> Result<NormalizedCopy, String> {
    normalize_with_inline_access(
        profile,
        secrets,
        bastion_host_key,
        InlineAccess::default(),
        &DaemonDirectories::default(),
    )
    .map_err(|refusal| refusal.reason)
}

/// What an edit keeps of the connection it replaces. A copy keeps nothing.
#[derive(Debug, Default)]
pub(crate) struct Kept {
    pub profile_id: Option<Uuid>,
    /// The store entries the connection already has and may go on using.
    pub entries: Vec<String>,
}

impl Kept {
    pub(crate) fn holds(&self, name: &str) -> bool {
        self.entries.iter().any(|entry| entry == name)
    }
}

/// [`normalize_copied_profile`] for a copy that also carries the saved SSH
/// tunnel and proxy profiles its profile references (see
/// [`super::inline_access`]).
#[cfg(test)]
pub(crate) fn normalize_with_inline_access(
    profile: ConnectionProfile,
    secrets: Vec<OperatorSecret>,
    bastion_host_key: Option<&str>,
    access: InlineAccess,
    directories: &DaemonDirectories,
) -> Result<NormalizedCopy, CopyRefusal> {
    normalize_copy_in(
        DaemonEgressMode::Strict,
        profile,
        secrets,
        bastion_host_key,
        access,
        directories,
        &Kept::default(),
    )
}

/// [`normalize_with_inline_access`] under the daemon's egress mode, which
/// decides what a pinned bastion key can bind to.
pub(crate) fn normalize_copy_in(
    mode: DaemonEgressMode,
    mut profile: ConnectionProfile,
    secrets: Vec<OperatorSecret>,
    bastion_host_key: Option<&str>,
    access: InlineAccess,
    directories: &DaemonDirectories,
    kept: &Kept,
) -> Result<NormalizedCopy, CopyRefusal> {
    let declared = access.declared;
    let carried = match_carried_access(&profile, access)?;
    refuse_cross_profile_references(&profile, &carried, declared)?;
    refuse_outside_value_refs(&profile)?;

    let mut store_entries = collect_store_entries(secrets)?;
    let mut proxy = take_carried_proxy(&carried, &store_entries, kept, declared)?;
    inline_carried_tunnel(&mut profile, &carried)?;
    validate_tunnel(mode, &profile, &store_entries, kept, bastion_host_key)?;
    carry_host_key_pin(mode, &mut profile, bastion_host_key)?;
    carry_files(&mut profile, &store_entries, directories)?;
    carry_proxy_ca(proxy.as_mut(), &store_entries, directories)?;

    // A literal password never reaches the profile database: the desktop's
    // config loader would persist it in the clear. It moves into the store
    // unless the operator sent a replacement for it.
    move_literal_password_into_the_store(&profile, &mut store_entries);

    profile.id = kept.profile_id.unwrap_or_else(Uuid::new_v4);
    profile.hooks = None;
    profile.hook_bindings = None;
    profile.save_password = false;
    if let Some(proxy) = &proxy {
        profile.proxy_profile_id = Some(proxy.id);
        profile.access_kind = Some(dbflux_core::AccessKind::Proxy {
            proxy_profile_id: proxy.id,
        });
    }

    for entry in &store_entries {
        if is_connect_parameter(&entry.name, proxy.is_some()) {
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
        proxy,
    })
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
        // Only one of them would be checked and only one kept.
        if store_entries.iter().any(|entry| entry.name == secret.field) {
            return Err(format!(
                "the secret '{}' arrived twice; send each one once",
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

/// The tunnel the copy carries must be one the daemon can dial itself.
fn validate_tunnel(
    mode: DaemonEgressMode,
    profile: &ConnectionProfile,
    store_entries: &[StoreEntry],
    kept: &Kept,
    bastion_host_key: Option<&str>,
) -> Result<(), String> {
    let tunnel = profile.config.ssh_tunnel();

    // A pin with nothing to bind to is refused before anything else about it.
    if tunnel.is_none() && (bastion_host_key.is_some() || setting_pin(profile).is_some()) {
        return Err(
            "a pinned bastion host key arrived for a profile with no SSH tunnel to bind \
             it to; the key would pin nothing"
                .to_string(),
        );
    }

    // A pin-enforcing driver that names no single host to dial connects through
    // its URI, which never reaches the tunnel branch, so a pin there would be
    // reported as verified while nothing checks it.
    let dials_the_hop = match mode {
        DaemonEgressMode::Strict => profile.config.single_dial_host().is_some(),
        // The daemon forwards to a Cluster's configured address too.
        DaemonEgressMode::Relaxed => listener_target(&profile.config).is_some(),
    };
    if tunnel.is_some()
        && pin_setting_in(mode, &profile.driver_id()).is_some()
        && !dials_the_hop
        && (bastion_host_key.is_some() || setting_pin(profile).is_some())
    {
        return Err(match non_standalone_redis(&profile.config) {
            Some(shape) => format!(
                "the profile uses {shape}, and the daemon serves standalone Redis only: the \
                 other nodes are found at run time and cannot be reached through the one stream \
                 a tunnel provides, so the pinned bastion host key would never be checked; copy \
                 a standalone profile in host and port mode, or without the pin"
            ),
            None => "the profile connects through its URI, which bypasses the SSH tunnel, so the \
                     pinned bastion host key would never be checked; copy the profile in host and \
                     port mode, or without the pin"
                .to_string(),
        });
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

    // A tunnel that authenticates with a password needs that password in the
    // store, or the copied profile can never connect.
    if let Some(tunnel) = tunnel
        && matches!(tunnel.auth_method, dbflux_core::SshAuthMethod::Password)
        && !kept.holds(SSH_SECRET_ENTRY)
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

/// The pin the profile's connection settings carry under the shared pin key,
/// whatever its value and whatever driver the profile uses: a driver that
/// does not enforce pins must still have its pin seen, to be refused.
fn setting_pin(profile: &ConnectionProfile) -> Option<&str> {
    profile
        .connection_settings
        .as_ref()
        .and_then(|settings| settings.get(HOST_KEY_PIN_SETTING))
        .map(String::as_str)
}

/// Validates the pinned bastion key — the profile's setting and the one sent
/// beside it — and leaves the canonical pin in the profile's connection
/// settings, where the driver reads it.
fn carry_host_key_pin(
    mode: DaemonEgressMode,
    profile: &mut ConnectionProfile,
    bastion_host_key: Option<&str>,
) -> Result<(), String> {
    let from_settings = setting_pin(profile).map(str::to_string);
    if bastion_host_key.is_none() && from_settings.is_none() {
        return Ok(());
    }
    let Some(key) = pin_setting_in(mode, &profile.driver_id()) else {
        return Err(format!(
            "the driver '{}' does not enforce a pinned bastion host key, so the pin would be \
             reported as verified while its tunnel checks the daemon's recorded keys; copy \
             the tunnel without the pin",
            profile.driver_id()
        ));
    };

    let from_settings = from_settings
        .map(|value| parse_host_key_pin(key, &value))
        .transpose()
        .map_err(|error| error.to_string())?;
    let beside = bastion_host_key
        .map(|value| {
            parse_host_key_pin(BASTION_HOST_KEY_FIELD, value).map_err(|error| {
                format!(
                    "the copy field '{BASTION_HOST_KEY_FIELD}' must be an SSH host-key \
                     fingerprint in the form SHA256:<43 base64 characters>, as printed by \
                     `ssh-keygen -lf`, but it is '{}'",
                    error.value
                )
            })
        })
        .transpose()?;
    let pin = match (from_settings, beside) {
        (Some(left), Some(right)) if left != right => {
            return Err(format!(
                "the copy names two different bastion host keys: '{key}' says {left} and the \
                 key sent beside the profile says {right}"
            ));
        }
        (Some(pin), _) | (None, Some(pin)) => pin,
        (None, None) => return Ok(()),
    };
    profile
        .connection_settings
        .get_or_insert_with(dbflux_core::FormValues::new)
        .insert(key.to_string(), pin);
    Ok(())
}

/// The setting a pinned bastion key is kept under, when something checks it:
/// the driver's own tunnel in strict mode, and in relaxed also the daemon's
/// transport, which opens every hop whatever the driver enforces.
fn pin_setting_in(mode: DaemonEgressMode, driver_id: &str) -> Option<&'static str> {
    host_key_pin_setting_of(driver_id)
        .or_else(|| (mode == DaemonEgressMode::Relaxed).then_some(HOST_KEY_PIN_SETTING))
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

/// What makes a Redis profile more than the one host a tunnel leads to, named
/// the way strict egress names it, or `None` for any other profile.
fn non_standalone_redis(config: &DbConfig) -> Option<&'static str> {
    let DbConfig::Redis {
        use_uri: false,
        topology,
        additional_nodes,
        ..
    } = config
    else {
        return None;
    };
    match topology.as_deref().map(str::trim) {
        Some("cluster") => Some("the Cluster topology"),
        Some("sentinel") => Some("the Sentinel topology"),
        _ if additional_nodes
            .as_deref()
            .is_some_and(|nodes| !nodes.trim().is_empty()) =>
        {
            Some("additional Redis nodes")
        }
        _ => None,
    }
}
