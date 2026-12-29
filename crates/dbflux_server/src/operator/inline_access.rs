//! The saved SSH tunnel and proxy profiles a copy carries inline (T9c).
//!
//! The desktop models a tunnel or a proxy as a saved profile a connection
//! references by id; the daemon has no such objects to reference, so a client
//! that declared `copy_inline_access` sends them with the copy and the daemon
//! stores them with it:
//!
//! - A saved SSH tunnel becomes the copy's own inline tunnel, so it meets
//!   every rule an inline tunnel meets (no SSH-config alias, its password in
//!   the store, its pin parsed by the SSH layer) and the egress hardening the
//!   copy goes through afterwards.
//! - A saved proxy is validated and kept with the copy under a fresh id, its
//!   password in the store. Whether the daemon can dial through it is the
//!   connect path's decision (`egress`), never the copy's.
//!
//! AWS SSM managed access travels with the auth profile its tunnel signs in
//! with. Everything else a profile can reference stays refused, and a carried profile the copied profile does not reference
//! is refused too, so nothing is stored that nothing uses.

use std::collections::HashMap;

use dbflux_core::{
    AccessKind, ConnectionProfile, ProxyAuth, ProxyProfile, SSM_PROVIDER, SshTunnelProfile,
    ValueRef, check_untrusted_ssm_access,
};
use dbflux_ipc::daemon_socket::error_code;
use uuid::Uuid;

use super::copy::{Kept, SSH_SECRET_ENTRY, StoreEntry};

/// The store entry name carrying a saved proxy's password. Like the SSH secret
/// it is not a driver config field, so it never becomes a value ref.
pub(crate) const PROXY_SECRET_ENTRY: &str = "proxy_secret";

/// The saved profiles a copy carries inline.
#[derive(Debug, Default)]
pub(crate) struct InlineAccess {
    /// The saved SSH tunnel profile the copied profile references.
    pub ssh_tunnel: Option<SshTunnelProfile>,
    /// The saved proxy profile the copied profile references.
    pub proxy: Option<ProxyProfile>,
    /// Whether the client declared `copy_inline_access`: only then can a
    /// reference to a saved profile be answered, and only then is a refusal of
    /// one phrased around what was not carried.
    pub declared: bool,
    /// The desktop id of the auth profile the copy carries, already checked to
    /// be one the daemon can write.
    pub auth_profile: Option<Uuid>,
    /// Whether the client declared `copy_managed_access` and this build opens
    /// SSM tunnels.
    pub managed_access: bool,
}

/// Why a copy is refused: the code its reply carries and the reason it names.
#[derive(Debug)]
pub(crate) struct CopyRefusal {
    pub code: &'static str,
    pub reason: String,
    /// The file the refusal is about, when it is about one.
    pub file_kind: Option<dbflux_core::CarriedFileKind>,
}

impl From<String> for CopyRefusal {
    fn from(reason: String) -> Self {
        Self {
            code: error_code::FORBIDDEN_REFERENCE,
            reason,
            file_kind: None,
        }
    }
}

/// The saved profiles of a copy, each checked to be the one the copied profile
/// references.
#[derive(Debug, Default)]
pub(crate) struct CarriedAccess {
    ssh_tunnel: Option<SshTunnelProfile>,
    proxy: Option<ProxyProfile>,
    auth_profile: Option<Uuid>,
    managed_access: bool,
}

/// The ids of the saved SSH tunnel profile the profile references, from its
/// access kind and from its config.
fn referenced_tunnel_ids(profile: &ConnectionProfile) -> Vec<Uuid> {
    let from_access = match profile.access_kind {
        Some(AccessKind::Ssh {
            ssh_tunnel_profile_id,
        }) => Some(ssh_tunnel_profile_id),
        _ => None,
    };
    from_access
        .into_iter()
        .chain(profile.config.ssh_tunnel_profile_id())
        .collect()
}

/// The ids of the saved proxy profile the profile references.
fn referenced_proxy_ids(profile: &ConnectionProfile) -> Vec<Uuid> {
    let from_access = match profile.access_kind {
        Some(AccessKind::Proxy { proxy_profile_id }) => Some(proxy_profile_id),
        _ => None,
    };
    from_access
        .into_iter()
        .chain(profile.proxy_profile_id)
        .collect()
}

/// Checks that each carried profile is exactly what the copied profile
/// references: one nothing references would be stored for no reason, and one
/// with another id means the desktop sent the wrong object.
pub(crate) fn match_carried_access(
    profile: &ConnectionProfile,
    access: InlineAccess,
) -> Result<CarriedAccess, CopyRefusal> {
    if let Some(saved) = &access.ssh_tunnel {
        let referenced = referenced_tunnel_ids(profile);
        if referenced.is_empty() {
            return Err(format!(
                "the copy carries the SSH tunnel profile '{}' but the profile does not \
                 reference a tunnel profile; send a tunnel only with the profile that uses it",
                saved.name
            )
            .into());
        }
        if let Some(other) = referenced.iter().find(|id| **id != saved.id) {
            return Err(format!(
                "the profile references the SSH tunnel profile {other}, but the copy carries \
                 the tunnel profile {}; send the one the profile references",
                saved.id
            )
            .into());
        }
        if profile.config.ssh_tunnel().is_some() {
            return Err(
                "the profile names both an inline SSH tunnel and a saved tunnel profile; \
                 keep one of them"
                    .to_string()
                    .into(),
            );
        }
    }
    if let Some(saved) = &access.proxy {
        let referenced = referenced_proxy_ids(profile);
        if referenced.is_empty() {
            return Err(format!(
                "the copy carries the proxy profile '{}' but the profile does not reference \
                 a proxy profile; send a proxy only with the profile that uses it",
                saved.name
            )
            .into());
        }
        if let Some(other) = referenced.iter().find(|id| **id != saved.id) {
            return Err(format!(
                "the profile references the proxy profile {other}, but the copy carries the \
                 proxy profile {}; send the one the profile references",
                saved.id
            )
            .into());
        }
    }
    if access.auth_profile.is_some() && access.auth_profile != profile.selected_auth_profile_id() {
        return Err(
            "the copy carries an auth profile the profile does not reference; send the one the \
             profile uses, and only with it"
                .to_string()
                .into(),
        );
    }
    Ok(CarriedAccess {
        ssh_tunnel: access.ssh_tunnel,
        proxy: access.proxy,
        auth_profile: access.auth_profile,
        managed_access: access.managed_access,
    })
}

/// Cross-profile references name profiles the daemon does not have. The ones
/// the copy carries are not among them: they are stored with the copy.
pub(crate) fn refuse_cross_profile_references(
    profile: &ConnectionProfile,
    carried: &CarriedAccess,
    declared: bool,
) -> Result<(), CopyRefusal> {
    if let Some(auth) = profile.selected_auth_profile_id()
        && carried.auth_profile.is_none()
    {
        return Err(format!(
            "the profile uses an auth profile ({auth}), which is a reference to another \
             profile the daemon does not have; connect without it or configure \
             authentication on the daemon"
        )
        .into());
    }
    let not_carried = |kind: &str, id: Uuid, field: &str| -> CopyRefusal {
        if declared {
            format!(
                "the profile uses the {kind} profile {id}, which was not carried; send it in \
                 '{field}' so the daemon can keep it with the copy"
            )
            .into()
        } else {
            format!(
                "the profile uses a {kind} profile ({id}), which is a reference to another \
                 profile the daemon does not have"
            )
            .into()
        }
    };
    if let Some(proxy) = referenced_proxy_ids(profile).first()
        && carried.proxy.is_none()
    {
        return Err(not_carried("proxy", *proxy, "proxy_profile"));
    }
    if let Some(tunnel) = referenced_tunnel_ids(profile).first()
        && carried.ssh_tunnel.is_none()
    {
        return Err(not_carried("SSH tunnel", *tunnel, "ssh_tunnel_profile"));
    }
    check_managed_access(profile, carried)?;
    Ok(())
}

/// Managed access is taken only as SSM, from a client that says it sends it,
/// with the auth profile the tunnel signs in with and no other hop.
fn check_managed_access(
    profile: &ConnectionProfile,
    carried: &CarriedAccess,
) -> Result<(), CopyRefusal> {
    let Some(AccessKind::Managed { provider, params }) = &profile.access_kind else {
        return Ok(());
    };
    if !carried.managed_access || provider != SSM_PROVIDER {
        return Err(
            "the profile uses managed access, which the daemon does not serve"
                .to_string()
                .into(),
        );
    }
    let own_auth = params
        .get("auth_profile_id")
        .and_then(|value| value.parse::<Uuid>().ok());
    if carried.auth_profile.is_none()
        || profile.auth_profile_id != carried.auth_profile
        || own_auth != carried.auth_profile
    {
        return Err(
            "the SSM tunnel and the connection must use the one auth profile the copy carries"
                .to_string()
                .into(),
        );
    }
    if profile.proxy_profile_id.is_some()
        || profile.config.ssh_tunnel().is_some()
        || profile.config.ssh_tunnel_profile_id().is_some()
    {
        return Err(
            "the profile names an SSM tunnel and another hop, and the daemon does not chain \
             them; keep one of them"
                .to_string()
                .into(),
        );
    }
    check_ssm_values(profile, params)
}

/// The values the tunnel will be started with: a literal value ref replaces
/// the field it names when the connection resolves.
fn check_ssm_values(
    profile: &ConnectionProfile,
    params: &HashMap<String, String>,
) -> Result<(), CopyRefusal> {
    let literal = |field: &str| match profile.value_refs.get(field) {
        Some(ValueRef::Literal { value }) => Some(value.clone()),
        _ => None,
    };
    let mut params = params.clone();
    for (field, param) in [
        ("ssm_instance_id", "instance_id"),
        ("ssm_region", "region"),
        ("ssm_remote_port", "remote_port"),
    ] {
        if let Some(value) = literal(field) {
            params.insert(param.to_string(), value);
        }
    }
    let invalid = |reason: String| CopyRefusal {
        code: error_code::INVALID_PROFILE,
        reason,
        file_kind: None,
    };
    let configured = profile
        .config
        .single_dial_host()
        .filter(|_| profile.config.host_port().is_some())
        .ok_or_else(|| {
            invalid("an SSM tunnel leads to one host, so use host and port fields".to_string())
        })?;
    let host = literal("host").unwrap_or_else(|| configured.to_string());
    check_untrusted_ssm_access(&params, &host).map_err(|error| invalid(error.to_string()))
}

/// Replaces the reference to the saved SSH tunnel profile with the tunnel
/// itself, in the one place every driver reads it from.
pub(crate) fn inline_carried_tunnel(
    profile: &mut ConnectionProfile,
    carried: &CarriedAccess,
) -> Result<(), CopyRefusal> {
    let Some(saved) = &carried.ssh_tunnel else {
        return Ok(());
    };
    profile
        .config
        .assign_ssh_tunnel(Some(saved.config.clone()), None);
    if profile.config.ssh_tunnel().is_none() {
        return Err(format!(
            "the driver '{}' has no SSH tunnel to carry '{}' into",
            profile.driver_id(),
            saved.name
        )
        .into());
    }
    if matches!(profile.access_kind, Some(AccessKind::Ssh { .. })) {
        profile.access_kind = None;
    }
    Ok(())
}

/// Validates the carried proxy and gives it the fresh id the daemon keeps it
/// under, so a copy never collides with a desktop id and removing the copy can
/// remove its proxy. A proxy that authenticates needs its password among the
/// store entries.
pub(crate) fn take_carried_proxy(
    carried: &CarriedAccess,
    store_entries: &[StoreEntry],
    kept: &Kept,
    declared: bool,
) -> Result<Option<ProxyProfile>, CopyRefusal> {
    let has_password = store_entries
        .iter()
        .any(|entry| entry.name == PROXY_SECRET_ENTRY);
    let Some(saved) = &carried.proxy else {
        if declared && has_password {
            return Err(format!(
                "a '{PROXY_SECRET_ENTRY}' secret arrived but the copy carries no proxy profile"
            )
            .into());
        }
        return Ok(None);
    };
    let kept_password =
        matches!(saved.auth, ProxyAuth::Basic { .. }) && kept.holds(PROXY_SECRET_ENTRY);
    validate_proxy(saved, has_password || kept_password)?;

    let mut proxy = saved.clone();
    proxy.id = Uuid::new_v4();
    proxy.save_secret = false;
    Ok(Some(proxy))
}

fn is_plain_text(text: &str, longest: usize) -> bool {
    !text.is_empty() && text.chars().count() <= longest && !text.chars().any(char::is_control)
}

fn validate_proxy(saved: &ProxyProfile, has_password: bool) -> Result<(), CopyRefusal> {
    if !is_plain_text(&saved.name, 255) {
        return Err(
            "the proxy profile's name is empty, too long or has control characters"
                .to_string()
                .into(),
        );
    }
    let host_is_usable = !saved.host.is_empty()
        && saved.host.len() <= 253
        && saved.host.chars().all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '.' | '-' | '_' | ':')
        });
    if !host_is_usable {
        return Err(format!(
            "the proxy profile '{}' has no usable host: '{}' must be a host name or an address \
             of at most 253 characters",
            saved.name, saved.host
        )
        .into());
    }
    if saved.port == 0 {
        return Err(format!("the proxy profile '{}' has port 0", saved.name).into());
    }
    if !saved.enabled {
        return Err(format!(
            "the proxy profile '{}' is disabled on the desktop, which makes the profile \
             connect directly; copy the profile without the proxy instead",
            saved.name
        )
        .into());
    }
    if let Some(reason) = saved.clear_login_refusal() {
        return Err(reason.into());
    }
    if let Some(no_proxy) = &saved.no_proxy
        && (no_proxy.chars().count() > 1024 || no_proxy.chars().any(char::is_control))
    {
        return Err(format!(
            "the proxy profile '{}' has a no-proxy list that is too long or has control \
             characters",
            saved.name
        )
        .into());
    }
    match &saved.auth {
        ProxyAuth::None if has_password => Err(format!(
            "the proxy profile '{}' has no authentication but a '{PROXY_SECRET_ENTRY}' secret \
             arrived",
            saved.name
        )
        .into()),
        ProxyAuth::None => Ok(()),
        ProxyAuth::Basic { username } if !is_plain_text(username, 255) => Err(format!(
            "the proxy profile '{}' has an empty or malformed user name",
            saved.name
        )
        .into()),
        ProxyAuth::Basic { username } if !has_password => Err(format!(
            "the proxy profile '{}' authenticates as '{username}'; send its password as the \
             '{PROXY_SECRET_ENTRY}' secret so the daemon can keep it in its encrypted store",
            saved.name
        )
        .into()),
        ProxyAuth::Basic { .. } => Ok(()),
    }
}

/// Whether a store entry is a connect-time parameter and not a driver config
/// field, so it gets no value ref.
pub(crate) fn is_connect_parameter(entry_name: &str, carries_proxy: bool) -> bool {
    entry_name == SSH_SECRET_ENTRY || (carries_proxy && entry_name == PROXY_SECRET_ENTRY)
}
