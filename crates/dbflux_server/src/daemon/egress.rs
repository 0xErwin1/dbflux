//! Strict egress for daemon mode (C1', C1): every profile the daemon serves
//! reaches its database over verified TLS, or is not served.
//!
//! Two rules, both applied where a profile enters the daemon — loaded from
//! its database at startup, or received through an operator copy:
//!
//! - A profile whose driver has a strict gate (PostgreSQL, MySQL and MariaDB
//!   today) gets the gate's connection setting turned on, so the driver
//!   refuses every mode that does not verify the server, naming the mode.
//!   The setting's key is the driver's own constant, re-exported for this
//!   purpose; the daemon never repeats the string.
//! - A profile whose driver has no strict gate is unavailable: a session on
//!   it is refused with a typed error naming the driver. The one exception is
//!   the bastion loopback: a profile that reaches its database through an SSH
//!   tunnel whose target is the bastion's own loopback, and that sets the
//!   drivers' explicit exception flag, leaves no network hop after the SSH
//!   channel.

use std::collections::HashMap;
use std::fmt;

use dbflux_core::{ConnectionProfile, DbConfig, FormValues, ProfileManager};
use dbflux_mcp_server::state::ServerState;

/// The drivers that have a strict verified-TLS gate in this build, for the
/// message that names what is served.
const GATED_DRIVERS: &[&str] = &[
    #[cfg(feature = "postgres")]
    "postgres",
    #[cfg(feature = "mysql")]
    "mysql",
    #[cfg(feature = "mysql")]
    "mariadb",
];

/// The connection setting that turns on a driver's strict egress gate, or
/// `None` for a driver that has no gate.
fn strict_setting_of(driver_id: &str) -> Option<&'static str> {
    match driver_id {
        #[cfg(feature = "postgres")]
        "postgres" => Some(dbflux_driver_postgres::driver::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "mysql")]
        "mysql" | "mariadb" => Some(dbflux_driver_mysql::driver::STRICT_EGRESS_TLS_SETTING),
        _ => None,
    }
}

/// The connection setting that carries the pinned SSH host key for a driver
/// whose connect path enforces it, or `None` for one that does not: its tunnel
/// falls back to the daemon's recorded keys, so a pin would be reported as
/// verified while nothing checks it.
pub(crate) fn host_key_pin_setting_of(driver_id: &str) -> Option<&'static str> {
    match driver_id {
        #[cfg(feature = "postgres")]
        "postgres" => Some(dbflux_driver_postgres::driver::SSH_HOST_KEY_PIN_SETTING),
        #[cfg(feature = "mysql")]
        "mysql" | "mariadb" => Some(dbflux_driver_mysql::driver::SSH_HOST_KEY_PIN_SETTING),
        _ => None,
    }
}

/// The connection setting every driver reads a pinned bastion host key from,
/// whether or not its connect path enforces it. A pin under this key on a
/// driver that does not enforce it must be seen, so it can be refused.
pub(crate) const HOST_KEY_PIN_SETTING: &str = "ssh_host_key_pin";

/// The setting that explicitly requests the bastion-loopback exception. The
/// drivers share one key; the first driver this build has names it.
fn loopback_exception_setting() -> Option<&'static str> {
    #[cfg(feature = "postgres")]
    {
        Some(dbflux_driver_postgres::driver::TUNNEL_LOOPBACK_EXCEPTION_SETTING)
    }
    #[cfg(all(not(feature = "postgres"), feature = "mysql"))]
    {
        Some(dbflux_driver_mysql::driver::TUNNEL_LOOPBACK_EXCEPTION_SETTING)
    }
    #[cfg(all(not(feature = "postgres"), not(feature = "mysql")))]
    {
        None
    }
}

/// A profile the daemon refuses to serve for its egress (C1').
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EgressRefusal {
    pub(crate) driver_id: String,
}

impl fmt::Display for EgressRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "the driver '{}' cannot verify TLS to its database, so it is unavailable in daemon \
             mode (drivers with a strict verified-TLS gate: {}); a profile of any other driver \
             is served only through an SSH tunnel to the bastion's own loopback that sets \
             '{}' to 'true'",
            self.driver_id,
            GATED_DRIVERS.join(", "),
            loopback_exception_setting().unwrap_or("no exception is available in this build"),
        )
    }
}

impl std::error::Error for EgressRefusal {}

/// Whether the daemon may serve `profile` at all.
pub(crate) fn check_available(profile: &ConnectionProfile) -> Result<(), EgressRefusal> {
    if strict_setting_of(&profile.driver_id()).is_some() || loopback_exception_applies(profile) {
        return Ok(());
    }
    Err(EgressRefusal {
        driver_id: profile.driver_id(),
    })
}

/// A profile that reaches its database through a proxy, which the daemon does
/// not dial through (C1').
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProxyRefusal;

impl fmt::Display for ProxyRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(
            "the profile reaches its database through a proxy, and this daemon does not dial \
             through proxies yet: it opens no local listener (C1') and has no way to verify \
             a proxy hop end to end, so the profile is kept but does not connect",
        )
    }
}

impl std::error::Error for ProxyRefusal {}

/// Whether the profile names a proxy to reach its database through.
pub(crate) fn names_a_proxy(profile: &ConnectionProfile) -> bool {
    profile.proxy_profile_id.is_some()
        || matches!(
            profile.access_kind,
            Some(dbflux_core::AccessKind::Proxy { .. })
        )
}

/// Refuses a profile that goes through a proxy: connecting it directly would
/// skip the hop the operator asked for, and the daemon cannot make the hop
/// without a local listener.
pub(crate) fn check_proxy_egress(profile: &ConnectionProfile) -> Result<(), ProxyRefusal> {
    if names_a_proxy(profile) {
        Err(ProxyRefusal)
    } else {
        Ok(())
    }
}

/// Whether the profile asks for the bastion-loopback exception and is shaped
/// for it: an SSH tunnel whose database target is the bastion's loopback.
fn loopback_exception_applies(profile: &ConnectionProfile) -> bool {
    let Some(key) = loopback_exception_setting() else {
        return false;
    };
    let requested = profile
        .connection_settings
        .as_ref()
        .and_then(|settings| settings.get(key))
        .is_some_and(|value| value == "true");
    // A value ref on the host replaces it before the driver dials, so the
    // host the profile names is not the one that is dialed.
    let host_is_resolved = profile.value_refs.contains_key("host");
    requested
        && !host_is_resolved
        && profile.config.ssh_tunnel().is_some()
        && dials_only_the_bastion_loopback(&profile.config)
}

/// Whether every address the driver will dial for `config` is the bastion's
/// own loopback (C1'). What a configuration dials is `DbConfig`'s to say; only
/// a single `host:port` target qualifies.
fn dials_only_the_bastion_loopback(config: &DbConfig) -> bool {
    config.single_dial_host().is_some_and(is_bastion_loopback)
}

/// The tunnel targets that leave no network hop after the SSH channel:
/// `localhost` counts because the bastion resolves it on its own loopback.
fn is_bastion_loopback(host: &str) -> bool {
    host == "127.0.0.1" || host == "::1" || host.eq_ignore_ascii_case("localhost")
}

/// Turns the profile's strict egress gate on, or refuses the profile when its
/// driver has none and no exception applies.
pub(crate) fn harden_profile(profile: &mut ConnectionProfile) -> Result<(), EgressRefusal> {
    check_available(profile)?;
    if let Some(key) = strict_setting_of(&profile.driver_id()) {
        let settings = profile
            .connection_settings
            .get_or_insert_with(FormValues::new);
        settings.insert(key.to_string(), "true".to_string());
        // The exception is for drivers without a gate. A gated driver carries
        // its own waiver behind the same key, which would let it connect
        // without verifying the server.
        if let Some(waiver) = loopback_exception_setting() {
            settings.remove(waiver);
        }
    }
    Ok(())
}

/// Hardens every profile the daemon loaded. A profile that is refused stays
/// in the manager with its refusal recorded as its load error, which every
/// connect path already reports, so no session can open on it.
pub(crate) async fn harden_loaded_profiles(state: &ServerState) {
    let mut manager = state.profile_manager.write().await;
    let mut profiles = manager.profiles.clone();
    let mut load_errors = HashMap::new();
    for profile in &mut profiles {
        let existing = manager.profile_load_error(profile.id).map(str::to_string);
        match (harden_profile(profile), existing) {
            (_, Some(error)) => {
                load_errors.insert(profile.id, error);
            }
            (Ok(()), None) if check_proxy_egress(profile).is_err() => {
                log::warn!(
                    "profile '{}' ({}) goes through a proxy and does not connect in daemon mode",
                    profile.name,
                    profile.id
                );
                load_errors.insert(profile.id, ProxyRefusal.to_string());
            }
            (Err(refusal), None) => {
                log::warn!(
                    "profile '{}' ({}) is unavailable in daemon mode: {refusal}",
                    profile.name,
                    profile.id
                );
                load_errors.insert(profile.id, refusal.to_string());
            }
            (Ok(()), None) => {}
        }
    }
    *manager = ProfileManager::with_profiles_and_errors(profiles, load_errors);
}
