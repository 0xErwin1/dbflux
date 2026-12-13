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
    requested
        && profile.config.ssh_tunnel().is_some()
        && dials_only_the_bastion_loopback(&profile.config)
}

/// Whether every address the driver will dial for `config` is the bastion's
/// own loopback (C1'). The match is exhaustive on purpose, with no wildcard
/// arm: a driver added later is refused until someone decides what it dials.
///
/// Only a single `host:port` target qualifies. A URI can carry any host list,
/// a replica set or an SRV name, and a Redis cluster or sentinel topology
/// discovers and dials nodes the profile never names, so each of those is
/// refused outright. Drivers that do not reach a database host over a tunnel
/// are refused as well.
fn dials_only_the_bastion_loopback(config: &DbConfig) -> bool {
    match config {
        DbConfig::Postgres { use_uri, host, .. }
        | DbConfig::MySQL { use_uri, host, .. }
        | DbConfig::MongoDB { use_uri, host, .. }
        | DbConfig::SqlServer { use_uri, host, .. }
        | DbConfig::Redshift { use_uri, host, .. } => !*use_uri && is_bastion_loopback(host),
        DbConfig::Redis {
            use_uri,
            host,
            topology,
            additional_nodes,
            ..
        } => {
            let standalone = topology
                .as_deref()
                .is_none_or(|topology| topology.is_empty() || topology == "standalone");
            let no_extra_nodes = additional_nodes
                .as_deref()
                .is_none_or(|nodes| nodes.trim().is_empty());
            !*use_uri && standalone && no_extra_nodes && is_bastion_loopback(host)
        }
        DbConfig::SQLite { .. }
        | DbConfig::DynamoDB { .. }
        | DbConfig::CloudWatchLogs { .. }
        | DbConfig::InfluxDB { .. }
        | DbConfig::S3 { .. }
        | DbConfig::ClickHouse { .. }
        | DbConfig::Turso { .. }
        | DbConfig::DuckDB { .. }
        | DbConfig::AwsSecrets { .. }
        | DbConfig::External { .. } => false,
    }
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
        profile
            .connection_settings
            .get_or_insert_with(FormValues::new)
            .insert(key.to_string(), "true".to_string());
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
