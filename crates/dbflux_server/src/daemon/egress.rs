//! Strict egress for daemon mode (C1', C1): every profile the daemon serves
//! reaches its database over verified TLS, or is not served.
//!
//! Two rules, both applied where a profile enters the daemon — loaded from
//! its database at startup, or received through an operator copy:
//!
//! - A profile whose driver has a strict gate (PostgreSQL, MySQL and MariaDB,
//!   Redshift, SQL Server, Redis, the AWS SDK drivers: DynamoDB, CloudWatch Logs,
//!   S3 and the AWS secret stores, and the HTTP drivers: Trino, Presto, InfluxDB,
//!   ClickHouse and Turso) gets the gate's connection setting turned on, so the
//!   driver refuses every mode that does not verify the server, naming the mode.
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
use std::sync::Arc;

use dbflux_core::{
    ConnectionProfile, DbConfig, DbDriver, DriverCapabilities, FormValues, ProfileManager,
};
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
    #[cfg(feature = "dynamodb")]
    "dynamodb",
    #[cfg(feature = "cloudwatch")]
    "cloudwatch",
    #[cfg(feature = "s3")]
    "s3",
    #[cfg(feature = "aws_secrets")]
    "aws_secrets",
    #[cfg(feature = "redshift")]
    "redshift",
    #[cfg(feature = "mssql")]
    "mssql",
    #[cfg(feature = "trino")]
    "trino",
    #[cfg(feature = "presto")]
    "presto",
    #[cfg(feature = "influxdb")]
    "influxdb",
    #[cfg(feature = "clickhouse")]
    "clickhouse",
    #[cfg(feature = "turso")]
    "turso",
    #[cfg(feature = "redis")]
    "redis",
];

/// The connection setting that turns on a driver's strict egress gate, or
/// `None` for a driver that has no gate.
fn strict_setting_of(driver_id: &str) -> Option<&'static str> {
    match driver_id {
        #[cfg(feature = "postgres")]
        "postgres" => Some(dbflux_driver_postgres::driver::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "mysql")]
        "mysql" | "mariadb" => Some(dbflux_driver_mysql::driver::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "dynamodb")]
        "dynamodb" => Some(dbflux_driver_dynamodb::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "cloudwatch")]
        "cloudwatch" => Some(dbflux_driver_cloudwatch::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "s3")]
        "s3" => Some(dbflux_driver_s3::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "aws_secrets")]
        "aws_secrets" => Some(dbflux_driver_aws_secrets::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "redshift")]
        "redshift" => Some(dbflux_driver_redshift::driver::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "mssql")]
        "mssql" => Some(dbflux_driver_mssql::driver::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "trino")]
        "trino" => Some(dbflux_driver_trino::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "presto")]
        "presto" => Some(dbflux_driver_presto::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "influxdb")]
        "influxdb" => Some(dbflux_driver_influxdb::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "clickhouse")]
        "clickhouse" => Some(dbflux_driver_clickhouse::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "turso")]
        "turso" => Some(dbflux_driver_turso::STRICT_EGRESS_TLS_SETTING),
        #[cfg(feature = "redis")]
        "redis" => Some(dbflux_driver_redis::driver::STRICT_EGRESS_TLS_SETTING),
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
        #[cfg(feature = "redshift")]
        "redshift" => Some(dbflux_driver_redshift::driver::SSH_HOST_KEY_PIN_SETTING),
        #[cfg(feature = "mssql")]
        "mssql" => Some(dbflux_driver_mssql::driver::SSH_HOST_KEY_PIN_SETTING),
        #[cfg(feature = "redis")]
        "redis" => Some(dbflux_driver_redis::driver::SSH_HOST_KEY_PIN_SETTING),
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
    /// Whether the bastion-loopback exception can serve a profile of this
    /// driver: the exception only lifts the TLS requirement, so the profile
    /// still needs the driver to run over a provided stream (C6). `None` until
    /// [`Self::routed_through`] has looked at the driver registry; the message
    /// then names no route, rather than one that might not exist.
    pub(crate) tunnel_route: Option<bool>,
}

impl EgressRefusal {
    /// Settles which routes the message may name, from what `drivers` can do.
    pub(crate) fn routed_through(mut self, drivers: &HashMap<String, Arc<dyn DbDriver>>) -> Self {
        self.tunnel_route = Some(
            loopback_exception_setting().is_some()
                && drivers.get(&self.driver_id).is_some_and(|driver| {
                    driver
                        .metadata()
                        .capabilities
                        .contains(DriverCapabilities::PROVIDED_STREAM)
                }),
        );
        self
    }
}

impl fmt::Display for EgressRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "the driver '{}' cannot verify TLS to its database, so it is unavailable in daemon \
             mode (drivers with a strict verified-TLS gate: {})",
            self.driver_id,
            GATED_DRIVERS.join(", "),
        )?;
        match (self.tunnel_route, loopback_exception_setting()) {
            (Some(true), Some(setting)) => write!(
                formatter,
                "; a profile of this driver is served only through an SSH tunnel to the \
                 bastion's own loopback that sets '{setting}' to 'true'"
            ),
            (Some(false), _) => formatter.write_str(
                "; this driver cannot run over a provided stream, so no route serves it in \
                 this build (the bastion-loopback exception does not apply to it)",
            ),
            _ => Ok(()),
        }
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
        tunnel_route: None,
    })
}

/// A profile whose hop the daemon will not open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HopRefusal {
    /// The profile names a proxy and an SSH tunnel. Which one applies first,
    /// and which hop verifies the other, is a decision the profile does not
    /// make, so the daemon does not guess.
    Ambiguous,
    /// The driver cannot run over a provided stream, so its proxy or tunnel
    /// would have to be a listener on a local port, which the daemon never
    /// opens (C6): any local uid could use it to reach the database past
    /// policy, confirmation, approvals and audit.
    DriverCannotTakeStream {
        driver_id: String,
        hop: &'static str,
        served: Vec<String>,
    },
}

impl fmt::Display for HopRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ambiguous => formatter.write_str(
                "the profile names both a proxy and an SSH tunnel, and the daemon does not chain \
                 them: it is ambiguous which hop applies first and which one verifies the other, \
                 so keep one of them",
            ),
            Self::DriverCannotTakeStream {
                driver_id,
                hop,
                served,
            } => write!(
                formatter,
                "the profile reaches its database through {hop}, and the driver '{driver_id}' \
                 cannot run over a provided stream, so the hop would need a listener on a local \
                 port, which the daemon never opens (C6) and cannot verify end to end (C1'); \
                 proxied and tunnelled profiles are served only on drivers with a \
                 provided-stream transport ({})",
                if served.is_empty() {
                    "none in this build".to_string()
                } else {
                    served.join(", ")
                }
            ),
        }
    }
}

impl std::error::Error for HopRefusal {}

/// Decides whether the daemon can give the profile's hop a stream.
///
/// A profile that goes direct always passes. One that names a proxy or an SSH
/// tunnel passes only when its driver advertises
/// [`DriverCapabilities::PROVIDED_STREAM`]: every other driver would open the
/// hop as a local listener, so it is refused as unverifiable. One that names
/// both hops is refused as ambiguous.
pub(crate) fn check_hop_egress(
    drivers: &HashMap<String, Arc<dyn DbDriver>>,
    profile: &ConnectionProfile,
) -> Result<(), HopRefusal> {
    let proxy = profile.names_a_proxy();
    let tunnel = profile.names_an_ssh_tunnel();
    if !proxy && !tunnel {
        return Ok(());
    }
    if proxy && tunnel {
        return Err(HopRefusal::Ambiguous);
    }
    let driver_id = profile.driver_id();
    let takes_stream = drivers.get(&driver_id).is_some_and(|driver| {
        driver
            .metadata()
            .capabilities
            .contains(DriverCapabilities::PROVIDED_STREAM)
    });
    if takes_stream {
        return Ok(());
    }
    let mut served: Vec<String> = drivers
        .iter()
        .filter(|(_, driver)| {
            driver
                .metadata()
                .capabilities
                .contains(DriverCapabilities::PROVIDED_STREAM)
        })
        .map(|(id, _)| id.clone())
        .collect();
    served.sort();
    Err(HopRefusal::DriverCannotTakeStream {
        driver_id,
        hop: if proxy { "a proxy" } else { "an SSH tunnel" },
        served,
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
            (Err(refusal), None) => {
                let refusal = refusal.routed_through(&state.driver_registry);
                log::warn!(
                    "profile '{}' ({}) is unavailable in daemon mode: {refusal}",
                    profile.name,
                    profile.id
                );
                load_errors.insert(profile.id, refusal.to_string());
            }
            (Ok(()), None) => {
                if let Err(refusal) = check_hop_egress(&state.driver_registry, profile) {
                    log::warn!(
                        "profile '{}' ({}) does not connect in daemon mode: {refusal}",
                        profile.name,
                        profile.id
                    );
                    load_errors.insert(profile.id, refusal.to_string());
                }
            }
        }
    }
    *manager = ProfileManager::with_profiles_and_errors(profiles, load_errors);
}
