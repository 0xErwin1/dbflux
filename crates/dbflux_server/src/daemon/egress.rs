//! The daemon's egress modes. Relaxed admits what each driver declares it
//! serves and turns every verified-TLS gate off. Strict (C1', C1), the
//! default: every profile the daemon serves reaches its database over verified
//! TLS, or is not served.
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

use dbflux_core::daemon_egress::{
    HopViolation, TUNNEL_LOOPBACK_EXCEPTION_SETTING, hop_violation, lift_verified_tls,
    loopback_exception_applies, mongodb_host_refusal, require_verified_tls,
};
use dbflux_core::{
    ConnectionProfile, DaemonEgressMode, DbDriver, DriverCapabilities, ProfileManager,
};
use dbflux_mcp_server::state::ServerState;

/// The drivers that have a strict verified-TLS gate in this build, for the
/// message that names what is served.
const GATED_DRIVERS: &[&str] = &[
    #[cfg(feature = "postgres")]
    "postgres",
    #[cfg(feature = "postgres")]
    "supabase",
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
        #[cfg(feature = "postgres")]
        "supabase" => Some(dbflux_driver_postgres::driver::STRICT_EGRESS_TLS_SETTING),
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
        #[cfg(feature = "postgres")]
        "supabase" => Some(dbflux_driver_postgres::driver::SSH_HOST_KEY_PIN_SETTING),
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
        self.tunnel_route = Some(drivers.get(&self.driver_id).is_some_and(|driver| {
            driver
                .metadata()
                .capabilities
                .contains(DriverCapabilities::PROVIDED_STREAM)
        }));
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
        match self.tunnel_route {
            Some(true) => write!(
                formatter,
                "; a profile of this driver is served only through an SSH tunnel to the \
                 bastion's own loopback that sets '{TUNNEL_LOOPBACK_EXCEPTION_SETTING}' to 'true'"
            ),
            Some(false) => formatter.write_str(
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
                "the profile names more than one of a proxy, an SSH tunnel and an SSM tunnel, and \
                 the daemon does not chain them: it is ambiguous which hop applies first and which \
                 one verifies the other, so keep one of them",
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

/// [`check_available`] under the daemon's mode. Strict is that rule; relaxed
/// serves what each driver declares, so a driver this daemon does not have is
/// refused too.
pub(crate) fn check_served(
    drivers: &HashMap<String, Arc<dyn DbDriver>>,
    profile: &ConnectionProfile,
    mode: DaemonEgressMode,
) -> Result<(), String> {
    match mode {
        DaemonEgressMode::Strict => {
            check_available(profile).map_err(|refusal| refusal.routed_through(drivers).to_string())
        }
        DaemonEgressMode::Relaxed => {
            // The hop rule has its own refusal and error code.
            if check_hop_egress_in(drivers, profile, mode).is_err() {
                return Ok(());
            }
            let driver_id = profile.driver_id();
            let Some(driver) = drivers.get(&driver_id) else {
                return Err(format!(
                    "the driver '{driver_id}' is not available on this daemon"
                ));
            };
            match driver.daemon_egress_refusal(profile, mode) {
                Some(reason) => Err(reason),
                None => Ok(()),
            }
        }
    }
}

/// Decides whether the daemon can give the profile's hop a stream.
///
/// A profile that goes direct always passes. One that names a proxy, an SSH
/// tunnel or an SSM tunnel passes only when its driver advertises
/// [`DriverCapabilities::PROVIDED_STREAM`]: every other driver would open the
/// hop as a local listener, so it is refused as unverifiable. One that names
/// both hops is refused as ambiguous.
#[cfg(test)]
pub(crate) fn check_hop_egress(
    drivers: &HashMap<String, Arc<dyn DbDriver>>,
    profile: &ConnectionProfile,
) -> Result<(), HopRefusal> {
    check_hop_egress_in(drivers, profile, DaemonEgressMode::Strict)
}

/// [`check_hop_egress`] under the daemon's mode: relaxed opens a local port
/// for a driver that takes no stream.
pub(crate) fn check_hop_egress_in(
    drivers: &HashMap<String, Arc<dyn DbDriver>>,
    profile: &ConnectionProfile,
    mode: DaemonEgressMode,
) -> Result<(), HopRefusal> {
    let driver_id = profile.driver_id();
    let takes_stream = drivers.get(&driver_id).is_some_and(|driver| {
        driver
            .metadata()
            .capabilities
            .contains(DriverCapabilities::PROVIDED_STREAM)
    });
    match hop_violation(profile, mode, takes_stream) {
        None => Ok(()),
        Some(HopViolation::Ambiguous) => Err(HopRefusal::Ambiguous),
        Some(HopViolation::NeedsProvidedStream { hop }) => {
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
                hop,
                served,
            })
        }
    }
}

/// Turns the profile's strict egress gate on, or refuses the profile when its
/// driver has none and no exception applies.
pub(crate) fn harden_profile(profile: &mut ConnectionProfile) -> Result<(), EgressRefusal> {
    check_available(profile)?;
    if let Some(key) = strict_setting_of(&profile.driver_id()) {
        // The exception is for drivers without a gate. A gated driver carries
        // its own waiver behind the same key, which would let it connect
        // without verifying the server.
        require_verified_tls(profile, key);
    }
    Ok(())
}

/// Makes a profile that enters the daemon ready for its mode, or refuses it:
/// strict turns the driver's gate on, relaxed takes it off.
pub(crate) fn admit_profile(
    drivers: &HashMap<String, Arc<dyn DbDriver>>,
    profile: &mut ConnectionProfile,
    mode: DaemonEgressMode,
) -> Result<(), String> {
    if let Some(reason) = mongodb_host_refusal(&profile.config) {
        return Err(reason);
    }
    match mode {
        DaemonEgressMode::Strict => {
            harden_profile(profile).map_err(|refusal| refusal.routed_through(drivers).to_string())
        }
        DaemonEgressMode::Relaxed => {
            check_served(drivers, profile, mode)?;
            lift_verified_tls(profile);
            Ok(())
        }
    }
}

/// [`admit_loaded_profiles`] in strict mode.
#[cfg(test)]
pub(crate) async fn harden_loaded_profiles(state: &ServerState) {
    admit_loaded_profiles(state, DaemonEgressMode::Strict).await;
}

/// Admits every profile the daemon loaded. A profile that is refused stays in
/// the manager with its refusal recorded as its load error, which every
/// connect path already reports, so no session can open on it.
pub(crate) async fn admit_loaded_profiles(state: &ServerState, mode: DaemonEgressMode) {
    let mut manager = state.profile_manager.write().await;
    let mut profiles = manager.profiles.clone();
    let mut load_errors = HashMap::new();
    for profile in &mut profiles {
        let existing = manager.profile_load_error(profile.id).map(str::to_string);
        match (
            admit_profile(&state.driver_registry, profile, mode),
            existing,
        ) {
            (_, Some(error)) => {
                load_errors.insert(profile.id, error);
            }
            (Err(refusal), None) => {
                log::warn!(
                    "profile '{}' ({}) is unavailable in daemon mode: {refusal}",
                    profile.name,
                    profile.id
                );
                load_errors.insert(profile.id, refusal);
            }
            (Ok(()), None) => {
                if let Err(refusal) = check_hop_egress_in(&state.driver_registry, profile, mode) {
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
