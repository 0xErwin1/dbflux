//! What a daemon serves in each egress mode. The daemon applies these rules to
//! its own refusals, and a desktop asks the same rules, through
//! [`DbDriver::daemon_egress_refusal`], before it copies a connection.

#[cfg(test)]
mod tests;

use crate::{ConnectionProfile, DbConfig, DbDriver, DbError, DriverCapabilities, FormValues};

/// The setting that turns on a driver's verified-TLS gate. Every driver that
/// has a gate reads this key.
pub const STRICT_EGRESS_TLS_SETTING: &str = "egress_tls";

/// The setting that requests the bastion-loopback exception to verified TLS.
pub const TUNNEL_LOOPBACK_EXCEPTION_SETTING: &str = "egress_tunnel_loopback";

/// How much a daemon restricts where its connections go. Only the operator
/// chooses it; nothing a profile carries changes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DaemonEgressMode {
    /// Verified TLS only, no local listener, gated drivers only.
    #[default]
    Strict,
    /// Connections run as the profile names them, as on a desktop.
    Relaxed,
}

impl DaemonEgressMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Relaxed => "relaxed",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "strict" => Some(Self::Strict),
            "relaxed" => Some(Self::Relaxed),
            _ => None,
        }
    }
}

/// Why the hop a profile names cannot be given to its driver.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HopViolation {
    /// More than one of a proxy, an SSH tunnel and managed access: the daemon
    /// does not chain them.
    Ambiguous,
    /// Strict mode opens no listener, so the driver must take a stream.
    NeedsProvidedStream { hop: &'static str },
}

/// Where a proxy or tunnel leads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HopTarget<'profile> {
    /// The one database host the profile names.
    Host(&'profile str),
    /// The configuration names a URL or a service: the driver asks the hop for
    /// every host it dials, and each is decided then.
    PerRequest,
}

/// Where the profile's hop leads, `None` when the daemon cannot give it a
/// target. The plan and the preflight both ask this. In relaxed mode, a driver
/// that takes no stream for this profile is forwarded to its configured
/// address.
pub fn hop_target(
    config: &DbConfig,
    mode: DaemonEgressMode,
    takes_this_profile: bool,
) -> Option<HopTarget<'_>> {
    if dials_by_request(config) {
        return Some(HopTarget::PerRequest);
    }
    let host = if mode == DaemonEgressMode::Relaxed && !takes_this_profile {
        listener_target(config).map(|(host, _)| host)
    } else {
        config.single_dial_host()
    };
    host.map(HopTarget::Host)
}

/// The HTTP and AWS configurations. None of them has a place for an SSH tunnel.
fn dials_by_request(config: &DbConfig) -> bool {
    matches!(
        config,
        DbConfig::InfluxDB { .. }
            | DbConfig::ClickHouse { .. }
            | DbConfig::Trino { .. }
            | DbConfig::Presto { .. }
            | DbConfig::Turso { .. }
            | DbConfig::DynamoDB { .. }
            | DbConfig::CloudWatchLogs { .. }
            | DbConfig::S3 { .. }
            | DbConfig::AwsSecrets { .. }
    )
}

/// Why a machine refuses the MongoDB `host` field, in either mode: the driver
/// puts it unescaped into the connection URI, where these characters end the
/// host part and start options such as `tlsCAFile`.
pub fn mongodb_host_refusal(config: &DbConfig) -> Option<String> {
    let DbConfig::MongoDB {
        use_uri: false,
        host,
        ..
    } = config
    else {
        return None;
    };
    host.chars()
        .any(|character| "/?&@#".contains(character) || character.is_whitespace())
        .then(|| {
            "a machine refuses the MongoDB 'host' field: it holds '/', '?', '&', '@', '#' or \
             whitespace, which end the host part of the connection URI; name only the host"
                .to_string()
        })
}

/// The hop rule. `takes_stream` says whether the driver can run over a stream
/// the daemon provides.
pub fn hop_violation(
    profile: &ConnectionProfile,
    mode: DaemonEgressMode,
    takes_stream: bool,
) -> Option<HopViolation> {
    let proxy = profile.names_a_proxy();
    let tunnel = profile.names_an_ssh_tunnel();
    let managed = profile.names_managed_access();
    if usize::from(proxy) + usize::from(tunnel) + usize::from(managed) > 1 {
        return Some(HopViolation::Ambiguous);
    }
    if (proxy || tunnel || managed) && !takes_stream && mode == DaemonEgressMode::Strict {
        let hop = if proxy {
            "a proxy"
        } else if tunnel {
            "an SSH tunnel"
        } else {
            "an SSM tunnel"
        };
        return Some(HopViolation::NeedsProvidedStream { hop });
    }
    None
}

/// Turns on the gate `key` names, and removes the bastion-loopback waiver a
/// gated driver would otherwise read behind the same profile.
pub fn require_verified_tls(profile: &mut ConnectionProfile, key: &str) {
    let settings = profile
        .connection_settings
        .get_or_insert_with(FormValues::new);
    settings.insert(key.to_string(), "true".to_string());
    settings.remove(TUNNEL_LOOPBACK_EXCEPTION_SETTING);
}

/// Removes the strict gate from a profile, for relaxed mode: a copy made in
/// strict mode kept it.
pub fn lift_verified_tls(profile: &mut ConnectionProfile) {
    if let Some(settings) = profile.connection_settings.as_mut() {
        settings.remove(STRICT_EGRESS_TLS_SETTING);
    }
}

/// Whether the profile asks for the bastion-loopback exception and is shaped
/// for it: an SSH tunnel whose database target is the bastion's loopback.
pub fn loopback_exception_applies(profile: &ConnectionProfile) -> bool {
    let requested = profile
        .connection_settings
        .as_ref()
        .and_then(|settings| settings.get(TUNNEL_LOOPBACK_EXCEPTION_SETTING))
        .is_some_and(|value| value == "true");
    // A value ref on the host replaces it before the driver dials, so the
    // host the profile names is not the one that is dialed.
    let host_is_resolved = profile.value_refs.contains_key("host");
    requested
        && !host_is_resolved
        && profile.config.ssh_tunnel().is_some()
        && profile
            .config
            .single_dial_host()
            .is_some_and(is_bastion_loopback)
}

/// The tunnel targets that leave no network hop after the SSH channel:
/// `localhost` counts because the bastion resolves it on its own loopback.
fn is_bastion_loopback(host: &str) -> bool {
    host == "127.0.0.1" || host == "::1" || host.eq_ignore_ascii_case("localhost")
}

/// The one host and port a local forwarding port stands in for, when the
/// configuration's host and port are what the driver dials.
pub fn listener_target(config: &DbConfig) -> Option<(&str, u16)> {
    let (host, port) = config.host_port()?;
    match config {
        // A Cluster or Sentinel profile is reached through its configured
        // address; the nodes it names are dialled by the driver itself.
        DbConfig::Redis { use_uri: false, .. } => Some((host, port)),
        _ => config.single_dial_host().map(|host| (host, port)),
    }
}

/// The refusal of a driver with a verified-TLS gate: the hop rule, then in
/// strict mode its own `gate`, run on the profile as the daemon would harden it.
pub fn gated_refusal<D: DbDriver + ?Sized>(
    driver: &D,
    profile: &ConnectionProfile,
    mode: DaemonEgressMode,
    gate: impl FnOnce(&ConnectionProfile) -> Result<(), DbError>,
) -> Option<String> {
    if let Some(reason) = hop_reason(driver, profile, mode) {
        return Some(reason);
    }
    if mode == DaemonEgressMode::Relaxed {
        return None;
    }
    let mut hardened = profile.clone();
    require_verified_tls(&mut hardened, STRICT_EGRESS_TLS_SETTING);
    gate(&hardened).err().map(|error| {
        let cause = error
            .formatted()
            .map_or_else(|| error.to_string(), |formatted| formatted.message.clone());
        format!("refused in strict mode: {cause}")
    })
}

/// The refusal of a driver that has no gate and is served in relaxed mode only.
pub fn relaxed_only_refusal<D: DbDriver + ?Sized>(
    driver: &D,
    profile: &ConnectionProfile,
    mode: DaemonEgressMode,
) -> Option<String> {
    match mode {
        DaemonEgressMode::Strict => ungated_refusal(driver, profile, mode),
        DaemonEgressMode::Relaxed => {
            mongodb_host_refusal(&profile.config).or_else(|| hop_reason(driver, profile, mode))
        }
    }
}

/// The refusal of a driver that declares nothing: served in neither mode, save
/// for the strict bastion-loopback exception.
pub fn ungated_refusal<D: DbDriver + ?Sized>(
    driver: &D,
    profile: &ConnectionProfile,
    mode: DaemonEgressMode,
) -> Option<String> {
    if let Some(reason) = mongodb_host_refusal(&profile.config) {
        return Some(reason);
    }
    if mode == DaemonEgressMode::Strict && loopback_exception_applies(profile) {
        return hop_reason(driver, profile, mode);
    }
    Some(format!(
        "a machine in {} mode does not serve the driver '{}'",
        mode.as_str(),
        profile.driver_id()
    ))
}

fn hop_reason<D: DbDriver + ?Sized>(
    driver: &D,
    profile: &ConnectionProfile,
    mode: DaemonEgressMode,
) -> Option<String> {
    let takes_stream = driver
        .metadata()
        .capabilities
        .contains(DriverCapabilities::PROVIDED_STREAM);
    let violation = hop_violation(profile, mode, takes_stream).map(|violation| match violation {
        HopViolation::Ambiguous if profile.names_managed_access() => format!(
            "a machine in {} mode does not chain an SSM tunnel with a proxy or an SSH tunnel: \
             keep one of them",
            mode.as_str()
        ),
        HopViolation::Ambiguous => format!(
            "a machine in {} mode does not chain a proxy and an SSH tunnel: keep one of them",
            mode.as_str()
        ),
        HopViolation::NeedsProvidedStream { hop } => format!(
            "a machine in strict mode cannot reach the driver '{}' through {hop}, because that \
             would need a local port",
            profile.driver_id()
        ),
    });
    violation.or_else(|| {
        let tunnel = profile.names_an_ssh_tunnel();
        if !tunnel && !profile.names_a_proxy() && !profile.names_managed_access() {
            return None;
        }
        // A database profile naming a saved tunnel has a host: the copy inlines
        // the tunnel. A URL or service configuration has nowhere to keep one.
        let managed = profile.names_managed_access();
        let reason = match hop_target(&profile.config, mode, driver.takes_provided_stream(profile))
        {
            Some(HopTarget::Host(_)) if !managed || profile.config.host_port().is_some() => {
                return None;
            }
            _ if managed => {
                "an SSM tunnel: it leads to one host and port, and this profile names none"
            }
            Some(HopTarget::Host(_)) => return None,
            Some(HopTarget::PerRequest) if !tunnel => return None,
            Some(HopTarget::PerRequest) => {
                "an SSH tunnel: its configuration has nowhere to keep one"
            }
            None => "a proxy or tunnel: it leads to one host and port, and this profile names none",
        };
        Some(format!(
            "a machine in {} mode cannot reach the driver '{}' through {reason}",
            mode.as_str(),
            profile.driver_id()
        ))
    })
}
