//! The daemon's own telemetry: how much it reports, the notice that says so,
//! and (with the `telemetry` feature) the scheduler that reports it.
//!
//! It is a count of installations and nothing else: the server's random id,
//! its version, channel, OS and architecture. No profile, query, host, user,
//! agent or path ever enters an event. See `PRIVACY.md`.

#[cfg(feature = "telemetry")]
pub(crate) mod scheduler;

/// The kill switch the desktop honours too.
pub(crate) const ENVIRONMENT_SWITCH: &str = "DBFLUX_TELEMETRY";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelemetryLevel {
    Basic,
    Minimal,
    Off,
}

impl TelemetryLevel {
    /// Exactly the spellings the configuration documents.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "basic" => Some(Self::Basic),
            "minimal" => Some(Self::Minimal),
            "off" => Some(Self::Off),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Basic => "basic",
            Self::Minimal => "minimal",
            Self::Off => "off",
        }
    }
}

/// The level the daemon runs with, and whether the environment forced it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Effective {
    pub level: TelemetryLevel,
    pub forced_off_by_environment: bool,
}

/// `DBFLUX_TELEMETRY=off` wins over the configuration.
pub fn effective(configured: TelemetryLevel, environment: Option<&str>) -> Effective {
    let forced = environment.is_some_and(|value| value.trim().eq_ignore_ascii_case("off"));
    if forced && configured != TelemetryLevel::Off {
        return Effective {
            level: TelemetryLevel::Off,
            forced_off_by_environment: true,
        };
    }
    Effective {
        level: configured,
        forced_off_by_environment: false,
    }
}

const HOW_TO_TURN_OFF: &str = "To turn it off set telemetry = \"off\" in daemon.toml, or start \
the daemon with DBFLUX_TELEMETRY=off in its environment.";

/// What the setup script and `store init` print: what is sent, to whom, and
/// how to stop it.
pub fn notice(level: TelemetryLevel) -> String {
    format!(
        "Telemetry: this server reports its usage at level \"{}\" (the default is \"basic\"). \
         It sends a count only: a random server id, the version, channel, operating system \
         and architecture, once per build and once per week, to https://telemetry.dbflux.dev. \
         It never sends profiles, queries, results, hosts, users, agents or paths. {HOW_TO_TURN_OFF} \
         Details: PRIVACY.md.",
        level.as_str()
    )
}

/// The line logged at every daemon start.
pub fn start_message(effective: Effective) -> String {
    if effective.forced_off_by_environment {
        return format!(
            "telemetry is off: {ENVIRONMENT_SWITCH}=off is set, which wins over daemon.toml; \
             nothing is sent"
        );
    }
    match effective.level {
        TelemetryLevel::Off => {
            "telemetry is off (telemetry = \"off\" in daemon.toml); nothing is sent".to_string()
        }
        level => format!(
            "telemetry level is {}: the server reports a random server id, its version and its \
             platform to telemetry.dbflux.dev. {HOW_TO_TURN_OFF}",
            level.as_str()
        ),
    }
}

/// Resolves the level (the environment switch wins over `configured`) and
/// logs it. Called at every daemon start, so the level and how to turn it off
/// are always in the journal.
pub(crate) fn announce(configured: TelemetryLevel) -> Effective {
    let environment = std::env::var(ENVIRONMENT_SWITCH).ok();
    let resolved = effective(configured, environment.as_deref());
    if cfg!(feature = "telemetry") {
        log::info!("{}", start_message(resolved));
    } else {
        log::info!("telemetry is not compiled into this build; nothing is sent");
    }
    resolved
}

/// Starts the reporting task for a running daemon. It only dials out and
/// binds nothing; a level of Off starts nothing at all.
#[cfg(feature = "telemetry")]
pub(crate) fn spawn(resolved: Effective, database: Option<std::path::PathBuf>) {
    use std::time::Duration;

    use dbflux_app::telemetry::{BuildIdentity, TelemetryConfig};
    use dbflux_storage::repositories::telemetry::StandaloneTelemetryRepository;

    const TICK: Duration = Duration::from_secs(15 * 60);

    let (true, Some(database)) = (resolved.level != TelemetryLevel::Off, database) else {
        return;
    };
    tokio::spawn(async move {
        let started = tokio::task::spawn_blocking(move || {
            let config = TelemetryConfig::from_environment(false).ok()?;
            let server_id = crate::operator::server_identity::load(Some(&database))?;
            let repository = StandaloneTelemetryRepository::open_at(&database).ok()?;
            scheduler::ServerTelemetry::open(
                repository,
                server_id,
                resolved.level,
                config,
                BuildIdentity::compiled(),
                chrono::Utc::now(),
            )
            .ok()
        })
        .await;
        let Ok(Some(mut telemetry)) = started else {
            log::warn!("telemetry could not start; nothing is sent");
            return;
        };
        loop {
            let ticked = tokio::task::spawn_blocking(move || {
                let outcome = telemetry.tick(chrono::Utc::now());
                (telemetry, outcome)
            })
            .await;
            let Ok((next, outcome)) = ticked else {
                log::warn!("telemetry stopped after an internal failure");
                return;
            };
            telemetry = next;
            if let scheduler::Tick::Failed(code) = outcome {
                log::warn!("telemetry delivery failed: {code}");
            }
            tokio::time::sleep(TICK).await;
        }
    });
}

#[cfg(test)]
mod tests;
