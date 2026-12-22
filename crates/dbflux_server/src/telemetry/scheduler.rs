//! Reports the daemon's own installation, through `dbflux_telemetry`'s
//! transport: HTTPS to the collector's one route (loopback HTTP only in a
//! debug build that opted in), verified TLS, no proxy, no redirects. The
//! daemon only dials out; nothing here accepts a connection.
//!
//! The state lives in the daemon's `dbflux.db` and its install id is the
//! server id the operator hello hands out, so the collector counts one
//! server once. Basic carries no feature counts: the daemon has no usage
//! counters that mean anything beyond what the ping and the weekly event
//! already say.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use dbflux_app::telemetry::{BuildIdentity, TelemetryConfig, TelemetryError};
use dbflux_storage::repositories::telemetry::StandaloneTelemetryRepository;
use dbflux_telemetry::transport::{Transport, TransportError};
use dbflux_telemetry::{Decision, Level, Origin, TelemetryState};
use uuid::Uuid;

use super::TelemetryLevel;

/// What one tick did.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Tick {
    /// A delivery was acknowledged (`stored` or `duplicate`).
    Delivered(&'static str),
    /// Nothing is due.
    Idle,
    /// A delivery failed; the code never carries the endpoint or a diagnostic.
    Failed(&'static str),
}

pub(crate) struct ServerTelemetry {
    repository: StandaloneTelemetryRepository,
    level: Level,
    config: TelemetryConfig,
    identity: Result<BuildIdentity, TelemetryError>,
    state: TelemetryState,
    // Nonretryable answers are not sent again during this run.
    suppressed: HashSet<Uuid>,
}

fn wire_level(level: TelemetryLevel) -> Level {
    match level {
        TelemetryLevel::Basic => Level::Basic,
        TelemetryLevel::Minimal => Level::Minimal,
        TelemetryLevel::Off => Level::Off,
    }
}

fn code(error: TransportError) -> &'static str {
    match error {
        TransportError::MissingEndpoint => "missing_endpoint",
        TransportError::InvalidEndpoint => "invalid_endpoint",
        TransportError::InvalidPayload => "invalid_payload",
        TransportError::ClientConfiguration => "client_configuration",
        TransportError::BadRequest => "bad_request",
        TransportError::Conflict => "conflict",
        TransportError::RateLimited => "rate_limited",
        TransportError::Unavailable => "unavailable",
        TransportError::UnexpectedStatus => "unexpected_status",
        TransportError::BadResponse => "bad_response",
        TransportError::Timeout => "timeout",
        TransportError::Network => "network",
    }
}

impl ServerTelemetry {
    /// Opens the state, makes its identity the server id and applies the
    /// level. A lower level discards what was queued.
    pub(crate) fn open(
        repository: StandaloneTelemetryRepository,
        server_id: Uuid,
        level: TelemetryLevel,
        config: TelemetryConfig,
        identity: Result<BuildIdentity, TelemetryError>,
        now: DateTime<Utc>,
    ) -> Result<Self, TelemetryError> {
        let level = wire_level(level);
        let state = repository
            .update(now, |state| {
                if state.install_id() != server_id {
                    *state = TelemetryState::with_install_id(server_id);
                }
                // Starting the daemon after the notice is the disclosure.
                state.dismiss_disclosure();
                if state.level() != level {
                    state.set_level(level);
                }
                Ok(())
            })
            .map_err(|_| TelemetryError::Storage)?;
        Ok(Self {
            repository,
            level,
            config,
            identity,
            state,
            suppressed: HashSet::new(),
        })
    }

    #[cfg(test)]
    pub(crate) fn install_id(&self) -> Uuid {
        self.state.install_id()
    }

    #[cfg(test)]
    pub(crate) fn pending_is_empty(&self) -> bool {
        self.state.pending().is_empty()
    }

    /// Queues what is due and delivers at most one event. Blocking: run it
    /// off the async executor.
    pub(crate) fn tick(&mut self, now: DateTime<Utc>) -> Tick {
        if self.level == Level::Off {
            return Tick::Idle;
        }
        let (Some(endpoint), Ok(identity)) = (self.config.endpoint(), self.identity.as_ref())
        else {
            return Tick::Idle;
        };
        let (endpoint, identity) = (endpoint.clone(), identity.clone());
        let origin = Origin::server();
        let scheduled = self.repository.update(now, |state| {
            state
                .schedule_with(
                    now,
                    identity.build(),
                    identity.platform(),
                    identity.architecture(),
                    "und",
                    None,
                    &origin,
                )
                .map_err(|_| {
                    dbflux_storage::repositories::telemetry::TelemetryRepositoryError::Update
                })
        });
        match scheduled {
            Ok(state) => self.state = state,
            Err(_) => return Tick::Failed("storage"),
        }
        let Some(delivery) = self
            .state
            .pending()
            .iter()
            .find(|delivery| delivery.ready(now) && !self.suppressed.contains(&delivery.id()))
        else {
            return Tick::Idle;
        };
        let (id, payload) = (delivery.id(), delivery.json().to_owned());
        log::debug!("telemetry payload: {payload}");
        let attempt = Transport::new(endpoint).and_then(|transport| transport.attempt(&payload));
        match attempt {
            Ok(acknowledgement) => {
                let decision = match acknowledgement.decision {
                    Decision::Stored => "stored",
                    Decision::Duplicate => "duplicate",
                };
                let stored = self.repository.update(now, |state| {
                    state.acknowledge(id, &acknowledgement, now).map_err(|_| {
                        dbflux_storage::repositories::telemetry::TelemetryRepositoryError::Update
                    })
                });
                match stored {
                    Ok(state) => {
                        self.state = state;
                        Tick::Delivered(decision)
                    }
                    Err(_) => Tick::Failed("storage"),
                }
            }
            Err(error) => {
                if error.retryable() {
                    if let Ok(state) = self.repository.update(now, |state| {
                        state.retry_later(id, now);
                        Ok(())
                    }) {
                        self.state = state;
                    }
                } else {
                    self.suppressed.insert(id);
                }
                Tick::Failed(code(error))
            }
        }
    }
}
