//! What the desktop counts about its linked machines, and nothing else.
//!
//! [`ServerTracker`] keeps, per machine and in memory only, the random
//! `server_id` the machine sent in its hello, so the weekly Basic report can
//! say how many distinct servers this desktop uses. Nothing here is written
//! to disk: the map is rebuilt from the hellos of the current session, and a
//! machine that is unlinked drops its entry. The telemetry state stores no
//! server id.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, PoisonError};

use dbflux_machine_link::LinkState;
use uuid::Uuid;

/// Most distinct servers one report lists; the rest only count in the total.
const MAX_LISTED: usize = 8;

/// The distinct servers seen in this session: up to eight ids in a stable
/// order, and how many there are in all.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SeenServers {
    pub listed: Vec<Uuid>,
    pub total: u16,
}

/// A feature that only exists with a linked machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MachineFeature {
    RemoteQuery,
    MachineApproval,
    CopyToMachine,
}

#[derive(Default)]
struct Inner {
    seen: BTreeMap<String, Uuid>,
    credited: BTreeSet<String>,
    #[cfg(feature = "telemetry")]
    source: Option<dbflux_core::observability::usage::UsageSource>,
}

/// Observes the link states of every machine. Never persists anything.
#[derive(Default)]
pub struct ServerTracker {
    inner: Mutex<Inner>,
}

impl ServerTracker {
    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The gate that credits `LinkedMachine`. It grants a ticket only while
    /// the telemetry level and consent allow it.
    #[cfg(feature = "telemetry")]
    pub fn set_usage_source(&self, source: dbflux_core::observability::usage::UsageSource) {
        self.inner().source = Some(source);
    }

    /// Records what a link state says: a connected server's id, and the first
    /// time this session that the machine reached connected.
    pub fn observe(&self, machine_id: &str, state: &LinkState) {
        let LinkState::Connected { server_id, .. } = state else {
            return;
        };
        let mut inner = self.inner();
        match server_id {
            Some(id) => {
                inner.seen.insert(machine_id.to_string(), *id);
            }
            None => {
                inner.seen.remove(machine_id);
            }
        }
        if inner.credited.contains(machine_id) {
            return;
        }
        #[cfg(feature = "telemetry")]
        if let Some(source) = inner.source.as_ref() {
            match source.ticket() {
                Ok(Some(ticket)) => {
                    match ticket
                        .record(dbflux_core::observability::usage::UsageFeature::LinkedMachine)
                    {
                        Ok(true) => {
                            inner.credited.insert(machine_id.to_string());
                        }
                        Ok(false) => {}
                        Err(error) => log::warn!("Usage completion failed: {error:?}"),
                    }
                }
                Ok(None) => {}
                Err(error) => log::warn!("Usage ticket capture failed: {error:?}"),
            }
        }
    }

    /// A machine that is unlinked no longer counts, and may be credited again
    /// if it is linked anew.
    pub fn forget(&self, machine_id: &str) {
        let mut inner = self.inner();
        inner.seen.remove(machine_id);
        inner.credited.remove(machine_id);
    }

    pub fn seen(&self) -> SeenServers {
        let distinct: BTreeSet<Uuid> = self.inner().seen.values().copied().collect();
        SeenServers {
            total: u16::try_from(distinct.len()).unwrap_or(u16::MAX),
            listed: distinct.into_iter().take(MAX_LISTED).collect(),
        }
    }
}

/// Whether no link is still dialing, so the servers seen so far are the ones
/// this session will see.
pub fn links_settled<'a>(states: impl IntoIterator<Item = &'a LinkState>) -> bool {
    states
        .into_iter()
        .all(|state| !matches!(state, LinkState::Connecting { .. }))
}

/// A credit for one of the machine features, captured when the operation
/// starts and recorded only when it succeeds. Inert when telemetry is not
/// compiled in or consent does not allow it.
pub struct MachineUsage {
    #[cfg(feature = "telemetry")]
    ticket: Option<dbflux_core::observability::usage::UsageTicket>,
}

impl MachineUsage {
    pub fn none() -> Self {
        Self {
            #[cfg(feature = "telemetry")]
            ticket: None,
        }
    }

    #[cfg(feature = "telemetry")]
    pub(crate) fn with_ticket(
        ticket: Option<dbflux_core::observability::usage::UsageTicket>,
    ) -> Self {
        Self { ticket }
    }

    /// Call only after the operation succeeded. A second call for the same
    /// feature on the same ticket counts nothing.
    pub fn record(&self, feature: MachineFeature) {
        #[cfg(feature = "telemetry")]
        if let Some(ticket) = &self.ticket {
            use dbflux_core::observability::usage::UsageFeature;
            let feature = match feature {
                MachineFeature::RemoteQuery => UsageFeature::RemoteQuery,
                MachineFeature::MachineApproval => UsageFeature::MachineApproval,
                MachineFeature::CopyToMachine => UsageFeature::CopyToMachine,
            };
            if let Err(error) = ticket.record(feature) {
                log::warn!("Usage completion failed: {error:?}");
            }
        }
        #[cfg(not(feature = "telemetry"))]
        let _unused = feature;
    }
}

#[cfg(test)]
mod tests;
