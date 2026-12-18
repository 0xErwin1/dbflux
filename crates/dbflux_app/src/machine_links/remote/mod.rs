//! The profiles of linked machines, as the desktop sees them.
//!
//! A machine lists its profiles when its link connects. Each becomes a
//! [`RemoteProfileEntry`] with an id of its own, derived from the machine and
//! the remote id together, so it can never be taken for a local profile or
//! for another machine's. The entry builds the in-memory profile a connect
//! needs; it is never saved.

use std::collections::HashMap;

use dbflux_core::{ConnectionEnvironment, ConnectionOrigin, ConnectionProfile, DbConfig, DbKind};
use dbflux_ipc::daemon_socket::ProfileSummary;
use uuid::Uuid;

/// One profile of a linked machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteProfileEntry {
    pub machine_id: String,
    pub machine_name: String,
    pub summary: ProfileSummary,
    pub local_id: Uuid,
}

impl RemoteProfileEntry {
    pub fn new(machine_id: &str, machine_name: &str, summary: ProfileSummary) -> Self {
        let mut entry = Self {
            machine_id: machine_id.to_string(),
            machine_name: machine_name.to_string(),
            summary,
            local_id: Uuid::nil(),
        };
        entry.local_id = entry.origin().local_profile_id();
        entry
    }

    pub fn origin(&self) -> ConnectionOrigin {
        ConnectionOrigin {
            machine_id: self.machine_id.clone(),
            machine_name: self.machine_name.clone(),
            profile_id: self.summary.id.clone(),
        }
    }

    /// The profile a connect runs on. The machine enforces the environment
    /// rule and the confirmations itself, so the profile carries the
    /// environment only for display and the read-only flag for the grid.
    pub fn profile(&self, kind: DbKind) -> ConnectionProfile {
        let mut profile = ConnectionProfile::new(
            self.summary.name.clone(),
            DbConfig::External {
                kind,
                values: Default::default(),
            },
        );
        profile.id = self.local_id;
        profile.kind = Some(kind);
        profile.driver_id = Some(self.summary.driver.clone());
        profile.save_password = false;
        profile.read_only_flag = self.summary.read_only;
        profile.environment = self
            .summary
            .environment
            .as_deref()
            .and_then(ConnectionEnvironment::from_id);
        profile.runtime.origin = Some(self.origin());
        profile
    }
}

/// Every machine's profiles, as the last listing reported them.
#[derive(Debug, Default)]
pub struct RemoteProfiles {
    by_machine: HashMap<String, Vec<RemoteProfileEntry>>,
}

impl RemoteProfiles {
    /// Replaces a machine's listing. Returns the local ids that were listed
    /// before and are not any more.
    pub fn replace(
        &mut self,
        machine_id: &str,
        machine_name: &str,
        summaries: Vec<ProfileSummary>,
    ) -> Vec<Uuid> {
        let entries: Vec<_> = summaries
            .into_iter()
            .map(|summary| RemoteProfileEntry::new(machine_id, machine_name, summary))
            .collect();
        let removed = self
            .by_machine
            .get(machine_id)
            .into_iter()
            .flatten()
            .map(|entry| entry.local_id)
            .filter(|id| !entries.iter().any(|entry| entry.local_id == *id))
            .collect();
        self.by_machine.insert(machine_id.to_string(), entries);
        removed
    }

    /// Forgets a machine's listing. Returns the local ids it held.
    pub fn clear(&mut self, machine_id: &str) -> Vec<Uuid> {
        self.by_machine
            .remove(machine_id)
            .into_iter()
            .flatten()
            .map(|entry| entry.local_id)
            .collect()
    }

    pub fn for_machine(&self, machine_id: &str) -> &[RemoteProfileEntry] {
        self.by_machine.get(machine_id).map_or(&[], Vec::as_slice)
    }

    /// Every listed profile of every machine.
    pub fn all(&self) -> impl Iterator<Item = &RemoteProfileEntry> {
        self.by_machine.values().flatten()
    }

    pub fn get(&self, local_id: Uuid) -> Option<&RemoteProfileEntry> {
        self.by_machine
            .values()
            .flatten()
            .find(|entry| entry.local_id == local_id)
    }
}

#[cfg(test)]
mod tests;
