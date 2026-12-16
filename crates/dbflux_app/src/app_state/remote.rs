//! The profiles of linked machines inside the app state: what the connect
//! pipeline needs to open one, and the session a confirmation is answered on.

use std::sync::Arc;

use dbflux_core::{ConnectProfileParams, PrepareConnectError};
use dbflux_driver_remote::{RemoteDriver, SessionState, Sessions};
use dbflux_ipc::daemon_socket::ProfileSummary;
use uuid::Uuid;

use super::AppState;
use crate::machine_links::{MachineTransport, RemoteProfileEntry, RemoteProfiles};

impl AppState {
    pub fn remote_profiles(&self) -> &RemoteProfiles {
        &self.remote_profiles
    }

    pub fn remote_profile(&self, profile_id: Uuid) -> Option<&RemoteProfileEntry> {
        self.remote_profiles.get(profile_id)
    }

    /// Whether `profile_id` names a profile of a linked machine.
    pub fn is_remote_profile(&self, profile_id: Uuid) -> bool {
        self.remote_profiles.get(profile_id).is_some()
    }

    /// Stores what a machine reported when its link connected.
    pub fn replace_remote_profiles(
        &mut self,
        machine_id: &str,
        machine_name: &str,
        summaries: Vec<ProfileSummary>,
    ) {
        self.remote_profiles
            .replace(machine_id, machine_name, summaries);
    }

    /// Forgets a machine's profiles, for a machine that was unlinked, and
    /// closes the connections it had open: their sessions lived on a link that
    /// no longer exists.
    pub fn clear_remote_profiles(&mut self, machine_id: &str) {
        for profile_id in self.remote_profiles.clear(machine_id) {
            if self.connections().contains_key(&profile_id) {
                let _teardown = self.disconnect(profile_id);
            }
        }
    }

    /// The in-memory profiles of every listed remote profile whose driver this
    /// desktop has, for the places that draw a profile by its driver and
    /// environment. Never saved.
    pub fn remote_display_profiles(&self) -> Vec<dbflux_core::ConnectionProfile> {
        self.remote_profiles
            .all()
            .filter_map(|entry| {
                let kind = self.drivers().get(&entry.summary.driver)?.kind();
                Some(entry.profile(kind))
            })
            .collect()
    }

    /// The challenge and the armed answer of a connected remote profile.
    pub fn remote_session(&self, profile_id: Uuid) -> Option<Arc<SessionState>> {
        self.remote_sessions.get(profile_id)
    }

    pub fn remote_sessions(&self) -> &Arc<Sessions> {
        &self.remote_sessions
    }

    /// What connecting a remote profile needs: its profile, held in memory
    /// only, and a driver that opens the session on the machine. The metadata
    /// comes from the driver this desktop has registered for the profile's own
    /// driver id; a desktop without it cannot show the profile's objects.
    pub fn prepare_connect_remote_profile(
        &self,
        profile_id: Uuid,
    ) -> Result<ConnectProfileParams, PrepareConnectError> {
        let entry = self
            .remote_profiles
            .get(profile_id)
            .ok_or(PrepareConnectError::ProfileNotFound)?;
        if self.connections().contains_key(&profile_id) {
            return Err(PrepareConnectError::AlreadyConnected);
        }
        let local = self.drivers().get(&entry.summary.driver).ok_or_else(|| {
            PrepareConnectError::DriverNotRegistered {
                driver_id: entry.summary.driver.clone(),
            }
        })?;
        let host = self
            .machines_host()
            .map_err(|_| PrepareConnectError::ProfileNotFound)?;

        let kind = local.kind();
        let driver = RemoteDriver::new(
            Arc::new(MachineTransport::new(host, entry.machine_id.clone())),
            entry.machine_name.clone(),
            kind,
            local.metadata(),
            self.remote_sessions.clone(),
        );

        Ok(ConnectProfileParams {
            profile: entry.profile(kind),
            driver: Arc::new(driver),
            secret_store: None,
            ssh_secret: None,
            proxy: None,
            password_override: None,
        })
    }
}
