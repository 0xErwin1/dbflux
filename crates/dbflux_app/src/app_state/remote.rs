//! The profiles of linked machines inside the app state: what the connect
//! pipeline needs to open one, and where a machine's questions go.

use std::sync::{Arc, OnceLock};

use dbflux_core::{
    ConnectProfileParams, Connection, ConnectionProfile, DbKind, DriverMetadata,
    PrepareConnectError,
};
use dbflux_driver_remote::{AuditNoticeSink, ConfirmationPrompter, RemoteDriver};
use dbflux_ipc::daemon_socket::ProfileSummary;
use uuid::Uuid;

use super::AppState;
use crate::machine_links::{
    AuditNotices, MachineTransport, RemoteConfirmations, RemoteProfileEntry, RemoteProfiles,
};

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

    /// What this desktop lets its AI clients do on a linked machine's
    /// connection. `None` when nobody allowed anything, which is off whatever
    /// the default for local connections says.
    #[cfg(feature = "mcp")]
    pub fn remote_mcp_governance(
        &self,
        profile_id: Uuid,
    ) -> Result<Option<dbflux_core::ConnectionMcpGovernance>, String> {
        let entry = self.listed_remote_profile(profile_id)?;

        self.storage_runtime
            .machine_mcp()
            .get(&entry.machine_id, &entry.summary.id)
            .map_err(|error| error.to_string())
    }

    /// Saves what [`Self::remote_mcp_governance`] reads, on this desktop only:
    /// the machine keeps its own rules and is not told.
    #[cfg(feature = "mcp")]
    pub fn set_remote_mcp_governance(
        &self,
        profile_id: Uuid,
        governance: Option<&dbflux_core::ConnectionMcpGovernance>,
    ) -> Result<(), String> {
        let entry = self.listed_remote_profile(profile_id)?;

        self.storage_runtime
            .machine_mcp()
            .set(&entry.machine_id, &entry.summary.id, governance)
            .map_err(|error| error.to_string())
    }

    #[cfg(feature = "mcp")]
    fn listed_remote_profile(&self, profile_id: Uuid) -> Result<&RemoteProfileEntry, String> {
        self.remote_profile(profile_id)
            .ok_or_else(|| format!("no linked machine lists the connection {profile_id}"))
    }

    /// Ends the machine sign-in the connect of `profile_id` waits on.
    pub fn dismiss_machine_sign_in(&self, profile_id: Uuid) {
        // A local connect has no machine, and asking for the host would build
        // one.
        if self.is_remote_profile(profile_id)
            && let Ok(host) = self.machines_host()
        {
            host.dismiss_sign_in(profile_id);
        }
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

    /// The open connections of a machine's profiles, with their handles.
    pub fn machine_connections(&self, machine_id: &str) -> Vec<(Uuid, Arc<dyn Connection>)> {
        self.connections()
            .iter()
            .filter(|(_, connected)| {
                connected
                    .profile
                    .runtime
                    .origin
                    .as_ref()
                    .is_some_and(|origin| origin.machine_id == machine_id)
            })
            .map(|(profile_id, connected)| (*profile_id, connected.connection.clone()))
            .collect()
    }

    /// Disconnects a profile whose machine no longer holds the session of
    /// `lost`, unless another connection has taken its place since it was
    /// asked. Returns whether it disconnected.
    pub fn disconnect_lost_session(
        &mut self,
        profile_id: Uuid,
        lost: &Arc<dyn Connection>,
    ) -> bool {
        let current = self
            .connections()
            .get(&profile_id)
            .is_some_and(|connected| Arc::ptr_eq(&connected.connection, lost));
        if current {
            let _teardown = self.disconnect(profile_id);
        }
        current
    }

    /// The in-memory profiles of every listed remote profile whose driver
    /// this desktop can place, for the places that draw a profile by its
    /// driver and environment. Never saved.
    pub fn remote_display_profiles(&self) -> Vec<ConnectionProfile> {
        self.remote_profiles
            .all()
            .filter_map(|entry| Some(entry.profile(self.remote_driver_kind(entry)?)))
            .collect()
    }

    /// The questions the linked machines ask the operator. The foreground that
    /// shows the dialog takes them from here.
    pub fn remote_confirmations(&self) -> &Arc<RemoteConfirmations> {
        &self.remote_confirmations
    }

    /// Where the linked machines report an action that ran without an audit
    /// row. The foreground that warns the operator takes them from here.
    pub fn remote_audit_notices(&self) -> &Arc<AuditNotices> {
        &self.remote_audit_notices
    }

    /// What a remote profile's driver is and can do: what the machine reported
    /// for it, and only when it did not, what this desktop's own driver of that
    /// id declares.
    pub(crate) fn remote_driver_metadata(
        &self,
        entry: &RemoteProfileEntry,
    ) -> Option<DriverMetadata> {
        entry.summary.driver_metadata.clone().or_else(|| {
            self.drivers()
                .get(&entry.summary.driver)
                .map(|driver| driver.metadata().clone())
        })
    }

    /// The kind a remote profile is drawn with: its driver's own when this
    /// desktop has it, and otherwise the built-in kind of the id the machine
    /// reported.
    pub(crate) fn remote_driver_kind(&self, entry: &RemoteProfileEntry) -> Option<DbKind> {
        self.drivers()
            .get(&entry.summary.driver)
            .map(|driver| driver.kind())
            .or_else(|| ConnectionProfile::builtin_kind_for_driver_id(&entry.summary.driver))
    }

    /// What connecting a remote profile needs: its profile, held in memory
    /// only, and a driver that opens the session on the machine. The metadata
    /// is what the machine reported for the profile's driver; a machine that
    /// reported none falls back to the driver this desktop has registered for
    /// the same id, and a profile with neither cannot be opened.
    ///
    /// The driver writes to `login_refused` the auth profile of a connect the
    /// machine refused for want of a login, which the connect's error text
    /// does not carry as a value.
    pub fn prepare_connect_remote_profile(
        &self,
        profile_id: Uuid,
        login_refused: Arc<OnceLock<String>>,
    ) -> Result<ConnectProfileParams, PrepareConnectError> {
        let entry = self
            .remote_profiles
            .get(profile_id)
            .ok_or(PrepareConnectError::ProfileNotFound)?;
        if self.connections().contains_key(&profile_id) {
            return Err(PrepareConnectError::AlreadyConnected);
        }
        let unknown = || PrepareConnectError::RemoteDriverUnknown {
            driver_id: entry.summary.driver.clone(),
            machine_name: entry.machine_name.clone(),
        };
        let metadata = self.remote_driver_metadata(entry).ok_or_else(unknown)?;
        let kind = self.remote_driver_kind(entry).ok_or_else(unknown)?;
        let host = self
            .machines_host()
            .map_err(|_| PrepareConnectError::ProfileNotFound)?;

        let prompter: Arc<dyn ConfirmationPrompter> = self.remote_confirmations.clone();
        let audit_notices: Arc<dyn AuditNoticeSink> = self.remote_audit_notices.clone();
        let driver = RemoteDriver::new(
            Arc::new(MachineTransport::new(host, entry.machine_id.clone())),
            entry.machine_name.clone(),
            kind,
            &metadata,
            Some(prompter),
            Some(audit_notices),
        )
        .noting_refused_logins(login_refused);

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
