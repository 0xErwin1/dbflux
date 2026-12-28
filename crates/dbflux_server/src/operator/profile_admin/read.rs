//! `read_profile`: the settings of one connection, and which of its
//! credentials and files are stored. No value of one is ever sent.

use std::collections::BTreeMap;

use dbflux_core::{ConnectionProfile, ProxyAuth, SshAuthMethod, ValueRef};
use dbflux_ipc::daemon_socket::{ProfileSettings, StoredCredential, error_code};

use crate::operator::{ChannelError, OperatorServer, PROXY_SECRET_ENTRY, SSH_SECRET_ENTRY};
use crate::store::STORE_PROVIDER_ID;

/// Whether `value_ref` is the machine's own entry for `field` of `profile`:
/// what a copy, or an update, writes for a value it keeps in the store.
pub(super) fn is_own_entry(profile: &ConnectionProfile, field: &str, value_ref: &ValueRef) -> bool {
    matches!(
        value_ref,
        ValueRef::Secret { provider, locator, .. }
            if provider == STORE_PROVIDER_ID && *locator == format!("{}/{field}", profile.id)
    )
}

impl OperatorServer {
    pub(in crate::operator) async fn read_profile(
        &self,
        profile_id: &str,
    ) -> Result<ProfileSettings, ChannelError> {
        let live = self.admin_profile(profile_id).await?;
        let profile = self.stored_profile(live.id).await?.profile;
        let proxy = self.saved_proxy(&profile).await?;
        let withheld = self.withhold(&profile)?;

        let mut visible = withheld.profile;
        visible.hooks = None;
        visible.hook_bindings = None;
        visible
            .value_refs
            .retain(|field, value_ref| !is_own_entry(&profile, field, value_ref));

        let mut stored: BTreeMap<String, Option<bool>> = profile
            .value_refs
            .iter()
            .filter(|(field, value_ref)| is_own_entry(&profile, field, value_ref))
            .map(|(field, _)| (field.clone(), self.entry_is_stored(&profile, field)))
            .collect();
        if let Some(tunnel) = profile.config.ssh_tunnel() {
            let held = self.entry_is_stored(&profile, SSH_SECRET_ENTRY);
            // A key without a passphrase has nothing of this kind.
            if matches!(tunnel.auth_method, SshAuthMethod::Password) || held != Some(false) {
                stored.insert(SSH_SECRET_ENTRY.to_string(), held);
            }
        }
        if proxy
            .as_ref()
            .is_some_and(|proxy| !matches!(proxy.auth, ProxyAuth::None))
        {
            stored.insert(
                PROXY_SECRET_ENTRY.to_string(),
                self.entry_is_stored(&profile, PROXY_SECRET_ENTRY),
            );
        }
        stored.extend(withheld.names.into_iter().map(|name| (name, Some(true))));

        let auth_profile_name = match profile.selected_auth_profile_id() {
            Some(id) => self
                .state
                .auth_profile_manager
                .read()
                .await
                .items
                .iter()
                .find(|auth| auth.id == id)
                .map(|auth| auth.name.clone()),
            None => None,
        };

        let unreadable = |error: serde_json::Error| {
            ChannelError::new(
                error_code::INTERNAL,
                format!("the connection could not be written as JSON: {error}"),
            )
        };
        Ok(ProfileSettings {
            profile: serde_json::to_value(&visible).map_err(unreadable)?,
            proxy_profile: proxy
                .map(serde_json::to_value)
                .transpose()
                .map_err(unreadable)?,
            stored: stored
                .into_iter()
                .map(|(name, stored)| StoredCredential { name, stored })
                .collect(),
            auth_profile_name,
        })
    }

    /// `None` when the store cannot be read.
    fn entry_is_stored(&self, profile: &ConnectionProfile, name: &str) -> Option<bool> {
        self.store.has_entry(&profile.id.to_string(), name).ok()
    }
}
