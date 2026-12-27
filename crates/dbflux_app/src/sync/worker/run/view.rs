//! What the state shows of the account, its devices and its kinds, read from
//! the replica and the change tracking.

use std::collections::BTreeMap;

use dbflux_storage::SyncCollection;
use dbflux_sync::kind_states;
use dbflux_sync_client::{CopyStore, StoreError};
use dbflux_sync_protocol::{DeviceId, IdentityOp};

use super::Runner;
use crate::sync::worker::state::{AccountInfo, DeviceInfo, KindInfo};

#[derive(Default)]
pub(super) struct View {
    /// When each device was added, read once.
    added: BTreeMap<DeviceId, i64>,
    last_seen: BTreeMap<DeviceId, i64>,
    /// Of devices other than this one, as far as the worker learned them.
    pub(super) names: BTreeMap<DeviceId, String>,
    pub(super) waiting: Vec<SyncCollection>,
}

impl Runner {
    /// The one place where the names of the devices come from.
    fn device_name(&self, device: DeviceId, this_device: bool) -> Option<String> {
        match this_device {
            true => Some(self.config.device_name.clone()),
            false => self.view.names.get(&device).cloned(),
        }
    }

    /// Reads it all again. `ask` also asks the server when each device was last
    /// seen, which is kept as it was if it does not say.
    pub(super) fn tell_view(&mut self, ask: bool) {
        if ask
            && let Some(account) = &mut self.account
            && let Ok(seen) = account.session.devices()
        {
            self.view.last_seen = seen
                .into_iter()
                .filter_map(|device| Some((device.device_id, device.last_seen_at?)))
                .collect();
        }
        if let Err(error) = self.read_added() {
            log::warn!("sync: when the devices were added could not be read: {error}");
        }

        let Some(account) = &self.account else {
            return;
        };
        let this = account.member.device_id;
        let devices: Vec<DeviceInfo> = account
            .replica
            .identity()
            .into_iter()
            .flat_map(|identity| identity.active_devices())
            .map(|device| {
                let id = device.device_id;
                DeviceInfo {
                    id,
                    name: self.device_name(id, id == this),
                    added_ms: self.view.added.get(&id).copied(),
                    last_seen_ms: self.view.last_seen.get(&id).copied(),
                    this_device: id == this,
                }
            })
            .collect();
        let info = AccountInfo {
            server: account.server.clone(),
            device: this,
        };
        let kinds = self.kinds();
        self.publish(|state| {
            state.account = Some(info);
            state.devices = devices;
            if let Some(kinds) = kinds {
                state.kinds = kinds;
            }
        });
    }

    fn read_added(&mut self) -> Result<(), StoreError> {
        let (Some(account), Some(store)) = (&self.account, &self.store) else {
            return Ok(());
        };
        let Some(identity) = account.replica.identity() else {
            return Ok(());
        };
        if identity
            .active_devices()
            .all(|device| self.view.added.contains_key(&device.device_id))
        {
            return Ok(());
        }
        // Every entry at once: the replica would read the copy for each one.
        for entry in CopyStore::load(store)?.identity {
            let device = match &entry.op {
                IdentityOp::Genesis { first_device, .. } => first_device.device_id,
                IdentityOp::AddDevice { device } => device.device_id,
                _ => continue,
            };
            self.view.added.insert(device, entry.created_at_ms);
        }

        Ok(())
    }

    fn kinds(&self) -> Option<Vec<KindInfo>> {
        let tracking = self.tracking.as_ref()?;
        let read = || -> Result<Vec<KindInfo>, dbflux_sync::RoundError> {
            kind_states(tracking)?
                .into_iter()
                .map(|(kind, state)| {
                    Ok(KindInfo {
                        kind,
                        items: tracking.rows(kind)?.len(),
                        state,
                        waiting: self.view.waiting.contains(&kind),
                    })
                })
                .collect()
        };

        read()
            .inspect_err(|error| log::warn!("sync: the kinds could not be read: {error}"))
            .ok()
    }
}
