//! What the state shows of the account, its devices and its kinds, read from
//! the replica and the change tracking.

use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

use dbflux_storage::SyncCollection;
use dbflux_sync::kind_states;
use dbflux_sync_client::{CopyStore, StoreError};
use dbflux_sync_protocol::{DeviceId, IdentityOp};

use super::Runner;
use crate::sync::worker::state::{AccountInfo, DeviceInfo, KindInfo};

/// How often at most the server is asked when the devices were last seen.
const SEEN_EVERY: Duration = Duration::from_secs(300);

#[derive(Default)]
pub(super) struct View {
    /// When each device was added, read once.
    added: BTreeMap<DeviceId, i64>,
    last_seen: BTreeMap<DeviceId, i64>,
    /// When the server was last asked for `last_seen`. `None` asks at once.
    pub(super) seen_at: Option<Instant>,
    /// What the records say, and what an approval just added.
    pub(super) names: BTreeMap<DeviceId, String>,
    /// Whether the account has a name for this device, once it was read.
    pub(super) own_named: Option<bool>,
    pub(super) waiting: Vec<SyncCollection>,
}

impl Runner {
    /// The one place where the names of the devices come from.
    fn device_name(&self, device: DeviceId, this_device: bool) -> Option<String> {
        let named = self.view.names.get(&device).cloned();

        named.or_else(|| this_device.then(|| self.own_name()))
    }

    /// Reads it all again. `ask` also reads the names, and asks the server when
    /// each device was last seen if that is due; it is kept as it was if the
    /// server does not say.
    pub(super) fn tell_view(&mut self, ask: bool) {
        if ask {
            self.read_names();
            self.ask_last_seen();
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

    fn ask_last_seen(&mut self) {
        let now = self.clock.now();
        let due = self
            .view
            .seen_at
            .is_none_or(|at| now.saturating_duration_since(at) >= SEEN_EVERY);
        let Some(account) = &mut self.account else {
            return;
        };
        if !due {
            return;
        }
        self.view.seen_at = Some(now);
        if let Ok(seen) = account.session.devices() {
            self.view.last_seen = seen
                .into_iter()
                .filter_map(|device| Some((device.device_id, device.last_seen_at?)))
                .collect();
        }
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
                        items: tracking.count(kind)?,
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
