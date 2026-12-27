//! The names of the devices: what this one is called, writing it once, and
//! what the others wrote.

use std::collections::BTreeMap;

use dbflux_sync::DeviceInfo;
use dbflux_sync_protocol::{DeviceId, DeviceName, DeviceSystem};

use super::Runner;

/// Kept between accounts.
#[derive(Default)]
pub(super) struct Naming {
    /// The name the person typed for this device in this run.
    typed: Option<DeviceName>,
    /// The device whose name was last written, and the head of the space chain
    /// then: another try is of use once a rotation moved it.
    tried: Option<(DeviceId, u64)>,
}

impl Naming {
    pub(super) fn typed(&mut self, name: DeviceName) {
        self.typed = Some(name);
    }

    /// The person asks: a name that was not written is tried again.
    pub(super) fn try_again(&mut self) {
        self.tried = None;
    }
}

impl Runner {
    /// The name of this device while the account has none for it.
    pub(super) fn own_name(&self) -> String {
        match &self.naming.typed {
            Some(name) => name.as_str().to_owned(),
            None => self.config.device_name.clone(),
        }
    }

    /// Before the first round that uses the account, so that its conflict
    /// copies carry the name the account has.
    pub(super) fn read_names_first(&mut self) {
        if self.view.own_named.is_some() {
            return;
        }
        let Some(account) = &mut self.account else {
            return;
        };
        let names = account
            .engine
            .device_names(&mut account.replica, &mut account.session);
        match names {
            Ok(names) => self.take_names(names),
            Err(error) => log::warn!("sync: the names could not be read: {error}"),
        }
    }

    /// The names as the last round left them.
    pub(super) fn read_names(&mut self) {
        let Some(account) = &mut self.account else {
            return;
        };
        let names = account
            .engine
            .names_of_round(&mut account.replica, &mut account.session);
        match names {
            Ok(names) => self.take_names(names),
            Err(error) => log::warn!("sync: the names could not be read: {error}"),
        }
    }

    fn take_names(&mut self, names: BTreeMap<DeviceId, DeviceInfo>) {
        let Some(account) = &self.account else {
            return;
        };
        let this = account.member.device_id;
        // A name that is not known now leaves what was known before.
        if names.contains_key(&this) {
            self.view.own_named = Some(true);
        } else if account.engine.has_no_name(&account.replica, this) {
            self.view.own_named = Some(false);
        }
        self.view.names.extend(
            names
                .into_iter()
                .map(|(device, info)| (device, info.name.as_str().to_owned())),
        );
        let own = self.view.names.get(&this).cloned();
        let own = own.unwrap_or_else(|| self.own_name());
        if let Some(account) = &mut self.account {
            account.engine.set_device_name(own);
        }
    }

    /// Writes the name of this device if the account has none, or if the
    /// person typed one and what the account has is not known. What cannot be
    /// written now is no failure of sync.
    pub(super) fn write_name(&mut self) {
        let due = match self.view.own_named {
            Some(named) => !named,
            None => self.naming.typed.is_some(),
        };
        if !due {
            return;
        }
        let name = match &self.naming.typed {
            Some(name) => name.clone(),
            None => match DeviceName::new(self.config.device_name.clone()) {
                Ok(name) => name,
                Err(error) => {
                    log::warn!("sync: this device has no usable name: {error}");
                    return;
                }
            },
        };
        let Some(account) = &mut self.account else {
            return;
        };
        let head = account
            .replica
            .space(&account.space_id)
            .map_or(0, |(chain, _)| chain.head().seq);
        let attempt = Some((account.member.device_id, head));
        if self.naming.tried == attempt {
            return;
        }
        self.naming.tried = attempt;

        let written = account.engine.name_device(
            &mut account.replica,
            &mut account.session,
            &name,
            this_system(),
        );
        if let Err(error) = written {
            log::warn!("sync: the name of this device could not be written: {error}");
        }
    }
}

/// What other devices are told this one runs on.
pub(super) fn this_system() -> DeviceSystem {
    if cfg!(target_os = "linux") {
        DeviceSystem::Linux
    } else if cfg!(target_os = "macos") {
        DeviceSystem::Macos
    } else if cfg!(target_os = "windows") {
        DeviceSystem::Windows
    } else {
        DeviceSystem::Other
    }
}
