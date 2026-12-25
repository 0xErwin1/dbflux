//! The flows of this process that are at work, so that
//! [`resume`](super::resume) does not drop one of them.

use std::{
    collections::BTreeSet,
    sync::{Mutex, MutexGuard, PoisonError},
};

use dbflux_sync_protocol::DeviceId;

static RUNNING: Mutex<BTreeSet<DeviceId>> = Mutex::new(BTreeSet::new());

/// Held by the value of a flow for as long as it lives.
pub(crate) struct Running(DeviceId);

impl Running {
    /// `None` if another value holds the flow of this device.
    pub(crate) fn claim(device_id: DeviceId) -> Option<Self> {
        running().insert(device_id).then(|| Self(device_id))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        running().remove(&self.0);
    }
}

fn running() -> MutexGuard<'static, BTreeSet<DeviceId>> {
    RUNNING.lock().unwrap_or_else(PoisonError::into_inner)
}
