//! What is at work in this process, so that
//! [`resume`](super::resume) does not drop a flow whose value lives, and so that
//! a flow is not dropped while it is being finished.

use std::{
    collections::BTreeSet,
    sync::{Mutex, MutexGuard, PoisonError},
};

use dbflux_sync_protocol::DeviceId;

static RUNNING: Mutex<BTreeSet<(Held, DeviceId)>> = Mutex::new(BTreeSet::new());

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Held {
    /// For as long as the value of a flow lives.
    Value,
    /// For one call that finishes a join or drops it.
    Step,
    /// For as long as a value that can sign a change of the words lives.
    Change,
    /// For as long as a value that can sign a revocation lives.
    Revocation,
}

pub(crate) struct Running(Held, DeviceId);

impl Running {
    /// `None` if another value holds the flow of this device.
    pub(crate) fn claim(device_id: DeviceId) -> Option<Self> {
        Self::take(Held::Value, device_id)
    }

    /// `None` while another call finishes or drops the flow of this device. It
    /// never waits.
    pub(crate) fn claim_step(device_id: DeviceId) -> Option<Self> {
        Self::take(Held::Step, device_id)
    }

    /// `None` while another value of a change of this device lives.
    pub(crate) fn claim_change(device_id: DeviceId) -> Option<Self> {
        Self::take(Held::Change, device_id)
    }

    /// `None` while another value of a revocation of this device lives.
    pub(crate) fn claim_revocation(device_id: DeviceId) -> Option<Self> {
        Self::take(Held::Revocation, device_id)
    }

    fn take(held: Held, device_id: DeviceId) -> Option<Self> {
        running()
            .insert((held, device_id))
            .then(|| Self(held, device_id))
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        running().remove(&(self.0, self.1));
    }
}

fn running() -> MutexGuard<'static, BTreeSet<(Held, DeviceId)>> {
    RUNNING.lock().unwrap_or_else(PoisonError::into_inner)
}
