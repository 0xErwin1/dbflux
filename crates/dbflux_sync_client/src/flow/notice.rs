//! What the person has to act on and may not have seen: a flow says it in the
//! same save that forgets the flow, so no cut loses it. It holds no secret.

use dbflux_sync_protocol::DeviceId;
use serde::{Deserialize, Serialize};

use super::{FlowError, Host, LostKey, Saved};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Notice {
    /// A join was dropped. The other device may have added this one: it is
    /// revoked there.
    JoinDropped { device_id: DeviceId },
    /// A recovery was abandoned after it may have added this device: it is
    /// revoked from an active one.
    RecoveryAbandoned { device_id: DeviceId },
    /// The code of an approval expired: the device it may have added is revoked
    /// here.
    ApprovalExpired { device_id: DeviceId },
    /// Another device answered the code of an approval: the devices it may have
    /// added are revoked here.
    AnsweredByOther {
        device_id: DeviceId,
        also: Option<DeviceId>,
    },
    /// Keys a recovery or a revocation left this device unable to open: what is
    /// under them stays closed to it until a device that holds them wraps them,
    /// if one is left.
    KeysNotOpened { keys: Vec<LostKey> },
}

impl Saved {
    /// What the person was not yet shown, oldest first. The application reads it
    /// at every start, and calls [`Host::notice_shown`] once it has shown one.
    pub fn notices(&self) -> &[Notice] {
        &self.notices
    }

    pub(crate) fn tell(&mut self, notice: Notice) {
        if !self.notices.contains(&notice) {
            self.notices.push(notice);
        }
    }
}

impl Host {
    /// The person saw `notice`: it is not given again.
    pub fn notice_shown(&self, notice: &Notice) -> Result<(), FlowError> {
        self.update(|saved| {
            saved.notices.retain(|held| held != notice);
            Ok(())
        })
    }
}
