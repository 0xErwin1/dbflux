//! What the person has to act on and may not have seen: a flow says it in the
//! same save that forgets the flow, so no cut loses it. It holds no secret.
//!
//! Each names its account, as it can be shown after this device left it: see
//! [`leave`](super::leave).

use std::collections::BTreeMap;

use dbflux_sync_protocol::{AccountId, CollectionName, DeviceId};
use serde::{Deserialize, Serialize};

use super::{FlowError, FlowStore, Host, LostKey, Saved, leave::RevokedBy};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Notice {
    /// A join was dropped. The other device may have added this one: it is
    /// revoked there.
    JoinDropped {
        /// `None` if the join was dropped before the person confirmed which
        /// account it is.
        account_id: Option<AccountId>,
        device_id: DeviceId,
    },
    /// A recovery was abandoned after it may have added this device: it is
    /// revoked from an active one.
    RecoveryAbandoned {
        account_id: AccountId,
        device_id: DeviceId,
    },
    /// The code of an approval expired: the device it may have added is revoked
    /// here.
    ApprovalExpired {
        account_id: AccountId,
        device_id: DeviceId,
    },
    /// Another device answered the code of an approval: the devices it may have
    /// added are revoked here.
    AnsweredByOther {
        account_id: AccountId,
        device_id: DeviceId,
        also: Option<DeviceId>,
    },
    /// This device was revoked and left the account. `device_id` is its own.
    Revoked {
        account_id: AccountId,
        device_id: DeviceId,
        /// `None` if the chain did not give the entry of the revocation.
        by: Option<RevokedBy>,
        /// How many items the revocation ordered to delete here, by kind.
        deleted: BTreeMap<CollectionName, u64>,
    },
    /// Sync was turned off without the server: `device_id`, which was this one,
    /// stays in the list of the account until another device revokes it.
    LeftListed {
        account_id: AccountId,
        device_id: DeviceId,
    },
    /// The target of a revocation added `device_id` after the person was
    /// asked, so no question showed it: it is revoked here if nobody knows it.
    AddedMeanwhile {
        account_id: AccountId,
        device_id: DeviceId,
    },
    /// This device left without the server before it revoked `device_id`,
    /// which may still be in the account.
    RevocationLeft {
        account_id: AccountId,
        device_id: DeviceId,
    },
    /// This device left without the server while an approval that may have
    /// added `device_id` was not finished.
    ApprovalLeft {
        account_id: AccountId,
        device_id: DeviceId,
    },
    /// Keys a recovery or a revocation left this device unable to open: what is
    /// under them stays closed to it until a device that holds them wraps them,
    /// if one is left.
    KeysNotOpened {
        account_id: AccountId,
        keys: Vec<LostKey>,
    },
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

/// As [`Host::notice_shown`], for a device that is in no account: there is no
/// server to make a host for.
pub fn notice_shown(store: &dyn FlowStore, notice: &Notice) -> Result<(), FlowError> {
    let base = store.load()?;
    let mut saved = base.clone();
    saved.notices.retain(|held| held != notice);

    Ok(store.save(&base, &saved)?)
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
