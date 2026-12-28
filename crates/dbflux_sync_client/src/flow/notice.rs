//! What the person has to act on and may not have seen: a flow says it in the
//! same save that forgets the flow, so no cut loses it. It holds no secret.
//!
//! Each names its account, as it can be shown after this device left it: see
//! [`leave`](super::leave).

use std::{collections::BTreeMap, fmt};

use dbflux_sync_protocol::{AccountId, CollectionName, DeviceId, DeviceName, Signer};
use dbflux_sync_verify::IdentityChain;
use serde::{Deserialize, Serialize};

use super::{FlowError, FlowStore, Host, LostKey, Saved, leave::RevokedBy};
use crate::{copy::CopyStore, replica::Replica};

/// The name of a device as it is saved. It is text of a person, so its
/// `Debug` does not print it.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StoredName(DeviceName);

impl StoredName {
    pub fn name(&self) -> &DeviceName {
        &self.0
    }
}

impl From<DeviceName> for StoredName {
    fn from(name: DeviceName) -> Self {
        Self(name)
    }
}

impl fmt::Debug for StoredName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("StoredName")
    }
}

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
        /// What the device that revoked was called, if this one knew.
        #[serde(default)]
        by_name: Option<StoredName>,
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
    /// The words in force were set by `device_id`, which is a device that was
    /// revoked or descends from one: who did not make that change has to
    /// change them. It goes once somebody else set the words.
    WordsSetByRevoked {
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

impl Notice {
    /// The devices it is about. Empty for the revocation of this device and for
    /// what is about keys.
    fn devices(&self) -> Vec<DeviceId> {
        match self {
            Self::JoinDropped { device_id, .. }
            | Self::RecoveryAbandoned { device_id, .. }
            | Self::ApprovalExpired { device_id, .. }
            | Self::AddedMeanwhile { device_id, .. }
            | Self::ApprovalLeft { device_id, .. }
            | Self::LeftListed { device_id, .. }
            | Self::RevocationLeft { device_id, .. }
            | Self::WordsSetByRevoked { device_id, .. } => vec![*device_id],
            Self::AnsweredByOther {
                device_id, also, ..
            } => std::iter::once(*device_id).chain(*also).collect(),
            Self::Revoked { .. } | Self::KeysNotOpened { .. } => Vec::new(),
        }
    }

    /// Whether it names nothing but `device`.
    pub(crate) fn is_only_about(&self, device: DeviceId) -> bool {
        let devices = self.devices();

        !devices.is_empty() && devices.iter().all(|named| *named == device)
    }

    /// Whether the verified chain leaves nothing to do about it, for a member.
    fn is_settled_by(&self, identity: &IdentityChain) -> bool {
        match self {
            // What is added later shows in the list of devices of the member.
            Self::JoinDropped {
                account_id: None,
                device_id,
            } => !is_active(identity, *device_id),
            Self::JoinDropped {
                account_id: Some(account_id),
                device_id,
            }
            | Self::RecoveryAbandoned {
                account_id,
                device_id,
            } if *account_id == identity.account_id() => !is_active(identity, *device_id),
            Self::WordsSetByRevoked {
                account_id,
                device_id,
            } => {
                let still = Some(Signer::Device {
                    device_id: *device_id,
                });
                *account_id == identity.account_id() && identity.recovery_set_by() != still
            }
            // In the account again, whose list of devices shows the old entry.
            Self::LeftListed { account_id, .. } => *account_id == identity.account_id(),
            Self::RevocationLeft { .. } => false,
            // One that the chain only does not have may still be added.
            _ => {
                let devices = self.devices();
                !devices.is_empty()
                    && devices
                        .iter()
                        .all(|device| identity.revocation(device).is_some())
            }
        }
    }
}

fn is_active(identity: &IdentityChain, device: DeviceId) -> bool {
    identity
        .active_devices()
        .any(|active| active.device_id == device)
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
    /// Forgets the notices that the verified chain of `replica`, that of a
    /// member, settles, and gives them: those about devices it revokes, that of
    /// words that somebody else has since replaced, that of an entry this
    /// device left in this account before it was in it again, and those of a
    /// join or a recovery of this account whose device it does not list as
    /// active. It writes nothing if there is none.
    pub fn drop_settled_notices<S: CopyStore>(
        &self,
        replica: &Replica<S>,
    ) -> Result<Vec<Notice>, FlowError> {
        let Some(identity) = replica.identity() else {
            return Ok(Vec::new());
        };
        let dropped: Vec<Notice> = self
            .saved()?
            .notices
            .into_iter()
            .filter(|notice| notice.is_settled_by(identity))
            .collect();
        if !dropped.is_empty() {
            self.update(|saved| {
                saved.notices.retain(|held| !dropped.contains(held));
                Ok(())
            })?;
        }

        Ok(dropped)
    }

    /// The person saw `notice`: it is not given again.
    pub fn notice_shown(&self, notice: &Notice) -> Result<(), FlowError> {
        self.update(|saved| {
            saved.notices.retain(|held| held != notice);
            Ok(())
        })
    }
}
