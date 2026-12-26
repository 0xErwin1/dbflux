//! Where the private keys of this device are kept: the keyring of the system.

use dbflux_sync_protocol::{AccountId, DeviceId};
use zeroize::Zeroizing;

/// The name of one entry. It says which release channel, account and device the
/// keys belong to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRef {
    channel: String,
    account_id: Option<AccountId>,
    device_id: DeviceId,
}

impl KeyRef {
    pub(crate) fn new(channel: &str, account_id: AccountId, device_id: DeviceId) -> Self {
        Self {
            channel: channel.to_owned(),
            account_id: Some(account_id),
            device_id,
        }
    }

    /// The entry of a device that asks to join and does not know its account
    /// yet.
    pub(crate) fn joining(channel: &str, device_id: DeviceId) -> Self {
        Self {
            channel: channel.to_owned(),
            account_id: None,
            device_id,
        }
    }

    /// A key like the ones of the flows, for the tests of a [`Keyring`].
    #[cfg(any(test, feature = "test-support"))]
    pub fn sample(channel: &str, device: u128) -> Self {
        Self::joining(channel, DeviceId::new(uuid::Uuid::from_u128(device)))
    }

    pub(crate) fn device_id(&self) -> DeviceId {
        self.device_id
    }

    /// The text to file the entry under.
    pub fn name(&self) -> String {
        let account = self
            .account_id
            .map_or_else(|| "joining".to_owned(), |account| account.to_string());

        format!("dbflux:sync:{}:{account}:{}", self.channel, self.device_id)
    }
}

/// Why the keyring did not do what it was asked. No variant carries a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum KeyringError {
    #[error("this system has no keyring")]
    Unavailable,
    #[error("the keyring is locked")]
    Locked,
    #[error("the keyring has no such entry")]
    NotFound,
    #[error("the keyring failed")]
    Failed,
}

/// The keyring of the system.
///
/// An implementation must never report success for what it did not do: a
/// missing keyring is [`KeyringError::Unavailable`], not a write that is
/// dropped or a read that finds nothing. It must not log or keep the secret.
pub trait Keyring: Send + Sync {
    fn store(&self, key: &KeyRef, secret: &str) -> Result<(), KeyringError>;

    fn load(&self, key: &KeyRef) -> Result<Zeroizing<String>, KeyringError>;

    /// Deleting an entry that is not there is [`KeyringError::NotFound`].
    fn delete(&self, key: &KeyRef) -> Result<(), KeyringError>;
}
