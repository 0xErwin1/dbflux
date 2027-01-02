//! A signed-in client: the routes that need a session.

mod events;
mod routes;
mod sign_in;

#[cfg(test)]
mod tests;

use std::fmt;

use dbflux_sync_crypto::{DeviceKeys, RecoveryKeys};
use dbflux_sync_protocol::{AccountId, DeviceId};

use crate::client::{Client, Token};

pub use events::{Listener, Listening};

/// Who signs the logins of a session.
pub enum SignerKeys {
    Device {
        device_id: DeviceId,
        keys: DeviceKeys,
    },
    Recovery(RecoveryKeys),
}

/// One account at one server. The token is kept here, in memory only.
pub struct Session {
    client: Client,
    account_id: AccountId,
    signer: SignerKeys,
    token: Option<Token>,
}

impl fmt::Debug for Session {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Session")
            .field("account_id", &self.account_id)
            .field("signed_in", &self.token.is_some())
            .finish_non_exhaustive()
    }
}

impl Session {
    /// Nothing is sent until the first request.
    pub fn new(client: Client, account_id: AccountId, signer: SignerKeys) -> Self {
        Self {
            client,
            account_id,
            signer,
            token: None,
        }
    }

    /// Whether `device_id` signs in to `account_id` with it.
    pub(crate) fn is_of(&self, account_id: AccountId, device_id: DeviceId) -> bool {
        self.account_id == account_id
            && matches!(&self.signer, SignerKeys::Device { device_id: signer, .. }
                if *signer == device_id)
    }
}
