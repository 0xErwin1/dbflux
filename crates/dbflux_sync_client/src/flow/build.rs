//! The signed messages the flows write.

use std::time::{SystemTime, UNIX_EPOCH};

use dbflux_sync_crypto::{DeviceKeys, SpaceKey, WrapRecipient, WrapTo};
use dbflux_sync_protocol::{
    AccountId, Author, DeviceEntry, DeviceId, Head, IdentityEntry, IdentityOp, KeyWrap, Signer,
    SpaceEntry, SpaceId, SpaceOp, UnsignedIdentityEntry, UnsignedKeyWrap, UnsignedSpaceEntry,
};
use dbflux_sync_verify::{IdentityChain, SpaceChain};

use super::FlowError;

/// Informational only: nothing is decided by it.
pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| i64::try_from(since.as_millis()).ok())
        .unwrap_or(0)
}

pub(crate) fn author(identity: &IdentityChain, device_id: DeviceId) -> Author {
    let head = identity.head();

    Author {
        account_id: identity.account_id(),
        device_id,
        identity_seq: head.seq,
        identity_head: head.hash,
    }
}

/// The entry after `head`, signed by the holder of `sign`.
pub(crate) fn identity_entry(
    account_id: &AccountId,
    head: Head,
    signer: Signer,
    op: IdentityOp,
    sign: impl FnOnce(&[u8]) -> dbflux_sync_protocol::Signature,
) -> Result<IdentityEntry, FlowError> {
    let unsigned = UnsignedIdentityEntry {
        seq: head.seq.saturating_add(1),
        prev: head.hash,
        signer,
        created_at_ms: now_ms(),
        op,
    };
    let signature = sign(&unsigned.signature_input(account_id)?);

    Ok(unsigned.with_signature(signature))
}

pub(crate) fn add_device(device: &DeviceEntry) -> IdentityOp {
    IdentityOp::AddDevice {
        device: device.clone(),
    }
}

pub(crate) fn space_entry(
    keys: &DeviceKeys,
    space_id: &SpaceId,
    author: Author,
    head: Head,
    op: SpaceOp,
) -> Result<SpaceEntry, FlowError> {
    let unsigned = UnsignedSpaceEntry {
        seq: head.seq.saturating_add(1),
        prev: head.hash,
        author,
        created_at_ms: now_ms(),
        op,
    };
    let signature = keys.sign(&unsigned.signature_input(space_id)?);

    Ok(unsigned.with_signature(signature))
}

/// Who wraps, at which point of which chain.
pub(crate) struct Wrapper<'a> {
    pub(crate) keys: &'a DeviceKeys,
    pub(crate) sender: Author,
}

impl Wrapper<'_> {
    pub(crate) fn wrap(
        &self,
        space: &SpaceChain,
        key: &SpaceKey,
        recipient: WrapRecipient<'_>,
    ) -> Result<KeyWrap, FlowError> {
        let space_id = space.space_id();
        let to = WrapTo {
            recipient,
            sender: &self.sender,
            space_head: space.head(),
        };
        let unsigned: UnsignedKeyWrap = key.wrap(&space_id, &to)?;
        let signature = self.keys.sign(&unsigned.signature_input(&space_id)?);

        Ok(unsigned.with_signature(signature))
    }

    pub(crate) fn wrap_all(
        &self,
        space: &SpaceChain,
        keys: &[SpaceKey],
        recipient: WrapRecipient<'_>,
    ) -> Result<Vec<KeyWrap>, FlowError> {
        keys.iter()
            .map(|key| self.wrap(space, key, recipient))
            .collect()
    }
}
