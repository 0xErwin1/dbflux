//! The signed messages the flows write.

use std::time::{SystemTime, UNIX_EPOCH};

use dbflux_sync_crypto::{DeviceKeys, SpaceKey, WrapRecipient, WrapTo};
use dbflux_sync_protocol::{
    AccountId, Author, CommitPush, DeviceEntry, DeviceId, Hash, Head, IdentityEntry, IdentityOp,
    KeyWrap, RecordEnvelope, RecordRef, Signer, SpaceEntry, SpaceId, SpaceOp, UnsignedCommit,
    UnsignedIdentityEntry, UnsignedKeyWrap, UnsignedRecordEnvelope, UnsignedSpaceEntry,
};
use dbflux_sync_verify::{IdentityChain, SpaceChain};
use sha2::{Digest, Sha256};

use super::FlowError;
use crate::{client::PUSH_ENVELOPES, error::ApiError};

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

pub(crate) fn signed_record(
    keys: &DeviceKeys,
    space_id: &SpaceId,
    unsigned: UnsignedRecordEnvelope,
) -> Result<RecordEnvelope, FlowError> {
    let signature = keys.sign(&unsigned.signature_input(space_id)?);

    Ok(unsigned.with_signature(signature))
}

/// The commit of `records` after `feed_head`, written at `space_head`.
pub(crate) fn commit_push(
    keys: &DeviceKeys,
    space_id: &SpaceId,
    author: Author,
    space_head: Head,
    feed_head: Head,
    records: Vec<RecordEnvelope>,
) -> Result<CommitPush, FlowError> {
    let refs = records
        .iter()
        .map(|envelope| {
            let input = envelope.hash_input(space_id)?;
            Ok(RecordRef {
                record_id: envelope.record_id,
                version: envelope.version,
                envelope_hash: Hash::new(Sha256::digest(input).into()),
            })
        })
        .collect::<Result<Vec<_>, FlowError>>()?;
    let unsigned = UnsignedCommit {
        seq: feed_head.seq.saturating_add(1),
        prev: feed_head.hash,
        author,
        space_seq: space_head.seq,
        space_head: space_head.hash,
        created_at_ms: now_ms(),
        records: refs,
    };
    let signature = keys.sign(&unsigned.signature_input(space_id)?);

    Ok(CommitPush {
        commit: unsigned.with_signature(signature),
        records,
    })
}

/// What an envelope adds to the body of a push.
pub(crate) fn push_bytes(envelope: &RecordEnvelope) -> Result<usize, FlowError> {
    let json = serde_json::to_vec(envelope).map_err(|_| ApiError::Request)?;

    Ok(json.len() + 1)
}

/// A push of at most this many bytes that did not arrive is not made smaller:
/// its size is not what stopped it, and each commit takes a place of the space
/// for ever.
const SMALL_PUSH: usize = 128 * 1024;

/// How large the next commit may be, after a push that did not arrive.
#[derive(Debug, Default)]
pub(crate) struct PushSize {
    most: Option<usize>,
}

impl PushSize {
    /// Whether a commit with `size` bytes of envelopes takes `more`.
    pub(crate) fn takes(&self, size: usize, more: usize) -> bool {
        size + more <= self.most.unwrap_or(PUSH_ENVELOPES)
    }

    /// After a push of `count` records that failed. `true` if the next one is
    /// made smaller: a slow link sends less at a time.
    pub(crate) fn shrink(&mut self, error: &ApiError, count: usize, size: usize) -> bool {
        let shrinks = matches!(error, ApiError::Network(_)) && count > 1 && size > SMALL_PUSH;
        if shrinks {
            self.most = Some(size / 2);
        }

        shrinks
    }
}
