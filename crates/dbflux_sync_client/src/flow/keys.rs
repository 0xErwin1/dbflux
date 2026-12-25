//! Opening the space keys a reader has wraps for. Every wrap is accepted by the
//! verifier before it is opened, and every key is compared with its commitment.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_sync_crypto::{DeviceKeys, RecoveryKeys, SpaceKey};
use dbflux_sync_protocol::{DeviceId, KeyId, KeyWrap, SpaceId};
use dbflux_sync_verify::{IdentityChain, Reader, SpaceChain, verify_key_wrap};

/// Why a key of a space was not opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum KeyFault {
    /// The server holds no wrap of it for this reader.
    NoWrap,
    /// The wraps of it break a rule, for example their sender was revoked.
    Refused,
    /// A device wrapped another key than the one the chain committed to.
    Commitment,
    /// It was introduced while the keys were being passed on, and was not.
    NotPassed,
}

/// A key that is not retired and could not be opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LostKey {
    pub space_id: SpaceId,
    pub key_id: KeyId,
    pub fault: KeyFault,
}

pub(crate) enum Opener<'a> {
    Device(DeviceId, &'a DeviceKeys),
    /// The caller has checked that these are the newest keys of the chain.
    Recovery(&'a RecoveryKeys),
}

impl Opener<'_> {
    pub(crate) fn open(
        &self,
        wrap: &KeyWrap,
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<SpaceKey, KeyFault> {
        let reader = match self {
            Opener::Device(device_id, _) => Reader::Device(*device_id),
            Opener::Recovery(_) => Reader::Recovery,
        };
        verify_key_wrap(wrap, space, identity, reader).map_err(|_| KeyFault::Refused)?;
        let commitment = space
            .key_commitment(&wrap.key_id)
            .ok_or(KeyFault::Refused)?;
        let space_id = space.space_id();
        let opened = match self {
            Opener::Device(_, keys) => keys.unwrap_key(&space_id, wrap, &commitment),
            Opener::Recovery(keys) => keys.unwrap_key(&space_id, wrap, &commitment),
        };

        opened.map_err(|error| match error {
            dbflux_sync_crypto::Error::CommitmentMismatch => KeyFault::Commitment,
            _ => KeyFault::Refused,
        })
    }
}

/// The wraps a server gave for each space.
pub(crate) type Wraps = BTreeMap<SpaceId, Vec<KeyWrap>>;

/// Every key of `space` that is not retired and not in `skip`, opened from the
/// first wrap that holds, or reported.
pub(crate) fn open_keys(
    wraps: &[KeyWrap],
    space: &SpaceChain,
    identity: &IdentityChain,
    opener: &Opener<'_>,
    skip: &BTreeSet<KeyId>,
) -> (Vec<SpaceKey>, Vec<LostKey>) {
    let mut opened = Vec::new();
    let mut lost = Vec::new();

    for (key_id, _) in space.unretired_keys() {
        if skip.contains(&key_id) {
            continue;
        }

        let mut fault = KeyFault::NoWrap;
        let key = wraps
            .iter()
            .filter(|wrap| wrap.key_id == key_id)
            .find_map(|wrap| {
                opener
                    .open(wrap, space, identity)
                    .map_err(|found| fault = found)
                    .ok()
            });

        match key {
            Some(key) => opened.push(key),
            None => lost.push(LostKey {
                space_id: space.space_id(),
                key_id,
                fault,
            }),
        }
    }

    (opened, lost)
}
