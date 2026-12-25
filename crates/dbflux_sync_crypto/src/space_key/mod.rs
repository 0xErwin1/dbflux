//! The symmetric keys of a space, and record ids.
//!
//! A key does not know its space: what is derived from it, its commitment and
//! its wraps do, through the `space_id` given to each call.
//!
//! Each purpose is its own type, so one cannot be used for another:
//!
//! ```compile_fail
//! # use dbflux_sync_crypto::RecordsKey;
//! # use dbflux_sync_protocol::{RecordHeader, SpaceId};
//! fn id_under_a_records_key(key: &RecordsKey, space: &SpaceId, header: &RecordHeader) {
//!     key.record_id(space, header);
//! }
//! ```

use dbflux_sync_protocol::{
    KeyCommitment, KeyId, KeyPurpose, RecordHeader, RecordId, SpaceId, UnsignedKeyWrap, derivation,
};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use uuid::Builder;
use zeroize::Zeroizing;

use crate::{
    error::Error,
    kdf::derive_key,
    random::{Entropy, OsEntropy},
    wiped::Wiped,
    wrap::{WrapTo, wrap_key},
};

macro_rules! space_key {
    ($(#[$meta:meta])* $name:ident, $purpose:expr) => {
        $(#[$meta])*
        pub struct $name {
            key_id: KeyId,
            bytes: Wiped<32>,
        }

        impl $name {
            /// A new random key with a new random id.
            pub fn generate() -> Result<Self, Error> {
                Self::generate_with(&mut OsEntropy)
            }

            pub(crate) fn generate_with(entropy: &mut impl Entropy) -> Result<Self, Error> {
                let bytes = Wiped::random(entropy)?;
                let key_id = random_key_id(entropy)?;

                Ok(Self { key_id, bytes })
            }

            pub(crate) fn from_parts(key_id: KeyId, bytes: Wiped<32>) -> Self {
                Self { key_id, bytes }
            }

            pub fn key_id(&self) -> KeyId {
                self.key_id
            }

            /// What the `introduce_key` entry of `space_id` says about this key.
            pub fn commitment(&self, space_id: &SpaceId) -> Result<KeyCommitment, Error> {
                commitment_of(self.bytes(), space_id, &self.key_id, $purpose)
            }

            /// The key sealed to a recipient, as an unsigned wrap of `space_id`.
            pub fn wrap(&self, space_id: &SpaceId, to: &WrapTo<'_>) -> Result<UnsignedKeyWrap, Error> {
                wrap_key(&mut OsEntropy, space_id, self.key_id, $purpose, self.bytes(), to)
            }

            /// The key itself, which is only ever wrapped.
            pub(crate) fn bytes(&self) -> &[u8; 32] {
                self.bytes.expose()
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(concat!(stringify!($name), "(redacted)"))
            }
        }
    };
}

space_key!(
    /// A key of purpose records.
    RecordsKey,
    KeyPurpose::Records
);
space_key!(
    /// A key of purpose audit. Nothing is derived from it yet.
    AuditKey,
    KeyPurpose::Audit
);
space_key!(
    /// A key of purpose record ids.
    RecordIdsKey,
    KeyPurpose::RecordIds
);

impl RecordsKey {
    /// The key that seals the records of `space_id`.
    pub(crate) fn record_key(&self, space_id: &SpaceId) -> Result<Wiped<32>, Error> {
        let info = derivation::record_key_info(space_id, &self.key_id)?;
        derive_key(self.bytes(), &info)
    }
}

impl RecordIdsKey {
    /// The HMAC key of the record ids of `space_id`.
    pub(crate) fn hmac_key(&self, space_id: &SpaceId) -> Result<Wiped<32>, Error> {
        let info = derivation::record_ids_key_info(space_id, &self.key_id)?;
        derive_key(self.bytes(), &info)
    }

    /// The id of the record that `header` names, in `space_id`.
    pub fn record_id(&self, space_id: &SpaceId, header: &RecordHeader) -> Result<RecordId, Error> {
        record_id_under(&self.hmac_key(space_id)?, space_id, header)
    }
}

/// The commitment to a space key of `bytes` (README "Key commitment").
pub(crate) fn commitment_of(
    bytes: &[u8; 32],
    space_id: &SpaceId,
    key_id: &KeyId,
    purpose: KeyPurpose,
) -> Result<KeyCommitment, Error> {
    let info = derivation::key_commitment_info(space_id, key_id, purpose)?;
    let commitment = derive_key(bytes, &info)?;

    Ok(KeyCommitment::new(*commitment.expose()))
}

/// HMAC-SHA256 of the record-id input, cut to a UUID of version 8.
pub(crate) fn record_id_under(
    hmac_key: &Wiped<32>,
    space_id: &SpaceId,
    header: &RecordHeader,
) -> Result<RecordId, Error> {
    let input = Zeroizing::new(header.record_id_input(space_id)?);
    let mut mac =
        Hmac::<Sha256>::new_from_slice(hmac_key.expose()).map_err(|_| Error::Derivation)?;
    mac.update(&input);

    let mut bytes = [0; 16];
    for (slot, byte) in bytes.iter_mut().zip(mac.finalize().into_bytes()) {
        *slot = byte;
    }

    Ok(RecordId::new(Builder::from_custom_bytes(bytes).into_uuid()))
}

fn random_key_id(entropy: &mut impl Entropy) -> Result<KeyId, Error> {
    let mut bytes = [0; 16];
    entropy.fill(&mut bytes)?;

    Ok(KeyId::new(Builder::from_random_bytes(bytes).into_uuid()))
}

/// A space key of any purpose, as a key wrap carries it.
#[derive(Debug)]
pub enum SpaceKey {
    Records(RecordsKey),
    Audit(AuditKey),
    RecordIds(RecordIdsKey),
}

impl SpaceKey {
    pub fn key_id(&self) -> KeyId {
        match self {
            SpaceKey::Records(key) => key.key_id(),
            SpaceKey::Audit(key) => key.key_id(),
            SpaceKey::RecordIds(key) => key.key_id(),
        }
    }

    /// What the `introduce_key` entry of `space_id` says about this key.
    pub fn commitment(&self, space_id: &SpaceId) -> Result<KeyCommitment, Error> {
        match self {
            SpaceKey::Records(key) => key.commitment(space_id),
            SpaceKey::Audit(key) => key.commitment(space_id),
            SpaceKey::RecordIds(key) => key.commitment(space_id),
        }
    }

    /// The key sealed to a recipient, as an unsigned wrap of `space_id`.
    pub fn wrap(&self, space_id: &SpaceId, to: &WrapTo<'_>) -> Result<UnsignedKeyWrap, Error> {
        match self {
            SpaceKey::Records(key) => key.wrap(space_id, to),
            SpaceKey::Audit(key) => key.wrap(space_id, to),
            SpaceKey::RecordIds(key) => key.wrap(space_id, to),
        }
    }

    pub(crate) fn from_parts(purpose: KeyPurpose, key_id: KeyId, bytes: Wiped<32>) -> Self {
        match purpose {
            KeyPurpose::Records => SpaceKey::Records(RecordsKey::from_parts(key_id, bytes)),
            KeyPurpose::Audit => SpaceKey::Audit(AuditKey::from_parts(key_id, bytes)),
            KeyPurpose::RecordIds => SpaceKey::RecordIds(RecordIdsKey::from_parts(key_id, bytes)),
        }
    }

    pub fn purpose(&self) -> KeyPurpose {
        match self {
            SpaceKey::Records(_) => KeyPurpose::Records,
            SpaceKey::Audit(_) => KeyPurpose::Audit,
            SpaceKey::RecordIds(_) => KeyPurpose::RecordIds,
        }
    }
}

#[cfg(test)]
mod tests;
