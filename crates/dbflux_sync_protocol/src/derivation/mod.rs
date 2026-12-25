//! The HKDF `info` of each derived key (README "Recovery" and "Space keys").
//! The request id and the enrollment keys are in [`crate::enrollment`].

use crate::{
    encoding::{Writer, labels},
    error::Error,
    ids::{KeyId, SpaceId},
    space::KeyPurpose,
};

/// `info` of the Ed25519 seed derived from a recovery phrase.
pub fn recovery_sign_info() -> Result<Vec<u8>, Error> {
    Ok(Writer::new(labels::RECOVERY_SIGN)?.finish())
}

/// `info` of the X25519 private key derived from a recovery phrase.
pub fn recovery_kem_info() -> Result<Vec<u8>, Error> {
    Ok(Writer::new(labels::RECOVERY_KEM)?.finish())
}

/// `info` of the key that seals records, derived from a records key.
pub fn record_key_info(space_id: &SpaceId, key_id: &KeyId) -> Result<Vec<u8>, Error> {
    space_key_info(labels::RECORD_KEY, space_id, key_id)
}

/// `info` of the HMAC key of record ids, derived from a record-ids key.
pub fn record_ids_key_info(space_id: &SpaceId, key_id: &KeyId) -> Result<Vec<u8>, Error> {
    space_key_info(labels::RECORD_IDS_KEY, space_id, key_id)
}

/// `info` of the commitment to a space key of any purpose.
pub fn key_commitment_info(
    space_id: &SpaceId,
    key_id: &KeyId,
    purpose: KeyPurpose,
) -> Result<Vec<u8>, Error> {
    let mut writer = Writer::new(labels::KEY_COMMITMENT)?;
    writer.uuid(space_id.as_uuid());
    writer.uuid(key_id.as_uuid());
    writer.u8(purpose.id());
    Ok(writer.finish())
}

fn space_key_info(label: &str, space_id: &SpaceId, key_id: &KeyId) -> Result<Vec<u8>, Error> {
    let mut writer = Writer::new(label)?;
    writer.uuid(space_id.as_uuid());
    writer.uuid(key_id.as_uuid());
    Ok(writer.finish())
}

#[cfg(test)]
mod tests;
