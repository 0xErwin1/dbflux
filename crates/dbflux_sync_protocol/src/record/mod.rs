//! Record envelopes (README "Records").

use serde::{Deserialize, Serialize};

use crate::{
    bytes::{Ciphertext, Nonce, Signature},
    encoding::{Writer, labels},
    error::Error,
    ids::{AccountId, CollectionName, DeviceId, KeyId, RecordId},
    limits::{CIPHERTEXT_TAG_BYTES, MAX_CIPHERTEXT_BYTES, PADDING_BLOCK_BYTES},
    suite::Suite,
    validate::check_wire_integer,
};

/// A signed, sealed record version as it travels and is stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordEnvelope {
    pub suite: Suite,
    pub collection: CollectionName,
    pub record_id: RecordId,
    /// `1` for a new record, then the previous version plus one.
    pub version: u64,
    pub format: u32,
    pub key_id: KeyId,
    pub deleted: bool,
    pub device_id: DeviceId,
    pub nonce: Nonce,
    pub ciphertext: Ciphertext,
    pub signature: Signature,
}

/// An envelope before its signature exists. It has no hash input, so a hash of an
/// unsigned envelope cannot be requested by mistake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedRecordEnvelope {
    pub suite: Suite,
    pub collection: CollectionName,
    pub record_id: RecordId,
    pub version: u64,
    pub format: u32,
    pub key_id: KeyId,
    pub deleted: bool,
    pub device_id: DeviceId,
    pub nonce: Nonce,
    pub ciphertext: Ciphertext,
}

/// Borrowed view of every field except the signature and the account id.
struct Fields<'a> {
    suite: Suite,
    collection: &'a CollectionName,
    record_id: &'a RecordId,
    version: u64,
    format: u32,
    key_id: &'a KeyId,
    deleted: bool,
    device_id: &'a DeviceId,
    nonce: &'a Nonce,
    ciphertext: &'a Ciphertext,
}

impl Fields<'_> {
    fn validate(&self) -> Result<(), Error> {
        if self.version == 0 {
            return Err(Error::VersionZero);
        }

        check_wire_integer("version", self.version)?;

        if self.ciphertext.len() > MAX_CIPHERTEXT_BYTES {
            return Err(Error::CiphertextTooLarge {
                len: self.ciphertext.len(),
                limit: MAX_CIPHERTEXT_BYTES,
            });
        }

        let body = self.ciphertext.len().saturating_sub(CIPHERTEXT_TAG_BYTES);

        if body == 0 || !body.is_multiple_of(PADDING_BLOCK_BYTES) {
            return Err(Error::CiphertextBadLength {
                len: self.ciphertext.len(),
            });
        }

        Ok(())
    }

    fn write_associated_data(
        &self,
        writer: &mut Writer,
        account_id: &AccountId,
    ) -> Result<(), Error> {
        writer.u8(self.suite.id());
        writer.uuid(account_id.as_uuid());
        writer.string(self.collection.as_str())?;
        writer.uuid(self.record_id.as_uuid());
        writer.u64(self.version);
        writer.u32(self.format);
        writer.uuid(self.key_id.as_uuid());
        writer.bool(self.deleted);
        Ok(())
    }

    fn write_signed_fields(
        &self,
        writer: &mut Writer,
        account_id: &AccountId,
    ) -> Result<(), Error> {
        self.write_associated_data(writer, account_id)?;
        writer.uuid(self.device_id.as_uuid());
        writer.fixed(self.nonce.as_bytes());
        writer.bytes(self.ciphertext.as_bytes())
    }

    fn associated_data(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::RECORD_AAD)?;
        self.write_associated_data(&mut writer, account_id)?;
        Ok(writer.finish())
    }

    fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::RECORD_SIG)?;
        self.write_signed_fields(&mut writer, account_id)?;
        Ok(writer.finish())
    }
}

impl RecordEnvelope {
    fn fields(&self) -> Fields<'_> {
        Fields {
            suite: self.suite,
            collection: &self.collection,
            record_id: &self.record_id,
            version: self.version,
            format: self.format,
            key_id: &self.key_id,
            deleted: self.deleted,
            device_id: &self.device_id,
            nonce: &self.nonce,
            ciphertext: &self.ciphertext,
        }
    }

    /// Version at least 1 and below 2^53, ciphertext within the limit.
    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    /// The associated data the body is sealed with.
    pub fn associated_data(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        self.fields().associated_data(account_id)
    }

    /// The bytes `signature` covers.
    pub fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(account_id)
    }

    /// The bytes hashed into `RecordRef::envelope_hash`.
    pub fn hash_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::RECORD_HASH)?;
        self.fields().write_signed_fields(&mut writer, account_id)?;
        writer.fixed(self.signature.as_bytes());
        Ok(writer.finish())
    }
}

impl UnsignedRecordEnvelope {
    fn fields(&self) -> Fields<'_> {
        Fields {
            suite: self.suite,
            collection: &self.collection,
            record_id: &self.record_id,
            version: self.version,
            format: self.format,
            key_id: &self.key_id,
            deleted: self.deleted,
            device_id: &self.device_id,
            nonce: &self.nonce,
            ciphertext: &self.ciphertext,
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn associated_data(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        self.fields().associated_data(account_id)
    }

    pub fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(account_id)
    }

    /// Attaches the signature computed over `signature_input`.
    pub fn with_signature(self, signature: Signature) -> RecordEnvelope {
        RecordEnvelope {
            suite: self.suite,
            collection: self.collection,
            record_id: self.record_id,
            version: self.version,
            format: self.format,
            key_id: self.key_id,
            deleted: self.deleted,
            device_id: self.device_id,
            nonce: self.nonce,
            ciphertext: self.ciphertext,
            signature,
        }
    }
}

#[cfg(test)]
mod tests;
