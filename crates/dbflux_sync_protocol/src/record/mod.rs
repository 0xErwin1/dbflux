//! Record envelopes (README "Records").

use crate::{
    bytes::{Ciphertext, Nonce, Signature},
    encoding::{Writer, labels},
    error::Error,
    ids::{AccountId, CollectionName, DeviceId, KeyId, LocalId, RecordId, SpaceId},
    limits::{CIPHERTEXT_TAG_BYTES, MAX_CIPHERTEXT_BYTES, PADDING_BLOCK_BYTES},
    suite::Suite,
    validate::check_wire_integer,
};

object_struct! {
    /// What a record is. It travels only inside the sealed plaintext, so the
    /// server never learns the kind of a record.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct RecordHeader {
        pub collection: CollectionName,
        pub local_id: LocalId,
        /// Version of the body layout of this collection.
        pub format: u32,
    }
}

impl RecordHeader {
    /// The bytes the record id is derived from with the space's record-ids key.
    /// `format` is not part of it: a record keeps its id across formats.
    pub fn record_id_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::RECORD_ID)?;
        writer.uuid(space_id.as_uuid());
        writer.string(self.collection.as_str())?;
        writer.string(self.local_id.as_str())?;
        Ok(writer.finish())
    }
}

object_struct! {
    /// A signed, sealed record version as it travels and is stored.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct RecordEnvelope {
        pub suite: Suite,
        pub record_id: RecordId,
        /// `1` for a new record, then the previous version plus one.
        pub version: u64,
        pub key_id: KeyId,
        pub deleted: bool,
        pub account_id: AccountId,
        pub device_id: DeviceId,
        pub nonce: Nonce,
        pub ciphertext: Ciphertext,
        pub signature: Signature,
    }
}

/// An envelope before its signature exists. It has no hash input, so a hash of an
/// unsigned envelope cannot be requested by mistake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedRecordEnvelope {
    pub suite: Suite,
    pub record_id: RecordId,
    pub version: u64,
    pub key_id: KeyId,
    pub deleted: bool,
    pub account_id: AccountId,
    pub device_id: DeviceId,
    pub nonce: Nonce,
    pub ciphertext: Ciphertext,
}

/// Borrowed view of every field except the signature and the space id.
struct Fields<'a> {
    suite: Suite,
    record_id: &'a RecordId,
    version: u64,
    key_id: &'a KeyId,
    deleted: bool,
    account_id: &'a AccountId,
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

    fn write_associated_data(&self, writer: &mut Writer, space_id: &SpaceId) {
        writer.u8(self.suite.id());
        writer.uuid(space_id.as_uuid());
        writer.uuid(self.record_id.as_uuid());
        writer.u64(self.version);
        writer.uuid(self.key_id.as_uuid());
        writer.bool(self.deleted);
    }

    fn write_signed_fields(&self, writer: &mut Writer, space_id: &SpaceId) -> Result<(), Error> {
        self.write_associated_data(writer, space_id);
        writer.uuid(self.account_id.as_uuid());
        writer.uuid(self.device_id.as_uuid());
        writer.fixed(self.nonce.as_bytes());
        writer.bytes(self.ciphertext.as_bytes())
    }

    fn associated_data(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::RECORD_AAD)?;
        self.write_associated_data(&mut writer, space_id);
        Ok(writer.finish())
    }

    fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::RECORD_SIG)?;
        self.write_signed_fields(&mut writer, space_id)?;
        Ok(writer.finish())
    }
}

impl RecordEnvelope {
    fn fields(&self) -> Fields<'_> {
        Fields {
            suite: self.suite,
            record_id: &self.record_id,
            version: self.version,
            key_id: &self.key_id,
            deleted: self.deleted,
            account_id: &self.account_id,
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
    pub fn associated_data(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().associated_data(space_id)
    }

    /// The bytes `signature` covers.
    pub fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(space_id)
    }

    /// The bytes hashed into `RecordRef::envelope_hash`.
    pub fn hash_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::RECORD_HASH)?;
        self.fields().write_signed_fields(&mut writer, space_id)?;
        writer.fixed(self.signature.as_bytes());
        Ok(writer.finish())
    }
}

impl UnsignedRecordEnvelope {
    fn fields(&self) -> Fields<'_> {
        Fields {
            suite: self.suite,
            record_id: &self.record_id,
            version: self.version,
            key_id: &self.key_id,
            deleted: self.deleted,
            account_id: &self.account_id,
            device_id: &self.device_id,
            nonce: &self.nonce,
            ciphertext: &self.ciphertext,
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn associated_data(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().associated_data(space_id)
    }

    pub fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(space_id)
    }

    /// Attaches the signature computed over `signature_input`.
    pub fn with_signature(self, signature: Signature) -> RecordEnvelope {
        RecordEnvelope {
            suite: self.suite,
            record_id: self.record_id,
            version: self.version,
            key_id: self.key_id,
            deleted: self.deleted,
            account_id: self.account_id,
            device_id: self.device_id,
            nonce: self.nonce,
            ciphertext: self.ciphertext,
            signature,
        }
    }
}

#[cfg(test)]
mod tests;
