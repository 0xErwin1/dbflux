//! Sealing and opening records (README "Records").

use std::fmt;

use dbflux_sync_protocol::{
    AccountId, Ciphertext, DeviceId, KeyId, RecordEnvelope, RecordHeader, SpaceId, Suite,
    UnsignedRecordEnvelope,
    limits::{CIPHERTEXT_TAG_BYTES, MAX_CIPHERTEXT_BYTES, PADDING_BLOCK_BYTES},
};
use zeroize::Zeroizing;

use crate::{
    aead::{self, fresh_nonce},
    error::Error,
    layout::{LENGTH_BYTES, join_fields, split_fields, write_json},
    random::{Entropy, OsEntropy},
    space_key::{RecordIdsKey, RecordsKey, record_id_under},
    wiped::Wiped,
};

/// Room for the JSON of any header: its names are at most 64 and 128 bytes,
/// and JSON writes one byte as six at worst.
const HEADER_JSON_BYTES: usize = 1024;

/// What one record version holds, before it is sealed.
pub struct RecordDraft<'a> {
    pub header: &'a RecordHeader,
    /// Empty for a tombstone.
    pub body: &'a [u8],
    pub version: u64,
    pub deleted: bool,
    pub account_id: AccountId,
    pub device_id: DeviceId,
}

/// What an envelope held.
pub struct OpenedRecord {
    pub header: RecordHeader,
    pub body: Zeroizing<Vec<u8>>,
}

impl fmt::Debug for OpenedRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("OpenedRecord(redacted)")
    }
}

/// Seals and opens the records of one space under one records key. The space,
/// the key id and the record id of an envelope all come from here, so a record
/// cannot be sealed under one of them and labelled with another.
pub struct RecordCipher {
    pub(crate) space_id: SpaceId,
    pub(crate) key_id: KeyId,
    pub(crate) sealing: Wiped<32>,
    pub(crate) ids: Wiped<32>,
}

impl RecordCipher {
    pub fn new(space_id: SpaceId, records: &RecordsKey, ids: &RecordIdsKey) -> Result<Self, Error> {
        Ok(Self {
            space_id,
            key_id: records.key_id(),
            sealing: records.record_key(&space_id)?,
            ids: ids.hmac_key(&space_id)?,
        })
    }

    pub fn seal(&self, draft: RecordDraft<'_>) -> Result<UnsignedRecordEnvelope, Error> {
        self.seal_with(&mut OsEntropy, draft)
    }

    pub(crate) fn seal_with(
        &self,
        entropy: &mut impl Entropy,
        draft: RecordDraft<'_>,
    ) -> Result<UnsignedRecordEnvelope, Error> {
        if draft.deleted && !draft.body.is_empty() {
            return Err(Error::TombstoneWithBody);
        }

        let mut plaintext = plaintext_of(draft.header, draft.body)?;
        let mut envelope = UnsignedRecordEnvelope {
            suite: Suite::V1,
            record_id: record_id_under(&self.ids, &self.space_id, draft.header)?,
            version: draft.version,
            key_id: self.key_id,
            deleted: draft.deleted,
            account_id: draft.account_id,
            device_id: draft.device_id,
            nonce: fresh_nonce(entropy)?,
            ciphertext: Ciphertext::new(Vec::new()),
        };
        let associated_data = envelope.associated_data(&self.space_id)?;

        aead::seal(
            &self.sealing,
            &envelope.nonce,
            &associated_data,
            &mut plaintext,
        )?;
        envelope.ciphertext = Ciphertext::new(std::mem::take(&mut *plaintext));
        envelope.validate()?;

        Ok(envelope)
    }

    /// Opens an envelope. Its signature and its place in the feed are checked
    /// before, by `dbflux_sync_verify`.
    pub fn open(&self, envelope: &RecordEnvelope) -> Result<OpenedRecord, Error> {
        envelope.validate()?;

        if envelope.key_id != self.key_id {
            return Err(Error::KeyIdMismatch);
        }

        let associated_data = envelope.associated_data(&self.space_id)?;
        let plaintext = aead::open(
            &self.sealing,
            &envelope.nonce,
            &associated_data,
            envelope.ciphertext.as_bytes(),
        )?;

        let ([header, body], used) = split_fields::<2>(&plaintext).ok_or(Error::PlaintextLayout)?;

        if used.checked_next_multiple_of(PADDING_BLOCK_BYTES) != Some(plaintext.len()) {
            return Err(Error::PlaintextLayout);
        }

        let header: RecordHeader =
            serde_json::from_slice(header).map_err(|_| Error::RecordHeader)?;

        if envelope.deleted && !body.is_empty() {
            return Err(Error::TombstoneWithBody);
        }

        if record_id_under(&self.ids, &self.space_id, &header)? != envelope.record_id {
            return Err(Error::RecordIdMismatch);
        }

        Ok(OpenedRecord {
            header,
            body: Zeroizing::new(body.to_vec()),
        })
    }
}

/// The padded plaintext of a record, refused if its sealed form would exceed
/// the limit.
fn plaintext_of(header: &RecordHeader, body: &[u8]) -> Result<Zeroizing<Vec<u8>>, Error> {
    let mut json = Zeroizing::new([0; HEADER_JSON_BYTES]);
    let header = write_json(header, json.as_mut_slice()).ok_or(Error::RecordHeader)?;
    let used = (2 * LENGTH_BYTES + header.len()).saturating_add(body.len());
    let padded = used
        .checked_next_multiple_of(PADDING_BLOCK_BYTES)
        .unwrap_or(usize::MAX);
    let sealed = padded.saturating_add(CIPHERTEXT_TAG_BYTES);
    let too_large = Error::RecordTooLarge {
        len: sealed,
        limit: MAX_CIPHERTEXT_BYTES,
    };

    if sealed > MAX_CIPHERTEXT_BYTES {
        return Err(too_large);
    }

    join_fields(&[header, body], padded).ok_or(too_large)
}

impl fmt::Debug for RecordCipher {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RecordCipher(redacted)")
    }
}

#[cfg(test)]
mod tests;
