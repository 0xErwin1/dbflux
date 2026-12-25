//! Sealing and opening records (README "Records").

use std::fmt;

use dbflux_sync_protocol::{
    AccountId, Ciphertext, DeviceId, KeyId, RecordEnvelope, RecordHeader, RecordId, SpaceId, Suite,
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
    record_id: RecordId,
    deleted: bool,
    /// As it was sealed, for [`RecordCipher::reseal`]. Private, so sealing
    /// again takes neither other bytes nor changes to the fields above.
    plaintext: Zeroizing<Vec<u8>>,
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

        let plaintext = plaintext_of(draft.header, draft.body)?;
        let slot = Slot {
            header: draft.header,
            version: draft.version,
            deleted: draft.deleted,
            account_id: draft.account_id,
            device_id: draft.device_id,
        };

        self.seal_plaintext(entropy, slot, plaintext)
    }

    /// Seals an opened record again, as a rotation does: the same header and
    /// body bytes, whatever they hold, under the key of this cipher and a new
    /// nonce. A tombstone stays one. A cipher that gives the record another id,
    /// as one of another space does, is refused: the record would reach whoever
    /// holds the keys of that space.
    pub fn reseal(
        &self,
        record: &OpenedRecord,
        version: u64,
        account_id: AccountId,
        device_id: DeviceId,
    ) -> Result<UnsignedRecordEnvelope, Error> {
        let (header, _) = read_plaintext(&record.plaintext)?;
        let slot = Slot {
            header: &header,
            version,
            deleted: record.deleted,
            account_id,
            device_id,
        };
        let plaintext = Zeroizing::new(record.plaintext.to_vec());

        let envelope = self.seal_plaintext(&mut OsEntropy, slot, plaintext)?;

        if envelope.record_id != record.record_id {
            return Err(Error::RecordIdMismatch);
        }

        Ok(envelope)
    }

    /// `plaintext` holds `slot.header`, so the record id is the one of its
    /// header.
    fn seal_plaintext(
        &self,
        entropy: &mut impl Entropy,
        slot: Slot<'_>,
        mut plaintext: Zeroizing<Vec<u8>>,
    ) -> Result<UnsignedRecordEnvelope, Error> {
        let mut envelope = UnsignedRecordEnvelope {
            suite: Suite::V1,
            record_id: record_id_under(&self.ids, &self.space_id, slot.header)?,
            version: slot.version,
            key_id: self.key_id,
            deleted: slot.deleted,
            account_id: slot.account_id,
            device_id: slot.device_id,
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

        let (header, body) = read_plaintext(&plaintext)?;

        if envelope.deleted && !body.is_empty() {
            return Err(Error::TombstoneWithBody);
        }

        if record_id_under(&self.ids, &self.space_id, &header)? != envelope.record_id {
            return Err(Error::RecordIdMismatch);
        }

        let body = Zeroizing::new(body.to_vec());

        Ok(OpenedRecord {
            header,
            body,
            record_id: envelope.record_id,
            deleted: envelope.deleted,
            plaintext,
        })
    }
}

/// The fields of a new envelope that do not come from the cipher.
struct Slot<'a> {
    header: &'a RecordHeader,
    version: u64,
    deleted: bool,
    account_id: AccountId,
    device_id: DeviceId,
}

/// The header and body of a padded plaintext, if it follows the layout.
fn read_plaintext(plaintext: &[u8]) -> Result<(RecordHeader, &[u8]), Error> {
    let ([header, body], used) = split_fields::<2>(plaintext).ok_or(Error::PlaintextLayout)?;

    if used.checked_next_multiple_of(PADDING_BLOCK_BYTES) != Some(plaintext.len()) {
        return Err(Error::PlaintextLayout);
    }

    let header = serde_json::from_slice(header).map_err(|_| Error::RecordHeader)?;

    Ok((header, body))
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
