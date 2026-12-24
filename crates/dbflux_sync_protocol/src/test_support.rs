//! Helpers that assemble expected bytes by hand from the README table, so the
//! vectors check the encoder against the specification and not against itself.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use uuid::Uuid;

use crate::{
    AccountId, Author, DeviceId, Hash, KeyId, Nonce, PublicKey, RecordId, Signature, SpaceId,
};

/// A uuid whose 16 bytes are all `byte`.
pub(crate) fn uuid(byte: u8) -> Uuid {
    Uuid::from_bytes([byte; 16])
}

pub(crate) fn uuid_bytes(byte: u8) -> Vec<u8> {
    vec![byte; 16]
}

pub(crate) fn cat(parts: Vec<Vec<u8>>) -> Vec<u8> {
    parts.concat()
}

pub(crate) fn be32(value: u32) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

pub(crate) fn be64(value: u64) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

pub(crate) fn bei64(value: i64) -> Vec<u8> {
    value.to_be_bytes().to_vec()
}

/// `u32` length, then the bytes.
pub(crate) fn bytes(value: &[u8]) -> Vec<u8> {
    cat(vec![
        be32(u32::try_from(value.len()).unwrap()),
        value.to_vec(),
    ])
}

pub(crate) fn string(value: &str) -> Vec<u8> {
    bytes(value.as_bytes())
}

pub(crate) fn account() -> AccountId {
    AccountId::new(uuid(0x1a))
}

pub(crate) fn space() -> SpaceId {
    SpaceId::new(uuid(0x11))
}

pub(crate) fn author() -> Author {
    Author {
        account_id: account(),
        device_id: device(),
        identity_seq: 5,
        identity_head: hash(0x99),
    }
}

/// `author()` assembled from the README "Authors" table.
pub(crate) fn author_bytes() -> Vec<u8> {
    cat(vec![
        uuid_bytes(0x1a),
        uuid_bytes(0x44),
        be64(5),
        vec![0x99; 32],
    ])
}

pub(crate) fn record_id() -> RecordId {
    RecordId::new(uuid(0x22))
}

pub(crate) fn key_id() -> KeyId {
    KeyId::new(uuid(0x33))
}

pub(crate) fn device() -> DeviceId {
    DeviceId::new(uuid(0x44))
}

pub(crate) fn nonce() -> Nonce {
    Nonce::new([0x55; 24])
}

pub(crate) fn signature() -> Signature {
    Signature::new([0x66; 64])
}

pub(crate) fn hash(byte: u8) -> Hash {
    Hash::new([byte; 32])
}

pub(crate) fn public_key(byte: u8) -> PublicKey {
    PublicKey::new([byte; 32])
}

pub(crate) fn hex_of(value: &[u8]) -> String {
    hex::encode(value)
}

/// One value in its JSON wire form.
pub(crate) fn wire<T: serde::Serialize + ?Sized>(value: &T) -> String {
    serde_json::to_string(value).expect("a wire value serializes")
}

/// The values of one message in declaration order, as a positional JSON array
/// the wire format does not allow.
pub(crate) fn positional(values: Vec<String>) -> String {
    format!("[{}]", values.join(","))
}
