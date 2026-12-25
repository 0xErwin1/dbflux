//! Write-only canonical encoder (README "Canonical encoding").
//!
//! There is deliberately no decoder: nothing parses these bytes.

use uuid::Uuid;

use crate::error::Error;

/// Labels that start every canonical input, one per message type.
pub mod labels {
    pub const RECORD_AAD: &str = "dbflux-sync/v1/record-aad";
    pub const RECORD_SIG: &str = "dbflux-sync/v1/record-sig";
    pub const RECORD_HASH: &str = "dbflux-sync/v1/record-hash";
    pub const RECORD_ID: &str = "dbflux-sync/v1/record-id";
    pub const COMMIT_SIG: &str = "dbflux-sync/v1/commit-sig";
    pub const COMMIT_HASH: &str = "dbflux-sync/v1/commit-hash";
    pub const IDENTITY_SIG: &str = "dbflux-sync/v1/identity-sig";
    pub const IDENTITY_HASH: &str = "dbflux-sync/v1/identity-hash";
    pub const RECOVERY_ACCEPT_SIG: &str = "dbflux-sync/v1/recovery-accept-sig";
    pub const RECOVERY_REPLACE_SIG: &str = "dbflux-sync/v1/recovery-replace-sig";
    pub const SPACE_SIG: &str = "dbflux-sync/v1/space-sig";
    pub const SPACE_HASH: &str = "dbflux-sync/v1/space-hash";
    pub const KEY_WRAP_INFO: &str = "dbflux-sync/v1/key-wrap-info";
    pub const KEY_WRAP_SIG: &str = "dbflux-sync/v1/key-wrap-sig";
    pub const LOGIN_SIG: &str = "dbflux-sync/v1/login-sig";
    pub const ENROLL_ID: &str = "dbflux-sync/v1/enroll-id";
    pub const ENROLL_REQUEST: &str = "dbflux-sync/v1/enroll-request";
    pub const ENROLL_REPLY: &str = "dbflux-sync/v1/enroll-reply";
    pub const RECOVERY_SIGN: &str = "dbflux-sync/v1/recovery-sign";
    pub const RECOVERY_KEM: &str = "dbflux-sync/v1/recovery-kem";
    pub const RECORD_KEY: &str = "dbflux-sync/v1/record-key";
    pub const RECORD_IDS_KEY: &str = "dbflux-sync/v1/record-ids-key";
    pub const KEY_COMMITMENT: &str = "dbflux-sync/v1/key-commitment";
    pub const CHECK_DEVICE: &str = "dbflux-sync/v1/check-device";
    pub const CHECK_ACCOUNT: &str = "dbflux-sync/v1/check-account";
}

/// Builds one canonical byte string. It starts with the label as a `string`.
#[derive(Debug, Clone)]
pub struct Writer {
    buffer: Vec<u8>,
}

impl Writer {
    pub fn new(label: &str) -> Result<Self, Error> {
        let mut writer = Self { buffer: Vec::new() };
        writer.string(label)?;
        Ok(writer)
    }

    pub fn u8(&mut self, value: u8) {
        self.buffer.push(value);
    }

    pub fn bool(&mut self, value: bool) {
        self.buffer.push(u8::from(value));
    }

    pub fn u32(&mut self, value: u32) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    pub fn u64(&mut self, value: u64) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    pub fn i64(&mut self, value: i64) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// 16 bytes in RFC 4122 order.
    pub fn uuid(&mut self, value: &Uuid) {
        self.buffer.extend_from_slice(value.as_bytes());
    }

    /// `fixed[N]`: the raw bytes, no prefix.
    pub fn fixed<const N: usize>(&mut self, value: &[u8; N]) {
        self.buffer.extend_from_slice(value);
    }

    /// `bytes`: a `u32` length, then the bytes.
    pub fn bytes(&mut self, value: &[u8]) -> Result<(), Error> {
        self.list_count(value.len())?;
        self.buffer.extend_from_slice(value);
        Ok(())
    }

    /// `string`: a `u32` length, then the UTF-8 bytes.
    pub fn string(&mut self, value: &str) -> Result<(), Error> {
        self.bytes(value.as_bytes())
    }

    /// The `u32` count that starts a `list<T>`; the caller then writes each item.
    pub fn list_count(&mut self, count: usize) -> Result<(), Error> {
        let count = u32::try_from(count).map_err(|_| Error::LengthOverflow { len: count })?;
        self.u32(count);
        Ok(())
    }

    /// The `u8` tag of a tagged union; the caller then writes the variant's fields.
    pub fn tag(&mut self, tag: u8) {
        self.u8(tag);
    }

    pub fn finish(self) -> Vec<u8> {
        self.buffer
    }
}

#[cfg(test)]
mod tests;
