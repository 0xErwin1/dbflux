//! An `ssh-ed25519` host key and its fingerprint.
//!
//! The bridge accepts one host key type (C7 `HostKeyAlgorithms=ssh-ed25519`),
//! so this type holds exactly that and nothing else: the parse refuses every
//! other algorithm, a wrong length and trailing bytes, because the key comes
//! from a server nobody has verified yet.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use sha2::{Digest, Sha256};

/// The only host key algorithm the bridge accepts.
pub const HOST_KEY_ALGORITHM: &str = "ssh-ed25519";

const ED25519_KEY_LENGTH: usize = 32;
/// An ed25519 key blob is 4 + 11 + 4 + 32 bytes; anything much larger is not
/// one, whatever it claims, so the base64 text is capped before decoding.
const MAX_BASE64_LENGTH: usize = 256;

/// Why a host key was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidHostKey(pub &'static str);

impl fmt::Display for InvalidHostKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "not an ssh-ed25519 host key: {}", self.0)
    }
}

impl std::error::Error for InvalidHostKey {}

/// A server's `ssh-ed25519` public key, as the SSH wire blob.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostKey {
    blob: Vec<u8>,
}

impl HostKey {
    /// Parses the base64 blob of a `known_hosts` or `ssh-keyscan` line.
    pub fn from_base64(encoded: &str) -> Result<Self, InvalidHostKey> {
        if encoded.len() > MAX_BASE64_LENGTH {
            return Err(InvalidHostKey("the key is too long"));
        }
        let blob = STANDARD
            .decode(encoded)
            .map_err(|_| InvalidHostKey("the key is not valid base64"))?;
        validate_blob(&blob)?;
        Ok(Self { blob })
    }

    /// The key as the base64 text a `known_hosts` line carries.
    pub fn to_base64(&self) -> String {
        STANDARD.encode(&self.blob)
    }

    /// The `SHA256:<base64-nopad>` fingerprint, byte-identical to what
    /// `ssh-keygen -lf` prints for the same key.
    pub fn fingerprint(&self) -> String {
        format!(
            "SHA256:{}",
            STANDARD_NO_PAD.encode(Sha256::digest(&self.blob))
        )
    }
}

fn validate_blob(blob: &[u8]) -> Result<(), InvalidHostKey> {
    let (algorithm, rest) = read_string(blob).ok_or(InvalidHostKey("the key blob is truncated"))?;
    if algorithm != HOST_KEY_ALGORITHM.as_bytes() {
        return Err(InvalidHostKey("the algorithm is not ssh-ed25519"));
    }
    let (public_key, trailing) =
        read_string(rest).ok_or(InvalidHostKey("the key blob is truncated"))?;
    if public_key.len() != ED25519_KEY_LENGTH {
        return Err(InvalidHostKey("the public key is not 32 bytes"));
    }
    if !trailing.is_empty() {
        return Err(InvalidHostKey("the key blob has trailing bytes"));
    }
    Ok(())
}

/// Reads one SSH `string` (big-endian u32 length, then bytes) and returns it
/// with the bytes after it.
fn read_string(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length_bytes, rest) = bytes.split_at_checked(4)?;
    let length = u32::from_be_bytes(length_bytes.try_into().ok()?);
    rest.split_at_checked(usize::try_from(length).ok()?)
}

/// Builds a valid blob around `public_key`, for tests in this crate.
#[cfg(test)]
pub(crate) fn blob_for_tests(public_key: [u8; 32]) -> String {
    let mut blob = Vec::new();
    blob.extend_from_slice(&11u32.to_be_bytes());
    blob.extend_from_slice(HOST_KEY_ALGORITHM.as_bytes());
    blob.extend_from_slice(&32u32.to_be_bytes());
    blob.extend_from_slice(&public_key);
    STANDARD.encode(blob)
}

#[cfg(test)]
mod tests;
