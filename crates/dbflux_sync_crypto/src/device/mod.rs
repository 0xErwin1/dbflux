//! The keys of one device.

use std::fmt;

use base64::{Engine, engine::general_purpose::STANDARD};
use dbflux_sync_protocol::{DeviceEntry, DeviceId, DeviceRole, Signature};
use zeroize::Zeroizing;

use crate::{
    error::Error,
    keypairs::KeyPairs,
    random::{Entropy, OsEntropy},
    wiped::Wiped,
};

/// Every version of the export starts with this and its number.
const EXPORT_TAG: &str = "dbflux-sync-device-v";
const EXPORT_PREFIX: &str = "dbflux-sync-device-v1:";

/// Two private keys and their two public keys.
const EXPORT_BYTES: usize = 4 * 32;
const EXPORT_BASE64_CHARACTERS: usize = 172;

/// An Ed25519 and an X25519 private key, independent of each other.
pub struct DeviceKeys {
    pairs: KeyPairs,
}

impl DeviceKeys {
    pub fn generate() -> Result<Self, Error> {
        Self::generate_with(&mut OsEntropy)
    }

    pub(crate) fn generate_with(entropy: &mut impl Entropy) -> Result<Self, Error> {
        Ok(Self {
            pairs: KeyPairs {
                sign_seed: Wiped::random(entropy)?,
                kem_private: Wiped::random(entropy)?,
            },
        })
    }

    /// The public parts, as the identity chain records a full device.
    pub fn entry(&self, device_id: DeviceId) -> DeviceEntry {
        DeviceEntry {
            device_id,
            sign_public: self.pairs.sign_public(),
            kem_public: self.pairs.kem_public(),
            role: DeviceRole::Full,
        }
    }

    /// Signs one of the protocol's signature inputs.
    pub fn sign(&self, input: &[u8]) -> Signature {
        self.pairs.sign(input)
    }

    pub(crate) fn pairs(&self) -> &KeyPairs {
        &self.pairs
    }

    /// The private keys as one versioned text value, for a keyring.
    pub fn export(&self) -> Zeroizing<String> {
        let sign_public = self.pairs.sign_public();
        let kem_public = self.pairs.kem_public();
        let parts = [
            self.pairs.sign_seed.expose(),
            self.pairs.kem_private.expose(),
            sign_public.as_bytes(),
            kem_public.as_bytes(),
        ];

        let mut raw = Zeroizing::new([0; EXPORT_BYTES]);
        for (slot, part) in raw.as_chunks_mut::<32>().0.iter_mut().zip(parts) {
            *slot = *part;
        }

        // Sized up front, so the text never grows and leaves a copy behind.
        let mut text = Zeroizing::new(String::with_capacity(
            EXPORT_PREFIX.len() + EXPORT_BASE64_CHARACTERS,
        ));
        text.push_str(EXPORT_PREFIX);
        STANDARD.encode_string(raw.as_slice(), &mut text);
        text
    }

    /// Reads what [`DeviceKeys::export`] wrote.
    pub fn import(text: &str) -> Result<Self, Error> {
        let Some(encoded) = text.strip_prefix(EXPORT_PREFIX) else {
            return Err(if text.starts_with(EXPORT_TAG) {
                Error::DeviceKeysVersion
            } else {
                Error::DeviceKeysFormat
            });
        };

        if encoded.len() != EXPORT_BASE64_CHARACTERS {
            return Err(Error::DeviceKeysFormat);
        }

        // The decoder asks for room for its estimate, a little over the result.
        let mut raw = Zeroizing::new([0; EXPORT_BYTES + 4]);
        let written = STANDARD
            .decode_slice(encoded, raw.as_mut_slice())
            .map_err(|_| Error::DeviceKeysFormat)?;

        if written != EXPORT_BYTES {
            return Err(Error::DeviceKeysFormat);
        }

        Self::from_export_bytes(raw.as_slice())
    }

    fn from_export_bytes(raw: &[u8]) -> Result<Self, Error> {
        let mut parts = raw.as_chunks::<32>().0.iter();
        let mut next = || {
            let mut part = Wiped::<32>::zeroed();
            let source = parts.next().ok_or(Error::DeviceKeysFormat)?;
            *part.expose_mut() = *source;
            Ok::<_, Error>(part)
        };

        let keys = Self {
            pairs: KeyPairs {
                sign_seed: next()?,
                kem_private: next()?,
            },
        };
        let sign_public = next()?;
        let kem_public = next()?;

        if keys.pairs.sign_public().as_bytes() != sign_public.expose()
            || keys.pairs.kem_public().as_bytes() != kem_public.expose()
        {
            return Err(Error::DeviceKeysMismatch);
        }

        Ok(keys)
    }
}

impl fmt::Debug for DeviceKeys {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DeviceKeys(redacted)")
    }
}

#[cfg(test)]
mod tests;
