//! Byte-string newtypes. All travel as standard base64 with padding and hold
//! public values only.
//!
//! The fixed-length wrappers ([`Nonce`], [`Signature`], [`PublicKey`], [`Hash`])
//! reject a wrong length while deserializing. The variable-length ones
//! ([`Ciphertext`], [`WrappedKey`]) decode any length, including empty: their
//! bounds are rules of the message that carries them, so a caller must run that
//! message's `validate()` to enforce them (README "Records" and "Limits").

use std::fmt;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};

use crate::error::Error;

macro_rules! fixed_bytes {
    ($(#[$meta:meta])* $name:ident, $len:literal) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash)]
        pub struct $name([u8; $len]);

        impl $name {
            pub const LEN: usize = $len;

            pub const fn new(bytes: [u8; $len]) -> Self {
                Self(bytes)
            }

            pub const fn as_bytes(&self) -> &[u8; $len] {
                &self.0
            }
        }

        impl TryFrom<&[u8]> for $name {
            type Error = Error;

            fn try_from(slice: &[u8]) -> Result<Self, Error> {
                <[u8; $len]>::try_from(slice).map(Self).map_err(|_| Error::WrongLength {
                    what: stringify!($name),
                    expected: $len,
                    actual: slice.len(),
                })
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(formatter, concat!(stringify!($name), "("))?;
                write_hex(formatter, &self.0)?;
                formatter.write_str(")")
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&STANDARD.encode(self.0))
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = String::deserialize(deserializer)?;
                let decoded = STANDARD
                    .decode(text.as_bytes())
                    .map_err(|error| D::Error::custom(Error::from(error)))?;
                Self::try_from(decoded.as_slice()).map_err(D::Error::custom)
            }
        }
    };
}

macro_rules! variable_bytes {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Clone, PartialEq, Eq, Hash)]
        pub struct $name(Vec<u8>);

        impl $name {
            pub fn new(bytes: Vec<u8>) -> Self {
                Self(bytes)
            }

            pub fn as_bytes(&self) -> &[u8] {
                &self.0
            }

            pub fn len(&self) -> usize {
                self.0.len()
            }

            pub fn is_empty(&self) -> bool {
                self.0.is_empty()
            }
        }

        impl From<Vec<u8>> for $name {
            fn from(bytes: Vec<u8>) -> Self {
                Self(bytes)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(formatter, concat!(stringify!($name), "({} bytes)"), self.0.len())
            }
        }

        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&STANDARD.encode(&self.0))
            }
        }

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = String::deserialize(deserializer)?;
                STANDARD
                    .decode(text.as_bytes())
                    .map(Self)
                    .map_err(|error| D::Error::custom(Error::from(error)))
            }
        }
    };
}

fixed_bytes!(
    /// 24-byte XChaCha20 nonce.
    Nonce,
    24
);
fixed_bytes!(
    /// 64-byte Ed25519 signature.
    Signature,
    64
);
fixed_bytes!(
    /// 32-byte public key (Ed25519 or X25519).
    PublicKey,
    32
);
fixed_bytes!(
    /// 32-byte SHA-256 hash.
    Hash,
    32
);
fixed_bytes!(
    /// 32 random bytes a server gives out for one login.
    Challenge,
    32
);

fixed_bytes!(
    /// What `introduce_key` says about the bytes of its key (README "Key
    /// commitment").
    KeyCommitment,
    32
);

variable_bytes!(
    /// Sealed bytes including their 16-byte tag.
    Ciphertext
);
variable_bytes!(
    /// Key wrap output, opaque to this crate.
    WrappedKey
);

impl Hash {
    /// The `prev` of the first entry of a chain.
    pub const ZERO: Hash = Hash([0; 32]);

    pub fn is_zero(&self) -> bool {
        self.0 == [0; 32]
    }
}

fn write_hex(formatter: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
    bytes
        .iter()
        .try_for_each(|byte| write!(formatter, "{byte:02x}"))
}

#[cfg(test)]
mod tests;
