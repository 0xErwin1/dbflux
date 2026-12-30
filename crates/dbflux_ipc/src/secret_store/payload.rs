//! A secret value on the wire. It is held in the `secrecy` types from the
//! moment it is decoded, so it is redacted from `Debug` and zeroized on drop.
//! The base64 buffer made to encode it and the decoded bytes are zeroized;
//! buffers owned by other layers (the JSON serializer's scratch space, the
//! framing reads) are not guaranteed to be.

use std::fmt;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use dbflux_core::SecretPayload;
use dbflux_core::secrecy::{ExposeSecret, SecretSlice, SecretString};
use serde::de::{Error, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use zeroize::{Zeroize, Zeroizing};

/// Text travels as a string; bytes as bytes on the binary driver socket and as
/// base64 on the JSON operator channel.
#[derive(Clone)]
pub struct WirePayload(pub SecretPayload);

impl WirePayload {
    pub fn byte_len(&self) -> usize {
        match &self.0 {
            SecretPayload::Text(text) => text.expose_secret().len(),
            SecretPayload::Binary(bytes) => bytes.expose_secret().len(),
        }
    }
}

impl fmt::Debug for WirePayload {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("WirePayload(hidden)")
    }
}

struct Bytes<'a>(&'a [u8]);

impl Serialize for Bytes<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            let encoded = Zeroizing::new(STANDARD.encode(self.0));
            serializer.serialize_str(&encoded)
        } else {
            serializer.serialize_bytes(self.0)
        }
    }
}

impl Serialize for WirePayload {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.0 {
            SecretPayload::Text(text) => {
                serializer.serialize_newtype_variant("WirePayload", 0, "Text", text.expose_secret())
            }
            SecretPayload::Binary(bytes) => serializer.serialize_newtype_variant(
                "WirePayload",
                1,
                "Binary",
                &Bytes(bytes.expose_secret()),
            ),
        }
    }
}

struct Text(SecretString);

struct TextVisitor;

impl Visitor<'_> for TextVisitor {
    type Value = Text;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a value")
    }

    fn visit_str<E: Error>(self, text: &str) -> Result<Text, E> {
        Ok(Text(SecretString::from(text.to_owned())))
    }

    fn visit_string<E: Error>(self, mut text: String) -> Result<Text, E> {
        if text.capacity() == text.len() {
            return Ok(Text(SecretString::from(text)));
        }
        // Shrinking it in place would free the longer buffer as it is.
        let exact = SecretString::from(text.as_str().to_owned());
        text.zeroize();
        Ok(Text(exact))
    }
}

impl<'de> Deserialize<'de> for Text {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_string(TextVisitor)
    }
}

struct Binary(SecretSlice<u8>);

struct BinaryVisitor;

impl Visitor<'_> for BinaryVisitor {
    type Value = Binary;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a binary value")
    }

    fn visit_str<E: Error>(self, text: &str) -> Result<Binary, E> {
        let mut decoded = Zeroizing::new(vec![0; base64::decoded_len_estimate(text.len())]);
        // The decoder's error quotes a byte of the value.
        let length = STANDARD
            .decode_slice(text, decoded.as_mut_slice())
            .map_err(|_| E::custom("a binary value is not base64"))?;
        let exact = decoded.get(..length).unwrap_or_default().to_vec();
        Ok(Binary(SecretSlice::from(exact)))
    }

    fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Binary, E> {
        Ok(Binary(SecretSlice::from(bytes.to_vec())))
    }

    fn visit_byte_buf<E: Error>(self, bytes: Vec<u8>) -> Result<Binary, E> {
        let bytes = Zeroizing::new(bytes);
        Ok(Binary(SecretSlice::from(bytes.as_slice().to_vec())))
    }
}

impl<'de> Deserialize<'de> for Binary {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            deserializer.deserialize_str(BinaryVisitor)
        } else {
            deserializer.deserialize_byte_buf(BinaryVisitor)
        }
    }
}

#[derive(Deserialize)]
#[serde(rename = "WirePayload")]
enum Incoming {
    Text(Text),
    Binary(Binary),
}

impl<'de> Deserialize<'de> for WirePayload {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self(match Incoming::deserialize(deserializer)? {
            Incoming::Text(Text(text)) => SecretPayload::Text(text),
            Incoming::Binary(Binary(bytes)) => SecretPayload::Binary(bytes),
        }))
    }
}
