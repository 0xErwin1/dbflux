//! Key wraps (README "Key wraps").

use serde::{Deserialize, Serialize};

use crate::{
    bytes::{Hash, Signature, WrappedKey},
    encoding::{Writer, labels},
    error::Error,
    identity::KeyPurpose,
    ids::{AccountId, DeviceId, KeyId},
    limits::MAX_WRAPPED_KEY_BYTES,
    validate::check_wire_integer,
};

/// Who a key is wrapped to.
///
/// On the wire this is `{"type":"device","device_id":...}` or `{"type":"recovery"}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "RecipientWire", into = "RecipientWire")]
pub enum KeyRecipient {
    /// Tag 1.
    Device { device_id: DeviceId },
    /// Tag 2.
    Recovery,
}

// The wire form has no unit variant: serde ignores unknown fields on a unit
// variant of an internally tagged enum, and a struct variant rejects them.
object_enum! {
    #[derive(Clone)]
    enum RecipientWire {
        Device {
            device_id: DeviceId,
        },
        Recovery {},
    }
}

impl From<RecipientWire> for KeyRecipient {
    fn from(wire: RecipientWire) -> Self {
        match wire {
            RecipientWire::Device { device_id } => KeyRecipient::Device { device_id },
            RecipientWire::Recovery {} => KeyRecipient::Recovery,
        }
    }
}

impl From<KeyRecipient> for RecipientWire {
    fn from(recipient: KeyRecipient) -> Self {
        match recipient {
            KeyRecipient::Device { device_id } => RecipientWire::Device { device_id },
            KeyRecipient::Recovery => RecipientWire::Recovery {},
        }
    }
}

object_struct! {
    /// A signed key wrap.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct KeyWrap {
        pub key_id: KeyId,
        pub purpose: KeyPurpose,
        pub recipient: KeyRecipient,
        pub identity_seq: u64,
        pub identity_head: Hash,
        pub sender: DeviceId,
        pub wrapped: WrappedKey,
        pub signature: Signature,
    }
}

/// A key wrap before its signature exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedKeyWrap {
    pub key_id: KeyId,
    pub purpose: KeyPurpose,
    pub recipient: KeyRecipient,
    pub identity_seq: u64,
    pub identity_head: Hash,
    pub sender: DeviceId,
    pub wrapped: WrappedKey,
}

struct Fields<'a> {
    key_id: &'a KeyId,
    purpose: KeyPurpose,
    recipient: &'a KeyRecipient,
    identity_seq: u64,
    identity_head: &'a Hash,
    sender: &'a DeviceId,
    wrapped: &'a WrappedKey,
}

impl Fields<'_> {
    fn validate(&self) -> Result<(), Error> {
        if self.identity_seq == 0 {
            return Err(Error::IdentitySeqZero);
        }

        check_wire_integer("identity_seq", self.identity_seq)?;

        if self.wrapped.is_empty() {
            return Err(Error::WrappedKeyEmpty);
        }

        if self.wrapped.len() > MAX_WRAPPED_KEY_BYTES {
            return Err(Error::WrappedKeyTooLarge {
                len: self.wrapped.len(),
                limit: MAX_WRAPPED_KEY_BYTES,
            });
        }

        Ok(())
    }

    fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::KEY_WRAP_SIG)?;
        writer.uuid(account_id.as_uuid());
        writer.uuid(self.key_id.as_uuid());
        writer.u8(self.purpose.id());

        match self.recipient {
            KeyRecipient::Device { device_id } => {
                writer.tag(1);
                writer.uuid(device_id.as_uuid());
            }
            KeyRecipient::Recovery => writer.tag(2),
        }

        writer.u64(self.identity_seq);
        writer.fixed(self.identity_head.as_bytes());
        writer.uuid(self.sender.as_uuid());
        writer.bytes(self.wrapped.as_bytes())?;
        Ok(writer.finish())
    }
}

impl KeyWrap {
    fn fields(&self) -> Fields<'_> {
        Fields {
            key_id: &self.key_id,
            purpose: self.purpose,
            recipient: &self.recipient,
            identity_seq: self.identity_seq,
            identity_head: &self.identity_head,
            sender: &self.sender,
            wrapped: &self.wrapped,
        }
    }

    /// Shape only: a success says nothing about sender authorization. A
    /// recipient must separately verify `identity_head`, that `sender` is an
    /// active device at `identity_seq`, that `key_id` was introduced with this
    /// `purpose` and is not retired, and the signature.
    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(account_id)
    }
}

impl UnsignedKeyWrap {
    fn fields(&self) -> Fields<'_> {
        Fields {
            key_id: &self.key_id,
            purpose: self.purpose,
            recipient: &self.recipient,
            identity_seq: self.identity_seq,
            identity_head: &self.identity_head,
            sender: &self.sender,
            wrapped: &self.wrapped,
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, account_id: &AccountId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(account_id)
    }

    /// Attaches the signature computed over `signature_input`.
    pub fn with_signature(self, signature: Signature) -> KeyWrap {
        KeyWrap {
            key_id: self.key_id,
            purpose: self.purpose,
            recipient: self.recipient,
            identity_seq: self.identity_seq,
            identity_head: self.identity_head,
            sender: self.sender,
            wrapped: self.wrapped,
            signature,
        }
    }
}

#[cfg(test)]
mod tests;
