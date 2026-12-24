//! Key wraps (README "Key wraps").

use crate::{
    author::Author,
    bytes::{Hash, PublicKey, Signature, WrappedKey},
    encoding::{Writer, labels},
    error::Error,
    ids::{AccountId, DeviceId, KeyId, SpaceId},
    limits::MAX_WRAPPED_KEY_BYTES,
    space::KeyPurpose,
    suite::Suite,
    validate::check_space_seq,
};

object_enum! {
    /// Who a key is wrapped to. Tags 1 and 2 in declaration order.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum KeyRecipient {
        Device {
            account_id: AccountId,
            device_id: DeviceId,
        },
        Recovery {
            account_id: AccountId,
            /// The recovery KEM key the account's chain named.
            recovery_kem_public: PublicKey,
        },
    }
}

object_struct! {
    /// A signed key wrap.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct KeyWrap {
        pub suite: Suite,
        pub key_id: KeyId,
        pub purpose: KeyPurpose,
        pub recipient: KeyRecipient,
        pub sender: Author,
        pub space_seq: u64,
        /// Hash of the space entry at `space_seq`.
        pub space_head: Hash,
        pub wrapped: WrappedKey,
        pub signature: Signature,
    }
}

/// A key wrap before its signature exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedKeyWrap {
    pub suite: Suite,
    pub key_id: KeyId,
    pub purpose: KeyPurpose,
    pub recipient: KeyRecipient,
    pub sender: Author,
    pub space_seq: u64,
    /// Hash of the space entry at `space_seq`.
    pub space_head: Hash,
    pub wrapped: WrappedKey,
}

/// A key wrap before its key is sealed: what the HPKE `info` covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsealedKeyWrap {
    pub suite: Suite,
    pub key_id: KeyId,
    pub purpose: KeyPurpose,
    pub recipient: KeyRecipient,
    pub sender: Author,
    pub space_seq: u64,
    /// Hash of the space entry at `space_seq`.
    pub space_head: Hash,
}

impl UnsealedKeyWrap {
    fn header(&self) -> Header<'_> {
        Header {
            suite: self.suite,
            key_id: &self.key_id,
            purpose: self.purpose,
            recipient: &self.recipient,
            sender: &self.sender,
            space_seq: self.space_seq,
            space_head: &self.space_head,
        }
    }

    /// The HPKE `info` the key is sealed with.
    pub fn hpke_info(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.header().hpke_info(space_id)
    }

    /// Attaches the key sealed with `hpke_info`.
    pub fn with_wrapped(self, wrapped: WrappedKey) -> UnsignedKeyWrap {
        UnsignedKeyWrap {
            suite: self.suite,
            key_id: self.key_id,
            purpose: self.purpose,
            recipient: self.recipient,
            sender: self.sender,
            space_seq: self.space_seq,
            space_head: self.space_head,
            wrapped,
        }
    }
}

/// The fields before `wrapped`.
struct Header<'a> {
    suite: Suite,
    key_id: &'a KeyId,
    purpose: KeyPurpose,
    recipient: &'a KeyRecipient,
    sender: &'a Author,
    space_seq: u64,
    space_head: &'a Hash,
}

impl Header<'_> {
    fn write(&self, writer: &mut Writer, space_id: &SpaceId) {
        writer.uuid(space_id.as_uuid());
        writer.u8(self.suite.id());
        writer.uuid(self.key_id.as_uuid());
        writer.u8(self.purpose.id());

        match self.recipient {
            KeyRecipient::Device {
                account_id,
                device_id,
            } => {
                writer.tag(1);
                writer.uuid(account_id.as_uuid());
                writer.uuid(device_id.as_uuid());
            }
            KeyRecipient::Recovery {
                account_id,
                recovery_kem_public,
            } => {
                writer.tag(2);
                writer.uuid(account_id.as_uuid());
                writer.fixed(recovery_kem_public.as_bytes());
            }
        }

        self.sender.write(writer);
        writer.u64(self.space_seq);
        writer.fixed(self.space_head.as_bytes());
    }

    fn hpke_info(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::KEY_WRAP_INFO)?;
        self.write(&mut writer, space_id);
        Ok(writer.finish())
    }
}

struct Fields<'a> {
    header: Header<'a>,
    wrapped: &'a WrappedKey,
}

impl Fields<'_> {
    fn validate(&self) -> Result<(), Error> {
        self.header.sender.validate()?;
        check_space_seq("space_seq", self.header.space_seq)?;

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

    fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::KEY_WRAP_SIG)?;
        self.header.write(&mut writer, space_id);
        writer.bytes(self.wrapped.as_bytes())?;
        Ok(writer.finish())
    }
}

impl KeyWrap {
    fn fields(&self) -> Fields<'_> {
        Fields {
            header: Header {
                suite: self.suite,
                key_id: &self.key_id,
                purpose: self.purpose,
                recipient: &self.recipient,
                sender: &self.sender,
                space_seq: self.space_seq,
                space_head: &self.space_head,
            },
            wrapped: &self.wrapped,
        }
    }

    /// Shape only: a success says nothing about sender authorization. A
    /// recipient must separately verify both heads, that `sender` is an active
    /// device that has not been revoked since, that `key_id` was introduced with
    /// this `purpose` and is not retired, and the signature.
    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(space_id)
    }

    /// The HPKE `info` `wrapped` was sealed with; a reader opens with it.
    pub fn hpke_info(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().header.hpke_info(space_id)
    }
}

impl UnsignedKeyWrap {
    fn fields(&self) -> Fields<'_> {
        Fields {
            header: Header {
                suite: self.suite,
                key_id: &self.key_id,
                purpose: self.purpose,
                recipient: &self.recipient,
                sender: &self.sender,
                space_seq: self.space_seq,
                space_head: &self.space_head,
            },
            wrapped: &self.wrapped,
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(space_id)
    }

    /// Attaches the signature computed over `signature_input`.
    pub fn with_signature(self, signature: Signature) -> KeyWrap {
        KeyWrap {
            suite: self.suite,
            key_id: self.key_id,
            purpose: self.purpose,
            recipient: self.recipient,
            sender: self.sender,
            space_seq: self.space_seq,
            space_head: self.space_head,
            wrapped: self.wrapped,
            signature,
        }
    }
}

#[cfg(test)]
mod tests;
