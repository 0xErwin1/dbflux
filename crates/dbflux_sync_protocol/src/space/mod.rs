//! The space chain (README "Space chain").

use crate::{
    author::Author,
    bytes::{Hash, KeyCommitment, Signature},
    encoding::{Writer, labels},
    error::Error,
    ids::{KeyId, SpaceId},
    validate::{check_timestamp, validate_chain_link},
};

numeric_enum! {
    /// What a symmetric key of a space is for.
    KeyPurpose, UnknownKeyPurpose, {
        Records = 1,
        Audit = 2,
        /// Derives record ids; introduced once and never retired.
        RecordIds = 3,
    }
}

object_enum! {
    /// An operation on the chain. Tags 1 to 3 in declaration order.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum SpaceOp {
        Create {},
        IntroduceKey {
            key_id: KeyId,
            purpose: KeyPurpose,
            commitment: KeyCommitment,
        },
        RetireKey {
            key_id: KeyId,
        },
    }
}

impl SpaceOp {
    fn write(&self, writer: &mut Writer) {
        match self {
            SpaceOp::Create {} => writer.tag(1),
            SpaceOp::IntroduceKey {
                key_id,
                purpose,
                commitment,
            } => {
                writer.tag(2);
                writer.uuid(key_id.as_uuid());
                writer.u8(purpose.id());
                writer.fixed(commitment.as_bytes());
            }
            SpaceOp::RetireKey { key_id } => {
                writer.tag(3);
                writer.uuid(key_id.as_uuid());
            }
        }
    }
}

object_struct! {
    /// A signed chain entry.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct SpaceEntry {
        pub seq: u64,
        pub prev: Hash,
        pub author: Author,
        pub created_at_ms: i64,
        pub op: SpaceOp,
        pub signature: Signature,
    }
}

/// An entry before its signature exists; it has no hash input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedSpaceEntry {
    pub seq: u64,
    pub prev: Hash,
    pub author: Author,
    pub created_at_ms: i64,
    pub op: SpaceOp,
}

/// Everything in an entry except the signature.
struct Fields<'a> {
    seq: u64,
    prev: &'a Hash,
    author: &'a Author,
    created_at_ms: i64,
    op: &'a SpaceOp,
}

impl Fields<'_> {
    fn validate(&self) -> Result<(), Error> {
        validate_chain_link(self.seq, self.prev)?;
        self.author.validate()?;
        check_timestamp("created_at_ms", self.created_at_ms)?;

        match (self.seq == 1, self.op) {
            (true, SpaceOp::Create {}) => Ok(()),
            (true, _) => Err(Error::FirstSpaceEntryNotCreate),
            (false, SpaceOp::Create {}) => Err(Error::SpaceCreateNotFirst { seq: self.seq }),
            (false, _) => Ok(()),
        }
    }

    fn write(&self, writer: &mut Writer, space_id: &SpaceId) {
        writer.uuid(space_id.as_uuid());
        writer.u64(self.seq);
        writer.fixed(self.prev.as_bytes());
        self.author.write(writer);
        writer.i64(self.created_at_ms);
        self.op.write(writer);
    }

    fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::SPACE_SIG)?;
        self.write(&mut writer, space_id);
        Ok(writer.finish())
    }
}

impl SpaceEntry {
    fn fields(&self) -> Fields<'_> {
        Fields {
            seq: self.seq,
            prev: &self.prev,
            author: &self.author,
            created_at_ms: self.created_at_ms,
            op: &self.op,
        }
    }

    /// Shape rules only; rules that need earlier entries, the author's identity
    /// chain or signature checks belong to the chain verifier.
    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(space_id)
    }

    /// The bytes hashed into the next entry's `prev`.
    pub fn hash_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::SPACE_HASH)?;
        self.fields().write(&mut writer, space_id);
        writer.fixed(self.signature.as_bytes());
        Ok(writer.finish())
    }
}

impl UnsignedSpaceEntry {
    fn fields(&self) -> Fields<'_> {
        Fields {
            seq: self.seq,
            prev: &self.prev,
            author: &self.author,
            created_at_ms: self.created_at_ms,
            op: &self.op,
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(space_id)
    }

    /// Attaches the signature computed over `signature_input`.
    pub fn with_signature(self, signature: Signature) -> SpaceEntry {
        SpaceEntry {
            seq: self.seq,
            prev: self.prev,
            author: self.author,
            created_at_ms: self.created_at_ms,
            op: self.op,
            signature,
        }
    }
}

#[cfg(test)]
mod tests;
