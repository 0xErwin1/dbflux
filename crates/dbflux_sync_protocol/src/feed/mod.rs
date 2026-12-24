//! The record feed (README "Record feed").

use std::collections::HashSet;

use crate::{
    author::Author,
    bytes::{Hash, Signature},
    encoding::{Writer, labels},
    error::Error,
    ids::{RecordId, SpaceId},
    limits::MAX_RECORDS_PER_COMMIT,
    record::RecordEnvelope,
    validate::{check_space_seq, check_timestamp, check_wire_integer, validate_chain_link},
};

object_struct! {
    /// A record written by a commit.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct RecordRef {
        pub record_id: RecordId,
        pub version: u64,
        /// SHA-256 of `RecordEnvelope::hash_input`.
        pub envelope_hash: Hash,
    }
}

object_struct! {
    /// A signed commit.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Commit {
        pub seq: u64,
        pub prev: Hash,
        pub author: Author,
        pub space_seq: u64,
        pub space_head: Hash,
        pub created_at_ms: i64,
        pub records: Vec<RecordRef>,
        pub signature: Signature,
    }
}

/// A commit before its signature exists; it has no hash input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedCommit {
    pub seq: u64,
    pub prev: Hash,
    pub author: Author,
    pub space_seq: u64,
    pub space_head: Hash,
    pub created_at_ms: i64,
    pub records: Vec<RecordRef>,
}

object_struct! {
    /// The newest commit a client or server knows: its `seq` and hash.
    ///
    /// The empty feed is `seq` 0 with the zero hash, the head a revocation
    /// names with `last_feed_seq` 0.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Head {
        pub seq: u64,
        pub hash: Hash,
    }
}

impl Head {
    /// `seq` is below 2^53, and the zero `seq` of an empty feed carries the zero
    /// hash: a nonzero one would become a first commit's nonzero `prev`.
    pub fn validate(&self) -> Result<(), Error> {
        check_wire_integer("seq", self.seq)?;

        if self.seq == 0 && !self.hash.is_zero() {
            return Err(Error::EmptyFeedHeadHashNotZero);
        }

        Ok(())
    }
}

/// Everything in a commit except the signature.
struct Fields<'a> {
    seq: u64,
    prev: &'a Hash,
    author: &'a Author,
    space_seq: u64,
    space_head: &'a Hash,
    created_at_ms: i64,
    records: &'a [RecordRef],
}

impl Fields<'_> {
    fn validate(&self) -> Result<(), Error> {
        validate_chain_link(self.seq, self.prev)?;
        self.author.validate()?;
        check_space_seq("space_seq", self.space_seq)?;
        check_timestamp("created_at_ms", self.created_at_ms)?;

        if self.records.is_empty() {
            return Err(Error::EmptyCommit);
        }

        if self.records.len() > MAX_RECORDS_PER_COMMIT {
            return Err(Error::TooManyRecords {
                count: self.records.len(),
                limit: MAX_RECORDS_PER_COMMIT,
            });
        }

        let mut seen = HashSet::new();

        for reference in self.records {
            if reference.version == 0 {
                return Err(Error::VersionZero);
            }

            check_wire_integer("version", reference.version)?;

            if !seen.insert(reference.record_id) {
                return Err(Error::DuplicateRecordRef {
                    record_id: *reference.record_id.as_uuid(),
                });
            }
        }

        Ok(())
    }

    fn write(&self, writer: &mut Writer, space_id: &SpaceId) -> Result<(), Error> {
        writer.uuid(space_id.as_uuid());
        writer.u64(self.seq);
        writer.fixed(self.prev.as_bytes());
        self.author.write(writer);
        writer.u64(self.space_seq);
        writer.fixed(self.space_head.as_bytes());
        writer.i64(self.created_at_ms);
        writer.list_count(self.records.len())?;

        for reference in self.records {
            writer.uuid(reference.record_id.as_uuid());
            writer.u64(reference.version);
            writer.fixed(reference.envelope_hash.as_bytes());
        }

        Ok(())
    }

    fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::COMMIT_SIG)?;
        self.write(&mut writer, space_id)?;
        Ok(writer.finish())
    }
}

impl Commit {
    fn fields(&self) -> Fields<'_> {
        Fields {
            seq: self.seq,
            prev: &self.prev,
            author: &self.author,
            space_seq: self.space_seq,
            space_head: &self.space_head,
            created_at_ms: self.created_at_ms,
            records: &self.records,
        }
    }

    /// `seq` at least 1; `prev` all zero exactly when `seq` is 1; 1 to 256 records;
    /// no duplicate record id; every version at least 1.
    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(space_id)
    }

    /// The bytes hashed into the next commit's `prev` and into a `Head`.
    pub fn hash_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        let mut writer = Writer::new(labels::COMMIT_HASH)?;
        self.fields().write(&mut writer, space_id)?;
        writer.fixed(self.signature.as_bytes());
        Ok(writer.finish())
    }
}

impl UnsignedCommit {
    fn fields(&self) -> Fields<'_> {
        Fields {
            seq: self.seq,
            prev: &self.prev,
            author: &self.author,
            space_seq: self.space_seq,
            space_head: &self.space_head,
            created_at_ms: self.created_at_ms,
            records: &self.records,
        }
    }

    pub fn validate(&self) -> Result<(), Error> {
        self.fields().validate()
    }

    pub fn signature_input(&self, space_id: &SpaceId) -> Result<Vec<u8>, Error> {
        self.fields().signature_input(space_id)
    }

    /// Attaches the signature computed over `signature_input`.
    pub fn with_signature(self, signature: Signature) -> Commit {
        Commit {
            seq: self.seq,
            prev: self.prev,
            author: self.author,
            space_seq: self.space_seq,
            space_head: self.space_head,
            created_at_ms: self.created_at_ms,
            records: self.records,
            signature,
        }
    }
}

object_struct! {
    /// A write request: a commit with the record envelopes its refs name.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct CommitPush {
        pub commit: Commit,
        pub records: Vec<RecordEnvelope>,
    }
}

impl CommitPush {
    /// Validates the commit and its record count, then every envelope, then
    /// checks that envelopes and refs correspond one to one by record
    /// id and version. Order is not significant, and each envelope must come from
    /// the commit's account and device. Hashes and signatures are not checked
    /// here.
    pub fn validate(&self) -> Result<(), Error> {
        self.commit.validate()?;

        let reference_count = self.commit.records.len();

        if self.records.len() != reference_count {
            return Err(Error::PushRecordCountMismatch {
                envelopes: self.records.len(),
                refs: reference_count,
            });
        }

        for envelope in &self.records {
            envelope.validate()?;
        }

        for reference in &self.commit.records {
            let envelope = self
                .records
                .iter()
                .find(|envelope| envelope.record_id == reference.record_id)
                .ok_or_else(|| Error::PushMissingEnvelope {
                    record_id: *reference.record_id.as_uuid(),
                })?;

            if envelope.account_id != self.commit.author.account_id {
                return Err(Error::PushAccountMismatch {
                    record_id: *reference.record_id.as_uuid(),
                    envelope: *envelope.account_id.as_uuid(),
                    commit: *self.commit.author.account_id.as_uuid(),
                });
            }

            if envelope.device_id != self.commit.author.device_id {
                return Err(Error::PushDeviceMismatch {
                    record_id: *reference.record_id.as_uuid(),
                    envelope: *envelope.device_id.as_uuid(),
                    commit: *self.commit.author.device_id.as_uuid(),
                });
            }

            if envelope.version != reference.version {
                return Err(Error::PushVersionMismatch {
                    record_id: *reference.record_id.as_uuid(),
                    envelope: envelope.version,
                    reference: reference.version,
                });
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests;
