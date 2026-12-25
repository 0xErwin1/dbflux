//! The chain of one space (README "Space chain").

use std::collections::HashMap;

use dbflux_sync_protocol::{
    AccountId, DeviceId, Hash, Head, KeyCommitment, KeyId, KeyPurpose, SpaceEntry, SpaceId, SpaceOp,
};

use crate::{
    IdentityChain, crypto,
    error::{Error, Subject},
};

const SUBJECT: Subject = Subject::SpaceEntry;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Applied {
    hash: Hash,
    device_id: DeviceId,
    identity_seq: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Introduced {
    purpose: KeyPurpose,
    commitment: KeyCommitment,
    seq: u64,
    /// `identity_seq` of the entry that introduced the key.
    identity_seq: u64,
    /// Seq of the entry that retired the key.
    retired: Option<u64>,
}

/// A verified space chain.
///
/// It remembers the newest identity head it was extended or checked with, and
/// rejects an identity chain that does not contain it. After learning of a
/// revocation, call [`SpaceChain::check_cutoffs`] on the entries already held.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpaceChain {
    space_id: SpaceId,
    /// The account that wrote `create`, the only member.
    member: AccountId,
    /// The entry at `seq` is at index `seq - 1`.
    entries: Vec<Applied>,
    relied_identity: Head,
    introduced: HashMap<KeyId, Introduced>,
}

fn malformed(seq: u64, source: dbflux_sync_protocol::Error) -> Error {
    Error::Malformed {
        subject: SUBJECT,
        seq,
        source,
    }
}

impl SpaceChain {
    /// Verifies a chain from its `create` entry. The only accepted creator is
    /// the account of `identity`, the reader's own.
    pub fn open(
        space_id: SpaceId,
        entries: &[SpaceEntry],
        identity: &IdentityChain,
    ) -> Result<Self, Error> {
        let mut chain = Self::unopened(space_id, entries, identity)?;
        chain.extend(entries, identity)?;

        Ok(chain)
    }

    /// [`SpaceChain::open`] with the first page of a chain read page by page:
    /// see [`SpaceChain::extend_page`].
    pub fn open_page(
        space_id: SpaceId,
        entries: &[SpaceEntry],
        identity: &IdentityChain,
    ) -> Result<Self, Error> {
        let mut chain = Self::unopened(space_id, entries, identity)?;
        chain.extend_page(entries, identity)?;

        Ok(chain)
    }

    fn unopened(
        space_id: SpaceId,
        entries: &[SpaceEntry],
        identity: &IdentityChain,
    ) -> Result<Self, Error> {
        if entries.is_empty() {
            return Err(Error::NotNext {
                subject: SUBJECT,
                expected: 1,
                found: 0,
            });
        }

        Ok(Self {
            space_id,
            member: identity.account_id(),
            entries: Vec::new(),
            relied_identity: identity.head(),
            introduced: HashMap::new(),
        })
    }

    /// Appends a batch, or leaves the chain unchanged. The resulting chain must
    /// satisfy every cutoff `identity` knows.
    pub fn extend(
        &mut self,
        entries: &[SpaceEntry],
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        self.grow(entries, identity, true)
    }

    /// Appends one page of a chain that arrives in several. Every rule holds
    /// except that the chain may still end below a cutoff, so that a bad page is
    /// refused when it arrives. Until [`SpaceChain::extend`] has accepted the
    /// chain after the last page, even with no entries, nothing may be read from
    /// it or kept.
    pub fn extend_page(
        &mut self,
        entries: &[SpaceEntry],
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        self.grow(entries, identity, false)
    }

    fn grow(
        &mut self,
        entries: &[SpaceEntry],
        identity: &IdentityChain,
        complete: bool,
    ) -> Result<(), Error> {
        identity.check_continues(self.member, self.relied_identity)?;

        for entry in entries {
            entry
                .validate()
                .map_err(|source| malformed(entry.seq, source))?;
        }

        let held = self.entries.len();
        let result = entries
            .iter()
            .try_for_each(|entry| self.push(entry, identity))
            .and_then(|()| match self.verify_cutoffs(identity, held) {
                // Reported only after everything held passed the other rules.
                Err(Error::CutoffNotReached { .. }) if !complete => Ok(()),
                checked => checked,
            });

        match result {
            Ok(()) => self.relied_identity = identity.head(),
            Err(_) => self.roll_back(held),
        }

        result
    }

    /// Undoes the entries above the first `held`, in place of copying the chain
    /// before each batch.
    fn roll_back(&mut self, held: usize) {
        let head = held as u64;
        self.entries.truncate(held);
        self.introduced.retain(|_, key| key.seq <= head);

        for key in self.introduced.values_mut() {
            key.retired = key.retired.filter(|retired| *retired <= head);
        }
    }

    fn push(&mut self, entry: &SpaceEntry, identity: &IdentityChain) -> Result<(), Error> {
        let seq = entry.seq;
        self.check_link(entry)?;
        self.check_author(entry, identity)?;
        self.apply_op(entry)?;

        let input = entry
            .hash_input(&self.space_id)
            .map_err(|source| malformed(seq, source))?;

        self.entries.push(Applied {
            hash: crypto::sha256(&input),
            device_id: entry.author.device_id,
            identity_seq: entry.author.identity_seq,
        });

        Ok(())
    }

    fn check_link(&self, entry: &SpaceEntry) -> Result<(), Error> {
        let seq = entry.seq;
        let head = self.head();

        if seq != head.seq + 1 {
            return Err(Error::NotNext {
                subject: SUBJECT,
                expected: head.seq + 1,
                found: seq,
            });
        }

        if entry.prev != head.hash {
            return Err(Error::PrevMismatch {
                subject: SUBJECT,
                seq,
            });
        }

        Ok(())
    }

    fn check_author(&self, entry: &SpaceEntry, identity: &IdentityChain) -> Result<(), Error> {
        let seq = entry.seq;

        if entry.author.account_id != self.member {
            return Err(Error::ForeignAccount {
                subject: SUBJECT,
                seq,
                account_id: entry.author.account_id,
            });
        }

        let public = identity.verify_author(SUBJECT, seq, &entry.author)?;

        let last = self.entries.last().map_or(0, |entry| entry.identity_seq);
        if entry.author.identity_seq < last {
            return Err(Error::IdentitySeqWentBack {
                subject: SUBJECT,
                seq,
            });
        }

        let input = entry
            .signature_input(&self.space_id)
            .map_err(|source| malformed(seq, source))?;

        if !crypto::verify(&public, &input, &entry.signature) {
            return Err(Error::BadSignature {
                subject: SUBJECT,
                seq,
            });
        }

        Ok(())
    }

    fn apply_op(&mut self, entry: &SpaceEntry) -> Result<(), Error> {
        let seq = entry.seq;

        match entry.op {
            // `validate` allows `create` at seq 1 and nowhere else.
            SpaceOp::Create {} => {}
            SpaceOp::IntroduceKey {
                key_id,
                purpose,
                commitment,
            } => {
                if self.introduced.contains_key(&key_id) {
                    return Err(Error::KeyIdReused { seq, key_id });
                }

                if purpose == KeyPurpose::RecordIds && self.has_record_ids_key(seq) {
                    return Err(Error::SecondRecordIdsKey { seq, key_id });
                }

                let key = Introduced {
                    purpose,
                    commitment,
                    seq,
                    identity_seq: entry.author.identity_seq,
                    retired: None,
                };
                self.introduced.insert(key_id, key);
            }
            SpaceOp::RetireKey { key_id } => {
                let key = self
                    .introduced
                    .get_mut(&key_id)
                    .ok_or(Error::RetiredKeyUnknown { seq, key_id })?;

                if key.purpose == KeyPurpose::RecordIds {
                    return Err(Error::RecordIdsKeyRetired { seq, key_id });
                }

                if key.retired.is_some() {
                    return Err(Error::KeyAlreadyRetired { seq, key_id });
                }

                key.retired = Some(seq);
            }
        }

        Ok(())
    }

    /// For every cutoff `identity` knows of this space: the revoked device wrote
    /// nothing above it, and the chain has the named hash at it. A chain that
    /// does not reach a cutoff fails too, after any violation in what it holds.
    pub fn check_cutoffs(&mut self, identity: &IdentityChain) -> Result<(), Error> {
        identity.check_continues(self.member, self.relied_identity)?;
        self.verify_cutoffs(identity, 0)?;
        self.relied_identity = identity.head();

        Ok(())
    }

    /// The first `checked` entries have passed every cutoff known at
    /// `relied_identity`; only a newer revocation makes them be read again.
    pub(crate) fn verify_cutoffs(
        &self,
        identity: &IdentityChain,
        checked: usize,
    ) -> Result<(), Error> {
        let checked = if identity.revoked_since(self.relied_identity.seq) {
            0
        } else {
            checked
        };

        for (seq, entry) in (1..).zip(&self.entries).skip(checked) {
            identity.check_writer(SUBJECT, seq, entry.device_id, self.space_id, |cutoff| {
                cutoff.last_space_seq
            })?;
        }

        let mut unreached = Ok(());

        for cutoff in identity.cutoffs_of(self.space_id) {
            let seq = cutoff.last_space_seq;

            match self.hash_at(seq) {
                Some(hash) if hash != cutoff.last_space_head => {
                    return Err(Error::CutoffHashMismatch {
                        subject: SUBJECT,
                        seq,
                    });
                }
                Some(_) => {}
                None => {
                    unreached = Err(Error::CutoffNotReached {
                        subject: SUBJECT,
                        seq,
                        head: self.head().seq,
                    });
                }
            }
        }

        unreached
    }

    /// Seq of the newest entry `device_id` wrote.
    pub(crate) fn last_written_by(&self, device_id: &DeviceId) -> Option<u64> {
        (1..)
            .zip(&self.entries)
            .filter(|(_, entry)| entry.device_id == *device_id)
            .map(|(seq, _)| seq)
            .last()
    }

    pub(crate) fn relied_identity(&self) -> Head {
        self.relied_identity
    }

    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// The chain as it was when the entry at `seq` was its head, without
    /// verifying it again. `None` if it has no such entry. The cutoffs it was
    /// checked with may lie above its new head: see
    /// [`SpaceChain::check_cutoffs`].
    pub fn prefix(&self, seq: u64) -> Option<Self> {
        self.hash_at(seq)?;
        let mut prefix = self.clone();
        prefix.roll_back(usize::try_from(seq).ok()?);

        Some(prefix)
    }

    pub fn space_id(&self) -> SpaceId {
        self.space_id
    }

    pub fn member(&self) -> AccountId {
        self.member
    }

    pub fn head(&self) -> Head {
        Head {
            seq: self.entries.len() as u64,
            hash: self.entries.last().map_or(Hash::ZERO, |entry| entry.hash),
        }
    }

    pub fn hash_at(&self, seq: u64) -> Option<Hash> {
        let index = usize::try_from(seq.checked_sub(1)?).ok()?;
        self.entries.get(index).map(|entry| entry.hash)
    }

    /// Whether a key of `purpose` was introduced at or before `seq` and not
    /// retired at or before it. False beyond the verified head.
    pub fn key_usable(&self, key_id: &KeyId, purpose: KeyPurpose, seq: u64) -> bool {
        seq <= self.head().seq
            && self.introduced.get(key_id).is_some_and(|key| {
                key.purpose == purpose
                    && key.seq <= seq
                    && key.retired.is_none_or(|retired| seq < retired)
            })
    }

    /// Every key not retired, in the order of introduction.
    pub fn unretired_keys(&self) -> Vec<(KeyId, KeyPurpose)> {
        let mut keys: Vec<_> = self
            .introduced
            .iter()
            .filter(|(_, key)| key.retired.is_none())
            .collect();
        keys.sort_by_key(|(_, key)| key.seq);

        keys.into_iter()
            .map(|(key_id, key)| (*key_id, key.purpose))
            .collect()
    }

    /// The only key a commit at space seq `seq` seals records with: the newest
    /// records key introduced by then. `None` if it was retired by then, or
    /// beyond the verified head.
    pub fn newest_records_key(&self, seq: u64) -> Option<KeyId> {
        if seq > self.head().seq {
            return None;
        }

        self.introduced
            .iter()
            .filter(|(_, key)| key.purpose == KeyPurpose::Records && key.seq <= seq)
            .max_by_key(|(_, key)| key.seq)
            .filter(|(_, key)| key.retired.is_none_or(|retired| seq < retired))
            .map(|(key_id, _)| *key_id)
    }

    /// Whether the record-ids key, which is never retired, existed at `seq`.
    pub(crate) fn has_record_ids_key(&self, seq: u64) -> bool {
        self.introduced
            .values()
            .any(|key| key.purpose == KeyPurpose::RecordIds && key.seq <= seq)
    }

    /// What the entry that introduced `key_id` committed to. The chain cannot
    /// check it: whoever unwraps the key compares it (README "Key commitment").
    pub fn key_commitment(&self, key_id: &KeyId) -> Option<KeyCommitment> {
        self.introduced.get(key_id).map(|key| key.commitment)
    }

    /// The `identity_seq` of the entry that introduced `key_id`.
    ///
    /// After a revocation a writer seals only under a key for which this is not
    /// lower than the `seq` of the revocation (README "Revocation").
    pub fn introducing_identity_seq(&self, key_id: &KeyId) -> Option<u64> {
        self.introduced.get(key_id).map(|key| key.identity_seq)
    }

    pub(crate) fn purpose_of(&self, key_id: &KeyId) -> Option<KeyPurpose> {
        self.introduced.get(key_id).map(|key| key.purpose)
    }

    pub(crate) fn introduced_at(&self, key_id: &KeyId) -> Option<u64> {
        self.introduced.get(key_id).map(|key| key.seq)
    }

    pub(crate) fn is_retired(&self, key_id: &KeyId) -> bool {
        self.introduced
            .get(key_id)
            .is_some_and(|key| key.retired.is_some())
    }
}

#[cfg(test)]
mod tests;
