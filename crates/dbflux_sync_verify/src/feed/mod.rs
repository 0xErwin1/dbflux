//! The record feed of one space (README "Record feed", "Reading").

mod envelope;

use std::collections::HashMap;

use dbflux_sync_protocol::{
    AccountId, Author, Commit, CommitPush, Hash, Head, PublicKey, RecordId, SpaceId,
};

use crate::{
    IdentityChain, SpaceChain, crypto,
    error::{Error, Subject},
};

const SUBJECT: Subject = Subject::Commit;

/// What a client keeps of an applied commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppliedCommit {
    pub seq: u64,
    pub hash: Hash,
    pub author: Author,
    pub space_seq: u64,
}

/// The current version of a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordState {
    pub version: u64,
    pub envelope_hash: Hash,
    /// Seq of the commit that wrote this version.
    pub commit_seq: u64,
}

/// What a batch adds, held apart until the whole batch has passed.
#[derive(Default)]
struct Staged {
    commits: Vec<AppliedCommit>,
    records: HashMap<RecordId, RecordState>,
}

/// What a reader of one space has applied: every commit and, per record, the
/// version it knows. It holds no ciphertext.
///
/// It remembers the newest identity head and space head it was used with, and
/// rejects chains that do not contain them. After learning of a revocation, call
/// [`Feed::check_cutoffs`] on the commits already applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Feed {
    space_id: SpaceId,
    member: AccountId,
    relied_identity: Head,
    relied_space: Head,
    /// The commit at `seq` is at index `seq - 1`.
    applied: Vec<AppliedCommit>,
    records: HashMap<RecordId, RecordState>,
}

fn malformed(subject: Subject, seq: u64) -> impl Fn(dbflux_sync_protocol::Error) -> Error {
    move |source| Error::Malformed {
        subject,
        seq,
        source,
    }
}

impl Feed {
    /// An empty feed of the space `space` verifies.
    ///
    /// It knows nothing seen before. A restarted client applies the commits it
    /// saved, from the first one, before any a server gives: a server could
    /// otherwise show it an older or another feed.
    pub fn new(space: &SpaceChain) -> Self {
        Self {
            space_id: space.space_id(),
            member: space.member(),
            relied_identity: space.relied_identity(),
            relied_space: space.head(),
            applied: Vec::new(),
            records: HashMap::new(),
        }
    }

    /// Applies a batch of commits in order (checks 1 to 6), or leaves the feed
    /// unchanged. The batch must not end below a cutoff `identity` knows. The
    /// envelopes are accepted afterwards with [`Feed::verify_envelope`].
    pub fn apply(
        &mut self,
        commits: &[Commit],
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        let staged = self.stage_batch(commits, space, identity)?;
        self.check_reached(&staged.commits, identity)?;
        self.keep(staged, space, identity);

        Ok(())
    }

    /// Applies one page of a feed that arrives in several. Every rule holds
    /// except that the feed may still end below a cutoff, so that a bad page is
    /// refused when it arrives. Until [`Feed::apply`] has accepted the feed
    /// after the last page, even with no commits, nothing of it may be used or
    /// kept (README check 6).
    pub fn apply_page(
        &mut self,
        commits: &[Commit],
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        let staged = self.stage_batch(commits, space, identity)?;
        self.keep(staged, space, identity);

        Ok(())
    }

    fn stage_batch(
        &self,
        commits: &[Commit],
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<Staged, Error> {
        self.check_bound(space, identity)?;

        for commit in commits {
            commit.validate().map_err(malformed(SUBJECT, commit.seq))?;
        }

        self.stage(commits, space, identity)
    }

    /// The server's side: whether one commit and all its envelopes are accepted,
    /// checked as a client would, without changing the feed. A server stores the
    /// push after this and then calls [`Feed::apply_push`].
    ///
    /// Unlike a reader, a server also requires the commit to be written at the
    /// head of the space chain, so that no key retired since then seals anything
    /// new, and under a key introduced after the newest revocation.
    pub fn check_push(
        &self,
        push: &CommitPush,
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        self.stage_push(push, space, identity).map(drop)
    }

    /// [`Feed::check_push`], then applies the commit, or leaves the feed
    /// unchanged.
    pub fn apply_push(
        &mut self,
        push: &CommitPush,
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        let staged = self.stage_push(push, space, identity)?;
        self.keep(staged, space, identity);

        Ok(())
    }

    fn stage_push(
        &self,
        push: &CommitPush,
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<Staged, Error> {
        self.check_bound(space, identity)?;
        push.validate()
            .map_err(malformed(SUBJECT, push.commit.seq))?;
        let staged = self.stage(std::slice::from_ref(&push.commit), space, identity)?;
        self.check_reached(&staged.commits, identity)?;

        if let Some(commit) = staged.commits.first() {
            for envelope in &push.records {
                let record_id = envelope.record_id;
                let state = staged
                    .records
                    .get(&record_id)
                    .ok_or(Error::UnknownRecord { record_id })?;
                self.check_envelope(envelope, *state, commit, space, identity)?;
            }
        }

        check_at_space_head(&push.commit, space)?;
        check_key_after_revocations(&push.commit, space, identity)?;

        Ok(staged)
    }

    fn check_bound(&self, space: &SpaceChain, identity: &IdentityChain) -> Result<(), Error> {
        if space.space_id() != self.space_id {
            return Err(Error::OtherSpace {
                expected: self.space_id,
                found: space.space_id(),
            });
        }

        identity.check_continues(self.member, self.relied_identity)?;
        identity.check_continues(self.member, space.relied_identity())?;

        if space.hash_at(self.relied_space.seq) != Some(self.relied_space.hash) {
            return Err(Error::StaleSpaceChain {
                seq: self.relied_space.seq,
            });
        }

        Ok(())
    }

    /// Expects the shape of every commit to have been checked.
    fn stage(
        &self,
        commits: &[Commit],
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<Staged, Error> {
        let mut staged = Staged::default();

        for commit in commits {
            self.stage_commit(&mut staged, commit, space, identity)?;
        }

        space.verify_cutoffs(identity, space.len())?;
        self.verify_cutoffs(&staged.commits, identity, self.applied.len())?;

        Ok(staged)
    }

    fn keep(&mut self, staged: Staged, space: &SpaceChain, identity: &IdentityChain) {
        self.applied.extend(staged.commits);
        self.records.extend(staged.records);
        self.rely_on(space, identity);
    }

    /// Only after `check_against_cutoffs` accepted both chains.
    fn rely_on(&mut self, space: &SpaceChain, identity: &IdentityChain) {
        self.relied_identity = identity.head();
        self.relied_space = space.head();
    }

    /// Checks 1 to 5. The revocation half of check 4 and check 6 run on the
    /// whole batch.
    fn stage_commit(
        &self,
        staged: &mut Staged,
        commit: &Commit,
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        let seq = commit.seq;
        let last = staged.commits.last().or_else(|| self.applied.last());
        check_link(commit, last)?;
        let public = check_author(commit, last, space, identity)?;
        check_space_position(commit, last, space)?;

        let malformed = malformed(SUBJECT, seq);
        let input = commit.signature_input(&self.space_id).map_err(&malformed)?;

        if !crypto::verify(&public, &input, &commit.signature) {
            return Err(Error::BadSignature {
                subject: SUBJECT,
                seq,
            });
        }

        for reference in &commit.records {
            let record_id = reference.record_id;
            let expected = staged
                .records
                .get(&record_id)
                .or_else(|| self.records.get(&record_id))
                .map_or(1, |known| known.version + 1);

            if reference.version != expected {
                return Err(Error::VersionNotNext {
                    seq,
                    record_id,
                    expected,
                    found: reference.version,
                });
            }

            let state = RecordState {
                version: reference.version,
                envelope_hash: reference.envelope_hash,
                commit_seq: seq,
            };
            staged.records.insert(record_id, state);
        }

        let input = commit.hash_input(&self.space_id).map_err(&malformed)?;
        staged.commits.push(AppliedCommit {
            seq,
            hash: crypto::sha256(&input),
            author: commit.author.clone(),
            space_seq: commit.space_seq,
        });

        Ok(())
    }

    /// Everything a state must satisfy against the known cutoffs, including
    /// reaching each of them.
    fn check_against_cutoffs(
        &self,
        staged: &[AppliedCommit],
        space: &SpaceChain,
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        space.verify_cutoffs(identity, space.len())?;
        self.verify_cutoffs(staged, identity, self.applied.len())?;
        self.check_reached(staged, identity)
    }

    fn check_reached(
        &self,
        staged: &[AppliedCommit],
        identity: &IdentityChain,
    ) -> Result<(), Error> {
        let head = staged
            .last()
            .or_else(|| self.applied.last())
            .map_or(0, |commit| commit.seq);

        match identity
            .cutoffs_of(self.space_id)
            .find(|cutoff| cutoff.last_feed_seq > head)
        {
            Some(cutoff) => Err(Error::CutoffNotReached {
                subject: SUBJECT,
                seq: cutoff.last_feed_seq,
                head,
            }),
            None => Ok(()),
        }
    }

    /// Checks every applied commit against the cutoffs `identity` knows; call it
    /// after learning of a revocation. The revoked device wrote nothing above
    /// its cutoff, and the commit at a cutoff has the named hash. A cutoff not
    /// reached yet is not an error here.
    pub fn check_cutoffs(&mut self, identity: &IdentityChain) -> Result<(), Error> {
        identity.check_continues(self.member, self.relied_identity)?;
        self.verify_cutoffs(&[], identity, 0)?;
        self.relied_identity = identity.head();

        Ok(())
    }

    /// The first `checked` commits have passed every cutoff known at
    /// `relied_identity`; only a newer revocation makes them be read again.
    fn verify_cutoffs(
        &self,
        staged: &[AppliedCommit],
        identity: &IdentityChain,
        checked: usize,
    ) -> Result<(), Error> {
        let checked = if identity.revoked_since(self.relied_identity.seq) {
            0
        } else {
            checked
        };

        for commit in self.applied.iter().chain(staged).skip(checked) {
            identity.check_writer(
                SUBJECT,
                commit.seq,
                commit.author.device_id,
                self.space_id,
                |cutoff| cutoff.last_feed_seq,
            )?;
        }

        for cutoff in identity.cutoffs_of(self.space_id) {
            let seq = cutoff.last_feed_seq;

            if seq > checked as u64
                && self
                    .commit_at(seq, staged)
                    .is_some_and(|commit| commit.hash != cutoff.last_feed_head)
            {
                return Err(Error::CutoffHashMismatch {
                    subject: SUBJECT,
                    seq,
                });
            }
        }

        Ok(())
    }

    fn commit_at<'a>(&'a self, seq: u64, staged: &'a [AppliedCommit]) -> Option<&'a AppliedCommit> {
        let index = usize::try_from(seq.checked_sub(1)?).ok()?;

        match index.checked_sub(self.applied.len()) {
            Some(above) => staged.get(above),
            None => self.applied.get(index),
        }
    }

    pub fn head(&self) -> Head {
        self.applied.last().map_or(
            Head {
                seq: 0,
                hash: Hash::ZERO,
            },
            |commit| Head {
                seq: commit.seq,
                hash: commit.hash,
            },
        )
    }

    /// Rejects a feed paired with the chain of another space, or of a space of
    /// another account under the same id.
    pub(crate) fn check_space(&self, space: &SpaceChain) -> Result<(), Error> {
        if self.space_id != space.space_id() {
            return Err(Error::OtherSpace {
                expected: space.space_id(),
                found: self.space_id,
            });
        }

        if self.member != space.member() {
            return Err(Error::OtherAccount {
                expected: space.member(),
                found: self.member,
            });
        }

        Ok(())
    }

    /// The hash of the commit at `seq`. `seq` 0 is the head of an empty feed.
    pub fn hash_at(&self, seq: u64) -> Option<Hash> {
        if seq == 0 {
            return Some(Hash::ZERO);
        }

        self.commit_at(seq, &[]).map(|commit| commit.hash)
    }

    /// The commits applied; the one at `seq` is at index `seq - 1`.
    pub fn applied(&self) -> &[AppliedCommit] {
        &self.applied
    }

    pub fn record(&self, record_id: &RecordId) -> Option<RecordState> {
        self.records.get(record_id).copied()
    }
}

/// The server's rule, on a commit whose space position passed check 3.
fn check_at_space_head(commit: &Commit, space: &SpaceChain) -> Result<(), Error> {
    let head = space.head().seq;

    if commit.space_seq != head {
        return Err(Error::SpaceSeqNotHead {
            seq: commit.seq,
            space_seq: commit.space_seq,
            head,
        });
    }

    Ok(())
}

/// The server's other rule: a revoked device holds every key introduced before
/// its revocation. Expects the envelopes to have been checked, so the commit
/// seals under the newest records key at its `space_seq`.
fn check_key_after_revocations(
    commit: &Commit,
    space: &SpaceChain,
    identity: &IdentityChain,
) -> Result<(), Error> {
    let Some(revocation_seq) = identity.newest_revocation_seq() else {
        return Ok(());
    };
    let Some(key_id) = space.newest_records_key(commit.space_seq) else {
        return Ok(());
    };

    if space
        .introducing_identity_seq(&key_id)
        .is_some_and(|identity_seq| identity_seq < revocation_seq)
    {
        return Err(Error::KeyPredatesRevocation {
            seq: commit.seq,
            key_id,
            revocation_seq,
        });
    }

    Ok(())
}

/// Check 1.
fn check_link(commit: &Commit, last: Option<&AppliedCommit>) -> Result<(), Error> {
    let (seq, hash) = last.map_or((0, Hash::ZERO), |last| (last.seq, last.hash));

    if commit.seq != seq + 1 {
        return Err(Error::NotNext {
            subject: SUBJECT,
            expected: seq + 1,
            found: commit.seq,
        });
    }

    if commit.prev != hash {
        return Err(Error::PrevMismatch {
            subject: SUBJECT,
            seq: commit.seq,
        });
    }

    Ok(())
}

/// Check 2. Returns the key of the authoring device.
fn check_author(
    commit: &Commit,
    last: Option<&AppliedCommit>,
    space: &SpaceChain,
    identity: &IdentityChain,
) -> Result<PublicKey, Error> {
    let seq = commit.seq;
    let account_id = commit.author.account_id;

    if account_id != space.member() {
        return Err(Error::ForeignAccount {
            subject: SUBJECT,
            seq,
            account_id,
        });
    }

    let public = identity.verify_author(SUBJECT, seq, &commit.author)?;

    if last.is_some_and(|last| commit.author.identity_seq < last.author.identity_seq) {
        return Err(Error::IdentitySeqWentBack {
            subject: SUBJECT,
            seq,
        });
    }

    Ok(public)
}

/// Check 3.
fn check_space_position(
    commit: &Commit,
    last: Option<&AppliedCommit>,
    space: &SpaceChain,
) -> Result<(), Error> {
    let seq = commit.seq;
    let space_seq = commit.space_seq;

    if last.is_some_and(|last| space_seq < last.space_seq) {
        return Err(Error::SpaceSeqWentBack { seq });
    }

    match space.hash_at(space_seq) {
        None => {
            return Err(Error::UnknownSpaceSeq {
                subject: SUBJECT,
                seq,
                space_seq,
            });
        }
        Some(hash) if hash != commit.space_head => {
            return Err(Error::SpaceHeadMismatch {
                subject: SUBJECT,
                seq,
                space_seq,
            });
        }
        Some(_) => {}
    }

    if !space.has_record_ids_key(space_seq) {
        return Err(Error::RecordIdsKeyMissing { seq, space_seq });
    }

    Ok(())
}

#[cfg(test)]
mod tests;
