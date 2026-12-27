//! Changes, built into commits and sent.

use std::{collections::BTreeMap, fmt};

use dbflux_sync_crypto::{DeviceKeys, RecordDraft};
use dbflux_sync_protocol::{
    CommitPush, Hash, KeyId, KeyPurpose, RecordEnvelope, RecordHeader, RecordId, SpaceId,
    limits::MAX_RECORDS_PER_COMMIT,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{Change, Records, Why};
use crate::{
    copy::CopyStore,
    error::{ApiError, Moved, Refusal, ServerFault},
    flow::{
        FlowError, Host, LostKey,
        build::{author, commit_push, push_bytes, signed_record},
        pull,
        wrap::Held,
    },
    replica::{IDS_PER_REQUEST, Replica},
    session::Session,
};

/// Why a change does not go. Nothing of it was sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotSent {
    /// The record has another version than the change is based on.
    Conflict { current: u64, record_id: RecordId },
    /// Sealed, it is over the limit of a record.
    TooLarge,
    /// The current version was not opened here, so it is not written over.
    Unreadable(Why),
    /// The current version has a newer format than the change, which would
    /// undo what it does not know.
    NewerFormat,
}

/// A record of a commit, and the version it gets.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Carried {
    pub header: RecordHeader,
    pub version: u64,
}

/// What to save before a commit is sent.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pending {
    space_id: SpaceId,
    seq: u64,
    hash: Hash,
    records: Vec<Carried>,
}

impl fmt::Debug for Pending {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Pending")
            .field("seq", &self.seq)
            .field("records", &self.records.len())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Landed {
    Stored,
    Never,
    NotYet,
}

impl Pending {
    pub fn records(&self) -> &[Carried] {
        &self.records
    }

    /// Whether the feed of the last pull holds this commit.
    pub fn landed<S: CopyStore>(&self, replica: &Replica<S>) -> Landed {
        let held = replica
            .space(&self.space_id)
            .and_then(|(_, feed)| feed.hash_at(self.seq));

        match held {
            Some(hash) if hash == self.hash => Landed::Stored,
            Some(_) => Landed::Never,
            None => Landed::NotYet,
        }
    }
}

/// What a commit takes so far.
#[derive(Default)]
struct Draft {
    envelopes: Vec<RecordEnvelope>,
    carried: Vec<Carried>,
    changes: Vec<usize>,
    size: usize,
    /// A commit deletes only, or deletes nothing: a full space takes deletions
    /// that are on their own.
    deletes: Option<bool>,
}

/// The format of each current version that was asked for, 0 for a deletion,
/// which any format may write over.
type Current = BTreeMap<RecordId, Result<u32, Why>>;

/// A change and what the feed says of its record.
struct Placed<'a> {
    at: usize,
    change: &'a Change,
    record_id: RecordId,
    version: u64,
}

/// A commit that is built and not sent.
pub struct Outgoing {
    pending: Pending,
    push: CommitPush,
    changes: Vec<usize>,
    /// Bytes of its envelopes.
    size: usize,
}

impl Outgoing {
    pub fn pending(&self) -> &Pending {
        &self.pending
    }

    /// The changes it carries, by their place in what was prepared.
    pub fn changes(&self) -> &[usize] {
        &self.changes
    }
}

impl fmt::Debug for Outgoing {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Outgoing").finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct Prepared {
    /// By their place in what was given.
    pub refused: Vec<(usize, NotSent)>,
    /// `None` if nothing is left to send.
    pub commit: Option<Outgoing>,
}

impl Records {
    /// Builds at most one commit of `changes`, from the first one on: up to 256
    /// records and what the server takes in one push. Changes it neither
    /// carries nor refuses are for the next call. Nothing is built if this
    /// device is not to write now, which the error says.
    pub fn prepare<S: CopyStore>(
        &mut self,
        replica: &mut Replica<S>,
        session: &mut Session,
        changes: &[Change],
    ) -> Result<Prepared, FlowError> {
        let keys = self.host.member_keys(self.member)?;
        let (held, key_id) = self.writable(&keys, replica, session)?;
        let cipher = held
            .cipher(self.space_id, key_id)?
            .ok_or(FlowError::KeysGone)?;
        let placed = self.placed(replica, &held, changes)?;
        let current = self.current(replica, session, &held, &placed)?;
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let mut refused = Vec::new();
        let mut draft = Draft::default();

        for Placed {
            at,
            change,
            record_id,
            version,
        } in placed
        {
            let deletes = change.body.is_none();
            if draft.deletes.is_some_and(|held| held != deletes) {
                break;
            }
            if draft
                .envelopes
                .iter()
                .any(|held| held.record_id == record_id)
            {
                continue;
            }
            if change.base != version {
                let conflict = NotSent::Conflict {
                    current: version,
                    record_id,
                };
                refused.push((at, conflict));
                continue;
            }
            if version > 0 {
                match current.get(&record_id) {
                    Some(Ok(format)) if *format > change.header.format => {
                        refused.push((at, NotSent::NewerFormat));
                        continue;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(why)) => {
                        refused.push((at, NotSent::Unreadable(why.clone())));
                        continue;
                    }
                    // The answer did not reach it: the next commit asks first
                    // for it.
                    None if !draft.envelopes.is_empty() || !refused.is_empty() => break,
                    None => {
                        refused.push((at, NotSent::Unreadable(Why::Withheld)));
                        continue;
                    }
                }
            }
            let unsigned = cipher.seal(RecordDraft {
                header: &change.header,
                body: change.body.as_deref().map_or(&[], Vec::as_slice),
                version: version.saturating_add(1),
                deleted: deletes,
                account_id: identity.account_id(),
                device_id: self.member.device_id,
            });
            let envelope = match unsigned {
                Ok(unsigned) => signed_record(&keys, &self.space_id, unsigned)?,
                Err(dbflux_sync_crypto::Error::RecordTooLarge { .. }) => {
                    refused.push((at, NotSent::TooLarge));
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let length = push_bytes(&envelope)?;
            let full = draft.envelopes.len() == MAX_RECORDS_PER_COMMIT
                || (!draft.envelopes.is_empty() && !self.size.takes(draft.size, length));
            if full {
                break;
            }
            draft.size += length;
            draft.deletes = Some(deletes);
            draft.changes.push(at);
            draft.carried.push(Carried {
                header: change.header.clone(),
                version: envelope.version,
            });
            draft.envelopes.push(envelope);
        }

        Ok(Prepared {
            refused,
            commit: self.outgoing(replica, &keys, draft)?,
        })
    }

    /// Sends a commit and pulls. Gives, for each change it carried, its place
    /// and the version it got.
    ///
    /// Nothing is uploaded if the commit is of another space, or if the copy
    /// and the saved state, read as they are, no longer allow it: the error
    /// [`Records::prepare`] would give, or [`ApiError::PullFirst`] if a head it
    /// was built on has been passed.
    ///
    /// After any other error the commit may be stored, whatever the server said: see
    /// [`Pending::landed`]. After [`ApiError::PullFirst`], read and then
    /// prepare again.
    pub fn send<S: CopyStore>(
        &mut self,
        outgoing: Outgoing,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<Vec<(usize, u64)>, FlowError> {
        let Outgoing {
            pending,
            push,
            changes,
            size,
        } = outgoing;
        Host::require_own(self.member, replica, session)?;
        self.still_allowed(replica, pending.space_id, &push)?;

        if let Err(error) = session.push(pending.space_id, &push) {
            self.size.shrink(&error, push.records.len(), size);
            // A revocation says why, and the pull verifies it.
            if matches!(
                error,
                ApiError::Refused(Refusal::Rejected | Refusal::NotAllowed)
            ) {
                let keys = self.host.member_keys(self.member)?;
                self.writable(&keys, replica, session)?;
            }
            return Err(error.into());
        }
        pull(replica, session)?;
        // A server that takes a commit and does not show it stored nothing.
        if pending.landed(replica) != Landed::Stored {
            return Err(ApiError::Server(ServerFault::Unexpected).into());
        }

        Ok(changes
            .into_iter()
            .zip(pending.records.iter().map(|record| record.version))
            .collect())
    }

    /// The keys to write with now and the records key to seal under: the newest
    /// one, unless a saved rotation or a revocation asks for another first.
    fn writable<S: CopyStore>(
        &self,
        keys: &DeviceKeys,
        replica: &mut Replica<S>,
        session: &mut Session,
    ) -> Result<(Held, KeyId), FlowError> {
        let held = self.pulled(keys, replica, session)?;
        let key_id = self.sealing_key(replica)?;
        let (chain, _) = replica.space(&self.space_id).ok_or(FlowError::NotMember)?;

        if held.cipher(self.space_id, key_id)?.is_none() {
            let needed = |lost: &&LostKey| {
                lost.space_id == self.space_id
                    && chain.unretired_keys().iter().any(|(held, purpose)| {
                        *held == lost.key_id
                            && (*held == key_id || *purpose == KeyPurpose::RecordIds)
                    })
            };
            let lost = held.lost.iter().filter(needed).copied().collect();
            return Err(FlowError::KeysNotHeld(lost));
        }

        Ok((held, key_id))
    }

    /// The records key to seal under, by the copy and the saved state as they
    /// are.
    fn sealing_key<S: CopyStore>(&self, replica: &Replica<S>) -> Result<KeyId, FlowError> {
        let saved = self.host.saved_for(self.member)?;
        if replica.revocation().is_some() {
            return Err(FlowError::Revoked);
        }
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let (chain, _) = replica.space(&self.space_id).ok_or(FlowError::NotMember)?;
        let revoked_at = identity.newest_revocation_seq().unwrap_or(0);
        let newest = chain.newest_records_key(chain.head().seq);

        if let (Some(rotation), Some(key_id)) = (&saved.rotation, newest)
            && rotation.replaces(self.space_id, chain, key_id, revoked_at)
        {
            return Err(FlowError::RotationPending);
        }

        newest
            .filter(|key_id| {
                chain
                    .introducing_identity_seq(key_id)
                    .is_some_and(|seq| seq >= revoked_at)
            })
            .ok_or(FlowError::RotationDue(self.space_id))
    }

    /// Whether a built commit may still be uploaded, without asking the server.
    /// A new records key is a new entry of the space chain, so the check of its
    /// head also refuses a commit sealed under a key that is no longer the one.
    fn still_allowed<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        space_id: SpaceId,
        push: &CommitPush,
    ) -> Result<(), FlowError> {
        if space_id != self.space_id {
            let other = dbflux_sync_verify::Error::OtherSpace {
                expected: self.space_id,
                found: space_id,
            };
            return Err(other.into());
        }
        self.sealing_key(replica)?;
        let (chain, feed) = replica.space(&space_id).ok_or(FlowError::NotMember)?;
        let passed = |moved, head| Err(ApiError::PullFirst { moved, head }.into());

        if push.commit.space_head != chain.head().hash {
            return passed(Moved::SpaceChain, chain.head());
        }
        if push.commit.prev != feed.head().hash {
            return passed(Moved::Appended, feed.head());
        }

        Ok(())
    }

    fn placed<'a, S: CopyStore>(
        &self,
        replica: &Replica<S>,
        held: &Held,
        changes: &'a [Change],
    ) -> Result<Vec<Placed<'a>>, FlowError> {
        let (_, feed) = replica.space(&self.space_id).ok_or(FlowError::NotMember)?;
        let ids = held.record_ids(&self.space_id).ok_or(FlowError::KeysGone)?;

        changes
            .iter()
            .enumerate()
            .map(|(at, change)| {
                let record_id = ids.record_id(&self.space_id, &change.header)?;
                let version = feed.record(&record_id).map_or(0, |state| state.version);
                Ok(Placed {
                    at,
                    change,
                    record_id,
                    version,
                })
            })
            .collect()
    }

    /// Opens the current versions that changes would write over, as far as one
    /// answer holds them: a version that was not opened here is not written
    /// over (README "Record feed", "Writing").
    fn current<S: CopyStore>(
        &self,
        replica: &mut Replica<S>,
        session: &mut Session,
        held: &Held,
        placed: &[Placed<'_>],
    ) -> Result<Current, FlowError> {
        let over: Vec<RecordId> = placed
            .iter()
            .filter(|placed| placed.version > 0 && placed.change.base == placed.version)
            .map(|placed| placed.record_id)
            .take(IDS_PER_REQUEST)
            .collect();
        let mut current = Current::new();
        if over.is_empty() {
            return Ok(current);
        }
        let answer = replica.envelope_answer(session, self.space_id, &over)?;

        for (record_id, why) in answer.unusable {
            current.insert(record_id, Err(why.into()));
        }
        for envelope in answer.accepted {
            let opened = match held.cipher(self.space_id, envelope.key_id)? {
                Some(cipher) => cipher
                    .open(&envelope)
                    .map(|opened| match envelope.deleted {
                        true => 0,
                        false => opened.header.format,
                    })
                    .map_err(|_| Why::DoesNotOpen),
                None => Err(Why::KeyNotHeld),
            };
            current.insert(envelope.record_id, opened);
        }

        Ok(current)
    }

    fn outgoing<S: CopyStore>(
        &self,
        replica: &Replica<S>,
        keys: &DeviceKeys,
        draft: Draft,
    ) -> Result<Option<Outgoing>, FlowError> {
        if draft.envelopes.is_empty() {
            return Ok(None);
        }
        let identity = replica.identity().ok_or(FlowError::NotMember)?;
        let (chain, feed) = replica.space(&self.space_id).ok_or(FlowError::NotMember)?;
        let push = commit_push(
            keys,
            &self.space_id,
            author(identity, self.member.device_id),
            chain.head(),
            feed.head(),
            draft.envelopes,
        )?;
        let input = push.commit.hash_input(&self.space_id)?;

        Ok(Some(Outgoing {
            pending: Pending {
                space_id: self.space_id,
                seq: push.commit.seq,
                hash: Hash::new(Sha256::digest(input).into()),
                records: draft.carried,
            },
            push,
            changes: draft.changes,
            size: draft.size,
        }))
    }
}
