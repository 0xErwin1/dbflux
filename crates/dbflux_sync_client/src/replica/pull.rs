//! One pull: everything up to the heads the server gave, verified, then stored
//! at once.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_sync_protocol::{Head, IdentityEntry, SpaceHeads, SpaceId};
use dbflux_sync_verify::{Error, Revocation};

use super::{
    AnchorError, Bound, Replica,
    budget::Meter,
    paging::{next_page, read_pages},
};
use crate::{
    client::Heads,
    copy::{Broken, Chain, CopyStore, Messages, SpaceMessages, StoreError, Verified},
    error::{ApiError, Refusal, ServerFault},
    session::Session,
};

/// The most a server holds of each: what heads above these name is never asked
/// for. An identity chain takes 1 000 entries and then one revocation per device.
const MAX_IDENTITY_ENTRIES: u64 = 2_000;
const MAX_SPACE_ENTRIES: u64 = 1_000;
/// Above what an operator can raise a space to, with the reserve of its rewrites
/// and deletions.
const MAX_COMMITS: u64 = 100_000;
/// Spaces of one account, by the protocol.
const MAX_SPACES: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Pulled {
    /// The copy holds everything up to the heads the server gave.
    Synced,
    /// The identity chain, verified here, revokes this device. Nothing else of
    /// the account is read any more.
    Revoked(Revocation),
}

/// A pull that applied nothing.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PullError {
    #[error(transparent)]
    Api(#[from] ApiError),
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The server holds less than the copy accepted from it before.
    #[error("the server is behind on {0:?}")]
    Behind(Chain),
    /// The server gives something else at a position already accepted, or heads
    /// that its messages do not reach.
    #[error("the server contradicts what it said of {0:?}")]
    Contradiction(Chain),
    /// The copy is empty and was opened without an [`Anchor`].
    #[error("an empty copy takes nothing without an anchor")]
    NoAnchor,
    /// Nothing was stored.
    #[error(transparent)]
    Anchor(#[from] AnchorError),
    /// The pull was stopped at one of its bounds. Nothing was stored.
    #[error("the pull was stopped at its bound of {0:?}, nothing was stored")]
    OverBudget(Bound),
    #[error("the server showed what breaks a rule: {0}")]
    Refused(#[from] Broken),
}

fn beyond_the_api() -> PullError {
    ApiError::Server(ServerFault::Unexpected).into()
}

impl<S: CopyStore> Replica<S> {
    /// Takes what the server has beyond the copy, or nothing at all. A pull
    /// that ends well has found the store still holding what this replica read
    /// from it. After [`StoreError::Changed`] another writer was first: open the
    /// copy again.
    pub fn pull(&mut self, session: &mut Session) -> Result<Pulled, PullError> {
        if let Some(revocation) = self.revocation() {
            let revocation = revocation.clone();
            self.store.append(&self.marks, &Messages::default())?;
            return Ok(Pulled::Revoked(revocation));
        }
        if self.held.identity.is_none() && self.anchor.is_none() {
            return Err(PullError::NoAnchor);
        }

        let mut meter = Meter::new(self.budget);
        let heads = match session.heads() {
            Ok(heads) => heads,
            Err(error @ ApiError::Refused(Refusal::NotAllowed)) => {
                return self.ask_why_not_allowed(session, meter, error);
            }
            Err(error) => return Err(error.into()),
        };
        self.check_heads(&heads)?;

        let mut next = self.held.clone();
        let identity = read_pages(
            &mut meter,
            Chain::Identity,
            self.marks.identity,
            heads.identity_head.seq,
            |after| session.identity_entries(after),
            |page| {
                next.extend_identity(page)
                    .map_err(|broken| self.judge(broken))
            },
        )?;
        let mut added = Messages {
            identity,
            spaces: BTreeMap::new(),
        };
        next.check_device(&self.device)?;
        reaches(
            Chain::Identity,
            heads.identity_head,
            next.identity
                .as_ref()
                .and_then(|identity| identity.hash_at(heads.identity_head.seq)),
        )?;

        if next.revocation(&self.device.device_id).is_some() {
            return self.accept_revocation(next, added);
        }

        for space in &heads.spaces {
            let messages = self.read_space(session, &mut meter, &mut next, space)?;
            added.spaces.insert(space.space_id, messages);
        }

        self.check_cutoff_spaces(&next, &added.identity)?;
        check_reached(&next, &heads)?;
        self.keep(next, added)?;

        Ok(Pulled::Synced)
    }

    /// Nothing the copy holds may be missing from the heads, or differ there.
    fn check_heads(&self, heads: &Heads) -> Result<(), PullError> {
        let mut listed = BTreeSet::new();
        let beyond = heads.identity_head.seq > MAX_IDENTITY_ENTRIES
            || heads.spaces.len() > MAX_SPACES
            || heads.spaces.iter().any(|space| {
                !listed.insert(space.space_id)
                    || space.space_head.seq > MAX_SPACE_ENTRIES
                    || space.feed_head.seq > MAX_COMMITS
            });

        if beyond {
            return Err(beyond_the_api());
        }

        if let Some(identity) = &self.held.identity {
            never_back(
                Chain::Identity,
                identity.head(),
                heads.identity_head,
                |seq| identity.hash_at(seq),
            )?;
        }

        for (space_id, held) in &self.held.spaces {
            let theirs = heads
                .spaces
                .iter()
                .find(|space| space.space_id == *space_id)
                .ok_or(PullError::Behind(Chain::Space(*space_id)))?;
            never_back(
                Chain::Space(*space_id),
                held.chain.head(),
                theirs.space_head,
                |seq| held.chain.hash_at(seq),
            )?;
            never_back(
                Chain::Feed(*space_id),
                held.feed.head(),
                theirs.feed_head,
                |seq| held.feed.hash_at(seq),
            )?;
        }

        Ok(())
    }

    /// The space chain to its head, then the feed to its head.
    fn read_space(
        &self,
        session: &mut Session,
        meter: &mut Meter,
        next: &mut Verified,
        heads: &SpaceHeads,
    ) -> Result<SpaceMessages, PullError> {
        let space_id = heads.space_id;
        let (entries_held, commits_held) = self
            .marks
            .spaces
            .get(&space_id)
            .copied()
            .unwrap_or_default();

        let entries = read_pages(
            meter,
            Chain::Space(space_id),
            entries_held,
            heads.space_head.seq,
            |after| session.space_entries(space_id, after),
            |page| {
                next.extend_entries(space_id, page)
                    .map_err(|broken| self.judge(broken))
            },
        )?;
        next.finish_chain(space_id)
            .map_err(|broken| self.judge(broken))?;

        let commits = read_pages(
            meter,
            Chain::Feed(space_id),
            commits_held,
            heads.feed_head.seq,
            |after| session.commits(space_id, after),
            |page| {
                next.extend_commits(space_id, page)
                    .map_err(|broken| self.judge(broken))
            },
        )?;
        next.finish_feed(space_id)
            .map_err(|broken| self.judge(broken))?;

        Ok(SpaceMessages { entries, commits })
    }

    /// A first new message that does not link to the last one held is another
    /// history, not a broken rule.
    fn judge(&self, broken: Broken) -> PullError {
        let Error::PrevMismatch { seq, .. } = broken.cause else {
            return broken.into();
        };
        let space = |space_id: SpaceId| {
            self.marks
                .spaces
                .get(&space_id)
                .copied()
                .unwrap_or_default()
        };
        let held = match broken.chain {
            Chain::Identity => self.marks.identity,
            Chain::Space(space_id) => space(space_id).0,
            Chain::Feed(space_id) => space(space_id).1,
        };

        if held > 0 && seq == held + 1 {
            PullError::Contradiction(broken.chain)
        } else {
            broken.into()
        }
    }

    fn check_cutoff_spaces(
        &self,
        next: &Verified,
        identity: &[IdentityEntry],
    ) -> Result<(), PullError> {
        next.check_cutoff_spaces(identity)
            .map_err(|broken| PullError::Behind(broken.chain))
    }

    fn keep(&mut self, next: Verified, added: Messages) -> Result<(), PullError> {
        // Here, so that nothing reaches the store of an empty copy unchecked.
        if self.held.identity.is_none() {
            let anchor = self.anchor.as_ref().ok_or(PullError::NoAnchor)?;
            anchor.check(&self.device, added.identity.first(), &next)?;
        }

        // Also with nothing to add: the store compares the marks either way.
        self.store.append(&self.marks, &added)?;

        self.marks.identity += added.identity.len() as u64;
        for (space_id, space) in &added.spaces {
            let held = self.marks.spaces.entry(*space_id).or_default();
            held.0 += space.entries.len() as u64;
            held.1 += space.commits.len() as u64;
        }
        self.held = next;
        Ok(())
    }

    /// Only the identity entries are kept: the revoked device reads nothing
    /// else, so it cannot reach the cutoffs on its spaces.
    fn accept_revocation(&mut self, next: Verified, added: Messages) -> Result<Pulled, PullError> {
        let revocation = next.revocation(&self.device.device_id).cloned();
        self.keep(next, added)?;

        revocation.map(Pulled::Revoked).ok_or_else(beyond_the_api)
    }

    /// A revoked device may only read the identity chain, which says why. The
    /// server's refusal alone says nothing.
    fn ask_why_not_allowed(
        &mut self,
        session: &mut Session,
        mut meter: Meter,
        refusal: ApiError,
    ) -> Result<Pulled, PullError> {
        let mut next = self.held.clone();
        let mut added = Messages::default();
        let mut after = self.marks.identity;

        while after < MAX_IDENTITY_ENTRIES {
            let page = next_page(
                &mut meter,
                Chain::Identity,
                after,
                MAX_IDENTITY_ENTRIES,
                |after| session.identity_entries(after),
            )?;
            if page.is_empty() {
                break;
            }
            next.extend_identity(&page)
                .map_err(|broken| self.judge(broken))?;
            after += page.len() as u64;
            added.identity.extend(page);
        }

        if next.revocation(&self.device.device_id).is_none() {
            return Err(refusal.into());
        }

        next.check_device(&self.device)?;
        self.accept_revocation(next, added)
    }
}

/// A head the server gives for a chain must not be behind the one held.
fn never_back(
    chain: Chain,
    held: Head,
    theirs: Head,
    hash_at: impl Fn(u64) -> Option<dbflux_sync_protocol::Hash>,
) -> Result<(), PullError> {
    if theirs.seq > held.seq {
        return Ok(());
    }

    if hash_at(theirs.seq) != Some(theirs.hash) {
        return Err(PullError::Contradiction(chain));
    }

    if theirs.seq < held.seq {
        return Err(PullError::Behind(chain));
    }

    Ok(())
}

fn reaches(
    chain: Chain,
    head: Head,
    hash: Option<dbflux_sync_protocol::Hash>,
) -> Result<(), PullError> {
    if hash != Some(head.hash) {
        return Err(PullError::Contradiction(chain));
    }

    Ok(())
}

/// Each space ends exactly where the server said it does.
fn check_reached(next: &Verified, heads: &Heads) -> Result<(), PullError> {
    for theirs in &heads.spaces {
        let space_id = theirs.space_id;
        let space = next.spaces.get(&space_id);

        reaches(
            Chain::Space(space_id),
            theirs.space_head,
            space.and_then(|space| space.chain.hash_at(theirs.space_head.seq)),
        )?;
        reaches(
            Chain::Feed(space_id),
            theirs.feed_head,
            space.and_then(|space| space.feed.hash_at(theirs.feed_head.seq)),
        )?;
    }

    Ok(())
}
