//! The one path by which messages enter a copy, from the store or from a server.

use std::collections::{BTreeMap, BTreeSet};

use dbflux_sync_protocol::{
    AccountId, Commit, DeviceEntry, DeviceId, IdentityEntry, IdentityOp, RecordId, SpaceEntry,
    SpaceId,
};
use dbflux_sync_verify::{Error, Feed, IdentityChain, Revocation, SpaceChain};

use super::{Broken, Chain, Messages, SpaceMessages};

#[derive(Clone)]
pub(crate) struct Space {
    pub(crate) chain: SpaceChain,
    pub(crate) feed: Feed,
    /// Every record the feed has a version of.
    pub(crate) records: BTreeSet<RecordId>,
    /// The time each commit of the feed says, by its seq: informational.
    pub(crate) written_at: Vec<i64>,
}

/// The states the messages of a copy verify to.
#[derive(Clone)]
pub(crate) struct Verified {
    pub(crate) account_id: AccountId,
    pub(crate) identity: Option<IdentityChain>,
    pub(crate) spaces: BTreeMap<SpaceId, Space>,
}

/// A space without the entry that creates it.
fn no_entries() -> Error {
    Error::NotNext {
        subject: dbflux_sync_verify::Subject::SpaceEntry,
        expected: 1,
        found: 0,
    }
}

fn broken(chain: Chain) -> impl Fn(Error) -> Broken {
    move |cause| Broken { chain, cause }
}

impl Verified {
    pub(crate) fn new(account_id: AccountId) -> Self {
        Self {
            account_id,
            identity: None,
            spaces: BTreeMap::new(),
        }
    }

    /// Verifies a saved copy from its first message.
    ///
    /// A revoked device keeps the spaces as they were before it learned of it,
    /// below the cutoffs it can no longer reach: those are verified with the
    /// identity chain as far as their messages name it.
    pub(crate) fn replay(
        account_id: AccountId,
        device: &DeviceEntry,
        saved: &Messages,
    ) -> Result<Self, Broken> {
        let mut verified = Self::new(account_id);
        let revoked = saved.identity.iter().any(|entry| {
            matches!(entry.op, IdentityOp::RevokeDevice { device_id, .. }
                if device_id == device.device_id)
        });
        let first = if revoked {
            named_identity_length(saved)
        } else {
            saved.identity.len()
        };
        let (first, rest) = saved.identity.split_at(first.min(saved.identity.len()));

        verified.extend_identity(first)?;
        verified.extend_spaces(&saved.spaces)?;

        if !revoked {
            verified.check_cutoff_spaces(&saved.identity)?;
        }

        verified.extend_identity(rest)?;

        if verified.identity.is_some() {
            verified.check_device(device)?;
        }

        Ok(verified)
    }

    pub(crate) fn extend_identity(&mut self, entries: &[IdentityEntry]) -> Result<(), Broken> {
        for entry in entries {
            match &mut self.identity {
                Some(identity) => identity.extend(entry),
                None => IdentityChain::genesis(self.account_id, entry)
                    .map(|identity| self.identity = Some(identity)),
            }
            .map_err(broken(Chain::Identity))?;
        }

        Ok(())
    }

    /// The chain names this device with exactly the keys it holds.
    pub(crate) fn check_device(&self, device: &DeviceEntry) -> Result<(), Broken> {
        let named = self
            .identity
            .as_ref()
            .and_then(|identity| identity.device_entry(&device.device_id));

        if named != Some(device) {
            return Err(broken(Chain::Identity)(Error::JoinDeviceMismatch {
                device_id: device.device_id,
            }));
        }

        Ok(())
    }

    /// A saved space, or all of one: the chain, then the feed.
    fn extend_spaces(&mut self, saved: &BTreeMap<SpaceId, SpaceMessages>) -> Result<(), Broken> {
        for (&space_id, messages) in saved {
            if messages.entries.is_empty() {
                return Err(broken(Chain::Space(space_id))(no_entries()));
            }
            self.extend_entries(space_id, &messages.entries)?;
            self.finish_chain(space_id)?;
            self.extend_commits(space_id, &messages.commits)?;
            self.finish_feed(space_id)?;
        }

        Ok(())
    }

    /// One page of a space chain. A cutoff above it is not reached yet: see
    /// [`Verified::finish_chain`].
    pub(crate) fn extend_entries(
        &mut self,
        space_id: SpaceId,
        entries: &[SpaceEntry],
    ) -> Result<(), Broken> {
        let chain = broken(Chain::Space(space_id));
        let identity = self.identity.as_ref().ok_or_else(|| chain(no_entries()))?;

        match self.spaces.get_mut(&space_id) {
            Some(space) => space.chain.extend_page(entries, identity),
            None => SpaceChain::open_page(space_id, entries, identity).map(|opened| {
                let feed = Feed::new(&opened);
                self.spaces.insert(
                    space_id,
                    Space {
                        chain: opened,
                        feed,
                        records: BTreeSet::new(),
                        written_at: Vec::new(),
                    },
                );
            }),
        }
        .map_err(chain)
    }

    /// After the last page of a space chain, also one with no new entries: it is
    /// judged against the whole identity chain, so a revocation reaches all. A
    /// space the server listed without any entry is left out, and its head is
    /// then not reached.
    pub(crate) fn finish_chain(&mut self, space_id: SpaceId) -> Result<(), Broken> {
        let (Some(space), Some(identity)) = (self.spaces.get_mut(&space_id), &self.identity) else {
            return Ok(());
        };

        space
            .chain
            .extend(&[], identity)
            .map_err(broken(Chain::Space(space_id)))
    }

    /// One page of a feed, once the space chain is finished.
    pub(crate) fn extend_commits(
        &mut self,
        space_id: SpaceId,
        commits: &[Commit],
    ) -> Result<(), Broken> {
        let feed = broken(Chain::Feed(space_id));
        let (Some(space), Some(identity)) = (self.spaces.get_mut(&space_id), &self.identity) else {
            return Err(feed(no_entries()));
        };

        space
            .feed
            .apply_page(commits, &space.chain, identity)
            .map_err(feed)?;
        space
            .written_at
            .extend(commits.iter().map(|commit| commit.created_at_ms));
        space.records.extend(
            commits
                .iter()
                .flat_map(|commit| &commit.records)
                .map(|reference| reference.record_id),
        );

        Ok(())
    }

    /// After the last page of a feed: every cutoff must be reached.
    pub(crate) fn finish_feed(&mut self, space_id: SpaceId) -> Result<(), Broken> {
        let (Some(space), Some(identity)) = (self.spaces.get_mut(&space_id), &self.identity) else {
            return Ok(());
        };

        space
            .feed
            .apply(&[], &space.chain, identity)
            .map_err(broken(Chain::Feed(space_id)))
    }

    /// A revocation names a cutoff for every space of the account, so each one
    /// it names is in the copy. One that is not was left out.
    pub(crate) fn check_cutoff_spaces(&self, entries: &[IdentityEntry]) -> Result<(), Broken> {
        let missing = entries
            .iter()
            .filter_map(|entry| match &entry.op {
                IdentityOp::RevokeDevice { cutoffs, .. } => Some(cutoffs),
                _ => None,
            })
            .flatten()
            .find(|cutoff| !self.spaces.contains_key(&cutoff.space_id));

        match missing {
            Some(cutoff) => Err(broken(Chain::Space(cutoff.space_id))(
                Error::CutoffNotReached {
                    subject: dbflux_sync_verify::Subject::SpaceEntry,
                    seq: cutoff.last_space_seq,
                    head: 0,
                },
            )),
            None => Ok(()),
        }
    }

    pub(crate) fn revocation(&self, device_id: &DeviceId) -> Option<&Revocation> {
        self.identity.as_ref()?.revocation(device_id)
    }
}

/// How much of the identity chain the saved space messages name.
fn named_identity_length(saved: &Messages) -> usize {
    saved
        .spaces
        .values()
        .flat_map(|space| {
            let entries = space.entries.iter().map(|entry| entry.author.identity_seq);
            let commits = space
                .commits
                .iter()
                .map(|commit| commit.author.identity_seq);
            entries.chain(commits)
        })
        .max()
        .map_or(1, |seq| usize::try_from(seq).unwrap_or(usize::MAX))
}
