//! The one path by which messages enter a copy, from the store or from a server.

use std::collections::BTreeMap;

use dbflux_sync_protocol::{AccountId, DeviceEntry, DeviceId, IdentityEntry, IdentityOp, SpaceId};
use dbflux_sync_verify::{Error, Feed, IdentityChain, Revocation, SpaceChain};

use super::{Broken, Chain, Messages, SpaceMessages};

#[derive(Clone)]
pub(crate) struct Space {
    pub(crate) chain: SpaceChain,
    pub(crate) feed: Feed,
}

/// The states the messages of a copy verify to.
#[derive(Clone)]
pub(crate) struct Verified {
    pub(crate) account_id: AccountId,
    pub(crate) identity: Option<IdentityChain>,
    pub(crate) spaces: BTreeMap<SpaceId, Space>,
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

    /// Extends every space in `added`, which names all those held, also with
    /// nothing new: each is judged against the whole identity chain, so a
    /// revocation reaches all of them.
    pub(crate) fn extend_spaces(
        &mut self,
        added: &BTreeMap<SpaceId, SpaceMessages>,
    ) -> Result<(), Broken> {
        let Some(identity) = &self.identity else {
            return match added.keys().next() {
                Some(space_id) => Err(broken(Chain::Space(*space_id))(Error::NotNext {
                    subject: dbflux_sync_verify::Subject::IdentityEntry,
                    expected: 1,
                    found: 0,
                })),
                None => Ok(()),
            };
        };
        for (&space_id, messages) in added {
            let mut space = match self.spaces.remove(&space_id) {
                Some(mut space) => {
                    space
                        .chain
                        .extend(&messages.entries, identity)
                        .map_err(broken(Chain::Space(space_id)))?;
                    space
                }
                None => {
                    let chain = SpaceChain::open(space_id, &messages.entries, identity)
                        .map_err(broken(Chain::Space(space_id)))?;
                    Space {
                        feed: Feed::new(&chain),
                        chain,
                    }
                }
            };
            space
                .feed
                .apply(&messages.commits, &space.chain, identity)
                .map_err(broken(Chain::Feed(space_id)))?;
            self.spaces.insert(space_id, space);
        }

        Ok(())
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
