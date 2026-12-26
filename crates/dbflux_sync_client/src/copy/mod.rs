//! The signed messages a client accepted, and the rules they verify by.

mod verified;

use std::collections::BTreeMap;

use dbflux_sync_protocol::{Commit, IdentityEntry, SpaceEntry, SpaceId};

pub(crate) use verified::Verified;

/// Signed messages, each list in `seq` order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Messages {
    pub identity: Vec<IdentityEntry>,
    pub spaces: BTreeMap<SpaceId, SpaceMessages>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpaceMessages {
    pub entries: Vec<SpaceEntry>,
    pub commits: Vec<Commit>,
}

/// How many messages of each list a copy holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Marks {
    pub identity: u64,
    /// Space entries and commits of each space.
    pub spaces: BTreeMap<SpaceId, (u64, u64)>,
}

impl Messages {
    pub fn marks(&self) -> Marks {
        let spaces = self
            .spaces
            .iter()
            .map(|(space_id, space)| {
                let counts = (space.entries.len() as u64, space.commits.len() as u64);
                (*space_id, counts)
            })
            .collect();

        Marks {
            identity: self.identity.len() as u64,
            spaces,
        }
    }

    /// Appends each list of `added` to the same list of `self`.
    pub fn append(&mut self, added: &Messages) {
        self.identity.extend_from_slice(&added.identity);

        for (space_id, space) in &added.spaces {
            let held = self.spaces.entry(*space_id).or_default();
            held.entries.extend_from_slice(&space.entries);
            held.commits.extend_from_slice(&space.commits);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// The store no longer holds what `append` named: another writer was first.
    /// A replica that got it from its copy is behind it: open it again.
    #[error("the store changed since it was read")]
    Changed,
    #[error("the copy could not be read or written: {0}")]
    Failed(String),
    /// What is stored is damaged or was written by a newer build: trying again
    /// reads the same.
    #[error("this build cannot read what is stored: {0}")]
    Unreadable(String),
}

/// Where the copy is kept.
pub trait CopyStore {
    /// Everything appended so far.
    fn load(&self) -> Result<Messages, StoreError>;

    /// Appends what one pull accepted, all of it or nothing. It fails with
    /// [`StoreError::Changed`] unless the store holds exactly `base`, checked in
    /// the same transaction as the writes. Every pull that ends well calls it,
    /// also with nothing to add, and relies on that comparison.
    fn append(&self, base: &Marks, added: &Messages) -> Result<(), StoreError>;

    /// Removes every message, all of it or nothing. A flow that is dropped runs
    /// it, so that the next one starts from an empty copy. It runs on the copy
    /// of a member only when the device leaves the account: see
    /// [`leave`](crate::flow::leave).
    fn clear(&self) -> Result<(), StoreError>;
}

/// The chain or feed something was found in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Chain {
    Identity,
    Space(SpaceId),
    Feed(SpaceId),
}

/// A message that breaks a rule of the verifier.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{chain:?}: {cause}")]
pub struct Broken {
    pub chain: Chain,
    pub cause: dbflux_sync_verify::Error,
}
