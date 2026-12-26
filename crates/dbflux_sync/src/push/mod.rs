//! The order in which local changes go up.

use dbflux_storage::PendingChange;

/// The changes to push, in two parts. A commit of `then` is built only once
/// `first` is stored: a snippet renamed here because of a new one has to reach
/// the other devices before the one that has its prefix.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PushOrder {
    /// Of records the feed already has.
    pub first: Vec<PendingChange>,
    /// Of records that are new to the feed.
    pub then: Vec<PendingChange>,
}

pub fn push_order(pending: &[PendingChange]) -> PushOrder {
    let (then, first) = pending
        .iter()
        .cloned()
        .partition(|change| change.synced_version == 0);

    PushOrder { first, then }
}

#[cfg(test)]
mod tests;
