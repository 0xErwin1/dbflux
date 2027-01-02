//! H6 and H7: how a round ends.

use dbflux_storage::{RemoteBatch, SyncCollection};
use dbflux_sync_client::CopyStore;

use super::{HeldWhy, RoundError, Run, WhyHeld, push::is_of_what_never_went_up};
use crate::choice::{KindStep, kind_steps_of};

impl<S: CopyStore> Run<'_, S> {
    /// Whether another device wrote since the feed was last read.
    pub(super) fn feed_grew(&self) -> bool {
        (self.feed_read.head + 1..=self.head()).any(|seq| !self.feed_read.own.contains(&seq))
    }

    /// Ends the first syncs the last read covered. `false`, ending none, if
    /// one is open that it did not cover: a kind was turned on since, or the
    /// feed grew. The round then goes back to the feed.
    pub(super) fn end_first_syncs(&mut self) -> Result<bool, RoundError> {
        if !self.choice_understood {
            return Ok(true);
        }
        let open: Vec<(SyncCollection, i64)> = self
            .syncing()?
            .into_iter()
            .filter(|kind| !kind.first_sync_done && !self.is_held(kind.collection))
            .map(|kind| (kind.collection, kind.generation))
            .collect();
        let from_start = &self.feed_read.from_start;
        if open.iter().any(|kind| !from_start.contains(kind))
            || (!from_start.is_empty() && self.feed_grew())
        {
            return Ok(false);
        }
        let pending = self.tracking.snapshot(&[])?.pending;
        let ready: Vec<(SyncCollection, i64)> = open
            .into_iter()
            .filter(|(collection, _)| {
                pending
                    .iter()
                    .filter(|change| change.collection == *collection)
                    // Nothing of these is to be put into the account.
                    .filter(|change| !is_of_what_never_went_up(change))
                    // What can never go up does not hold it open.
                    .all(|change| {
                        self.held_changes
                            .iter()
                            .zip(&self.round.held)
                            .any(|(held, told)| held == change && told.why != HeldWhy::Unread)
                    })
            })
            .collect();

        if !ready.is_empty() {
            self.tracking.apply(&RemoteBatch {
                space_id: self.space_id.to_string(),
                first_sync_done: ready,
                ..RemoteBatch::default()
            })?;
        }

        Ok(true)
    }

    pub(super) fn finish(&mut self, complete: bool) -> Result<(), RoundError> {
        self.settle()?;
        let deleting = self.deleting()?;
        let pending = self.tracking.snapshot(&[])?.pending;
        self.round.left = !complete
            || self.choice_rewritten
            || self
                .not_understood
                .values()
                .any(|why| *why == WhyHeld::Rewritten)
            || !deleting.is_empty()
            || !self.tracking.sent()?.is_empty()
            || pending
                .iter()
                .any(|change| !self.held_changes.contains(change));

        self.tell_choice()
    }

    /// Tells what is known of the account's choice, also when an error ended
    /// the round.
    pub(super) fn tell_choice(&mut self) -> Result<(), RoundError> {
        self.round.choice_unreadable = !self.choice_understood && !self.choice_rewritten;
        self.round.choice_withheld = !self.choice_understood && self.choice_withheld;
        if !self.choice_understood {
            return Ok(());
        }
        let enabled = self.tracking.enabled()?;
        let kinds = self.choice_kinds.clone();
        let mut waiting: Vec<SyncCollection> = kind_steps_of(&self.account, &kinds, |name| {
            enabled
                .iter()
                .find(|kind| kind.collection.name() == name)
                .map(|kind| (kind.generation, kind.first_sync_done))
        })
        .into_iter()
        .filter_map(|(name, step)| {
            (matches!(step, KindStep::FirstSync { .. })
                && !enabled.iter().any(|kind| kind.collection.name() == name))
            .then(|| {
                SyncCollection::ALL
                    .into_iter()
                    .find(|collection| collection.name() == name)
            })
            .flatten()
        })
        .collect();
        // A kind whose both boxes are off is not synced here: no first sync of
        // it is told as waiting.
        waiting.retain(|collection| !self.both_off(*collection));
        self.round.waiting = waiting;

        Ok(())
    }
}
