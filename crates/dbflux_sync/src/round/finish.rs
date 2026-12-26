//! H6 and H7: how a round ends.

use dbflux_storage::{RemoteBatch, SyncCollection};
use dbflux_sync_client::CopyStore;

use super::{HeldWhy, RoundError, Run, push::is_of_what_never_went_up};
use crate::choice::{KindStep, kind_steps};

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
            .tracking
            .enabled()?
            .into_iter()
            .filter(|kind| !kind.first_sync_done)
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
                        self.round.held.iter().any(|held| {
                            held.why != HeldWhy::Unread
                                && held.collection == change.collection
                                && held.id == change.record_id
                        })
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
        let pending = self.tracking.snapshot(&[])?.pending;
        let held = |id: &str, collection| {
            self.round
                .held
                .iter()
                .any(|held| held.id == id && held.collection == collection)
        };
        self.round.left = !complete
            || !self.tracking.sent()?.is_empty()
            || pending
                .iter()
                .any(|change| !held(&change.record_id, change.collection));

        self.tell_choice()
    }

    /// Tells what is known of the account's choice, also when an error ended
    /// the round.
    pub(super) fn tell_choice(&mut self) -> Result<(), RoundError> {
        self.round.choice_unreadable = !self.choice_understood;
        if !self.choice_understood {
            return Ok(());
        }
        let enabled = self.tracking.enabled()?;
        self.round.waiting = kind_steps(self.account.as_ref(), &enabled)
            .into_iter()
            .filter(|(collection, step)| {
                matches!(step, KindStep::FirstSync { .. })
                    && !enabled.iter().any(|kind| kind.collection == *collection)
            })
            .map(|(collection, _)| collection)
            .collect();

        Ok(())
    }
}
