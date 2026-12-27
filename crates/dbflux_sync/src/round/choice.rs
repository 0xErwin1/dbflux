//! H1 and H3: the account's choice of kinds.

use dbflux_storage::{KindChoice, Snapshot};
use dbflux_sync_client::{
    CopyStore,
    records::{Record, Unread, Why},
};
use dbflux_sync_protocol::RecordId;

use super::{PASSES, RoundError, Run, again_for_keys};
use crate::choice::{KindStep, Preferences};
use crate::plan::{AccountChoice, Incoming, Local, Notice, plan};

impl<S: CopyStore> Run<'_, S> {
    /// Asks the choice the account has now, at a head no older than the copy's,
    /// and follows a newer one. The caller has pulled.
    pub(super) fn ask_choice(&mut self) -> Result<(), RoundError> {
        self.choice_withheld = false;
        let Some(record_id) = self.choice_id else {
            return Ok(());
        };
        // Only this tells an account without a choice from a server that
        // withholds it.
        let in_feed = self
            .replica
            .space(&self.space_id)
            .is_some_and(|(_, feed)| feed.record(&record_id).is_some());
        if !in_feed {
            self.choice_version = 0;
            self.choice_understood = true;
            self.account = None;
            return Ok(());
        }

        let (records, unread) = self.choice_record(record_id)?;
        self.choice_withheld = unread.iter().any(|one| one.why == Why::Withheld);
        // Not a choice that cannot be read: the next call reads it.
        self.choice_rewritten = unread.iter().any(|one| one.why == Why::WrittenMeanwhile);
        if self.choice_rewritten {
            self.choice_understood = false;
            self.unread.remove(&record_id.to_string());
            return Ok(());
        }
        self.choice_version = self.feed_choice_version();
        // Before the choice is followed: a commit of this device may have
        // carried it.
        self.settle()?;
        let enabled = self.tracking.enabled()?;
        let stored = self.tracking.preferences()?;
        let space_id = self.space_id.to_string();
        let answer = plan(
            &Incoming {
                space_id: &space_id,
                records: &records,
                unread: &unread,
                position: 0,
                choice_understood: true,
            },
            &Local {
                snapshot: &Snapshot::default(),
                enabled: &enabled,
                preferences: stored.as_ref(),
                device_name: self.device_name,
            },
            &mut *self.new_id,
        )?;

        // What is told of this record is why it cannot be used.
        self.choice_understood = answer.notices.is_empty();
        self.unread.remove(&record_id.to_string());
        for notice in answer.notices {
            if let Notice::Unread { record_id, .. } | Notice::NotUnderstood { record_id, .. } =
                &notice
            {
                self.unread.insert(record_id.clone(), notice);
            }
        }
        if !self.choice_understood {
            return Ok(());
        }

        match answer.account {
            Some(account) => self.follow(account)?,
            None => {
                // Not newer than what is saved, which another build may have
                // written.
                let saved = stored.as_ref().map(Preferences::from_saved).transpose();
                match saved {
                    Ok(saved) => self.account = saved,
                    Err(_) => self.choice_understood = false,
                }
            }
        }

        Ok(())
    }

    /// The record of the choice, asked again while another device is writing
    /// it, a few times.
    pub(super) fn choice_record(
        &mut self,
        record_id: RecordId,
    ) -> Result<(Vec<Record>, Vec<Unread>), RoundError> {
        let mut asks = PASSES;
        loop {
            let (records, unread) =
                again_for_keys(|| self.records.again(self.replica, self.session, &[record_id]))?;
            asks -= 1;
            if asks == 0 || unread.iter().all(|one| one.why != Why::WrittenMeanwhile) {
                return Ok((records, unread));
            }
        }
    }

    /// Whether the last pull brought a choice that was not asked yet. It costs
    /// no request.
    pub(super) fn choice_moved(&self) -> bool {
        self.feed_choice_version() > self.choice_version
    }

    fn feed_choice_version(&self) -> u64 {
        self.choice_id
            .and_then(|record_id| {
                let (_, feed) = self.replica.space(&self.space_id)?;
                feed.record(&record_id)
            })
            .map_or(0, |state| state.version)
    }

    /// Saves a newer choice with the kinds it turns off, in one write.
    fn follow(&mut self, account: AccountChoice) -> Result<(), RoundError> {
        // A deletion goes on while the account says what it said when this
        // device started it, also when the other kind changed.
        let saved = self.tracking.preferences()?;
        let saved = saved
            .as_ref()
            .and_then(|saved| Preferences::from_saved(saved).ok());
        let mut deleting = self.deleting()?;
        deleting.retain(|kind| {
            saved.is_some_and(|saved| saved.of(*kind) == account.preferences.of(*kind))
        });
        let choices: Vec<KindChoice> = account
            .steps
            .iter()
            .filter(|(kind, step)| *step == KindStep::TurnOff && !deleting.contains(kind))
            .map(|(collection, _)| KindChoice::Disable {
                collection: *collection,
            })
            .collect();
        self.tracking
            .choose(&self.space_id.to_string(), &choices, Some(account.record))?;
        self.account = Some(account.preferences);

        Ok(())
    }
}
