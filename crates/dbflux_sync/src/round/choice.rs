//! H1 and H3: the account's choice of kinds.

use dbflux_storage::{KindChoice, PreferenceRecord, Snapshot, SyncCollection};
use dbflux_sync_client::{
    CopyStore,
    records::{Record, Unread, Why},
};
use dbflux_sync_protocol::RecordId;

use super::{PASSES, RoundError, Run, WhyHeld, again_for_keys};
use crate::body::FORMAT;
use crate::choice::{
    ChoiceRecord, Choices, KindStep, choice_records, saved_choices, saved_records,
};
use crate::plan::{AccountChoice, Incoming, Local, Notice, plan_with_kinds};

impl<S: CopyStore> Run<'_, S> {
    /// Asks the choice the account has now, at a head no older than the copy's,
    /// and follows a newer one. The caller has pulled.
    pub(super) fn ask_choice(&mut self) -> Result<(), RoundError> {
        self.choice_withheld = false;
        self.not_understood.clear();
        self.account = Choices::default();
        self.ask_record(ChoiceRecord::Shared)?;
        if !self.choice_understood {
            return Ok(());
        }
        for record in choice_records(&self.choice_kinds) {
            if !record.is_shared() {
                self.ask_record(record)?;
            }
        }
        Ok(())
    }

    fn ask_record(&mut self, record: ChoiceRecord) -> Result<(), RoundError> {
        let Some(record_id) = self.choice_ids.get(&record).copied() else {
            return Ok(());
        };
        let shared = record.is_shared();
        if !self.in_feed(record_id) {
            self.choice_versions.insert(record, 0);
            if shared {
                self.choice_understood = true;
            } else {
                self.account.apply(record, &record.missing());
            }
            return Ok(());
        }

        let (records, unread) = self.choice_record(record_id)?;
        let rewritten = unread.iter().any(|one| one.why == Why::WrittenMeanwhile);
        if shared {
            self.choice_withheld = unread.iter().any(|one| one.why == Why::Withheld);
            if rewritten {
                self.choice_rewritten = true;
                self.choice_understood = false;
                self.unread.remove(&record_id.to_string());
                return Ok(());
            }
        } else if rewritten {
            self.hold_kind_of(record, WhyHeld::Rewritten);
            // Asked at this version, so that it does not pass for a choice that
            // moved, which would stop the other kinds too.
            self.choice_versions
                .insert(record, self.feed_version(record_id));
            self.unread.remove(&record_id.to_string());
            return Ok(());
        }
        self.choice_versions
            .insert(record, self.feed_version(record_id));
        self.settle()?;
        let enabled = self.tracking.enabled()?;
        let preferences = saved_records(self.tracking, &self.choice_kinds)?;
        let space_id = self.space_id.to_string();
        let choice_kinds = self.choice_kinds.clone();
        let directions = self.directions.clone();
        let answer = plan_with_kinds(
            &Incoming {
                space_id: &space_id,
                records: &records,
                unread: &unread,
                position: 0,
                choice_understood: true,
                not_understood: &[],
            },
            &Local {
                snapshot: &Snapshot::default(),
                enabled: &enabled,
                preferences: &preferences,
                directions: &directions,
                device_name: self.device_name,
            },
            &choice_kinds,
            &mut *self.new_id,
        )?;

        let understood = answer.notices.is_empty();
        if shared {
            self.choice_understood = understood;
        }
        self.unread.remove(&record_id.to_string());
        for notice in answer.notices {
            if let Notice::Unread { record_id, .. } | Notice::NotUnderstood { record_id, .. } =
                &notice
            {
                self.unread.insert(record_id.clone(), notice);
            }
        }
        if !understood {
            self.hold_kind_of(record, WhyHeld::Unreadable);
            return Ok(());
        }

        let key = record.id();
        if let Some(account) = answer
            .accounts
            .into_iter()
            .find(|account| account.record_id == key)
        {
            self.follow_account(record, account)?;
        } else if let Some(stored) = preferences.iter().find(|r| r.record_id == key) {
            match record.decode(FORMAT, stored.state.body.as_bytes()) {
                Ok(body) => self.account.apply(record, &body),
                Err(_) if shared => self.choice_understood = false,
                Err(_) => self.hold_kind_of(record, WhyHeld::Unreadable),
            }
        }

        Ok(())
    }

    /// A kind whose own choice record could not be used: until it can, nothing
    /// of the kind goes up and none of its deletions is taken or made. The
    /// shared record has its own state, which holds every kind back.
    fn hold_kind_of(&mut self, record: ChoiceRecord, why: WhyHeld) {
        if let ChoiceRecord::Own(kind) = record {
            self.not_understood.insert(kind, why);
        }
    }

    /// Whether the choice of `collection` could not be used.
    pub(super) fn is_held(&self, collection: SyncCollection) -> bool {
        self.not_understood.contains_key(collection.name())
    }

    /// Saves a newer choice with the kinds it turns off, in one write.
    fn follow_account(
        &mut self,
        record: ChoiceRecord,
        account: AccountChoice,
    ) -> Result<(), RoundError> {
        let Ok(body) = record.decode(FORMAT, account.record.body.as_bytes()) else {
            return Ok(());
        };
        // A deletion goes on while the account says what it said when this
        // device started it, also when another kind of the record changed.
        let saved = saved_choices(self.tracking, &self.choice_kinds)?;
        let mut now = saved.clone();
        now.apply(record, &body);
        let mut deleting = self.deleting()?;
        deleting.retain(|kind| saved.of(*kind) == now.of(*kind));
        let choices: Vec<KindChoice> = account
            .steps
            .iter()
            .filter(|(kind, step)| *step == KindStep::TurnOff && !deleting.contains(kind))
            .map(|(collection, _)| KindChoice::Disable {
                collection: *collection,
            })
            .collect();
        let record_id = account.record_id.clone();
        self.tracking.choose_records(
            &self.space_id.to_string(),
            &choices,
            &[PreferenceRecord {
                record_id,
                state: account.record,
            }],
            &[],
        )?;
        self.account.apply(record, &body);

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
        self.choice_ids.iter().any(|(record, record_id)| {
            self.feed_version(*record_id) > self.choice_versions.get(record).copied().unwrap_or(0)
        })
    }

    pub(super) fn feed_version(&self, record_id: RecordId) -> u64 {
        self.replica
            .space(&self.space_id)
            .and_then(|(_, feed)| feed.record(&record_id))
            .map_or(0, |state| state.version)
    }
}
