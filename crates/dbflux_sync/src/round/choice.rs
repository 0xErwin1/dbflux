//! H1 and H3: the account's choice of kinds.

use dbflux_storage::{KindChoice, PreferenceRecord, Snapshot};
use dbflux_sync_client::{
    CopyStore,
    records::{Record, Unread, Why},
};
use dbflux_sync_protocol::RecordId;

use super::{PASSES, RoundError, Run, again_for_keys};
use crate::body::{Body, FORMAT, PREFERENCES};
use crate::choice::{
    Choices, KindPreference, KindStep, Preferences, is_shared, record_id_for_kind, saved_choices,
};
use crate::plan::{
    AccountChoice, Incoming, Local, Notice, OwnAccountChoice, plan, plan_with_kinds,
};

impl<S: CopyStore> Run<'_, S> {
    /// Asks the choice the account has now, at a head no older than the copy's,
    /// and follows a newer one. The caller has pulled.
    pub(super) fn ask_choice(&mut self) -> Result<(), RoundError> {
        self.choice_withheld = false;
        self.account = Choices::default();
        self.ask_legacy_choice()?;
        if !self.choice_understood {
            return Ok(());
        }
        self.ask_own_choices()
    }

    fn ask_legacy_choice(&mut self) -> Result<(), RoundError> {
        let Some(record_id) = self.choice_id else {
            return Ok(());
        };
        // Only this tells an account without a choice from a server that
        // withholds it.
        if !self.in_feed(record_id) {
            self.choice_version = 0;
            self.choice_understood = true;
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
        self.choice_version = self.feed_version(record_id);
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
                preference_records: &[],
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
                    Ok(saved) => {
                        if let Some(saved) = saved {
                            self.account.set_legacy(saved);
                        }
                    }
                    Err(_) => self.choice_understood = false,
                }
            }
        }

        Ok(())
    }

    fn ask_own_choices(&mut self) -> Result<(), RoundError> {
        let kinds: Vec<&'static str> = self
            .choice_kinds
            .iter()
            .copied()
            .filter(|kind| !is_shared(kind))
            .collect();

        for kind in kinds {
            if !self.ask_own_choice(kind)? {
                return Ok(());
            }
        }

        Ok(())
    }

    /// `false` once the choice of the account is no longer understood.
    fn ask_own_choice(&mut self, kind: &str) -> Result<bool, RoundError> {
        let Some(record_id) = self.own_choice_ids.get(kind).copied() else {
            return Ok(true);
        };
        if !self.in_feed(record_id) {
            self.own_choice_versions.insert(kind.to_string(), 0);
            self.account.set_own(
                kind,
                KindPreference {
                    on: false,
                    generation: 0,
                },
            );
            return Ok(true);
        }

        let (records, unread) = self.choice_record(record_id)?;
        self.choice_withheld |= unread.iter().any(|one| one.why == Why::Withheld);
        if unread.iter().any(|one| one.why == Why::WrittenMeanwhile) {
            self.choice_rewritten = true;
            self.choice_understood = false;
            self.unread.remove(&record_id.to_string());
            return Ok(false);
        }
        self.own_choice_versions
            .insert(kind.to_string(), self.feed_version(record_id));
        self.settle()?;
        let enabled = self.tracking.enabled()?;
        let record_name = record_id_for_kind(kind);
        let stored = self.tracking.preference(&record_name)?;
        let preference_records: Vec<PreferenceRecord> = stored
            .clone()
            .map(|state| PreferenceRecord {
                record_id: record_name,
                state,
            })
            .into_iter()
            .collect();
        let stored_legacy = self.tracking.preferences()?;
        let space_id = self.space_id.to_string();
        let choice_kinds = self.choice_kinds.clone();
        let answer = plan_with_kinds(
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
                preferences: stored_legacy.as_ref(),
                preference_records: &preference_records,
                device_name: self.device_name,
            },
            &choice_kinds,
            &mut *self.new_id,
        )?;

        self.apply_own_answer(kind, record_id, stored, answer)
    }

    fn apply_own_answer(
        &mut self,
        kind: &str,
        record_id: RecordId,
        stored: Option<dbflux_storage::PreferencesState>,
        answer: crate::plan::Plan,
    ) -> Result<bool, RoundError> {
        let understood = answer.notices.is_empty();
        self.unread.remove(&record_id.to_string());
        for notice in answer.notices {
            if let Notice::Unread { record_id, .. } | Notice::NotUnderstood { record_id, .. } =
                &notice
            {
                self.unread.insert(record_id.clone(), notice);
            }
        }
        if !understood {
            self.choice_understood = false;
            return Ok(false);
        }

        if let Some(account) = answer
            .own_accounts
            .into_iter()
            .find(|account| account.kind == kind)
        {
            self.follow_own_account(account)?;
        } else {
            match stored {
                Some(state) => {
                    let decoded = Body::decode_record(
                        PREFERENCES,
                        &record_id_for_kind(kind),
                        FORMAT,
                        state.body.as_bytes(),
                    );
                    match decoded {
                        Ok(Body::KindChoice {
                            kind: found,
                            choice,
                        }) if found == kind => {
                            self.account.set_own(kind, choice);
                        }
                        _ => {
                            self.choice_understood = false;
                            return Ok(false);
                        }
                    }
                }
                None => {
                    // A saved state that is not newer and is not there: off.
                    self.account.set_own(
                        kind,
                        KindPreference {
                            on: false,
                            generation: 0,
                        },
                    );
                }
            }
        }

        Ok(true)
    }

    fn follow_own_account(&mut self, account: OwnAccountChoice) -> Result<(), RoundError> {
        let collection = dbflux_storage::SyncCollection::ALL
            .into_iter()
            .find(|collection| collection.name() == account.kind);
        let choices = match (account.step, collection) {
            (Some(KindStep::TurnOff), Some(collection)) => {
                let saved = saved_choices(self.tracking, &self.choice_kinds)?;
                let deleting = saved.of_kind(&account.kind) == account.preference
                    && self.deleting()?.contains(&collection);
                if deleting {
                    Vec::new()
                } else {
                    vec![KindChoice::Disable { collection }]
                }
            }
            _ => Vec::new(),
        };
        let space_id = self.space_id.to_string();
        self.tracking.choose_records(
            &space_id,
            &choices,
            &[PreferenceRecord {
                record_id: account.record_id,
                state: account.record,
            }],
        )?;
        self.account.set_own(&account.kind, account.preference);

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
        if self
            .choice_id
            .is_some_and(|record_id| self.feed_version(record_id) > self.choice_version)
        {
            return true;
        }

        self.choice_kinds
            .iter()
            .filter(|kind| !is_shared(kind))
            .any(|kind| {
                let Some(&record_id) = self.own_choice_ids.get(*kind) else {
                    return false;
                };
                let known = self.own_choice_versions.get(*kind).copied().unwrap_or(0);
                self.feed_version(record_id) > known
            })
    }

    pub(super) fn feed_version(&self, record_id: RecordId) -> u64 {
        self.replica
            .space(&self.space_id)
            .and_then(|(_, feed)| feed.record(&record_id))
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
        self.account.set_legacy(account.preferences);

        Ok(())
    }
}
