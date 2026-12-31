//! H9: accepting a first sync.

use std::path::Path;

use dbflux_storage::{
    KindChoice, PreferenceRecord, PreferencesState, SyncCollection, change_tracking::QueryRename,
};
use dbflux_sync_client::{ApiError, CopyStore, FlowError, Refusal};

use super::{ChoiceError, Preview};
use crate::body::Body;
use crate::choice::Choices;
use crate::round::{PASSES, RoundError, Run};

impl<S: CopyStore> Run<'_, S> {
    pub(super) fn accept(
        &mut self,
        preview: &Preview,
        backup: &Path,
    ) -> Result<Vec<SyncCollection>, ChoiceError> {
        if preview.space_id != Some(self.space_id) {
            return Err(ChoiceError::PreviewOfAnotherSpace);
        }
        if preview.kinds.is_empty() {
            return Ok(Vec::new());
        }
        self.find_choice()?;
        let account = self.current_choice()?;
        let enabled = self.tracking.enabled()?;
        let mut choices = Vec::new();
        let mut turned_on = Vec::new();

        for kind in &preview.kinds {
            // The boxes of this desktop keep the kind off: it is not synced
            // here, whatever a review taken before the boxes were turned off
            // offered.
            if self.both_off(kind.collection) {
                continue;
            }
            let theirs = account.of(kind.collection);
            if !theirs.on {
                return Err(ChoiceError::NoLongerOn(kind.collection));
            }
            if theirs.generation != kind.generation {
                return Err(ChoiceError::ChangedElsewhere);
            }
            if enabled.iter().any(|on| on.collection == kind.collection) {
                continue;
            }
            turned_on.push(kind.collection);
            choices.push(KindChoice::Enable {
                collection: kind.collection,
                generation: kind.generation,
            });
        }
        if choices.is_empty() {
            return Ok(turned_on);
        }
        self.tracking
            .backup_to(backup)
            .map_err(ChoiceError::Backup)?;
        if let Err(error) = self.settle_choice(account) {
            // Made just now, for what will not happen.
            if let Err(left) = std::fs::remove_file(backup) {
                log::warn!("an unused backup could not be removed: {left}");
            }
            return Err(error);
        }
        let records: Vec<PreferenceRecord> = match self.account.legacy_saved() {
            Some(preferences) => {
                let body = Body::Preferences(preferences);
                vec![PreferenceRecord {
                    record_id: crate::body::PREFERENCES_ID.to_string(),
                    state: PreferencesState {
                        version: i64::try_from(
                            self.choice_versions
                                .get(&crate::choice::ChoiceRecord::Shared)
                                .copied()
                                .unwrap_or(0),
                        )
                        .unwrap_or(i64::MAX),
                        digest: body.digest()?,
                        body: String::from_utf8_lossy(&body.encode()?).into_owned(),
                    },
                }]
            }
            None => Vec::new(),
        };

        // In the write that turns the kinds on, so that no query goes up under
        // a name that the review said it would lose.
        let renames: &[QueryRename] = if turned_on.contains(&SyncCollection::SavedSqlQuery) {
            &preview.renames
        } else {
            &[]
        };
        self.tracking
            .choose_records(&self.space_id.to_string(), &choices, &records, renames)
            .map_err(|source| ChoiceError::NotTurnedOn {
                backup: backup.to_path_buf(),
                source: Box::new(source),
            })?;

        Ok(turned_on)
    }

    fn choice_version(&self) -> u64 {
        self.choice_versions
            .get(&crate::choice::ChoiceRecord::Shared)
            .copied()
            .unwrap_or(0)
    }

    /// Makes sure that no choice of this device from before still changes
    /// `account`. With every kind off none was saved, so one whose answer was
    /// lost is not known here: writing what the account says already takes its
    /// place in the feed. A full space takes neither.
    fn settle_choice(&mut self, account: Choices) -> Result<(), ChoiceError> {
        if !self.tracking.enabled()?.is_empty() {
            return Ok(());
        }
        for _ in 0..PASSES {
            let sent = match self.send_choice(account.legacy(), self.choice_version(), false) {
                Err(ChoiceError::Round(RoundError::Flow(FlowError::Api(ApiError::Refused(
                    Refusal::SpaceFull,
                ))))) => return Ok(()),
                sent => sent?,
            };
            if !self.current_choice()?.same_choice(&account) {
                return Err(ChoiceError::ChangedElsewhere);
            }
            if sent {
                return Ok(());
            }
        }

        Err(ChoiceError::ChangedElsewhere)
    }
}
