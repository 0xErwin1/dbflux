//! H9: accepting a first sync.

use std::path::Path;

use dbflux_storage::{KindChoice, PreferencesState, SyncCollection};
use dbflux_sync_client::CopyStore;

use super::{ChoiceError, Preview};
use crate::body::Body;
use crate::round::Run;

impl<S: CopyStore> Run<'_, S> {
    pub(super) fn accept(
        &mut self,
        preview: &Preview,
        backup: &Path,
    ) -> Result<Vec<SyncCollection>, ChoiceError> {
        if preview.space_id.is_some_and(|id| id != self.space_id) {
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
        let record = match self.account {
            Some(preferences) => {
                let body = Body::Preferences(preferences);
                Some(PreferencesState {
                    version: i64::try_from(self.choice_version).unwrap_or(i64::MAX),
                    digest: body.digest()?,
                    body: String::from_utf8_lossy(&body.encode()?).into_owned(),
                })
            }
            None => None,
        };

        self.tracking
            .backup_to(backup)
            .map_err(ChoiceError::Backup)?;
        self.tracking
            .choose(&self.space_id.to_string(), &choices, record)
            .map_err(|source| ChoiceError::NotTurnedOn {
                backup: backup.to_path_buf(),
                source: Box::new(source),
            })?;

        Ok(turned_on)
    }
}
