//! H2: the commits that are not yet known to be stored.

use dbflux_storage::{Digest, KindChoice, PreferenceRecord, PreferencesState};
use dbflux_sync_client::{
    CopyStore,
    records::{Landed, Pending},
};
use serde::{Deserialize, Serialize};

use super::{RoundError, Run};
use crate::body::{FORMAT, PREFERENCES_ID};
use crate::choice::{ChoiceRecord, Choices};

/// The text of a saved commit. Read strictly: one that does not read is
/// dropped, which loses nothing, as its changes are still pending and what it
/// may have stored arrives with the feed like any other version.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedCommit {
    pub(super) pending: Pending,
    /// The choice of kinds it carries, saved once it is stored.
    #[serde(deserialize_with = "Option::deserialize")]
    pub(super) preferences: Option<SavedChoice>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SavedChoice {
    #[serde(
        default = "shared_record_id",
        skip_serializing_if = "is_shared_record_id"
    )]
    pub(super) record_id: String,
    pub(super) version: i64,
    pub(super) digest: Digest,
    pub(super) body: String,
}

fn shared_record_id() -> String {
    PREFERENCES_ID.to_string()
}

fn is_shared_record_id(record_id: &str) -> bool {
    record_id == PREFERENCES_ID
}

impl<S: CopyStore> Run<'_, S> {
    /// Settles the saved commits that the feed of the last pull holds and drops
    /// those that can no longer be stored.
    pub(super) fn settle(&mut self) -> Result<(), RoundError> {
        for sent in self.tracking.sent()? {
            let Ok(saved) = serde_json::from_str::<SavedCommit>(&sent.commit) else {
                log::warn!("a saved sync commit cannot be read and is dropped");
                self.tracking.drop_sent(sent.id)?;
                continue;
            };

            match saved.pending.landed(self.replica) {
                Landed::Stored => {
                    if let Some(choice) = saved.preferences {
                        self.follow_own(choice)?;
                    }
                    self.tracking.settle_sent(sent.id)?;
                }
                Landed::Never => self.tracking.drop_sent(sent.id)?,
                Landed::NotYet => {}
            }
        }

        Ok(())
    }

    /// Whether a choice of this device was sent and may still be stored. With
    /// every kind off here none is saved, so there may always be one.
    pub(super) fn choice_may_be_open(&self) -> Result<bool, RoundError> {
        if self.tracking.enabled()?.is_empty() {
            return Ok(true);
        }
        let sent = self.tracking.sent()?;

        Ok(sent
            .iter()
            .filter_map(|sent| serde_json::from_str::<SavedCommit>(&sent.commit).ok())
            .any(|saved| saved.preferences.is_some()))
    }

    /// Saves a choice this device made, with what it turns off here, in one
    /// write. A kind it turns off with deletion stays on: that says it is being
    /// deleted.
    fn follow_own(&mut self, choice: SavedChoice) -> Result<(), RoundError> {
        let record_id = choice.record_id;
        let state = PreferencesState {
            version: choice.version,
            digest: choice.digest,
            body: choice.body,
        };
        let newer = self
            .tracking
            .preference(&record_id)?
            .is_none_or(|held| held.version < state.version);
        let mut turned_off = Vec::new();
        if newer
            && let Some(record) = ChoiceRecord::of_local_id(&record_id, &self.choice_kinds)
            && let Ok(body) = record.decode(FORMAT, state.body.as_bytes())
        {
            let mut chosen = Choices::default();
            chosen.apply(record, &body);
            for here in self
                .tracking
                .enabled()?
                .into_iter()
                .filter(|here| ChoiceRecord::for_kind(here.collection.name()) == record)
            {
                let theirs = chosen.of(here.collection);
                let off = !theirs.on && theirs.generation == here.generation;
                let on_again = theirs.on && theirs.generation > here.generation;
                if off || on_again {
                    turned_off.push(KindChoice::Disable {
                        collection: here.collection,
                    });
                }
            }
        }
        self.tracking.choose_records(
            &self.space_id.to_string(),
            &turned_off,
            &[PreferenceRecord { record_id, state }],
            &[],
        )?;

        Ok(())
    }
}
