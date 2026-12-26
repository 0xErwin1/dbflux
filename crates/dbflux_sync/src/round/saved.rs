//! H2: the commits that are not yet known to be stored.

use std::collections::HashSet;

use dbflux_storage::{Digest, PreferencesState};
use dbflux_sync_client::{
    CopyStore,
    records::{Landed, Pending},
};
use serde::{Deserialize, Serialize};

use super::{RoundError, Run};

/// A record, by collection and local id.
pub(super) type Key = (String, String);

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
    pub(super) version: i64,
    pub(super) digest: Digest,
    pub(super) body: String,
}

impl From<SavedChoice> for PreferencesState {
    fn from(choice: SavedChoice) -> Self {
        Self {
            version: choice.version,
            digest: choice.digest,
            body: choice.body,
        }
    }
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
                        let space_id = self.space_id.to_string();
                        self.tracking.choose(&space_id, &[], Some(choice.into()))?;
                    }
                    self.tracking.settle_sent(sent.id)?;
                }
                Landed::Never => self.tracking.drop_sent(sent.id)?,
                Landed::NotYet => {}
            }
        }

        Ok(())
    }

    /// The records that the commits still open carry. Only call it after
    /// [`Run::settle`].
    pub(super) fn open_records(&self) -> Result<Option<HashSet<Key>>, RoundError> {
        let sent = self.tracking.sent()?;
        if sent.is_empty() {
            return Ok(None);
        }

        let records = sent
            .iter()
            .filter_map(|sent| serde_json::from_str::<SavedCommit>(&sent.commit).ok())
            .flat_map(|saved| {
                saved
                    .pending
                    .records()
                    .iter()
                    .map(|carried| {
                        let header = &carried.header;
                        (
                            header.collection.as_str().to_string(),
                            header.local_id.as_str().to_string(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect();

        Ok(Some(records))
    }
}
