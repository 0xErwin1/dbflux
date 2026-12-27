//! H5, before anything of a first sync of queries goes up: the queries of this
//! device with a name that the account has.

use dbflux_storage::{RemoteBatch, RemoteOp, SyncCollection, error::StorageError};
use dbflux_sync_client::{CopyStore, records::Why};

use super::{RoundError, Run};
use crate::plan::{Notice, equal_names};

const QUERY: SyncCollection = SyncCollection::SavedSqlQuery;

impl<S: CopyStore> Run<'_, S> {
    /// Whether the last pull read the whole feed for a first sync of queries.
    pub(super) fn queries_in_first_sync(&self) -> bool {
        self.feed_read
            .from_start
            .iter()
            .any(|(kind, _)| *kind == QUERY)
    }

    /// Whether a record of the account was not read and may be read later, so
    /// that the feed is not whole.
    pub(super) fn records_to_come(&self) -> bool {
        self.unread
            .values()
            .any(|notice| matches!(notice, Notice::Unread { why, .. } if *why != Why::DoesNotOpen))
    }

    /// Renames them, in one write. `false` if what is here changed meanwhile,
    /// which leaves it for the next round.
    pub(super) fn rename_equal_names(&mut self) -> Result<bool, RoundError> {
        if !self.queries_in_first_sync() {
            return Ok(true);
        }
        let snapshot = self.tracking.snapshot(&[])?;
        let mut operations = Vec::new();
        let mut resolved = Vec::new();
        let mut notices = Vec::new();

        for renamed in equal_names(&snapshot.items, self.device_name) {
            let key = (QUERY.name().to_string(), renamed.id.clone());
            let Some(here) = snapshot.items.iter().find(|item| {
                item.record.id == renamed.id && item.record.content.collection() == QUERY
            }) else {
                continue;
            };
            if self.not_understood.contains(&key)
                || self
                    .why_it_stays(&renamed.id, &here.record.content)?
                    .is_some()
            {
                continue;
            }
            resolved.extend(
                snapshot
                    .pending
                    .iter()
                    .find(|change| change.collection == QUERY && change.record_id == renamed.id)
                    .cloned(),
            );
            operations.push(RemoteOp::Put {
                id: renamed.id.clone(),
                version: 0,
                content: renamed.content,
                digest: None,
                upload: true,
            });
            notices.push(Notice::Conflict {
                collection: QUERY,
                id: renamed.account_id,
                copy_id: renamed.id,
                copy_name: renamed.name,
            });
        }
        if operations.is_empty() {
            return Ok(true);
        }

        let written = self.tracking.apply(&RemoteBatch {
            space_id: self.space_id.to_string(),
            operations,
            resolved,
            ..RemoteBatch::default()
        });
        match written {
            Ok(()) => {
                self.round.notices.extend(notices);
                self.round.changed.insert(QUERY);
                Ok(true)
            }
            Err(StorageError::UnsyncedChange { .. }) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}
