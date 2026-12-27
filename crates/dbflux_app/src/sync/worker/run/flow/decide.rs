//! What is synced: the first sync of the kinds that wait, and turning kinds on
//! and off.

use std::{fs, io, path::PathBuf};

use dbflux_core::chrono::Local;
use dbflux_storage::SyncCollection;
use dbflux_sync::{Choice, ChoiceError, NotSet, Preview, RoundError};

use super::{Advanced, Answer, At, Outcome, failed};
use crate::sync::worker::{
    answer::Reason,
    request::RequestId,
    run::Runner,
    state::{FlowStep, PreviewView},
};

impl Runner {
    pub(super) fn preview(&mut self, id: RequestId) -> Outcome {
        self.ready_account()?;
        let (Some(account), Some(tracking)) = (&mut self.account, &self.tracking) else {
            return Err(failed(Reason::TryAgain));
        };
        let preview = account
            .engine
            .preview(&mut account.replica, &mut account.session, tracking)
            .map_err(|error| self.choice_failed(&error))?;
        let backup = self.backup_path();
        self.show_preview(id, &preview, &backup);
        self.keep(
            id,
            Some(At::Preview {
                preview: Box::new(preview),
                backup,
            }),
        );

        Ok(())
    }

    fn show_preview(&self, id: RequestId, preview: &Preview, backup: &std::path::Path) {
        let view = PreviewView {
            kinds: preview
                .kinds
                .iter()
                .map(|kind| (kind.collection, kind.counts))
                .collect(),
            differences: preview.differences.clone(),
            stays_here: preview.stays_here.clone(),
            unreadable: preview.unreadable.len(),
            backup: backup.to_path_buf(),
        };
        self.show(id, FlowStep::Preview(Box::new(view)));
    }

    /// `backups/before-sync-<date>[-n].db` beside the database, the first one
    /// that is free.
    fn backup_path(&self) -> PathBuf {
        let directory = self.config.database.with_file_name("backups");
        let stem = format!("before-sync-{}", Local::now().format("%Y-%m-%d"));
        let mut path = directory.join(format!("{stem}.db"));
        let mut number = 0_u32;
        while path.exists() {
            number += 1;
            path = directory.join(format!("{stem}-{number}.db"));
        }

        path
    }

    pub(super) fn accept(
        &mut self,
        id: RequestId,
        preview: Box<Preview>,
        backup: PathBuf,
    ) -> Advanced {
        if let Err(answer) = self.account_again() {
            return (Some(At::Preview { preview, backup }), Err(answer));
        }
        let made = backup.parent().map_or(Ok(()), fs::create_dir_all);
        let accepted = match (made, &mut self.account, &self.tracking) {
            (Err(error), ..) => Err(backup_failed(error)),
            (Ok(()), Some(account), Some(tracking)) => account
                .engine
                .accept(
                    &mut account.replica,
                    &mut account.session,
                    tracking,
                    &preview,
                    &backup,
                )
                .map_err(Some),
            _ => Err(None),
        };

        match accepted {
            Ok(_) => (None, Ok(())),
            Err(error) => {
                let answer = match &error {
                    Some(error) => self.choice_failed(error),
                    None => failed(Reason::TryAgain),
                };
                if error.as_ref().is_some_and(is_outdated) {
                    return (None, Err(answer));
                }
                // What is shown is where the next try saves the backup.
                let backup = self.backup_path();
                self.show_preview(id, &preview, &backup);
                (Some(At::Preview { preview, backup }), Err(answer))
            }
        }
    }

    pub(super) fn set_kind(&mut self, kind: SyncCollection, choice: Choice) -> Outcome {
        self.ready_account()?;
        let (Some(account), Some(tracking)) = (&mut self.account, &self.tracking) else {
            return Err(failed(Reason::TryAgain));
        };
        let set = account.engine.set_kind(
            &mut account.replica,
            &mut account.session,
            tracking,
            kind,
            choice,
        );
        let outcome = match set {
            Ok(done) => {
                self.tell_round(done);
                Ok(())
            }
            Err(not_set) => {
                let NotSet { error, done } = *not_set;
                self.tell_round(done);
                Err(self.choice_failed(&error))
            }
        };
        self.tell_view(false);
        self.look_again();

        outcome
    }

    fn choice_failed(&mut self, error: &ChoiceError) -> Answer {
        match error {
            ChoiceError::Round(RoundError::Flow(error)) => self.flow_failed(error),
            error => {
                log::warn!("sync: {error}");
                failed(Reason::from(error))
            }
        }
    }
}

fn backup_failed(error: io::Error) -> Option<ChoiceError> {
    let source = dbflux_storage::error::StorageError::Io {
        path: PathBuf::new(),
        source: error,
    };

    Some(ChoiceError::Backup(source))
}

/// Whether a new preview is needed.
fn is_outdated(error: &ChoiceError) -> bool {
    matches!(
        error,
        ChoiceError::ChangedElsewhere
            | ChoiceError::NoLongerOn(_)
            | ChoiceError::PreviewOfAnotherSpace
            | ChoiceError::Newer
            | ChoiceError::Unreadable
    )
}
