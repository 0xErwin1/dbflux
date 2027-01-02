//! What is synced: the first sync of the kinds that wait, and turning kinds on
//! and off.

use std::{
    fs, io,
    path::{Path, PathBuf},
};

use dbflux_core::chrono::{Local, NaiveDate};
use dbflux_storage::SyncCollection;
use dbflux_sync::{Choice, ChoiceError, NotSet, Preview, RoundError};
use uuid::Uuid;

use super::{Advanced, Answer, At, Outcome, failed};
use crate::sync::worker::{
    answer::Reason,
    request::RequestId,
    run::Runner,
    state::{FlowStep, PreviewView, SyncEvent},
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

    /// `backups/before-sync-<database>-<date>[-n].db` beside the database, the
    /// first one that is free. Each release channel has a database of its own
    /// there and shares the directory.
    fn backup_path(&self) -> PathBuf {
        let directory = backup_directory(&self.config.database);
        let stem = format!(
            "{BACKUP_PREFIX}{}-{}",
            database_name(&self.config.database),
            Local::now().format("%Y-%m-%d")
        );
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
            (Err(error), ..) => Err(backup_failed(
                &backup_directory(&self.config.database),
                error,
            )),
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
            Ok(turned_on) => {
                // Accepting renames queries, which no round tells.
                if !turned_on.is_empty() {
                    self.move_tunnel_secrets();
                    let kinds = turned_on.into_iter().collect();
                    (self.config.events)(SyncEvent::ItemsChanged(kinds));
                }
                (None, Ok(()))
            }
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
                // The last round said it waited, and the next one is not run yet.
                if choice != Choice::On {
                    self.view.waiting.retain(|waiting| *waiting != kind);
                }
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

const BACKUP_PREFIX: &str = "before-sync-";

/// Where the backups of first syncs go, beside the database.
pub(in crate::sync::worker::run) fn backup_directory(database: &Path) -> PathBuf {
    database.with_file_name("backups")
}

/// What the backups of a database are named after.
fn database_name(database: &Path) -> String {
    database
        .file_stem()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned()
}

/// Whose a file that sync made in the directory of the backups is.
pub(in crate::sync::worker::run) enum Backup {
    /// Of this database.
    Own,
    /// It names no database, as those of builds that were never released.
    Unnamed,
}

/// What the file `name` is for `database`: a backup of it, or one cut while it
/// was written. `None` also for the backup of another database.
pub(in crate::sync::worker::run) fn backup_of(name: &str, database: &Path) -> Option<Backup> {
    // `.<backup>.<uuid>.partial`, as the copy is written before it gets its name.
    let name = match name.strip_prefix('.') {
        Some(partial) => match partial
            .strip_suffix(".partial")
            .and_then(|rest| rest.rsplit_once('.'))
        {
            Some((backup, id)) if Uuid::parse_str(id).is_ok() => backup,
            _ => return None,
        },
        None => name,
    };
    let stem = name.strip_prefix(BACKUP_PREFIX)?.strip_suffix(".db")?;
    if is_dated(stem) {
        return Some(Backup::Unnamed);
    }
    let dated = stem
        .strip_prefix(&database_name(database))?
        .strip_prefix('-')?;

    is_dated(dated).then_some(Backup::Own)
}

/// `<date>[-n]`.
fn is_dated(text: &str) -> bool {
    let Some((date, number)) = text.split_at_checked("0000-00-00".len()) else {
        return false;
    };
    let is_number = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());

    NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok()
        && (number.is_empty() || number.strip_prefix('-').is_some_and(is_number))
}

fn backup_failed(directory: &Path, error: io::Error) -> Option<ChoiceError> {
    let source = dbflux_storage::error::StorageError::Io {
        path: directory.to_path_buf(),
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
