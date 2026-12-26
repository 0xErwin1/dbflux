use std::{
    fs::{File, OpenOptions, TryLockError},
    path::{Path, PathBuf},
    sync::Arc,
};

use super::SyncState;
use crate::{error::StorageError, paths::secure_file_permissions};

/// The right of one process to run sync on a database. It is a lock on a file
/// beside the database, which the system frees when the process ends, however
/// it ends. It is held until this value and every [`SyncState`] made from it
/// are dropped.
pub struct SyncLock {
    db_path: PathBuf,
    file: Arc<File>,
}

impl SyncLock {
    /// `None` while another one holds it: nothing waits. An error where the
    /// file system cannot lock, and sync must not run there.
    pub(crate) fn try_take(db_path: &Path) -> Result<Option<Self>, StorageError> {
        let failed = |path: &Path| {
            let path = path.to_path_buf();
            move |source| StorageError::Io { path, source }
        };
        // Two names of one database must give one lock.
        let mut name = std::fs::canonicalize(db_path)
            .map_err(failed(db_path))?
            .into_os_string();
        name.push(".sync-lock");
        let path = PathBuf::from(name);

        // Never removed: a removed file would let two processes each lock one.
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(failed(&path))?;
        secure_file_permissions(&path)?;

        match file.try_lock() {
            Ok(()) => Ok(Some(Self {
                db_path: db_path.to_path_buf(),
                file: Arc::new(file),
            })),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(source)) => Err(failed(&path)(source)),
        }
    }

    /// Opens the saved state of sync.
    pub fn state(&self) -> Result<SyncState, StorageError> {
        SyncState::new(
            crate::sqlite::open_database(&self.db_path)?,
            self.file.clone(),
        )
    }
}
