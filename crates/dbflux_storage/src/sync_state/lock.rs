use std::{
    fs::{File, OpenOptions, TryLockError},
    path::{Path, PathBuf},
    sync::Arc,
};

use super::SyncState;
use crate::{error::StorageError, paths::secure_file_permissions};

/// Unlocked by hand when its last holder goes: a child process may still have
/// a copy of the file, which would keep the lock until it ends.
pub(super) struct HeldLock(File);

impl Drop for HeldLock {
    fn drop(&mut self) {
        if let Err(error) = self.0.unlock() {
            log::warn!("Could not release the lock of sync: {error}");
        }
    }
}

/// The right of one process to run sync on a database. It is a lock on a file
/// beside the database, which the system frees when the process ends, however
/// it ends. It is held until this value and every [`SyncState`] made from it
/// are dropped.
pub struct SyncLock {
    /// Resolved when the lock was taken, so that what the stores open is the
    /// database the lock is beside.
    db_path: PathBuf,
    file: Arc<HeldLock>,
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
        let db_path = std::fs::canonicalize(db_path).map_err(failed(db_path))?;
        let mut name = db_path.clone().into_os_string();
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
                db_path,
                file: Arc::new(HeldLock(file)),
            })),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(source)) => Err(failed(&path)(source)),
        }
    }

    /// The file as a child process gets it.
    #[cfg(test)]
    pub(super) fn copy_of_the_file(&self) -> std::io::Result<File> {
        self.file.0.try_clone()
    }

    /// Opens the saved state of sync.
    pub fn state(&self) -> Result<SyncState, StorageError> {
        SyncState::new(
            crate::sqlite::open_existing_database(&self.db_path)?,
            self.file.clone(),
        )
    }
}
