//! The temporary files of transfers: private to this user, named here and
//! removed with the transfer that made them.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::sync::{Mutex, PoisonError};

use dbflux_core::DbError;

const PREFIX: &str = "transfer-";

pub(super) struct SpoolFile {
    path: PathBuf,
    /// Held until the file is removed, so another process that starts on this
    /// directory knows the file is not left over.
    #[cfg(unix)]
    held: Mutex<Option<File>>,
}

impl SpoolFile {
    /// A new empty file in `directory`, and its handle for writing.
    #[allow(clippy::result_large_err)]
    pub(super) fn create(directory: &Path) -> Result<(Self, File), DbError> {
        Self::create_locked(directory, File::try_lock)
    }

    /// [`Self::create`] taking the file's lock through `lock`.
    #[allow(clippy::result_large_err)]
    pub(super) fn create_locked(
        directory: &Path,
        lock: impl FnOnce(&File) -> Result<(), TryLockError>,
    ) -> Result<(Self, File), DbError> {
        let path = directory.join(format!("{PREFIX}{}", uuid::Uuid::new_v4()));
        let created = make_private(directory).and_then(|()| {
            let mut options = OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            options.open(&path)
        });

        #[cfg(not(unix))]
        drop(lock);
        #[cfg(not(unix))]
        let opened = created.map(|file| (Self { path }, file));
        #[cfg(unix)]
        let opened = created.and_then(|file| {
            let held = hold(&file, lock).inspect_err(|_| remove(&path))?;
            Ok((
                Self {
                    path,
                    held: Mutex::new(held),
                },
                file,
            ))
        });

        match opened {
            Ok(opened) => Ok(opened),
            Err(error) => Err(DbError::query_failed(format!(
                "the server could not create a temporary file for the transfer: {error}"
            ))),
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn remove(&self) {
        #[cfg(unix)]
        {
            let _held = self
                .held
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
        }
        remove(&self.path);
    }
}

/// A handle that keeps `file` locked, or none on a file system that has no
/// locks. Its files are then never taken for left over, since no process can
/// lock them either.
#[cfg(unix)]
fn hold(
    file: &File,
    lock: impl FnOnce(&File) -> Result<(), TryLockError>,
) -> std::io::Result<Option<File>> {
    let held = file.try_clone()?;
    match lock(&held) {
        Ok(()) => Ok(Some(held)),
        Err(TryLockError::Error(error)) if error.kind() == std::io::ErrorKind::Unsupported => {
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

impl Drop for SpoolFile {
    fn drop(&mut self) {
        self.remove();
    }
}

fn make_private(directory: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(directory)?;
    #[cfg(unix)]
    std::fs::set_permissions(
        directory,
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )?;
    Ok(())
}

/// Removes what a process that stopped without cleaning left in `directory`:
/// the files no process holds locked. Only a Unix server keeps a directory
/// across processes; elsewhere nothing is removed.
pub(super) fn remove_left_over(directory: &Path) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        if cfg!(unix)
            && entry.file_name().to_string_lossy().starts_with(PREFIX)
            && let Ok(file) = File::open(entry.path())
            && file.try_lock().is_ok()
        {
            remove(&entry.path());
        }
    }
}

fn remove(path: &Path) {
    if let Err(error) = std::fs::remove_file(path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        log::warn!(
            "Failed to remove the temporary file {}: {error}",
            path.display()
        );
    }
}
