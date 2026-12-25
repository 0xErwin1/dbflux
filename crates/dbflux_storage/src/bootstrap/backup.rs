//! A copy of the whole database in one file.

use std::fs::{self, OpenOptions};
use std::io;
use std::path::Path;

use super::StorageRuntime;
use crate::error::StorageError;
use crate::paths;

impl StorageRuntime {
    /// Writes a consistent copy of the database to `destination`, which must
    /// not exist. Other connections keep reading and writing meanwhile.
    ///
    /// `VACUUM INTO` reads one snapshot, committed pages still in the WAL
    /// included, and writes a self-contained file. It goes to a temporary name
    /// beside `destination` and is linked into place once complete: a hard link
    /// fails instead of replacing an existing file.
    pub fn backup_to(&self, destination: &Path) -> Result<(), StorageError> {
        let io_error = |source| StorageError::Io {
            path: destination.to_path_buf(),
            source,
        };

        let name = destination
            .file_name()
            .ok_or_else(|| io_error(io::ErrorKind::InvalidInput.into()))?;
        let partial = destination.with_file_name(format!(
            ".{}.{}.partial",
            name.to_string_lossy(),
            uuid::Uuid::new_v4()
        ));
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&partial)
            .map_err(io_error)?;

        let published = self.fill_backup(&partial).and_then(|()| {
            fs::hard_link(&partial, destination).map_err(io_error)?;
            sync_parent(destination).map_err(io_error)
        });

        if let Err(error) = fs::remove_file(&partial) {
            log::warn!("Could not remove {}: {error}", partial.display());
        }

        published
    }

    fn fill_backup(&self, partial: &Path) -> Result<(), StorageError> {
        paths::secure_file_permissions(partial)?;

        let target = partial.to_str().ok_or_else(|| {
            StorageError::Data(format!("backup path {} is not UTF-8", partial.display()))
        })?;
        self.open_dbflux_db()?.execute("VACUUM INTO ?1", [target])?;

        OpenOptions::new()
            .write(true)
            .open(partial)
            .and_then(|file| file.sync_all())
            .map_err(|source| StorageError::Io {
                path: partial.to_path_buf(),
                source,
            })
    }
}

/// Makes the new directory entry durable, where directories can be synced.
fn sync_parent(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _unsupported = path;

    Ok(())
}
