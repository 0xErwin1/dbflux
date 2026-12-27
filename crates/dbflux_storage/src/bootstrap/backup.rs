//! A copy of the whole database in one file.

use std::fs::{self, OpenOptions};
use std::io;
use std::path::Path;

use rusqlite::OpenFlags;

use super::StorageRuntime;
use crate::change_tracking::ChangeTracking;
use crate::error::StorageError;
use crate::paths;
use crate::sqlite::open_existing;

impl ChangeTracking {
    /// [`StorageRuntime::backup_to`] of the database this tracking is of.
    pub fn backup_to(&self, destination: &Path) -> Result<(), StorageError> {
        let database = self.database().ok_or_else(|| {
            StorageError::Data("the path of the database is not known".to_string())
        })?;

        backup(database, destination)
    }
}

impl StorageRuntime {
    /// Writes a consistent copy of the database to `destination`, which must
    /// not exist. Other connections keep reading and writing meanwhile. A
    /// database that is missing is not created, and a copy without its
    /// migrations does not get the name.
    ///
    /// `VACUUM INTO` reads one snapshot, committed pages still in the WAL
    /// included, and writes a self-contained file. It goes to a temporary name
    /// beside `destination` and is linked into place once complete: a hard link
    /// fails instead of replacing an existing file. See [`publish`] for a file
    /// system without them.
    pub fn backup_to(&self, destination: &Path) -> Result<(), StorageError> {
        backup(&self.dbflux_db_path, destination)
    }
}

fn backup(database: &Path, destination: &Path) -> Result<(), StorageError> {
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

    let published = fill_backup(database, &partial).and_then(|()| {
        publish(&partial, destination, |from, to| fs::hard_link(from, to)).map_err(io_error)
    });

    discard_partial(&partial);
    published
}

fn fill_backup(database: &Path, partial: &Path) -> Result<(), StorageError> {
    paths::secure_file_permissions(partial)?;

    let target = partial.to_str().ok_or_else(|| {
        StorageError::Data(format!("backup path {} is not UTF-8", partial.display()))
    })?;
    open_existing(database, OpenFlags::SQLITE_OPEN_READ_WRITE)?
        .execute("VACUUM INTO ?1", [target])?;
    require_database(partial, database)?;

    OpenOptions::new()
        .write(true)
        .open(partial)
        .and_then(|file| file.sync_all())
        .map_err(|source| StorageError::Io {
            path: partial.to_path_buf(),
            source,
        })
}

fn require_database(copy: &Path, source: &Path) -> Result<(), StorageError> {
    let migrations: rusqlite::Result<i64> = open_existing(copy, OpenFlags::SQLITE_OPEN_READ_ONLY)?
        .query_row("SELECT COUNT(*) FROM sys_migrations", [], |row| row.get(0));

    let reason = match migrations {
        Ok(0) => "no migration was applied to it".to_string(),
        Ok(_) => return Ok(()),
        Err(error) => error.to_string(),
    };

    Err(StorageError::Data(format!(
        "{} was not backed up, its copy is not a DBFlux database: {reason}",
        source.display()
    )))
}

/// Gives the finished copy its name, without replacing a file. Where hard links
/// do not work, the name is first taken with an empty file, which fails if the
/// name is in use, and the copy is then renamed over it.
pub(super) fn publish(
    partial: &Path,
    destination: &Path,
    hard_link: fn(&Path, &Path) -> io::Result<()>,
) -> io::Result<()> {
    match hard_link(partial, destination) {
        Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(destination)?;
            if let Err(error) = fs::rename(partial, destination) {
                remove_if_present(destination);
                return Err(error);
            }
        }
        linked => linked?,
    }
    sync_parent(destination)
}

pub(super) fn discard_partial(partial: &Path) {
    let mut journal = partial.as_os_str().to_owned();
    journal.push("-journal");

    remove_if_present(partial);
    remove_if_present(Path::new(&journal));
}

fn remove_if_present(path: &Path) {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            log::warn!("Could not remove {}: {error}", path.display());
        }
        _ => {}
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
