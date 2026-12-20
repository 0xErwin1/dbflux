//! Carried content, materialized for a driver that can only read a path (C5).
//!
//! The daemon prefers handing content over in memory. Where a driver's API
//! takes a path (the MySQL driver reads its TLS files at every connect and
//! every cancel), the content is written into a private directory for exactly
//! as long as the connection lives:
//!
//! - the directory is `$RUNTIME_DIRECTORY` (systemd's memory-backed
//!   `RuntimeDirectory=`) when the unit has one, and the unit's private
//!   temporary directory otherwise;
//! - inside it, `dbflux-carried/` is owned by the daemon's user with mode
//!   0700, and each connection gets its own 0700 directory with 0600 files;
//! - dropping the [`MaterializedFiles`] overwrites the files and removes the
//!   directory, and [`CarriedRoot::sweep_stale`] removes whatever an earlier
//!   run left behind, which the daemon calls before it serves anything.

use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use dbflux_core::CarriedFileKind;
use uuid::Uuid;

const ROOT_NAME: &str = "dbflux-carried";

/// Where materialized files live.
#[derive(Debug, Clone)]
pub(crate) struct CarriedRoot {
    directory: PathBuf,
}

impl CarriedRoot {
    /// The unit's runtime directory when systemd gave it one, its temporary
    /// directory otherwise.
    pub(crate) fn from_environment() -> Self {
        Self::under(&base_directory(
            std::env::var_os("RUNTIME_DIRECTORY"),
            std::env::temp_dir(),
        ))
    }

    pub(crate) fn under(base: &Path) -> Self {
        Self {
            directory: base.join(ROOT_NAME),
        }
    }

    #[cfg(test)]
    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }

    /// Makes the root exist as a private directory of the daemon's user and
    /// empties it. Returns how many stale entries it removed.
    pub(crate) fn sweep_stale(&self) -> Result<usize, String> {
        self.ensure_private_root()?;
        let entries = std::fs::read_dir(&self.directory).map_err(|error| {
            format!(
                "cannot list the carried-file directory {}: {error}",
                self.directory.display()
            )
        })?;
        let mut removed = 0;
        for entry in entries.flatten() {
            let path = entry.path();
            // `remove_dir_all` and `remove_file` never follow a symlink, so a
            // planted link is removed, not traversed.
            let result = match entry.file_type() {
                Ok(kind) if kind.is_dir() => std::fs::remove_dir_all(&path),
                _ => std::fs::remove_file(&path),
            };
            match result {
                Ok(()) => removed += 1,
                Err(error) => {
                    return Err(format!(
                        "cannot remove the stale carried files at {}: {error}",
                        path.display()
                    ));
                }
            }
        }
        Ok(removed)
    }

    fn ensure_private_root(&self) -> Result<(), String> {
        let create = std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&self.directory);
        if let Err(error) = create
            && error.kind() != std::io::ErrorKind::AlreadyExists
        {
            return Err(format!(
                "cannot create the carried-file directory {}: {error}",
                self.directory.display()
            ));
        }
        // A directory something else created, or a link to one, is not ours.
        let metadata = std::fs::symlink_metadata(&self.directory).map_err(|error| {
            format!(
                "cannot inspect the carried-file directory {}: {error}",
                self.directory.display()
            )
        })?;
        let daemon_uid = dbflux_ipc::daemon_socket::current_uid();
        if !metadata.is_dir() || metadata.uid() != daemon_uid {
            return Err(format!(
                "the carried-file directory {} is not a directory owned by the daemon's user",
                self.directory.display()
            ));
        }
        if metadata.mode() & 0o077 != 0 {
            std::fs::set_permissions(&self.directory, std::fs::Permissions::from_mode(0o700))
                .map_err(|error| {
                    format!(
                        "cannot make the carried-file directory {} private: {error}",
                        self.directory.display()
                    )
                })?;
        }
        Ok(())
    }

    /// Writes `files` into a fresh private directory.
    pub(crate) fn materialize(
        &self,
        files: &[(CarriedFileKind, &str)],
    ) -> Result<MaterializedFiles, String> {
        self.ensure_private_root()?;
        let directory = self.directory.join(Uuid::new_v4().to_string());
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&directory)
            .map_err(|error| format!("cannot create a directory for the carried files: {error}"))?;
        // From here the guard owns the directory: a failure below removes it.
        let mut materialized = MaterializedFiles {
            directory,
            paths: Vec::new(),
        };
        for (kind, content) in files {
            let path = materialized.directory.join(kind.secret_name());
            write_private(&path, content.as_bytes()).map_err(|error| {
                format!(
                    "cannot write the {} for the connection: {error}",
                    kind.secret_name()
                )
            })?;
            materialized.paths.push((*kind, path));
        }
        Ok(materialized)
    }
}

/// The first absolute directory `RUNTIME_DIRECTORY` names, or `fallback`.
pub(super) fn base_directory(
    runtime_directory: Option<std::ffi::OsString>,
    fallback: PathBuf,
) -> PathBuf {
    runtime_directory
        .and_then(|value| std::env::split_paths(&value).next())
        .filter(|path| path.is_absolute())
        .unwrap_or(fallback)
}

fn write_private(path: &Path, content: &[u8]) -> std::io::Result<()> {
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(content)?;
    file.flush()
}

/// The files of one connection. Dropping it removes them.
#[derive(Debug)]
pub(crate) struct MaterializedFiles {
    directory: PathBuf,
    paths: Vec<(CarriedFileKind, PathBuf)>,
}

impl MaterializedFiles {
    pub(crate) fn paths(&self) -> &[(CarriedFileKind, PathBuf)] {
        &self.paths
    }

    #[cfg(test)]
    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }
}

impl Drop for MaterializedFiles {
    fn drop(&mut self) {
        for (_, path) in &self.paths {
            overwrite_with_zeros(path);
        }
        if let Err(error) = std::fs::remove_dir_all(&self.directory)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            log::warn!(
                "cannot remove the carried files at {}: {error}",
                self.directory.display()
            );
        }
    }
}

fn overwrite_with_zeros(path: &Path) {
    let Ok(length) = std::fs::metadata(path).map(|metadata| metadata.len()) else {
        return;
    };
    let Ok(mut file) = std::fs::OpenOptions::new().write(true).open(path) else {
        return;
    };
    let zeros = vec![0_u8; usize::try_from(length).unwrap_or(0)];
    if let Err(error) = file.write_all(&zeros) {
        log::debug!("cannot overwrite a carried file before removing it: {error}");
    }
}
