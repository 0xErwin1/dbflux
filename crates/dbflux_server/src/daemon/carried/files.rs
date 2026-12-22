//! Carried content, materialized for a driver that can only read a path (C5).
//!
//! The daemon prefers handing content over in memory. Where a driver's API
//! takes a path (the MySQL driver reads its TLS files at every connect and
//! every cancel), the content is written into a private directory for exactly
//! as long as the connection lives:
//!
//! - the directory is the one the configuration names
//!   (`carried_directory`, `/run/dbflux-carried` by default), which
//!   systemd-tmpfiles creates on tmpfs for the daemon's user with mode 0700, so
//!   a private key never reaches the disk. The daemon never creates it, never
//!   loosens or tightens it and never falls back to `/tmp`: when it is
//!   missing, not a directory owned by the daemon's user, or accessible to
//!   group or others, the connection that needs carried files is refused;
//! - each connection gets its own 0700 directory inside it, with 0600 files;
//! - dropping the [`MaterializedFiles`] overwrites the files and removes the
//!   directory, and [`CarriedRoot::sweep_stale`] removes whatever an earlier
//!   run left behind, which the daemon calls before it serves anything.

use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use dbflux_core::CarriedFileKind;
use uuid::Uuid;

/// Where materialized files live.
#[derive(Debug, Clone)]
pub(crate) struct CarriedRoot {
    directory: PathBuf,
}

impl CarriedRoot {
    pub(crate) fn at(directory: PathBuf) -> Self {
        Self { directory }
    }

    #[cfg(test)]
    pub(crate) fn directory(&self) -> &Path {
        &self.directory
    }

    /// Empties the directory. Returns how many stale entries it removed, or
    /// why the directory cannot be trusted.
    pub(crate) fn sweep_stale(&self) -> Result<usize, String> {
        self.verify()?;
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

    /// Checks, without changing anything, that the directory is one the
    /// daemon may put a private key in.
    fn verify(&self) -> Result<(), String> {
        let shown = self.directory.display();
        let metadata = std::fs::symlink_metadata(&self.directory).map_err(|error| {
            if error.kind() == std::io::ErrorKind::NotFound {
                format!(
                    "the carried-file directory {shown} does not exist; systemd-tmpfiles creates \
                     it on tmpfs from dbflux-server.tmpfiles.conf, and the daemon never writes \
                     carried files anywhere else"
                )
            } else {
                format!("cannot inspect the carried-file directory {shown}: {error}")
            }
        })?;
        let daemon_uid = dbflux_ipc::daemon_socket::current_uid();
        if !metadata.is_dir() || metadata.uid() != daemon_uid {
            return Err(format!(
                "the carried-file directory {shown} is not a directory owned by the daemon's user"
            ));
        }
        if metadata.mode() & 0o077 != 0 {
            return Err(format!(
                "the carried-file directory {shown} is accessible to group or others (mode {:04o}); \
                 it must be 0700",
                metadata.mode() & 0o7777
            ));
        }
        Ok(())
    }

    /// Writes `files` into a fresh private directory.
    pub(crate) fn materialize(
        &self,
        files: &[(CarriedFileKind, &str)],
    ) -> Result<MaterializedFiles, String> {
        self.verify()?;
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
            // The SQL Server driver picks the certificate format by extension.
            let path = materialized
                .directory
                .join(format!("{}.pem", kind.secret_name()));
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
