//! A file the operator names on the server itself (C5).
//!
//! The usual copy carries the content of a desktop file into the store. An
//! operator may instead point a profile at a file that already lives here (a
//! CA the VM's own tooling maintains). The daemon trusts such a file only when
//! nobody who could swap it or read a private key out of it can: it is a
//! regular file owned by root or by the daemon's user, writable by neither its
//! group nor others, and — for a private key — readable by neither; no
//! directory on the way to it may let anyone else replace what it holds; and
//! it is not one of the daemon's own files. The same check runs when the copy
//! arrives and again when the connection is made, because the file can change
//! in between.

use std::fs::File;
use std::io::Read as _;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use dbflux_core::{CarriedFileKind, MAX_CARRIED_FILE_BYTES};

const GROUP_OR_OTHERS_WRITE: u32 = 0o022;
const GROUP_OR_OTHERS_ACCESS: u32 = 0o077;
const STICKY: u32 = 0o1000;

/// The directories the daemon keeps its own files in, which no profile may
/// name a file of.
#[derive(Debug, Clone, Default)]
pub(crate) struct DaemonDirectories(Vec<PathBuf>);

impl DaemonDirectories {
    #[cfg(test)]
    pub(crate) fn new(directories: Vec<PathBuf>) -> Self {
        Self(directories)
    }

    /// The data, config, state and cache directories of this process, the
    /// directory of the secret store, the carried-files directory and the
    /// unit's credentials directory.
    pub(crate) fn of_daemon(
        store_path: &Path,
        carried_directory: &Path,
        credentials_directory: Option<&Path>,
    ) -> Self {
        let own_data = [
            dirs::data_dir(),
            dirs::config_dir(),
            dirs::state_dir(),
            dirs::cache_dir(),
        ]
        .into_iter()
        .flatten()
        .map(|base| base.join("dbflux"));
        // A bare file name resolves against the working directory. When that is
        // `/`, protecting the parent would refuse every file, so only the
        // store itself is protected there.
        let store_directory =
            std::path::absolute(store_path)
                .ok()
                .map(|store| match store.parent() {
                    Some(parent) if parent.parent().is_some() => parent.to_path_buf(),
                    _ => store,
                });
        // An empty path is a prefix of every path.
        let credentials_directory = credentials_directory
            .filter(|directory| !directory.as_os_str().is_empty())
            .map(Path::to_path_buf);

        Self(
            own_data
                .chain(store_directory)
                .chain(credentials_directory)
                .chain([carried_directory.to_path_buf()])
                .collect(),
        )
    }

    /// Whether `resolved`, a canonical path, is inside one of them. Each is
    /// resolved here, since it may not exist yet when the daemon starts.
    pub(crate) fn contains(&self, resolved: &Path) -> bool {
        self.0.iter().any(|directory| {
            let directory = std::fs::canonicalize(directory).unwrap_or_else(|_| directory.clone());
            resolved.starts_with(directory)
        })
    }
}

/// Checks `path` as the daemon's own user and returns the resolved file the
/// check looked at, which is the one to open.
pub(crate) fn validate_server_local(
    directories: &DaemonDirectories,
    kind: CarriedFileKind,
    path: &str,
) -> Result<PathBuf, String> {
    validate_server_local_as(
        dbflux_ipc::daemon_socket::current_uid(),
        directories,
        kind,
        path,
    )
}

/// Checks `path` as a daemon that runs as `daemon_uid`.
pub(crate) fn validate_server_local_as(
    daemon_uid: u32,
    directories: &DaemonDirectories,
    kind: CarriedFileKind,
    path: &str,
) -> Result<PathBuf, String> {
    let named = Path::new(path);
    if !named.is_absolute() {
        return Err(format!(
            "'{path}' is not an absolute path, so it names nothing on this server; send the \
             file's content with the copy, or name a file by its absolute path on the server"
        ));
    }
    // Climbing out of a daemon directory resolves only through an entry that
    // exists, which would tell the entries of that directory apart.
    if named
        .components()
        .any(|part| part == std::path::Component::ParentDir)
    {
        return Err(format!(
            "'{path}' goes up with '..'; name the file by its direct path on the server"
        ));
    }
    let canonical = std::fs::canonicalize(named);
    // Refused before anything else is told, so that the answer does not show
    // which files the daemon's directories hold.
    let located = match &canonical {
        Ok(resolved) => resolved.clone(),
        Err(_) => nearest_existing(named),
    };
    if directories.contains(&located) {
        return Err(format!(
            "'{path}' is inside the DBFlux server's own directories, which no connection may \
             read; keep the file elsewhere, for example under /etc"
        ));
    }
    let resolved = canonical.map_err(|error| match error.kind() {
        std::io::ErrorKind::NotFound => format!(
            "'{path}' does not exist on this server; send the file's content with the copy, or \
             name a file that exists here"
        ),
        _ => format!("'{path}' cannot be resolved on this server: {error}"),
    })?;
    let metadata = std::fs::metadata(&resolved)
        .map_err(|error| format!("'{path}' cannot be inspected on this server: {error}"))?;
    if !metadata.is_file() {
        return Err(format!("'{path}' is not a regular file"));
    }

    if !trusted_owner(metadata.uid(), daemon_uid) {
        return Err(format!(
            "'{path}' is owned by uid {}; the server trusts only files owned by root or by the \
             daemon's user (uid {daemon_uid})",
            metadata.uid()
        ));
    }
    let mode = metadata.mode() & 0o7777;
    if mode & GROUP_OR_OTHERS_WRITE != 0 {
        return Err(format!(
            "'{path}' is writable by its group or by others (mode {mode:04o}), so its content \
             could be replaced"
        ));
    }
    if kind.is_private_key() && mode & GROUP_OR_OTHERS_ACCESS != 0 {
        return Err(format!(
            "'{path}' is a private key readable by its group or by others (mode {mode:04o}); \
             make it readable by its owner only"
        ));
    }

    check_ancestors(daemon_uid, &resolved, path)?;

    File::open(&resolved).map_err(|error| {
        format!("'{path}' cannot be read by the daemon (uid {daemon_uid}): {error}")
    })?;
    Ok(resolved)
}

/// The content of a server-local proxy CA, checked like any server-local file
/// and read no further than a carried file may be long.
pub(crate) fn read_server_proxy_ca(
    directories: &DaemonDirectories,
    path: &str,
) -> Result<Vec<u8>, String> {
    let resolved = validate_server_local(directories, CarriedFileKind::ProxyCa, path)?;
    let unreadable = |error: std::io::Error| format!("'{path}' cannot be read: {error}");
    let mut content = Vec::new();
    File::open(resolved)
        .map_err(unreadable)?
        .take(MAX_CARRIED_FILE_BYTES as u64 + 1)
        .read_to_end(&mut content)
        .map_err(unreadable)?;
    if content.len() > MAX_CARRIED_FILE_BYTES {
        return Err(format!(
            "'{path}' is longer than the {MAX_CARRIED_FILE_BYTES} bytes a CA file may hold"
        ));
    }
    Ok(content)
}

fn nearest_existing(named: &Path) -> PathBuf {
    named
        .ancestors()
        .skip(1)
        .find_map(|ancestor| std::fs::canonicalize(ancestor).ok())
        .unwrap_or_else(|| named.to_path_buf())
}

/// Every directory above `resolved` must be one where only root or the daemon
/// can replace an entry: a sticky directory of root, such as `/tmp`, lets
/// others add entries but not replace the trusted one below it.
pub(super) fn check_ancestors(daemon_uid: u32, resolved: &Path, path: &str) -> Result<(), String> {
    for directory in resolved.ancestors().skip(1) {
        let shown = directory.display();
        let metadata = std::fs::metadata(directory).map_err(|error| {
            format!("'{path}' is below '{shown}', which cannot be inspected: {error}")
        })?;
        let shared_but_sticky = metadata.uid() == 0 && metadata.mode() & STICKY != 0;
        if !trusted_owner(metadata.uid(), daemon_uid)
            || (metadata.mode() & GROUP_OR_OTHERS_WRITE != 0 && !shared_but_sticky)
        {
            return Err(format!(
                "'{path}' is below '{shown}', which is not owned by root or the daemon's user, \
                 or is writable by its group or by others (uid {}, mode {:04o}), so the file \
                 could be replaced",
                metadata.uid(),
                metadata.mode() & 0o7777
            ));
        }
    }
    Ok(())
}

fn trusted_owner(owner: u32, daemon_uid: u32) -> bool {
    owner == 0 || owner == daemon_uid
}
