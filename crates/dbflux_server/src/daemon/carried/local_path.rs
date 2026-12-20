//! A file the operator names on the server itself (C5).
//!
//! The usual copy carries the content of a desktop file into the store. An
//! operator may instead point a profile at a file that already lives here (a
//! CA the VM's own tooling maintains). The daemon trusts such a file only when
//! nobody who could swap it or read a private key out of it can: it is a
//! regular file owned by root or by the daemon's user, writable by neither its
//! group nor others, and — for a private key — readable by neither; the
//! directory holding it must not let anyone replace it either. The same check
//! runs when the copy arrives and again when the connection is made, because
//! the file can change in between.

use std::fs::File;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use dbflux_core::CarriedFileKind;

const GROUP_OR_OTHERS_WRITE: u32 = 0o022;
const GROUP_OR_OTHERS_ACCESS: u32 = 0o077;

/// Checks `path` as the daemon's own user.
pub(crate) fn validate_server_local(kind: CarriedFileKind, path: &str) -> Result<(), String> {
    validate_server_local_as(dbflux_ipc::daemon_socket::current_uid(), kind, path)
}

/// Checks `path` as a daemon that runs as `daemon_uid`.
pub(crate) fn validate_server_local_as(
    daemon_uid: u32,
    kind: CarriedFileKind,
    path: &str,
) -> Result<(), String> {
    let named = Path::new(path);
    if !named.is_absolute() {
        return Err(format!(
            "'{path}' is not an absolute path, so it names nothing on this server; send the \
             file's content with the copy, or name a file by its absolute path on the server"
        ));
    }
    let resolved = std::fs::canonicalize(named).map_err(|error| match error.kind() {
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

    let directory = resolved
        .parent()
        .ok_or_else(|| format!("'{path}' has no directory"))?;
    let directory_metadata = std::fs::metadata(directory).map_err(|error| {
        format!("the directory of '{path}' cannot be inspected on this server: {error}")
    })?;
    if !trusted_owner(directory_metadata.uid(), daemon_uid)
        || directory_metadata.mode() & GROUP_OR_OTHERS_WRITE != 0
    {
        return Err(format!(
            "the directory of '{path}' is not owned by root or the daemon's user, or is writable \
             by its group or by others, so the file could be replaced"
        ));
    }

    File::open(&resolved).map_err(|error| {
        format!("'{path}' cannot be read by the daemon (uid {daemon_uid}): {error}")
    })?;
    Ok(())
}

fn trusted_owner(owner: u32, daemon_uid: u32) -> bool {
    owner == 0 || owner == daemon_uid
}
