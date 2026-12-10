use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use super::DaemonSocketError;

/// Directory permission bits that hand the socket directory to someone other
/// than its owner: group read (`0o040`), group write (`0o020`), other read
/// (`0o004`) and other write (`0o002`).
pub(crate) const GROUP_OR_OTHER_ACCESS: u32 = 0o066;

/// Which uids may own the daemon socket directory (C4, C10').
///
/// Production fixes the directory at `0711 root:root`, so its only allowed
/// owner is root. Tests and development machines run unprivileged, so the
/// allowed set is injectable instead of hardcoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SocketDirectoryPolicy {
    allowed_owner_uids: BTreeSet<u32>,
}

impl SocketDirectoryPolicy {
    pub fn new(allowed_owner_uids: impl IntoIterator<Item = u32>) -> Self {
        Self {
            allowed_owner_uids: allowed_owner_uids.into_iter().collect(),
        }
    }

    /// The C10' production policy: the socket directory belongs to root.
    pub fn root_owned() -> Self {
        Self::new([0])
    }

    pub fn allowed_owner_uids(&self) -> &BTreeSet<u32> {
        &self.allowed_owner_uids
    }

    pub fn allows_owner(&self, uid: u32) -> bool {
        self.allowed_owner_uids.contains(&uid)
    }
}

/// A socket directory that already passed [`verify_socket_directory`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SocketDirectory {
    path: PathBuf,
    owner_uid: u32,
    mode: u32,
    policy: SocketDirectoryPolicy,
}

impl SocketDirectory {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn owner_uid(&self) -> u32 {
        self.owner_uid
    }

    pub fn mode(&self) -> u32 {
        self.mode
    }

    pub(crate) fn policy(&self) -> &SocketDirectoryPolicy {
        &self.policy
    }
}

/// Verifies the directory that holds the daemon sockets, and fails closed on
/// everything that would let another user reach or replace a socket.
///
/// The directory is inspected with `symlink_metadata`, so a symlink is refused
/// instead of followed. Any group or other access bit is refused, because group
/// or other write lets a foreign user unlink a socket and bind its own, and
/// group or other read exposes the socket names: C10' fixes the mode at `0711`
/// (owner `rwx`, everyone else traverse only), which passes. The owner must be
/// one of `policy`'s allowed uids, which is `root` in production (C10').
pub fn verify_socket_directory(
    path: impl AsRef<Path>,
    policy: &SocketDirectoryPolicy,
) -> Result<SocketDirectory, DaemonSocketError> {
    let path = path.as_ref();
    let metadata = fs::symlink_metadata(path).map_err(|source| {
        let path = path.to_path_buf();
        if source.kind() == io::ErrorKind::NotFound {
            DaemonSocketError::SocketDirectoryMissing { path, source }
        } else {
            DaemonSocketError::SocketDirectoryUnreadable { path, source }
        }
    })?;

    let file_type = metadata.file_type();
    if file_type.is_symlink() {
        return Err(DaemonSocketError::SocketDirectoryIsSymlink {
            path: path.to_path_buf(),
        });
    }
    if !file_type.is_dir() {
        return Err(DaemonSocketError::SocketDirectoryNotADirectory {
            path: path.to_path_buf(),
        });
    }
    let mode = metadata.mode() & 0o777;
    if mode & GROUP_OR_OTHER_ACCESS != 0 {
        return Err(
            DaemonSocketError::SocketDirectoryAccessibleByGroupOrOthers {
                path: path.to_path_buf(),
                mode,
            },
        );
    }
    let owner_uid = metadata.uid();
    if !policy.allows_owner(owner_uid) {
        return Err(DaemonSocketError::SocketDirectoryOwnerNotAllowed {
            path: path.to_path_buf(),
            owner_uid,
            allowed_uids: policy.allowed_owner_uids().clone(),
        });
    }

    reject_symlinked_ancestors(path)?;

    Ok(SocketDirectory {
        path: path.to_path_buf(),
        owner_uid,
        mode,
        policy: policy.clone(),
    })
}

/// Refuses a socket directory whose pathname travels through a symlink.
///
/// The checks above describe the leaf itself; a symlinked ancestor can redirect
/// or disconnect the whole pathname while the leaf keeps passing them, so every
/// component on the way to the leaf is refused too. Only the symlink is checked
/// on ancestors: their owner and mode are not the daemon's to demand, and the
/// peer-uid check stays the authority on who may talk.
fn reject_symlinked_ancestors(path: &Path) -> Result<(), DaemonSocketError> {
    for ancestor in path.ancestors().skip(1) {
        let metadata = fs::symlink_metadata(ancestor).map_err(|source| {
            DaemonSocketError::SocketDirectoryUnreadable {
                path: ancestor.to_path_buf(),
                source,
            }
        })?;
        if metadata.file_type().is_symlink() {
            return Err(DaemonSocketError::SocketDirectoryIsSymlink {
                path: ancestor.to_path_buf(),
            });
        }
    }
    Ok(())
}
