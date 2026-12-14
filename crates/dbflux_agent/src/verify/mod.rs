//! Which server the forwarder is willing to talk to (C10', S6).
//!
//! A local process that answered on the agent socket before the daemon did would
//! receive the agent's whole MCP session, so the forwarder verifies the peer
//! before it writes a byte.
//!
//! The check has two halves and needs both:
//!
//! - The expected uid is the owner of the socket file. That is trustworthy only
//!   because C10' puts the socket inside a `0711 root:root` directory: a socket
//!   file's owner is whoever created it, and the directory is what keeps anyone
//!   else from creating one there. The forwarder reads it with `lstat`, so a
//!   symlink to a socket somewhere else is refused rather than followed.
//! - The directory itself is checked first, and for the same reason: a socket in
//!   a directory any other user can write, or in a directory the agent itself
//!   owns, proves nothing about who created it. Only a directory owned by root
//!   that group and others cannot write is accepted, unless `--dev` says this is
//!   a development machine.
//! - The actual uid is the kernel's answer for the connected peer
//!   (`SO_PEERCRED`), never something the peer can state about itself.
//!
//! A daemon owned by uid 0 is refused too: production runs it as its own user
//! (C4), and root could open the database the daemon exists to protect. Only a
//! development run, which says so with `--dev`, may talk to one.
//!
//! # A root peer is not always an impostor
//!
//! The kernel copies the credentials of the listening socket into each connection
//! when the connection is made, so a connection queued *before* the daemon called
//! `listen` itself still reports the process that listened first: PID 1, under
//! socket activation. That is exactly the connection that wakes the daemon on the
//! first session after a boot or a socket-unit restart. A root peer is therefore
//! treated as "activation still in progress": the forwarder drops that connection
//! without writing to it and connects again, waiting longer between each try
//! (see [`RetrySchedule`]) until [`ACTIVATION_TOTAL_WAIT`] has passed. A slow
//! activation therefore still succeeds, while a daemon that never takes the socket
//! over is refused after about fifteen seconds. Root already owns the system, so
//! giving it more connections costs nothing, while any *other* uid that is not the
//! socket's owner is refused at once.

use std::fmt;
use std::fs;
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The wait before the second connection to a root peer. Each further wait doubles.
pub(crate) const ACTIVATION_INITIAL_DELAY: Duration = Duration::from_millis(50);

/// The longest single wait between connections, so a late daemon is noticed within
/// this much of coming up.
pub(crate) const ACTIVATION_MAX_DELAY: Duration = Duration::from_secs(2);

/// The total the forwarder waits for a root peer to become the daemon. A cold
/// start (socket unit restarted, service not yet listening) can take seconds; past
/// this the daemon is considered not running.
pub(crate) const ACTIVATION_TOTAL_WAIT: Duration = Duration::from_secs(15);

/// The waits between connections to a root peer: exponential, capped per wait by
/// [`ACTIVATION_MAX_DELAY`] and in total by [`ACTIVATION_TOTAL_WAIT`].
///
/// It holds no clock: the caller sleeps what [`Self::next_delay`] says, so the
/// schedule is decided by attempts alone and a test can run it instantly.
#[derive(Debug, Default)]
pub(crate) struct RetrySchedule {
    attempts: usize,
    waited: Duration,
}

impl RetrySchedule {
    /// The wait before the next connection, or `None` when the budget is spent.
    /// The last wait is shortened to what is left, so the total never exceeds
    /// [`ACTIVATION_TOTAL_WAIT`].
    pub(crate) fn next_delay(&mut self) -> Option<Duration> {
        let remaining = ACTIVATION_TOTAL_WAIT.checked_sub(self.waited)?;
        if remaining.is_zero() {
            return None;
        }
        let doublings = u32::try_from(self.attempts).unwrap_or(u32::MAX).min(16);
        let delay = ACTIVATION_INITIAL_DELAY
            .saturating_mul(1u32 << doublings)
            .min(ACTIVATION_MAX_DELAY)
            .min(remaining);
        self.attempts = self.attempts.saturating_add(1);
        self.waited += delay;
        Some(delay)
    }

    /// Connections opened so far: the first, plus one per wait.
    pub(crate) fn connections(&self) -> usize {
        self.attempts.saturating_add(1)
    }

    pub(crate) fn waited(&self) -> Duration {
        self.waited
    }
}

/// What to do with a connection the forwarder just opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ServerDecision {
    /// The peer is the daemon: start forwarding.
    TalkTo,
    /// The peer is root, which under socket activation means the queued connection
    /// that woke the daemon: close it and connect again.
    Reconnect,
}

/// What the socket's directory has to be for the file owner to mean anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DirectoryKind {
    Symlink,
    Directory,
    /// Anything else: a regular file, a FIFO, a device.
    Other,
}

/// Why the socket's directory is not one the forwarder trusts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DirectoryRefusal {
    Symlink,
    NotADirectory,
    NotRootOwned { owner_uid: u32 },
    WritableByGroupOrOthers { mode: u32 },
}

/// The directory rule of C10', decided from what `lstat` reported.
///
/// A socket file's owner is whoever created the file, so the owner only means
/// something when nobody else could have created it: the directory must belong to
/// root and must not be writable by its group or by everybody. `--dev` is a
/// development machine's own socket, so it skips the rule rather than pretending
/// to satisfy it.
pub(crate) fn verify_directory(
    owner_uid: u32,
    mode: u32,
    kind: DirectoryKind,
    development: bool,
) -> Result<(), DirectoryRefusal> {
    if development {
        return Ok(());
    }
    match kind {
        DirectoryKind::Symlink => return Err(DirectoryRefusal::Symlink),
        DirectoryKind::Other => return Err(DirectoryRefusal::NotADirectory),
        DirectoryKind::Directory => {}
    }
    if owner_uid != 0 {
        return Err(DirectoryRefusal::NotRootOwned { owner_uid });
    }
    if mode & 0o022 != 0 {
        return Err(DirectoryRefusal::WritableByGroupOrOthers { mode });
    }
    Ok(())
}

/// The directory the socket lives in, checked before the socket itself.
pub(crate) fn socket_directory_of(socket_path: &Path) -> Result<PathBuf, Refusal> {
    let Some(directory) = socket_path.parent() else {
        return Err(Refusal::SocketHasNoDirectory {
            path: socket_path.to_path_buf(),
        });
    };
    if directory.as_os_str().is_empty() {
        return Err(Refusal::SocketHasNoDirectory {
            path: socket_path.to_path_buf(),
        });
    }
    Ok(directory.to_path_buf())
}

/// Refuses a socket whose directory a third party could have written to.
pub(crate) fn verify_socket_directory(
    socket_path: &Path,
    development: bool,
) -> Result<(), Refusal> {
    if development {
        return Ok(());
    }

    let directory = socket_directory_of(socket_path)?;
    let metadata =
        fs::symlink_metadata(&directory).map_err(|source| Refusal::SocketDirectoryUnreadable {
            path: directory.clone(),
            source,
        })?;
    let file_type = metadata.file_type();
    let kind = if file_type.is_symlink() {
        DirectoryKind::Symlink
    } else if file_type.is_dir() {
        DirectoryKind::Directory
    } else {
        DirectoryKind::Other
    };

    match verify_directory(metadata.uid(), metadata.mode() & 0o777, kind, development) {
        Ok(()) => Ok(()),
        Err(problem) => Err(Refusal::SocketDirectoryUntrusted {
            path: directory,
            problem,
        }),
    }
}

/// The uid that owns the socket file at `path`.
pub(crate) fn socket_owner_uid(path: &Path) -> Result<u32, Refusal> {
    // `symlink_metadata` is the lstat an owner check needs: it describes the path
    // itself, so a symlink is visible instead of resolving to whatever it names.
    let metadata = fs::symlink_metadata(path).map_err(|source| Refusal::SocketPathUnreadable {
        path: path.to_path_buf(),
        source,
    })?;

    let file_type = metadata.file_type();
    if file_type.is_symlink() {
        return Err(Refusal::SocketPathIsSymlink {
            path: path.to_path_buf(),
        });
    }
    if !file_type.is_socket() {
        return Err(Refusal::SocketPathIsNotASocket {
            path: path.to_path_buf(),
            actual: describe(&file_type),
        });
    }

    Ok(metadata.uid())
}

/// Decides what to do with the connection just opened.
///
/// The peer is accepted only when it is the uid that owns the socket file. A root
/// peer is a [`ServerDecision::Reconnect`], because that is what a connection
/// queued before the daemon listened looks like; the caller owns the retry budget
/// ([`RetrySchedule`]). Every other uid is refused at once.
pub(crate) fn decide_server(
    path: &Path,
    owner_uid: u32,
    peer_uid: u32,
    development: bool,
) -> Result<ServerDecision, Refusal> {
    if owner_uid == 0 && !development {
        return Err(Refusal::ServerRunsAsRoot {
            path: path.to_path_buf(),
        });
    }
    if peer_uid == owner_uid {
        return Ok(ServerDecision::TalkTo);
    }
    if peer_uid == 0 {
        return Ok(ServerDecision::Reconnect);
    }
    Err(Refusal::ServerUidMismatch {
        path: path.to_path_buf(),
        expected_uid: owner_uid,
        actual_uid: peer_uid,
    })
}

fn describe(file_type: &fs::FileType) -> &'static str {
    if file_type.is_dir() {
        "a directory"
    } else if file_type.is_file() {
        "a regular file"
    } else if file_type.is_fifo() {
        "a FIFO"
    } else if file_type.is_char_device() {
        "a character device"
    } else if file_type.is_block_device() {
        "a block device"
    } else {
        "another file type"
    }
}

/// Why the forwarder will not forward.
#[derive(Debug)]
pub(crate) enum Refusal {
    SocketPathUnreadable {
        path: PathBuf,
        source: io::Error,
    },
    SocketHasNoDirectory {
        path: PathBuf,
    },
    SocketDirectoryUnreadable {
        path: PathBuf,
        source: io::Error,
    },
    SocketDirectoryUntrusted {
        path: PathBuf,
        problem: DirectoryRefusal,
    },
    SocketPathIsSymlink {
        path: PathBuf,
    },
    SocketPathIsNotASocket {
        path: PathBuf,
        actual: &'static str,
    },
    ServerRunsAsRoot {
        path: PathBuf,
    },
    ServerUidMismatch {
        path: PathBuf,
        expected_uid: u32,
        actual_uid: u32,
    },
    /// The peer was root on every attempt: the daemon never took the socket over.
    ServerStillRoot {
        path: PathBuf,
        attempts: usize,
        waited: Duration,
    },
}

impl fmt::Display for Refusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SocketPathUnreadable { path, source } => write!(
                formatter,
                "cannot read the agent socket at {}: {source}",
                path.display()
            ),
            Self::SocketHasNoDirectory { path } => write!(
                formatter,
                "refusing to connect to {}: the forwarder only trusts a socket inside a \
                 root-owned directory, and this path names none",
                path.display()
            ),
            Self::SocketDirectoryUnreadable { path, source } => write!(
                formatter,
                "cannot read the directory {} of the agent socket: {source}",
                path.display()
            ),
            Self::SocketDirectoryUntrusted { path, problem } => write!(
                formatter,
                "refusing to connect through {}: {problem}. C10' keeps the agent socket in a \
                 root-owned directory that group and others cannot write, because a socket file's \
                 owner is whoever created it; pass --dev only on a development machine",
                path.display()
            ),
            Self::SocketPathIsSymlink { path } => write!(
                formatter,
                "refusing to connect to {}: it is a symlink, and the forwarder only talks to the \
                 socket file the daemon owns",
                path.display()
            ),
            Self::SocketPathIsNotASocket { path, actual } => write!(
                formatter,
                "refusing to connect to {}: it is {actual}, not a socket",
                path.display()
            ),
            Self::ServerRunsAsRoot { path } => write!(
                formatter,
                "refusing to connect to the daemon on {}: it is owned by uid 0, and the daemon \
                 never runs as root; pass --dev only on a development machine",
                path.display()
            ),
            Self::ServerUidMismatch {
                path,
                expected_uid,
                actual_uid,
            } => write!(
                formatter,
                "refusing to talk to the process on {}: the socket file is owned by uid \
                 {expected_uid} but the peer is uid {actual_uid}",
                path.display()
            ),
            Self::ServerStillRoot {
                path,
                attempts,
                waited,
            } => write!(
                formatter,
                "refusing to talk to the process on {}: the peer was uid 0 (root) on all \
                 {attempts} attempts over {waited:?}, so the daemon never took the socket over; \
                 is the service unit running?",
                path.display()
            ),
        }
    }
}

impl std::fmt::Display for DirectoryRefusal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Symlink => write!(formatter, "it is a symlink"),
            Self::NotADirectory => write!(formatter, "it is not a directory"),
            Self::NotRootOwned { owner_uid } => {
                write!(formatter, "it is owned by uid {owner_uid}, not by root")
            }
            Self::WritableByGroupOrOthers { mode } => write!(
                formatter,
                "mode {mode:04o} lets its group or anybody else write to it"
            ),
        }
    }
}

impl std::error::Error for Refusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::SocketPathUnreadable { source, .. }
            | Self::SocketDirectoryUnreadable { source, .. } => Some(source),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests;
