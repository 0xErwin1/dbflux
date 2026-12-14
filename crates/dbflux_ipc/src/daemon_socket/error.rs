use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use std::io;
use std::os::unix::io::RawFd;
use std::path::PathBuf;

/// Every refusal of the daemon socket layer names the path and the problem it
/// found, so a caller can log or audit it without reconstructing the reason.
#[derive(Debug)]
#[non_exhaustive]
pub enum DaemonSocketError {
    SocketDirectoryMissing {
        path: PathBuf,
        source: io::Error,
    },
    SocketDirectoryUnreadable {
        path: PathBuf,
        source: io::Error,
    },
    SocketDirectoryIsSymlink {
        path: PathBuf,
    },
    SocketDirectoryNotADirectory {
        path: PathBuf,
    },
    SocketDirectoryAccessibleByGroupOrOthers {
        path: PathBuf,
        mode: u32,
    },
    SocketDirectoryOwnerNotAllowed {
        path: PathBuf,
        owner_uid: u32,
        allowed_uids: BTreeSet<u32>,
    },
    InvalidSocketName {
        name: String,
        problem: &'static str,
    },
    SocketPathOccupied {
        path: PathBuf,
        occupied_by: &'static str,
    },
    SocketPathUnreadable {
        path: PathBuf,
        source: io::Error,
    },
    SocketPathProbeFailed {
        path: PathBuf,
        source: io::Error,
    },
    SocketInUse {
        path: PathBuf,
    },
    StaleSocketOwnerNotExpected {
        path: PathBuf,
        owner_uid: u32,
        expected_uid: u32,
    },
    StaleSocketRemovalFailed {
        path: PathBuf,
        source: io::Error,
    },
    SocketBindFailed {
        path: PathBuf,
        source: io::Error,
    },
    SocketModeFailed {
        path: PathBuf,
        mode: u32,
        source: io::Error,
    },
    SocketGroupChangeFailed {
        path: PathBuf,
        gid: u32,
        source: io::Error,
    },
    AdoptedSocketMissing {
        path: PathBuf,
    },
    AdoptedSocketNotASocket {
        path: PathBuf,
        actual: &'static str,
    },
    AdoptedSocketOwnerMismatch {
        path: PathBuf,
        expected_uid: u32,
        actual_uid: u32,
    },
    AdoptedSocketGroupMismatch {
        path: PathBuf,
        expected_gid: u32,
        actual_gid: u32,
    },
    AdoptedSocketModeMismatch {
        path: PathBuf,
        expected_mode: u32,
        actual_mode: u32,
    },
    AdoptedSocketPathMismatch {
        path: PathBuf,
        listener_path: Option<PathBuf>,
    },
    AdoptedSocketNotStream {
        path: PathBuf,
        socket_type: libc::c_int,
    },
    AdoptedSocketNotListening {
        path: PathBuf,
    },
    AdoptedSocketOptionsUnavailable {
        path: PathBuf,
        source: io::Error,
    },
    AdoptedSocketSetupFailed {
        path: PathBuf,
        source: io::Error,
    },
    InheritedSocketSetupFailed {
        descriptor: RawFd,
        source: io::Error,
    },
    UnknownGroup {
        name: String,
    },
    GroupLookupFailed {
        name: String,
        source: io::Error,
    },
    ListenPidInvalid {
        value: Option<String>,
    },
    ListenPidMismatch {
        listen_pid: u32,
        process_pid: u32,
    },
    ListenFdsInvalid {
        value: Option<String>,
    },
    ListenFdNamesMissing,
    ListenFdNamesMismatch {
        descriptors: usize,
        names: usize,
    },
    InvalidInheritedSocketName {
        name: String,
    },
    DuplicateInheritedSocketName {
        name: String,
    },
    InheritedSocketMissing {
        name: String,
    },
    AcceptFailed {
        path: PathBuf,
        source: io::Error,
    },
    PeerCredentialsUnavailable {
        path: PathBuf,
        source: io::Error,
    },
    ServerUidMismatch {
        path: PathBuf,
        expected_uid: u32,
        actual_uid: u32,
    },
    ConnectFailed {
        path: PathBuf,
        source: io::Error,
    },
    DuplicateUid {
        uid: u32,
    },
    DuplicateClientId {
        client_id: String,
    },
    InvalidClientId {
        client_id: String,
        problem: &'static str,
    },
    UnknownUid {
        uid: u32,
    },
}

impl fmt::Display for DaemonSocketError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SocketDirectoryMissing { .. }
            | Self::SocketDirectoryUnreadable { .. }
            | Self::SocketDirectoryIsSymlink { .. }
            | Self::SocketDirectoryNotADirectory { .. }
            | Self::SocketDirectoryAccessibleByGroupOrOthers { .. }
            | Self::SocketDirectoryOwnerNotAllowed { .. } => self.fmt_directory(formatter),
            Self::InvalidSocketName { .. }
            | Self::SocketPathOccupied { .. }
            | Self::SocketPathUnreadable { .. }
            | Self::SocketPathProbeFailed { .. }
            | Self::SocketInUse { .. }
            | Self::StaleSocketOwnerNotExpected { .. }
            | Self::StaleSocketRemovalFailed { .. }
            | Self::SocketBindFailed { .. }
            | Self::SocketModeFailed { .. }
            | Self::SocketGroupChangeFailed { .. } => self.fmt_socket_file(formatter),
            Self::AdoptedSocketMissing { .. }
            | Self::AdoptedSocketNotASocket { .. }
            | Self::AdoptedSocketOwnerMismatch { .. }
            | Self::AdoptedSocketGroupMismatch { .. }
            | Self::AdoptedSocketModeMismatch { .. }
            | Self::AdoptedSocketPathMismatch { .. }
            | Self::AdoptedSocketNotStream { .. }
            | Self::AdoptedSocketNotListening { .. }
            | Self::AdoptedSocketOptionsUnavailable { .. }
            | Self::AdoptedSocketSetupFailed { .. }
            | Self::InheritedSocketSetupFailed { .. } => self.fmt_adoption(formatter),
            Self::UnknownGroup { .. }
            | Self::GroupLookupFailed { .. }
            | Self::ListenPidInvalid { .. }
            | Self::ListenPidMismatch { .. }
            | Self::ListenFdsInvalid { .. }
            | Self::ListenFdNamesMissing
            | Self::ListenFdNamesMismatch { .. }
            | Self::InvalidInheritedSocketName { .. }
            | Self::DuplicateInheritedSocketName { .. }
            | Self::InheritedSocketMissing { .. } => self.fmt_activation(formatter),
            Self::AcceptFailed { .. }
            | Self::PeerCredentialsUnavailable { .. }
            | Self::ServerUidMismatch { .. }
            | Self::ConnectFailed { .. } => self.fmt_peer(formatter),
            Self::DuplicateUid { .. }
            | Self::DuplicateClientId { .. }
            | Self::InvalidClientId { .. }
            | Self::UnknownUid { .. } => self.fmt_identity(formatter),
        }
    }
}

/// The message of each variant, grouped by the concern that raises it. `fmt` routes every
/// variant to exactly one group, so a new variant fails to compile until it is routed;
/// a group never sees a variant of another one.
impl DaemonSocketError {
    fn fmt_directory(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SocketDirectoryMissing { path, source } => write!(
                formatter,
                "socket directory {} must exist: {source}",
                path.display()
            ),
            Self::SocketDirectoryUnreadable { path, source } => write!(
                formatter,
                "cannot read socket directory {}: {source}",
                path.display()
            ),
            Self::SocketDirectoryIsSymlink { path } => write!(
                formatter,
                "socket directory {} is a symlink, which is refused",
                path.display()
            ),
            Self::SocketDirectoryNotADirectory { path } => write!(
                formatter,
                "socket directory {} is not a directory",
                path.display()
            ),
            Self::SocketDirectoryAccessibleByGroupOrOthers { path, mode } => write!(
                formatter,
                "socket directory {} has mode {mode:04o}, which grants read or write access to \
                 group or others",
                path.display()
            ),
            Self::SocketDirectoryOwnerNotAllowed {
                path,
                owner_uid,
                allowed_uids,
            } => write!(
                formatter,
                "socket directory {} is owned by uid {owner_uid}, which is not one of \
                 {allowed_uids:?}",
                path.display()
            ),
            other => write!(formatter, "{other:?}"),
        }
    }

    fn fmt_socket_file(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSocketName { name, problem } => {
                write!(formatter, "invalid socket name '{name}': {problem}")
            }
            Self::SocketPathOccupied { path, occupied_by } => write!(
                formatter,
                "socket path {} is already occupied by {occupied_by}, which is never removed",
                path.display()
            ),
            Self::SocketPathUnreadable { path, source } => write!(
                formatter,
                "cannot inspect socket path {}: {source}",
                path.display()
            ),
            Self::SocketPathProbeFailed { path, source } => write!(
                formatter,
                "cannot tell whether the socket at {} is still in use: {source}",
                path.display()
            ),
            Self::SocketInUse { path } => write!(
                formatter,
                "the socket at {} is still in use by a live listener, so it is left in place",
                path.display()
            ),
            Self::StaleSocketOwnerNotExpected {
                path,
                owner_uid,
                expected_uid,
            } => write!(
                formatter,
                "stale socket {} is owned by uid {owner_uid} instead of uid {expected_uid}, \
                 so it is left in place",
                path.display()
            ),
            Self::StaleSocketRemovalFailed { path, source } => write!(
                formatter,
                "cannot remove stale socket {}: {source}",
                path.display()
            ),
            Self::SocketBindFailed { path, source } => {
                write!(formatter, "cannot bind socket {}: {source}", path.display())
            }
            Self::SocketModeFailed { path, mode, source } => write!(
                formatter,
                "cannot set mode {mode:04o} on socket {}: {source}",
                path.display()
            ),
            Self::SocketGroupChangeFailed { path, gid, source } => write!(
                formatter,
                "cannot give socket {} to group {gid}: {source}",
                path.display()
            ),
            other => write!(formatter, "{other:?}"),
        }
    }

    fn fmt_adoption(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AdoptedSocketMissing { path } => write!(
                formatter,
                "cannot adopt an inherited listener: {} does not exist",
                path.display()
            ),
            Self::AdoptedSocketNotASocket { path, actual } => write!(
                formatter,
                "cannot adopt an inherited listener: {} is {actual}, not a socket",
                path.display()
            ),
            Self::AdoptedSocketOwnerMismatch {
                path,
                expected_uid,
                actual_uid,
            } => write!(
                formatter,
                "cannot adopt {}: expected owner uid {expected_uid} but the socket is owned by \
                 uid {actual_uid}",
                path.display()
            ),
            Self::AdoptedSocketGroupMismatch {
                path,
                expected_gid,
                actual_gid,
            } => write!(
                formatter,
                "cannot adopt {}: expected group {expected_gid} but the socket belongs to group \
                 {actual_gid}",
                path.display()
            ),
            Self::AdoptedSocketModeMismatch {
                path,
                expected_mode,
                actual_mode,
            } => write!(
                formatter,
                "cannot adopt {}: expected mode {expected_mode:04o} but the socket has mode \
                 {actual_mode:04o}",
                path.display()
            ),
            Self::AdoptedSocketPathMismatch {
                path,
                listener_path,
            } => match listener_path {
                Some(listener_path) => write!(
                    formatter,
                    "cannot adopt the inherited listener: it is bound to {} instead of {}",
                    listener_path.display(),
                    path.display()
                ),
                None => write!(
                    formatter,
                    "cannot adopt the inherited listener: it is not bound to a filesystem path, \
                     so it cannot be {}",
                    path.display()
                ),
            },
            Self::AdoptedSocketNotStream { path, socket_type } => write!(
                formatter,
                "cannot adopt {}: the descriptor is socket type {socket_type} instead of a \
                 stream ({})",
                path.display(),
                libc::SOCK_STREAM
            ),
            Self::AdoptedSocketNotListening { path } => write!(
                formatter,
                "cannot adopt {}: the descriptor is a stream socket that is not listening",
                path.display()
            ),
            Self::AdoptedSocketOptionsUnavailable { path, source } => write!(
                formatter,
                "cannot read the socket options of the adopted descriptor for {}: {source}",
                path.display()
            ),
            Self::AdoptedSocketSetupFailed { path, source } => write!(
                formatter,
                "cannot hand the adopted socket {} to the runtime: {source}",
                path.display()
            ),
            Self::InheritedSocketSetupFailed { descriptor, source } => write!(
                formatter,
                "cannot prepare the inherited descriptor {descriptor}: {source}"
            ),
            other => write!(formatter, "{other:?}"),
        }
    }

    fn fmt_activation(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownGroup { name } => {
                write!(formatter, "the group '{name}' does not exist on this host")
            }
            Self::GroupLookupFailed { name, source } => {
                write!(formatter, "cannot look up the group '{name}': {source}")
            }
            Self::ListenPidInvalid { value } => match value {
                Some(value) => write!(formatter, "LISTEN_PID='{value}' is not a process id"),
                None => write!(
                    formatter,
                    "LISTEN_PID is not set, so the inherited descriptors cannot belong to this \
                     process"
                ),
            },
            Self::ListenPidMismatch {
                listen_pid,
                process_pid,
            } => write!(
                formatter,
                "LISTEN_PID is {listen_pid} but this process is pid {process_pid}, so the inherited \
                 descriptors are refused"
            ),
            Self::ListenFdsInvalid { value } => match value {
                Some(value) => write!(formatter, "LISTEN_FDS='{value}' is not a descriptor count"),
                None => write!(
                    formatter,
                    "LISTEN_FDS is not set, so no descriptor was inherited"
                ),
            },
            Self::ListenFdNamesMissing => write!(
                formatter,
                "LISTEN_FDNAMES is not set, so the inherited descriptors cannot be selected by name"
            ),
            Self::ListenFdNamesMismatch { descriptors, names } => write!(
                formatter,
                "LISTEN_FDS announces {descriptors} descriptors but LISTEN_FDNAMES names {names}"
            ),
            Self::InvalidInheritedSocketName { name } => write!(
                formatter,
                "LISTEN_FDNAMES contains an empty or padded name ('{name}'), which cannot be \
                 selected"
            ),
            Self::DuplicateInheritedSocketName { name } => write!(
                formatter,
                "LISTEN_FDNAMES names '{name}' more than once, so selecting it is ambiguous"
            ),
            Self::InheritedSocketMissing { name } => {
                write!(formatter, "no inherited descriptor is named '{name}'")
            }
            other => write!(formatter, "{other:?}"),
        }
    }

    fn fmt_peer(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AcceptFailed { path, source } => write!(
                formatter,
                "cannot accept a connection on socket {}: {source}",
                path.display()
            ),
            Self::PeerCredentialsUnavailable { path, source } => write!(
                formatter,
                "cannot read the peer credentials of socket {}: {source}",
                path.display()
            ),
            Self::ServerUidMismatch {
                path,
                expected_uid,
                actual_uid,
            } => write!(
                formatter,
                "refused server on socket {}: expected uid {expected_uid} but the peer is uid \
                 {actual_uid}",
                path.display()
            ),
            Self::ConnectFailed { path, source } => write!(
                formatter,
                "cannot connect to socket {}: {source}",
                path.display()
            ),
            other => write!(formatter, "{other:?}"),
        }
    }

    fn fmt_identity(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateUid { uid } => write!(
                formatter,
                "uid {uid} is mapped to more than one client id, which is refused"
            ),
            Self::DuplicateClientId { client_id } => write!(
                formatter,
                "client id '{client_id}' is mapped to more than one uid, which is refused"
            ),
            Self::InvalidClientId { client_id, problem } => {
                write!(formatter, "invalid client id '{client_id}': {problem}")
            }
            Self::UnknownUid { uid } => {
                write!(formatter, "uid {uid} has no registered client id")
            }
            other => write!(formatter, "{other:?}"),
        }
    }
}

impl DaemonSocketError {
    /// Whether a failed `accept` is worth retrying (C11).
    ///
    /// The kernel reports some accept failures as transient: a connection that was
    /// aborted between the handshake and the accept (`ECONNABORTED`), a signal
    /// (`EINTR`), and running out of descriptors, buffers or memory
    /// (`EMFILE`, `ENFILE`, `ENOBUFS`, `ENOMEM`). They say nothing about the
    /// listener, so an accept loop backs off briefly and keeps serving instead of
    /// taking the daemon down. Every other failure — a descriptor that is not a
    /// socket, a listener that was closed, a permission the kernel refuses — is
    /// permanent and stops the loop with the error.
    pub fn is_transient_accept(&self) -> bool {
        let Self::AcceptFailed { source, .. } = self else {
            return false;
        };
        match source.raw_os_error() {
            Some(code) => [
                libc::ECONNABORTED,
                libc::EINTR,
                libc::EMFILE,
                libc::ENFILE,
                libc::ENOBUFS,
                libc::ENOMEM,
            ]
            .contains(&code),
            None => matches!(
                source.kind(),
                io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::Interrupted
                    | io::ErrorKind::OutOfMemory
            ),
        }
    }
}

impl Error for DaemonSocketError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::SocketDirectoryMissing { source, .. }
            | Self::SocketDirectoryUnreadable { source, .. }
            | Self::SocketPathUnreadable { source, .. }
            | Self::SocketPathProbeFailed { source, .. }
            | Self::StaleSocketRemovalFailed { source, .. }
            | Self::SocketBindFailed { source, .. }
            | Self::SocketModeFailed { source, .. }
            | Self::SocketGroupChangeFailed { source, .. }
            | Self::AdoptedSocketOptionsUnavailable { source, .. }
            | Self::AdoptedSocketSetupFailed { source, .. }
            | Self::InheritedSocketSetupFailed { source, .. }
            | Self::GroupLookupFailed { source, .. }
            | Self::AcceptFailed { source, .. }
            | Self::PeerCredentialsUnavailable { source, .. }
            | Self::ConnectFailed { source, .. } => Some(source),
            _ => None,
        }
    }
}
