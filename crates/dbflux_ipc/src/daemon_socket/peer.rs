use std::collections::BTreeSet;
use std::error::Error;
use std::fmt;
use std::path::{Path, PathBuf};

use tokio::net::UnixStream;

use super::DaemonSocketError;
use super::identity::UidIdentityMap;

/// Which peer uids may talk to a socket (C2', C10').
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerPolicy {
    allowed_uids: BTreeSet<u32>,
}

impl PeerPolicy {
    /// The allowlist is the uid set of the identity map, so the peers allowed to
    /// connect and the uids that own a client id cannot disagree: one agent user
    /// per uid, one client id per uid (C2').
    pub fn from_identity_map(identities: &UidIdentityMap) -> Self {
        Self {
            allowed_uids: identities.uids().collect(),
        }
    }

    /// An allowlist of uids that own no client id: the operator socket's shape
    /// (C10'). One uid per operator, decided by the configuration, and no
    /// identity is derived from it beyond the uid itself.
    pub fn from_uids(uids: impl IntoIterator<Item = u32>) -> Self {
        Self {
            allowed_uids: uids.into_iter().collect(),
        }
    }

    fn allows(&self, uid: u32) -> bool {
        self.allowed_uids.contains(&uid)
    }

    /// `Ok(())` means the peer may talk to `socket_path`; `Err` carries the
    /// refusal a caller logs or audits.
    pub fn authorize(&self, socket_path: &Path, peer_uid: u32) -> Result<(), PeerRefusal> {
        if self.allows(peer_uid) {
            return Ok(());
        }
        Err(PeerRefusal {
            socket_path: socket_path.to_path_buf(),
            peer_uid,
            allowed_uids: self.allowed_uids.clone(),
        })
    }
}

/// One peer refused because its kernel-attested uid is not allowlisted.
///
/// This is a value, not an error of the socket layer: an accept loop keeps
/// accepting after it. It carries what a caller needs to log or audit the
/// refusal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerRefusal {
    socket_path: PathBuf,
    peer_uid: u32,
    allowed_uids: BTreeSet<u32>,
}

impl PeerRefusal {
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    pub fn peer_uid(&self) -> u32 {
        self.peer_uid
    }

    pub fn allowed_uids(&self) -> &BTreeSet<u32> {
        &self.allowed_uids
    }
}

impl fmt::Display for PeerRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "refused peer uid {} on socket {}: allowed uids are {:?}",
            self.peer_uid,
            self.socket_path.display(),
            self.allowed_uids
        )
    }
}

impl Error for PeerRefusal {}

/// The result of accepting one connection.
///
/// An accept loop continues on [`AcceptOutcome::Refused`] and stops when
/// `accept_authorized` returns `Err`: that is an accept I/O failure, while a
/// refusal is one peer the policy turned away.
#[derive(Debug)]
pub enum AcceptOutcome {
    /// The peer uid is allowlisted; the stream is ready for frames.
    Authorized(PeerConnection),
    /// The peer uid is not allowlisted; the stream was dropped unread.
    Refused(PeerRefusal),
}

/// An accepted connection together with the identity the kernel attests.
#[derive(Debug)]
pub struct PeerConnection {
    stream: UnixStream,
    uid: u32,
}

impl PeerConnection {
    pub(crate) fn from_accepted(
        stream: UnixStream,
        path: &Path,
    ) -> Result<Self, DaemonSocketError> {
        let credentials =
            stream
                .peer_cred()
                .map_err(|source| DaemonSocketError::PeerCredentialsUnavailable {
                    path: path.to_path_buf(),
                    source,
                })?;
        Ok(Self {
            stream,
            uid: credentials.uid(),
        })
    }

    /// The uid the kernel reports for the peer, never one the peer stated.
    pub fn uid(&self) -> u32 {
        self.uid
    }

    pub fn stream(&self) -> &UnixStream {
        &self.stream
    }

    pub fn into_stream(self) -> UnixStream {
        self.stream
    }
}

/// The uid this process runs as.
///
/// Daemon mode compares it against the operator and agent uids at startup (C4):
/// an agent that runs as the daemon's own user proves nothing about identity and
/// could open the daemon's storage itself.
#[expect(
    unsafe_code,
    reason = "libc FFI: `getuid` takes no arguments, has no preconditions and cannot fail"
)]
pub fn current_uid() -> u32 {
    // SAFETY: `getuid` only reads the process credentials.
    unsafe { libc::getuid() }
}

/// Connects to a daemon socket and verifies the server's uid before handing the
/// stream to the caller (C10'). A mismatch is an error and the stream is
/// dropped, so nothing is written to an impostor.
pub async fn connect_daemon_socket(
    path: impl AsRef<Path>,
    expected_uid: u32,
) -> Result<UnixStream, DaemonSocketError> {
    let path = path.as_ref();
    let stream =
        UnixStream::connect(path)
            .await
            .map_err(|source| DaemonSocketError::ConnectFailed {
                path: path.to_path_buf(),
                source,
            })?;
    let credentials =
        stream
            .peer_cred()
            .map_err(|source| DaemonSocketError::PeerCredentialsUnavailable {
                path: path.to_path_buf(),
                source,
            })?;

    let actual_uid = credentials.uid();
    if actual_uid != expected_uid {
        // `stream` is dropped here, before a frame is written.
        return Err(DaemonSocketError::ServerUidMismatch {
            path: path.to_path_buf(),
            expected_uid,
            actual_uid,
        });
    }

    Ok(stream)
}
