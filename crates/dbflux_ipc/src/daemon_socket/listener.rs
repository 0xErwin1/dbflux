use std::fs;
use std::io;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt, chown};
use std::os::unix::io::{AsRawFd, RawFd};
use std::os::unix::net::UnixListener as StdUnixListener;
use std::os::unix::net::UnixStream as StdUnixStream;
use std::path::{Path, PathBuf};

use tokio::net::UnixListener;

use super::DaemonSocketError;
use super::directory::{SocketDirectory, verify_socket_directory};
use super::peer::{AcceptOutcome, PeerConnection, PeerPolicy};

/// C10': the socket directory is `0711 root:root`.
pub const SOCKET_DIRECTORY_MODE: u32 = 0o711;
/// C10': every daemon socket is `0660` with a dedicated group.
pub const SOCKET_FILE_MODE: u32 = 0o660;

const SOCKET_FILE_EXTENSION: &str = "sock";

/// Refuses a socket name that could leave the checked directory or be
/// ambiguous on disk.
///
/// A name is a single path component: no `/`, no `..`, and nothing empty or
/// invisible.
pub fn validate_socket_name(name: &str) -> Result<(), DaemonSocketError> {
    let problem = if name.is_empty() {
        Some("the name is empty")
    } else if name.contains('/') {
        Some("the name must not contain '/'")
    } else if name.contains("..") {
        Some("the name must not contain '..'")
    } else if name.contains('\0') {
        Some("the name must not contain a NUL byte")
    } else if name
        .chars()
        .any(|character| character.is_whitespace() || character.is_control())
    {
        Some("the name must not contain whitespace or control characters")
    } else if name == "." {
        Some("the name must not be '.'")
    } else {
        None
    };

    match problem {
        Some(problem) => Err(DaemonSocketError::InvalidSocketName {
            name: name.to_string(),
            problem,
        }),
        None => Ok(()),
    }
}

/// The socket file a daemon channel is bound at: `dir/<name>.sock`.
pub fn socket_file_path(
    directory: &SocketDirectory,
    name: &str,
) -> Result<PathBuf, DaemonSocketError> {
    validate_socket_name(name)?;
    Ok(directory
        .path()
        .join(format!("{name}.{SOCKET_FILE_EXTENSION}")))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DaemonSocketOptions {
    name: String,
    expected_uid: u32,
    socket_gid: Option<u32>,
}

impl DaemonSocketOptions {
    /// `expected_uid` is the uid that owns daemon sockets: a stale socket is
    /// only replaced when its owner matches, so the daemon can never unlink
    /// another user's socket.
    pub fn new(name: impl Into<String>, expected_uid: u32) -> Self {
        Self {
            name: name.into(),
            expected_uid,
            socket_gid: None,
        }
    }

    /// Hands the socket file to `gid` (C10': `dbflux-agents` or
    /// `dbflux-operator`). A failed chown is an error, never ignored.
    pub fn with_socket_gid(mut self, gid: u32) -> Self {
        self.socket_gid = Some(gid);
        self
    }
}

/// The device and inode of a file, which is how a listener tells the socket it
/// created from whatever is at the path later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileIdentity {
    dev: u64,
    ino: u64,
}

impl FileIdentity {
    fn of(metadata: &fs::Metadata) -> Self {
        Self {
            dev: metadata.dev(),
            ino: metadata.ino(),
        }
    }

    /// The identity of the file at `path`, read without following a symlink.
    fn of_path(path: &Path) -> Result<Self, DaemonSocketError> {
        fs::symlink_metadata(path)
            .map(|metadata| Self::of(&metadata))
            .map_err(|source| DaemonSocketError::SocketPathUnreadable {
                path: path.to_path_buf(),
                source,
            })
    }
}

#[derive(Debug)]
pub struct DaemonListener {
    listener: UnixListener,
    socket_path: PathBuf,
    /// Set only when this call bound the socket: production adopts the unit's
    /// descriptor, and the unit owns that file.
    bound_identity: Option<FileIdentity>,
}

impl DaemonListener {
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Removes the socket file this listener bound, and only that file.
    ///
    /// A development run must not leave its socket behind, but by the time it
    /// stops something else may be at the path: an operator's file, or a socket
    /// another process bound after this one's was removed. The device and inode
    /// recorded at bind time are what says whether the file is still the one this
    /// listener created, so nothing else is ever deleted. `Ok(false)` means there
    /// was nothing of this listener's to remove; an adopted listener always
    /// answers that, because the unit owns its socket.
    pub fn remove_bound_socket(&self) -> io::Result<bool> {
        let Some(bound) = self.bound_identity else {
            return Ok(false);
        };

        let current = match fs::symlink_metadata(&self.socket_path) {
            Ok(metadata) => FileIdentity::of(&metadata),
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(error),
        };
        if current != bound {
            return Ok(false);
        }

        fs::remove_file(&self.socket_path)?;
        Ok(true)
    }

    /// Accepts one connection and returns it only when the kernel-attested peer
    /// uid is allowlisted (C2', C10'). A refused stream is dropped here, before
    /// any frame is read.
    ///
    /// `Err(_)` is an accept I/O failure: the accept loop must stop. A peer whose
    /// credentials cannot be read is dropped and the next one accepted.
    /// `Ok(AcceptOutcome::Refused(_))` is one peer refused by policy: the accept
    /// loop keeps going.
    pub async fn accept_authorized(
        &self,
        policy: &PeerPolicy,
    ) -> Result<AcceptOutcome, DaemonSocketError> {
        self.accept_authorized_with(policy, |stream| {
            stream.peer_cred().map(|credentials| credentials.uid())
        })
        .await
    }

    /// [`Self::accept_authorized`] with the credential read injected, so the
    /// failure of one connection's read can be exercised.
    ///
    /// A connection whose credentials cannot be read cannot be identified, so it
    /// is dropped unread and the loop accepts the next one: the failure belongs
    /// to that socket, not to the listener.
    pub(crate) async fn accept_authorized_with(
        &self,
        policy: &PeerPolicy,
        credentials: impl Fn(&tokio::net::UnixStream) -> io::Result<u32>,
    ) -> Result<AcceptOutcome, DaemonSocketError> {
        loop {
            let (stream, _address) =
                self.listener
                    .accept()
                    .await
                    .map_err(|source| DaemonSocketError::AcceptFailed {
                        path: self.socket_path.clone(),
                        source,
                    })?;
            let uid = match credentials(&stream) {
                Ok(uid) => uid,
                Err(source) => {
                    // `stream` is dropped here, before any frame is read.
                    log::warn!(
                        "dropped a connection on {} whose peer credentials cannot be read: {}",
                        self.socket_path.display(),
                        DaemonSocketError::PeerCredentialsUnavailable {
                            path: self.socket_path.clone(),
                            source,
                        }
                    );
                    continue;
                }
            };
            let peer = PeerConnection::from_identified(stream, uid);
            return match policy.authorize(&self.socket_path, peer.uid()) {
                // A forwarder drops every connection it queued before the
                // daemon listened. They must not take the slots of the uid.
                Ok(()) if ended_without_a_byte(peer.stream()) => continue,
                Ok(()) => Ok(AcceptOutcome::Authorized(peer)),
                // `peer` is dropped here, before any frame is read.
                Err(refusal) => Ok(AcceptOutcome::Refused(refusal)),
            };
        }
    }
}

/// Whether the peer already closed the connection and left nothing to read.
#[expect(
    unsafe_code,
    reason = "libc FFI: `recv` with `MSG_PEEK`, which tokio's `UnixStream` does not offer"
)]
fn ended_without_a_byte(stream: &tokio::net::UnixStream) -> bool {
    let mut byte = 0u8;
    // SAFETY: the descriptor stays open while `stream` is borrowed, and the
    // kernel writes at most the one byte `byte` holds.
    let read = unsafe {
        libc::recv(
            stream.as_raw_fd(),
            std::ptr::from_mut(&mut byte).cast(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    read == 0
}

/// Binds a filesystem socket for a daemon channel.
///
/// Development and tests use this; production adopts the socket systemd
/// created ([`adopt_daemon_listener`]), because an unprivileged daemon cannot
/// create a socket in the `root:root` directory C10' requires.
///
/// The directory is checked again here, so a directory that changed after the
/// caller's check is still refused (C10'). A path at the socket location that
/// is not a socket owned by `expected_uid` is an error and is never removed. A
/// socket the expected uid owns is only replaced when nothing answers on it: a
/// live listener is left in place and refused as in use. The new socket gets mode
/// `0660` and, when requested, its group; a socket that cannot get either is
/// removed again before the error is returned.
pub async fn bind_daemon_listener(
    directory: &SocketDirectory,
    options: &DaemonSocketOptions,
) -> Result<DaemonListener, DaemonSocketError> {
    let directory = verify_socket_directory(directory.path(), directory.policy())?;
    let socket_path = socket_file_path(&directory, &options.name)?;

    remove_stale_socket(&socket_path, options.expected_uid)?;

    let listener =
        UnixListener::bind(&socket_path).map_err(|source| DaemonSocketError::SocketBindFailed {
            path: socket_path.clone(),
            source,
        })?;

    // The socket is created with the process umask, so the mode is set
    // explicitly to the C10' value before the listener is handed out.
    if let Err(source) =
        fs::set_permissions(&socket_path, fs::Permissions::from_mode(SOCKET_FILE_MODE))
    {
        discard_failed_socket(&socket_path);
        return Err(DaemonSocketError::SocketModeFailed {
            path: socket_path,
            mode: SOCKET_FILE_MODE,
            source,
        });
    }

    if let Some(gid) = options.socket_gid
        && let Err(source) = chown(&socket_path, None, Some(gid))
    {
        discard_failed_socket(&socket_path);
        return Err(DaemonSocketError::SocketGroupChangeFailed {
            path: socket_path,
            gid,
            source,
        });
    }

    // Recorded before the path is handed to the listener, so the identity is of
    // the file this call created.
    let bound_identity = Some(FileIdentity::of_path(&socket_path)?);
    Ok(DaemonListener {
        listener,
        socket_path,
        bound_identity,
    })
}

/// What the socket file of an inherited listener must look like (C10').
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdoptedSocketSpec {
    name: String,
    owner_uid: u32,
    gid: u32,
}

impl AdoptedSocketSpec {
    /// `owner_uid` and `gid` are what systemd's `SocketUser=`/`SocketGroup=`
    /// produce for this channel; mode is always [`SOCKET_FILE_MODE`].
    pub fn new(name: impl Into<String>, owner_uid: u32, gid: u32) -> Self {
        Self {
            name: name.into(),
            owner_uid,
            gid,
        }
    }

    /// The group the unit must have given the socket.
    pub fn gid(&self) -> u32 {
        self.gid
    }
}

/// Adopts the listening socket systemd created for a daemon channel (C10).
///
/// Production never binds: the unit's root-owned socket activation creates the
/// socket with `SocketUser=dbflux`, `SocketGroup=dbflux-agents|dbflux-operator`
/// and `SocketMode=0660`, and the daemon adopts the inherited descriptor. The
/// descriptor is only handed out when its file and its address are exactly the
/// ones the spec describes; on any mismatch it is dropped.
///
/// # It calls `listen` again, and that is a security requirement
///
/// `SO_PEERCRED` on a connected unix socket reports the process that called
/// `listen`, not the one that calls `accept`. Socket activation has PID 1 call
/// `listen`, so a daemon that only accepted would be credited to uid 0: every
/// agent's `dbflux-agent` reads the socket's owner as `dbflux` and the peer as
/// root, refuses the mismatch, and no agent can ever connect. Adopting therefore
/// calls `listen` once more, after the checks, which hands the socket to this
/// process and makes this process what peers are told they are talking to. The
/// backlog only grows (`SOMAXCONN` is never smaller than the unit's), so a queue
/// the unit already filled is kept — including the connection that triggered the
/// activation. Those queued connections were accepted under the *first* listener,
/// so the kernel keeps crediting them to it (PID 1 in production); only
/// connections made after this call are credited to the daemon. `dbflux-agent`
/// covers that by reconnecting when the peer it reaches is root.
///
/// [`bind_daemon_listener`] stays for development and tests.
pub async fn adopt_daemon_listener(
    inherited: StdUnixListener,
    directory: &SocketDirectory,
    spec: &AdoptedSocketSpec,
) -> Result<DaemonListener, DaemonSocketError> {
    let directory = verify_socket_directory(directory.path(), directory.policy())?;
    let socket_path = socket_file_path(&directory, &spec.name)?;

    verify_adopted_socket_kind(&inherited, &socket_path)?;
    verify_adopted_socket_file(&socket_path, spec)?;
    verify_adopted_address(&inherited, &socket_path)?;

    // See above: without this, peers are credited to the process that listened,
    // which under socket activation is PID 1.
    listen_again(&inherited)?;

    inherited.set_nonblocking(true).map_err(|source| {
        DaemonSocketError::AdoptedSocketSetupFailed {
            path: socket_path.clone(),
            source,
        }
    })?;
    let listener = UnixListener::from_std(inherited).map_err(|source| {
        DaemonSocketError::AdoptedSocketSetupFailed {
            path: socket_path.clone(),
            source,
        }
    })?;

    Ok(DaemonListener {
        listener,
        socket_path,
        bound_identity: None,
    })
}

/// Hands the inherited listening socket to this process, so `SO_PEERCRED` reports
/// it to peers instead of whoever called `listen` before.
///
/// `SOMAXCONN` is the kernel's maximum, never smaller than the backlog the unit
/// bound with, so re-listening cannot shrink a queue that already holds
/// connections.
#[expect(
    unsafe_code,
    reason = "libc FFI: `listen` takes the descriptor this call owns and a backlog constant"
)]
fn listen_again(inherited: &StdUnixListener) -> Result<(), DaemonSocketError> {
    // SAFETY: `inherited` owns an open stream socket, which `verify_adopted_socket_kind`
    // has checked is listening, and `SOMAXCONN` is a backlog the kernel accepts.
    let status = unsafe { libc::listen(inherited.as_raw_fd(), libc::SOMAXCONN) };
    if status != 0 {
        return Err(DaemonSocketError::InheritedSocketSetupFailed {
            descriptor: inherited.as_raw_fd(),
            source: io::Error::last_os_error(),
        });
    }
    Ok(())
}

fn remove_stale_socket(socket_path: &Path, expected_uid: u32) -> Result<(), DaemonSocketError> {
    let metadata = match fs::symlink_metadata(socket_path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(source) => {
            return Err(DaemonSocketError::SocketPathUnreadable {
                path: socket_path.to_path_buf(),
                source,
            });
        }
    };

    let file_type = metadata.file_type();
    if !file_type.is_socket() {
        return Err(DaemonSocketError::SocketPathOccupied {
            path: socket_path.to_path_buf(),
            occupied_by: describe_file_type(&file_type),
        });
    }

    let owner_uid = metadata.uid();
    if owner_uid != expected_uid {
        return Err(DaemonSocketError::StaleSocketOwnerNotExpected {
            path: socket_path.to_path_buf(),
            owner_uid,
            expected_uid,
        });
    }

    // A socket file this uid owns may still have a live listener behind it, and
    // taking that over would let two processes answer on one path. Only a socket
    // nobody answers on is stale.
    match StdUnixStream::connect(socket_path) {
        Ok(stream) => {
            drop(stream);
            return Err(DaemonSocketError::SocketInUse {
                path: socket_path.to_path_buf(),
            });
        }
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionRefused | io::ErrorKind::NotFound
            ) => {}
        Err(source) => {
            return Err(DaemonSocketError::SocketPathProbeFailed {
                path: socket_path.to_path_buf(),
                source,
            });
        }
    }

    fs::remove_file(socket_path).map_err(|source| DaemonSocketError::StaleSocketRemovalFailed {
        path: socket_path.to_path_buf(),
        source,
    })
}

fn describe_file_type(file_type: &fs::FileType) -> &'static str {
    if file_type.is_file() {
        "a regular file"
    } else if file_type.is_dir() {
        "a directory"
    } else if file_type.is_symlink() {
        "a symlink"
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

/// A socket this call bound is not left behind when the C10' ownership cannot be
/// applied to it.
fn discard_failed_socket(socket_path: &Path) {
    if let Err(error) = fs::remove_file(socket_path) {
        log::warn!(
            "cannot remove socket {} after a failed bind: {error}",
            socket_path.display()
        );
    }
}

/// `SO_ACCEPTCONN` is not bound in `libc` for Linux targets, where every DBFlux
/// target uses the asm-generic value (mips and sparc differ and are not targets).
#[cfg(target_os = "linux")]
const SO_ACCEPTCONN: libc::c_int = 30;
#[cfg(not(target_os = "linux"))]
const SO_ACCEPTCONN: libc::c_int = libc::SO_ACCEPTCONN;

/// The length `getsockopt` expects for an integer option.
const INT_OPTION_SIZE: libc::socklen_t = std::mem::size_of::<libc::c_int>() as libc::socklen_t;

/// The inherited descriptor must be a listening stream socket (A1).
///
/// The file checks below describe what a socket *should* look like; this one
/// describes what the descriptor *is*. A descriptor systemd never bound to an
/// accept loop, or one of the wrong socket kind, fails at `accept` instead —
/// after the daemon has already reported itself ready and started opening its
/// storage. Refusing here keeps that failure at startup, where it is visible.
fn verify_adopted_socket_kind(
    inherited: &StdUnixListener,
    socket_path: &Path,
) -> Result<(), DaemonSocketError> {
    let descriptor = inherited.as_raw_fd();

    let socket_type = socket_option(descriptor, libc::SO_TYPE).map_err(|source| {
        DaemonSocketError::AdoptedSocketOptionsUnavailable {
            path: socket_path.to_path_buf(),
            source,
        }
    })?;
    if socket_type != libc::SOCK_STREAM {
        return Err(DaemonSocketError::AdoptedSocketNotStream {
            path: socket_path.to_path_buf(),
            socket_type,
        });
    }

    let accepting = socket_option(descriptor, SO_ACCEPTCONN).map_err(|source| {
        DaemonSocketError::AdoptedSocketOptionsUnavailable {
            path: socket_path.to_path_buf(),
            source,
        }
    })?;
    if accepting == 0 {
        return Err(DaemonSocketError::AdoptedSocketNotListening {
            path: socket_path.to_path_buf(),
        });
    }

    Ok(())
}

/// Reads one integer socket option of `descriptor`.
#[expect(
    unsafe_code,
    reason = "libc FFI: `getsockopt` writes into a buffer this function owns and its length, \
              and the descriptor is the caller's open socket"
)]
fn socket_option(descriptor: RawFd, option: libc::c_int) -> io::Result<libc::c_int> {
    let mut value: libc::c_int = 0;
    let mut length: libc::socklen_t = INT_OPTION_SIZE;
    // SAFETY: `value` and `length` are owned locals the kernel writes into, and
    // their sizes match what `getsockopt` expects for an `int` option.
    let status = unsafe {
        libc::getsockopt(
            descriptor,
            libc::SOL_SOCKET,
            option,
            std::ptr::addr_of_mut!(value).cast(),
            std::ptr::addr_of_mut!(length),
        )
    };
    if status != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(value)
}

/// The file of an adopted socket must be exactly what socket activation
/// promised: a socket (never a symlink), with the expected owner, group and
/// `0660` mode.
fn verify_adopted_socket_file(
    socket_path: &Path,
    spec: &AdoptedSocketSpec,
) -> Result<(), DaemonSocketError> {
    let metadata = match fs::symlink_metadata(socket_path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(DaemonSocketError::AdoptedSocketMissing {
                path: socket_path.to_path_buf(),
            });
        }
        Err(source) => {
            return Err(DaemonSocketError::SocketPathUnreadable {
                path: socket_path.to_path_buf(),
                source,
            });
        }
    };

    let file_type = metadata.file_type();
    if !file_type.is_socket() {
        return Err(DaemonSocketError::AdoptedSocketNotASocket {
            path: socket_path.to_path_buf(),
            actual: describe_file_type(&file_type),
        });
    }

    let actual_uid = metadata.uid();
    if actual_uid != spec.owner_uid {
        return Err(DaemonSocketError::AdoptedSocketOwnerMismatch {
            path: socket_path.to_path_buf(),
            expected_uid: spec.owner_uid,
            actual_uid,
        });
    }

    let actual_gid = metadata.gid();
    if actual_gid != spec.gid {
        return Err(DaemonSocketError::AdoptedSocketGroupMismatch {
            path: socket_path.to_path_buf(),
            expected_gid: spec.gid,
            actual_gid,
        });
    }

    let actual_mode = metadata.mode() & 0o777;
    if actual_mode != SOCKET_FILE_MODE {
        return Err(DaemonSocketError::AdoptedSocketModeMismatch {
            path: socket_path.to_path_buf(),
            expected_mode: SOCKET_FILE_MODE,
            actual_mode,
        });
    }

    Ok(())
}

/// The inherited descriptor must be bound to the socket file this channel owns,
/// so a descriptor for another path can never answer here.
fn verify_adopted_address(
    inherited: &StdUnixListener,
    socket_path: &Path,
) -> Result<(), DaemonSocketError> {
    let address =
        inherited
            .local_addr()
            .map_err(|source| DaemonSocketError::AdoptedSocketSetupFailed {
                path: socket_path.to_path_buf(),
                source,
            })?;
    let listener_path = address.as_pathname().map(Path::to_path_buf);
    if listener_path.as_deref() == Some(socket_path) {
        return Ok(());
    }
    Err(DaemonSocketError::AdoptedSocketPathMismatch {
        path: socket_path.to_path_buf(),
        listener_path,
    })
}
