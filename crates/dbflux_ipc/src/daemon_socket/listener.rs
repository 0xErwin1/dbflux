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

#[derive(Debug)]
pub struct DaemonListener {
    listener: UnixListener,
    socket_path: PathBuf,
}

impl DaemonListener {
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Accepts one connection and returns it only when the kernel-attested peer
    /// uid is allowlisted (C2', C10'). A refused stream is dropped here, before
    /// any frame is read.
    ///
    /// `Err(_)` is an accept I/O failure: the accept loop must stop.
    /// `Ok(AcceptOutcome::Refused(_))` is one peer refused by policy: the accept
    /// loop keeps going.
    pub async fn accept_authorized(
        &self,
        policy: &PeerPolicy,
    ) -> Result<AcceptOutcome, DaemonSocketError> {
        let (stream, _address) =
            self.listener
                .accept()
                .await
                .map_err(|source| DaemonSocketError::AcceptFailed {
                    path: self.socket_path.clone(),
                    source,
                })?;
        let peer = PeerConnection::from_accepted(stream, &self.socket_path)?;
        match policy.authorize(&self.socket_path, peer.uid()) {
            Ok(()) => Ok(AcceptOutcome::Authorized(peer)),
            // `peer` is dropped here, before any frame is read.
            Err(refusal) => Ok(AcceptOutcome::Refused(refusal)),
        }
    }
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

    Ok(DaemonListener {
        listener,
        socket_path,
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
    })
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
