//! Filesystem Unix sockets for daemon mode (C6, C10', C2').
//!
//! Only the operator protocol types (`operator_protocol`) exist on every
//! platform: the desktop's linked-machines client speaks them over SSH on
//! Windows too. The socket transport below is Unix-only.
//!
//! The desktop keeps using [`crate::socket`] names on the `GenericNamespaced`
//! transport: an abstract-namespace socket on Linux, a socket file in `/tmp` on
//! macOS. Daemon mode does not use it.
//!
//! # Why daemon mode does not use abstract sockets
//!
//! An abstract socket has no filesystem entry, so it has no owner, no mode and
//! no directory that could protect it. Any local process can connect to it by
//! name, and any local process can bind the same name first and answer in the
//! daemon's place, because there is nothing to check before the kernel hands
//! the connection over. There is no permission bit that can fail closed, and
//! the transport does not exist on macOS at all. Daemon mode therefore uses a
//! socket file inside a directory this module verifies: C10' fixes that directory
//! at `0711 root:root`, each socket at `0660` with the daemon as owner and a
//! dedicated group, and each socket keeps a uid allowlist.
//!
//! # Production adopts the socket, it never binds one
//!
//! C10 has the daemon start only through systemd's root-owned socket
//! activation. The unit creates `dir/<name>.sock` as `SocketUser=dbflux`,
//! `SocketGroup=dbflux-agents` (or `dbflux-operator`) and `SocketMode=0660`,
//! and hands the descriptor over; [`adopt_daemon_listener`] accepts it only
//! when the file and the descriptor's own address match that spec exactly. An
//! unprivileged daemon cannot create a socket in a `root:root` directory at
//! all, which is why [`bind_daemon_listener`] exists for development and tests
//! only: it binds as the caller and applies the C10' mode and group itself.
//!
//! # Identity comes only from the kernel
//!
//! Every accepted connection is identified by the uid the kernel reports for
//! its peer (`SO_PEERCRED` on Linux, `LOCAL_PEERCRED` on macOS). A client never
//! states its own identity: the forwarder carries no client id, one that arrives
//! anyway is ignored, and there is no API in this module that accepts one (C2').
//! [`UidIdentityMap`] is the only place a uid becomes a client id, and it refuses
//! a configuration where one uid would hold two ids or one id two uids. The
//! [`PeerPolicy`] of a socket is built from that map, so the two cannot disagree.
//!
//! # Order of checks
//!
//! 1. [`verify_socket_directory`] fails closed on a missing, symlinked,
//!    non-directory, group- or other-accessible, or untrusted-owner directory.
//!    [`SocketDirectory`] can only be obtained from that check, and both bind
//!    and adopt re-check it, so a directory that changed in between is refused.
//! 2. [`adopt_daemon_listener`] requires the socket file to exist as a socket
//!    (never a symlink) with exactly the expected owner, group and mode, and the
//!    inherited descriptor to be bound to that same path. It then calls `listen`
//!    once more, because `SO_PEERCRED` credits the process that listened — PID 1
//!    under socket activation — and every agent would otherwise refuse the daemon
//!    as root.
//!    [`bind_daemon_listener`] refuses an invalid socket name, probes a stale
//!    path (a live listener is left alone, a non-socket or another uid's socket
//!    is an error, only a dead socket of the expected uid is removed), sets
//!    `0660`, and removes the socket it created when the mode or group cannot be
//!    applied.
//! 3. [`DaemonListener::accept_authorized`] reads the peer uid and returns a
//!    [`PeerRefusal`] for peers outside the allowlist, dropping their stream
//!    before any frame is read.
//! 4. [`connect_daemon_socket`] verifies the server's uid on the client side and
//!    drops the stream on a mismatch.

#[cfg(unix)]
mod activation;
mod connection_call;
mod connection_form;
#[cfg(unix)]
mod directory;
#[cfg(unix)]
mod error;
#[cfg(unix)]
mod group;
#[cfg(unix)]
mod identity;
#[cfg(unix)]
mod listener;
mod operator_protocol;
#[cfg(unix)]
mod peer;
mod profile_admin;
mod profile_edit;
mod sso_login;
#[cfg(unix)]
pub use activation::{
    ACTIVATION_VARIABLES, AGENT_SOCKET_NAME, FIRST_INHERITED_FD, InheritedChannelListeners,
    InheritedSockets, OPERATOR_SOCKET_NAME, clear_activation_environment,
    clear_activation_variables, inherited_sockets, prepare_inherited_fds,
    take_inherited_channel_listeners,
};
pub use connection_call::{ConnectionCallOptions, call_connection, db_error_response};
pub use connection_form::ServedDriver;
#[cfg(unix)]
pub use directory::{SocketDirectory, SocketDirectoryPolicy, verify_socket_directory};
#[cfg(unix)]
pub use error::DaemonSocketError;
#[cfg(unix)]
pub use group::resolve_group_gid;
#[cfg(unix)]
pub use identity::UidIdentityMap;
#[cfg(unix)]
pub use listener::{
    AdoptedSocketSpec, DaemonListener, DaemonSocketOptions, FileIdentity, SOCKET_DIRECTORY_MODE,
    SOCKET_FILE_MODE, adopt_daemon_listener, bind_daemon_listener, socket_file_path,
    validate_socket_name,
};
pub use operator_protocol::{
    ALL_CAPABILITIES, AUDIT_UNAVAILABLE_KEY, ApprovalClient, ApprovalConnection, ApprovalDetail,
    ApprovalPlan, ApprovalRule, AuditEventSummary, CarriedAuthProfile, ConfirmationChallenge,
    DEFAULT_AUDIT_EVENTS, EventFrameType, Handshake, HandshakeViolation, MAX_AUDIT_EVENTS,
    MAX_FRAME_BYTES, MAX_PAGE_BYTES, MAX_PAGE_ROWS, MAX_RETAINED_BYTES, MAX_RETAINED_ROWS,
    OPERATOR_PROTOCOL_VERSION, OperatorCapability, OperatorEvent, OperatorEventFrame, OperatorOp,
    OperatorReply, OperatorRequest, OperatorResponse, OperatorSecret, PageInfo,
    PendingApprovalSummary, ProfileSummary, RowEstimate, RowSample, SecretValue, ServerFrame,
    StatementConfirmation, StoreState, TruncatedBy, WithAuditNotice, error_code,
};
#[cfg(unix)]
pub use peer::{
    AcceptOutcome, PeerConnection, PeerPolicy, PeerRefusal, connect_daemon_socket, current_uid,
};
pub use profile_admin::{BoundAgent, ProfileImpact, ProfileSecretSlot, SecretKind};
pub use profile_edit::{ProfileSettings, ProfileUpdate, StoredCredential};
pub use sso_login::{SsoLoginOutcome, is_aws_verification_url};

#[cfg(test)]
mod tests;
