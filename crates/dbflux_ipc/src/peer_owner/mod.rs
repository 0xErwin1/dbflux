//! Client-side check of who is at the other end of a local socket.
//!
//! Socket names are predictable and, on Linux, live in the abstract namespace,
//! so another local user can bind one first. Every client verifies the owner of
//! the process it reached before it writes a byte. Daemon mode does not use
//! this: its sockets have their own uid rules in [`crate::daemon_socket`].

use std::io;

use interprocess::local_socket::traits::StreamCommon;
use interprocess::local_socket::{Name, Stream, prelude::*};

/// Who must own the server process a client connects to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerOwner(Option<u32>);

impl ServerOwner {
    /// The user this process runs as. Every production client uses this.
    pub const CURRENT_USER: Self = Self(None);

    /// A specific uid, so a refusal can be exercised without a second user.
    pub const fn uid(uid: u32) -> Self {
        Self(Some(uid))
    }
}

/// The uid Linux reports for a user with no mapping in the user namespace
/// (`/proc/sys/kernel/overflowuid`, never changed in practice).
#[cfg(unix)]
const UNMAPPED_UID: u32 = 65_534;

/// Why a server running as `actual` is not the one `expected` runs, or `None`
/// when it is.
#[cfg(unix)]
fn owner_mismatch(actual: u32, expected: u32) -> Option<String> {
    if cfg!(target_os = "linux") && actual == UNMAPPED_UID {
        return Some(
            "the owner of the server on the local socket is not known in this user namespace"
                .to_string(),
        );
    }

    (actual != expected).then(|| {
        format!(
            "the server on the local socket belongs to another user (uid {actual}, expected {expected})"
        )
    })
}

/// Fails unless the server end of `stream` belongs to `owner`. A failure to
/// find out is a refusal too.
///
/// A uid that has no mapping in this user namespace reads as [`UNMAPPED_UID`]
/// whoever it is, so it never matches, not even itself.
///
/// The uid is the one the kernel reports for the process that listens
/// (`SO_PEERCRED` on Linux, `LOCAL_PEERCRED` on macOS), never one the peer states.
#[cfg(unix)]
pub fn verify_server_owner(stream: &impl StreamCommon, owner: ServerOwner) -> io::Result<()> {
    let expected = owner.0.unwrap_or_else(crate::daemon_socket::current_uid);

    let refusal = match stream.peer_creds().map(|credentials| credentials.euid()) {
        Ok(Some(actual)) => match owner_mismatch(actual, expected) {
            None => return Ok(()),
            Some(mismatch) => mismatch,
        },
        Ok(None) => {
            "the platform does not report who owns the server on the local socket".to_string()
        }
        Err(error) => format!("cannot check who owns the server on the local socket: {error}"),
    };

    let message = format!("Refused to connect: {refusal}. Nothing was sent.");
    log::warn!("{message}");
    Err(io::Error::new(io::ErrorKind::PermissionDenied, message))
}

/// Windows named pipes are not checked: finding the owner of the server process
/// needs Win32 token calls this crate has no dependency for.
#[cfg(not(unix))]
pub fn verify_server_owner(_stream: &impl StreamCommon, _owner: ServerOwner) -> io::Result<()> {
    Ok(())
}

/// Connects to `name` and returns the stream only when its server belongs to
/// `owner`; otherwise the connection is closed with nothing written to it.
pub fn connect_verified(name: Name<'_>, owner: ServerOwner) -> io::Result<Stream> {
    let stream = Stream::connect(name)?;
    verify_server_owner(&stream, owner)?;
    Ok(stream)
}

#[cfg(test)]
#[cfg(unix)]
pub(crate) mod tests;
