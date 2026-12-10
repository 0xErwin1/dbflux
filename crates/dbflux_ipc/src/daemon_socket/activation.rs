//! The descriptors systemd's socket activation passed to the daemon (C10).
//!
//! systemd starts a socket-activated service by handing it already-bound
//! listening sockets, announced by three variables:
//!
//! - `LISTEN_FDS`: how many descriptors were passed. They occupy consecutive
//!   numbers starting at [`FIRST_INHERITED_FD`].
//! - `LISTEN_PID`: the pid they were passed to. A forked child inherits the
//!   variables but not the right to use them, so a mismatched pid means the
//!   descriptors must be left alone.
//! - `LISTEN_FDNAMES`: the `FileDescriptorName=` of each unit, in the same
//!   order, colon-separated. It is what tells the agent socket apart from the
//!   operator socket; without it the daemon cannot know which descriptor is
//!   which, so it refuses instead of guessing.
//!
//! Parsing is a separate function from taking the descriptor so every refusal is
//! testable without a pid, a unit or a live systemd.

use std::os::unix::io::{FromRawFd, RawFd};
use std::os::unix::net::UnixListener as StdUnixListener;

use super::DaemonSocketError;

/// The name the daemon unit gives the agent socket (`FileDescriptorName=`).
pub const AGENT_SOCKET_NAME: &str = "agent";

/// The first descriptor systemd passes; the set is `first .. first + LISTEN_FDS`.
pub const FIRST_INHERITED_FD: RawFd = 3;

/// The descriptors systemd passed, together with the names they were given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InheritedSockets {
    first_fd: RawFd,
    names: Vec<String>,
}

impl InheritedSockets {
    /// Parses the three variables as systemd documents them, refusing every set
    /// the daemon could not attribute to one descriptor by name.
    ///
    /// `process_pid` is a parameter instead of being read here, so a test can
    /// exercise the pid check without arranging a descriptor set of its own.
    pub fn parse(
        listen_fds: Option<&str>,
        listen_pid: Option<&str>,
        listen_fdnames: Option<&str>,
        process_pid: u32,
    ) -> Result<Self, DaemonSocketError> {
        let listen_pid = listen_pid
            .and_then(|value| value.trim().parse::<u32>().ok())
            .ok_or_else(|| DaemonSocketError::ListenPidInvalid {
                value: listen_pid.map(str::to_string),
            })?;
        if listen_pid != process_pid {
            return Err(DaemonSocketError::ListenPidMismatch {
                listen_pid,
                process_pid,
            });
        }

        let descriptors = listen_fds
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|count| *count > 0)
            .ok_or_else(|| DaemonSocketError::ListenFdsInvalid {
                value: listen_fds.map(str::to_string),
            })?;

        let names = inherited_names(listen_fdnames)?;
        if names.len() != descriptors {
            return Err(DaemonSocketError::ListenFdNamesMismatch {
                descriptors,
                names: names.len(),
            });
        }

        Ok(Self {
            first_fd: FIRST_INHERITED_FD,
            names,
        })
    }

    /// The names the descriptors were given, in the order systemd passed them.
    pub fn names(&self) -> &[String] {
        &self.names
    }

    /// The descriptor named `name`, so the caller never has to know the order.
    pub fn descriptor(&self, name: &str) -> Result<RawFd, DaemonSocketError> {
        let position = self
            .names
            .iter()
            .position(|known| known == name)
            .ok_or_else(|| DaemonSocketError::InheritedSocketMissing {
                name: name.to_string(),
            })?;
        RawFd::try_from(position)
            .map(|position| self.first_fd + position)
            .map_err(|_| DaemonSocketError::InheritedSocketMissing {
                name: name.to_string(),
            })
    }
}

/// The descriptor names of `LISTEN_FDNAMES`, or a refusal when they are absent,
/// empty or ambiguous.
fn inherited_names(listen_fdnames: Option<&str>) -> Result<Vec<String>, DaemonSocketError> {
    let Some(listen_fdnames) = listen_fdnames.filter(|value| !value.is_empty()) else {
        return Err(DaemonSocketError::ListenFdNamesMissing);
    };

    let mut names: Vec<String> = Vec::new();
    for name in listen_fdnames.split(':') {
        if name.is_empty() || name.trim() != name {
            return Err(DaemonSocketError::InvalidInheritedSocketName {
                name: name.to_string(),
            });
        }
        if names.iter().any(|known| known == name) {
            return Err(DaemonSocketError::DuplicateInheritedSocketName {
                name: name.to_string(),
            });
        }
        names.push(name.to_string());
    }
    Ok(names)
}

/// The descriptors of this process, as its own socket activation announced them.
pub fn inherited_sockets() -> Result<InheritedSockets, DaemonSocketError> {
    let variable = |name: &str| std::env::var(name).ok();
    InheritedSockets::parse(
        variable("LISTEN_FDS").as_deref(),
        variable("LISTEN_PID").as_deref(),
        variable("LISTEN_FDNAMES").as_deref(),
        std::process::id(),
    )
}

/// Takes ownership of the agent listener systemd passed in.
///
/// The descriptor is handed over exactly once per process, which is why this
/// consumes the environment instead of returning a descriptor a caller could
/// take twice: a second call would make two owners close one socket.
#[expect(
    unsafe_code,
    reason = "`FromRawFd` is the only API that turns the descriptor systemd passed in into a \
              listener; the fd is owned by this process, `LISTEN_PID` was verified, and it is \
              moved into the listener exactly once"
)]
pub fn take_inherited_agent_listener() -> Result<StdUnixListener, DaemonSocketError> {
    let descriptor = inherited_sockets()?.descriptor(AGENT_SOCKET_NAME)?;
    // SAFETY: `LISTEN_PID` matched this process, so `descriptor` is one of the
    // listeners systemd created for it and nothing else in the process owns it.
    Ok(unsafe { StdUnixListener::from_raw_fd(descriptor) })
}
