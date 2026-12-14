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

use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixListener as StdUnixListener;

use super::DaemonSocketError;

/// The name the daemon unit gives the agent socket (`FileDescriptorName=`).
pub const AGENT_SOCKET_NAME: &str = "agent";

/// The name the daemon unit gives the operator socket
/// (`FileDescriptorName=`).
pub const OPERATOR_SOCKET_NAME: &str = "operator";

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
        // systemd writes a decimal pid. A sign, padding or any other byte did not
        // come from systemd (or was tampered with), so it is refused instead of
        // being read leniently.
        let listen_pid = listen_pid
            .filter(|value| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|value| value.parse::<u32>().ok())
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
            .filter(|value| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
            .and_then(|value| value.parse::<usize>().ok())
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

    /// Every descriptor the set announces, in the order systemd passed them.
    pub fn descriptors(&self) -> impl Iterator<Item = RawFd> + '_ {
        (0..self.names.len()).filter_map(|position| {
            RawFd::try_from(position)
                .ok()
                .map(|position| self.first_fd + position)
        })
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

/// Takes ownership of the agent and operator listeners systemd passed in: the
/// two channels the daemon serves (C6, C10').
///
/// Both must be there: a unit that activates only one of the two sockets would
/// leave the daemon serving half its surface, so a missing one is a refusal
/// that names it. The descriptors are handed over exactly once per process,
/// which is why this consumes the environment instead of returning descriptors
/// a caller could take twice: a second call would make two owners close one
/// socket. The descriptors of any other channel the set announces are closed
/// here, and the three activation variables are cleared so nothing later in
/// the process mistakes a stale announcement for descriptors it still holds.
///
/// # Safety
///
/// The caller must guarantee that no other thread can read or write the process
/// environment while this runs: clearing the `LISTEN_*` variables is undefined
/// behavior otherwise. The daemon calls this during startup, before its runtime
/// starts any thread.
#[expect(
    unsafe_code,
    reason = "the announced descriptor numbers become owned descriptors through `FromRawFd`, \
              and the activation variables are cleared; both are safe only under the \
              single-threaded startup precondition this `unsafe fn` documents"
)]
pub unsafe fn take_inherited_channel_listeners()
-> Result<InheritedChannelListeners, DaemonSocketError> {
    let sockets = inherited_sockets()?;
    let agent_descriptor = sockets.descriptor(AGENT_SOCKET_NAME)?;
    let operator_descriptor = sockets.descriptor(OPERATOR_SOCKET_NAME)?;
    // The announced numbers become owned descriptors here, and only here. A
    // matching `LISTEN_PID` is what carries the ownership precondition: systemd
    // created these descriptors for this process and passed them to it alone, so
    // taking them cannot invalidate another owner.
    //
    // SAFETY: `LISTEN_PID` matched this process, so every descriptor in the set
    // is one systemd handed to this process and nothing else owns; moving each
    // into an `OwnedFd` makes that ownership explicit instead of leaving the
    // numbers bare for any caller to close.
    let inherited: Vec<OwnedFd> = sockets
        .descriptors()
        .map(|number| unsafe { OwnedFd::from_raw_fd(number) })
        .collect();
    let kept = prepare_inherited_fds(inherited, &[agent_descriptor, operator_descriptor])?;

    let mut agent = None;
    let mut operator = None;
    for descriptor in kept {
        if descriptor.as_raw_fd() == agent_descriptor {
            agent = Some(descriptor);
        } else if descriptor.as_raw_fd() == operator_descriptor {
            operator = Some(descriptor);
        }
    }
    let missing = |name: &str| DaemonSocketError::InheritedSocketMissing {
        name: name.to_string(),
    };
    let agent = agent.ok_or_else(|| missing(AGENT_SOCKET_NAME))?;
    let operator = operator.ok_or_else(|| missing(OPERATOR_SOCKET_NAME))?;

    // SAFETY: the caller of this `unsafe fn` upholds the documented
    // single-threaded startup precondition `clear_activation_environment`
    // requires.
    unsafe { clear_activation_environment() };
    Ok(InheritedChannelListeners {
        agent: StdUnixListener::from(agent),
        operator: StdUnixListener::from(operator),
    })
}

/// The two listening sockets socket activation handed the daemon.
pub struct InheritedChannelListeners {
    pub agent: StdUnixListener,
    pub operator: StdUnixListener,
}

/// Marks every inherited descriptor close-on-exec and closes the ones the daemon
/// does not claim, returning the ones it keeps.
///
/// The descriptors are owned from the moment they are passed in: the conversion
/// from the numbers the environment announces happens once, at the activation
/// boundary, under the ownership precondition documented there. A caller cannot
/// hand over a number a `File` or socket still owns, because there is no number
/// to hand over — only values that close exactly once. The daemon never execs, but
/// a descriptor that is not close-on-exec would leak into any child it starts (a
/// hook process runs as a child), where it would keep the socket alive and let
/// the child accept agent connections. A descriptor this process does not serve
/// is closed by dropping it here.
pub fn prepare_inherited_fds(
    inherited: Vec<OwnedFd>,
    keep: &[RawFd],
) -> Result<Vec<OwnedFd>, DaemonSocketError> {
    let mut claimed: Vec<OwnedFd> = Vec::new();
    for descriptor in inherited {
        set_close_on_exec(descriptor.as_raw_fd())?;
        if keep.contains(&descriptor.as_raw_fd()) {
            claimed.push(descriptor);
        }
        // Every other descriptor is dropped here, which closes it: the set was
        // owned outright, so nothing else can be holding these numbers.
    }
    Ok(claimed)
}

/// The variables socket activation announces its descriptors in.
pub const ACTIVATION_VARIABLES: [&str; 3] = ["LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES"];

/// Removes every activation variable from an environment through `remove`.
///
/// The rule is separated from the unsafe process-wide mutation so it can be checked
/// on an environment a caller owns: mutating the process environment while other
/// threads run is unsafe, and what matters is which names are cleared.
pub fn clear_activation_variables(mut remove: impl FnMut(&'static str)) {
    for name in ACTIVATION_VARIABLES {
        remove(name);
    }
}

/// Clears the socket-activation variables of this process.
///
/// Called right after the descriptors are taken and before the daemon starts a
/// thread: a stale `LISTEN_*` set is what a later [`inherited_sockets`] would
/// otherwise believe, and the variables would be inherited by every child — a hook
/// process would find fds that are not its own.
///
/// # Safety
///
/// The caller must guarantee that no other thread can read or write the process
/// environment while this runs: `remove_var` on a shared environment is undefined
/// behavior otherwise. The daemon calls this during startup, before its runtime
/// starts any thread.
#[expect(
    unsafe_code,
    reason = "`remove_var` is unsafe in edition 2024 because another thread could read the \
              environment concurrently; the function is `unsafe` so every caller states the \
              single-threaded startup precondition instead of the daemon's call site being \
              the only thing that makes the export safe"
)]
pub unsafe fn clear_activation_environment() {
    clear_activation_variables(|name| {
        // SAFETY: the caller of this `unsafe fn` upholds the documented
        // precondition: no other thread is running that could read the
        // environment.
        unsafe { std::env::remove_var(name) };
    });
}

#[expect(
    unsafe_code,
    reason = "libc FFI: `fcntl(F_SETFD)` sets one flag on a descriptor this process inherited"
)]
fn set_close_on_exec(descriptor: RawFd) -> Result<(), DaemonSocketError> {
    // SAFETY: `fcntl` with `F_SETFD` reads the descriptor's own flags and writes
    // one of them; no memory is involved.
    let flags = unsafe { libc::fcntl(descriptor, libc::F_GETFD) };
    if flags == -1 {
        return Err(DaemonSocketError::InheritedSocketSetupFailed {
            descriptor,
            source: std::io::Error::last_os_error(),
        });
    }
    // SAFETY: as above; `FD_CLOEXEC` is the only flag this call sets.
    let applied = unsafe { libc::fcntl(descriptor, libc::F_SETFD, flags | libc::FD_CLOEXEC) };
    if applied == -1 {
        return Err(DaemonSocketError::InheritedSocketSetupFailed {
            descriptor,
            source: std::io::Error::last_os_error(),
        });
    }
    Ok(())
}
