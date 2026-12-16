//! Process hardening for the forwarder (C11).
//!
//! The operator's forced command is `dbflux-agent --socket
//! /run/dbflux/operator.sock`, and the unlock passphrase crosses this process on
//! its way to the daemon. A core file or a debugger attached by another local
//! user would expose it, so the process turns both off before it connects:
//! `PR_SET_DUMPABLE=0` stops the kernel dumping its memory or honoring `ptrace`,
//! and `RLIMIT_CORE=0` (soft and hard, so it cannot be raised again) leaves no
//! core file even where the dumpable flag is reset by an `exec`.
//!
//! An agent's own forced command gets the same treatment: it costs nothing, and
//! one rule is simpler than a rule per socket.

use std::io;

/// Marks the process non-dumpable and forbids core files.
///
/// `Err` means the kernel refused one of the two, and the caller must not carry
/// a passphrase through a process that could still be dumped.
pub(crate) fn forbid_memory_dumps() -> Result<(), io::Error> {
    set_non_dumpable()?;
    forbid_core_files()
}

#[cfg(target_os = "linux")]
#[expect(
    unsafe_code,
    reason = "`prctl` has no safe wrapper; the arguments are one constant and a zero, so the \
              call cannot misbehave for reasons this crate controls"
)]
fn set_non_dumpable() -> Result<(), io::Error> {
    // SAFETY: `PR_SET_DUMPABLE` reads its second argument as an integer flag
    // and touches no memory of ours.
    let result = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Other unix systems have no `PR_SET_DUMPABLE`; `RLIMIT_CORE` is the half that
/// remains there.
#[cfg(not(target_os = "linux"))]
fn set_non_dumpable() -> Result<(), io::Error> {
    Ok(())
}

#[expect(
    unsafe_code,
    reason = "`setrlimit` has no safe wrapper; it reads one struct that lives on this stack frame"
)]
fn forbid_core_files() -> Result<(), io::Error> {
    let none = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `none` is a valid, initialized `rlimit` that outlives the call.
    let result = unsafe { libc::setrlimit(libc::RLIMIT_CORE, &none) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests;
