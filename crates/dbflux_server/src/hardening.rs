//! Process-level memory hardening the store's key material needs (C11).
//!
//! The daemon and the store's command line hold a passphrase-derived key in
//! memory. The unit complements this with `LimitCORE=0`; this module closes the
//! other half, `PR_SET_DUMPABLE=0`, so a core dump or a debugger attached by
//! another local user cannot read that memory either. The kernel stops honoring
//! `ptrace` and core dumps for a non-dumpable process, while the process itself
//! keeps running unchanged.

use std::io;

/// Marks the current process non-dumpable.
///
/// `Err` means the kernel refused the flag, which leaves the process's memory
/// readable by its owner's debugger; callers that are about to hold key material
/// treat that as a reason to stop.
pub fn make_process_non_dumpable() -> Result<(), io::Error> {
    #[expect(
        unsafe_code,
        reason = "`prctl` is a libc call with no safe wrapper; the arguments are two \
                  constants, so the call cannot misbehave for reasons this crate controls"
    )]
    let result = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0) };
    if result != 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Whether the kernel would dump this process's memory, for the test.
#[cfg(test)]
pub(crate) fn dumpable() -> i32 {
    #[expect(
        unsafe_code,
        reason = "`prctl` with `PR_GET_DUMPABLE` only reads a flag and cannot fail"
    )]
    unsafe {
        libc::prctl(libc::PR_GET_DUMPABLE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_process_becomes_non_dumpable_and_the_flag_is_readable_back() {
        let before = dumpable();

        make_process_non_dumpable().expect("the kernel accepts PR_SET_DUMPABLE");

        assert_eq!(dumpable(), 0, "core dumps and ptrace must be off");

        // Restore what the test process had, so later tests in the same process
        // observe their own state.
        #[expect(
            unsafe_code,
            reason = "`prctl` is a libc call with no safe wrapper; the argument is a \
                      constant the test just read"
        )]
        unsafe {
            libc::prctl(libc::PR_SET_DUMPABLE, before);
        }
    }
}
