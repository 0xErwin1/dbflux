//! The flags are read back from the kernel after the call.

use super::forbid_memory_dumps;

#[test]
fn core_files_are_forbidden_and_the_limit_cannot_be_raised() {
    forbid_memory_dumps().expect("the kernel accepts the hardening calls");

    let mut limit = libc::rlimit {
        rlim_cur: 1,
        rlim_max: 1,
    };
    #[expect(
        unsafe_code,
        reason = "`getrlimit` fills one struct that lives on this stack frame"
    )]
    // SAFETY: `limit` is a valid `rlimit` that outlives the call.
    let result = unsafe { libc::getrlimit(libc::RLIMIT_CORE, &mut limit) };
    assert_eq!(result, 0);
    assert_eq!((limit.rlim_cur, limit.rlim_max), (0, 0));

    #[cfg(target_os = "linux")]
    {
        #[expect(unsafe_code, reason = "`PR_GET_DUMPABLE` only reads a flag")]
        // SAFETY: the call takes no pointer and changes nothing.
        let dumpable = unsafe { libc::prctl(libc::PR_GET_DUMPABLE) };
        assert_eq!(dumpable, 0, "the kernel will not dump this process");
    }
}
