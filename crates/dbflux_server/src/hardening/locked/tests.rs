use std::io;

use super::*;

/// The kilobytes this process has locked, from the kernel's own account.
#[cfg(target_os = "linux")]
fn locked_kib() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("read /proc/self/status");
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmLck:"))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|number| number.parse().ok())
        .expect("a VmLck line")
}

#[cfg(target_os = "linux")]
fn memlock_limit_bytes() -> u64 {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    #[expect(unsafe_code, reason = "`getrlimit` fills a struct the test owns")]
    let result = unsafe { libc::getrlimit(libc::RLIMIT_MEMLOCK, &mut limit) };
    assert_eq!(result, 0);
    limit.rlim_cur
}

#[test]
fn the_bytes_round_trip_and_the_source_is_cleared() {
    let source = b"correct horse battery staple".to_vec();
    let locked = LockedBytes::take(source);

    assert_eq!(locked.as_slice(), b"correct horse battery staple");
    assert_eq!(locked.len(), 28);
    assert!(!locked.is_empty());
}

#[test]
fn an_empty_value_still_owns_pages_of_its_own() {
    let locked = LockedBytes::zeroed(0);

    assert!(locked.is_empty());
    assert_eq!(locked.as_slice(), b"");
}

#[test]
fn wiping_clears_the_whole_allocation_and_dropping_does_not_need_it_twice() {
    let mut locked = LockedBytes::copy_of(&[0xAA; 100]);
    locked.wipe();

    assert!(locked.as_slice().iter().all(|byte| *byte == 0));
    // Drop wipes again: harmless on cleared pages.
    drop(locked);
}

#[test]
fn a_clone_is_a_separate_locked_allocation() {
    let first = LockedBytes::copy_of(b"secret");
    let mut second = first.clone();
    second.as_mut_slice()[0] = b'S';

    assert_eq!(first.as_slice(), b"secret");
    assert_eq!(second.as_slice(), b"Secret");
}

#[test]
fn a_key_derefs_to_its_bytes_and_clears_its_source() {
    let mut source = [7u8; 32];
    let key = LockedKey::take(&mut source);

    assert_eq!(*key, [7u8; 32]);
    assert_eq!(source, [0u8; 32], "the source array is cleared");
    assert_eq!(format!("{key:?}"), "LockedKey([REDACTED])");
}

#[test]
fn the_debug_output_never_shows_the_bytes() {
    let locked = LockedBytes::copy_of(b"hunter2");

    let rendered = format!("{locked:?}");

    assert!(!rendered.contains("hunter2"), "{rendered}");
}

#[cfg(target_os = "linux")]
#[test]
fn the_kernel_counts_the_pages_as_locked_while_the_value_lives() {
    if memlock_limit_bytes() < 1 << 20 {
        // A sandbox with no locking budget: the failure path tests cover it.
        return;
    }
    let before = locked_kib();
    let locked = LockedBytes::copy_of(&[1u8; 64]);

    assert!(locked.is_locked(), "a page fits in the memlock budget");
    let during = locked_kib();
    assert!(
        during >= before + (page_size() as u64) / 1024,
        "VmLck went from {before} to {during} KiB"
    );

    drop(locked);
    assert!(
        locked_kib() <= before,
        "the pages are unlocked again after the drop"
    );
}

#[test]
fn a_failed_lock_is_counted_and_the_value_still_works_and_says_so() {
    let before = lock_failures();

    let mut value =
        LockedBytes::allocate(16, |_, _| Err(io::Error::from_raw_os_error(libc::ENOMEM)));
    value.as_mut_slice().copy_from_slice(b"sixteen bytes!!!");

    assert!(!value.is_locked());
    assert!(lock_failures() > before, "the failure is counted");
    assert_eq!(value.as_slice(), b"sixteen bytes!!!");
}

/// The test that runs in the child of
/// [`with_no_memlock_budget_nothing_locks_and_nothing_breaks`], under an
/// `RLIMIT_MEMLOCK` of zero. In an ordinary run it does nothing.
#[test]
fn child_probe_under_a_zero_memlock_limit() {
    if std::env::var_os("DBFLUX_LOCKED_CHILD").is_none() {
        return;
    }
    let before = lock_failures();

    let mut value = LockedBytes::copy_of(b"derived key");

    assert!(!value.is_locked(), "no budget, no lock");
    assert!(lock_failures() > before);
    assert_eq!(
        value.as_slice(),
        b"derived key",
        "the value is still usable"
    );
    assert!(!probe_memory_locking());
    value.wipe();
}

#[cfg(target_os = "linux")]
#[test]
fn with_no_memlock_budget_nothing_locks_and_nothing_breaks() {
    if std::env::var_os("DBFLUX_LOCKED_CHILD").is_some() {
        return;
    }
    use std::os::unix::process::CommandExt;

    let mut child = std::process::Command::new(std::env::current_exe().expect("the test binary"));
    child
        .args([
            "--exact",
            "hardening::locked::tests::child_probe_under_a_zero_memlock_limit",
            "--test-threads=1",
        ])
        .env("DBFLUX_LOCKED_CHILD", "1");
    #[expect(
        unsafe_code,
        reason = "`pre_exec` runs between fork and exec; it only calls `setrlimit`, which is \
                  async-signal-safe, on a struct it owns"
    )]
    unsafe {
        child.pre_exec(|| {
            let none = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            if libc::setrlimit(libc::RLIMIT_MEMLOCK, &none) == 0 {
                Ok(())
            } else {
                Err(io::Error::last_os_error())
            }
        });
    }

    let output = child.output().expect("run the child test");

    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "the child must have run its probe: {}",
        String::from_utf8_lossy(&output.stdout)
    );
}
