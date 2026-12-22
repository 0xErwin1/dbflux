//! Memory the kernel is told never to swap out or dump (C9').
//!
//! `PR_SET_DUMPABLE=0` keeps key material out of core dumps and away from
//! `ptrace`; it does nothing about swap. A page of the daemon that is
//! evicted to disk keeps the derived store key, or a passphrase, in a place
//! the daemon's zeroizing cannot reach. [`LockedBytes`] owns whole pages that
//! nothing else shares, `mlock`s them, marks them `MADV_DONTDUMP`, and clears
//! them before they are returned to the allocator.
//!
//! Owning whole pages is what makes `munlock` safe: it unlocks by page, not by
//! range, so a lock taken on a slice of a shared heap page would be dropped by
//! the first neighbour to unlock.
//!
//! Locking can fail: the unit's `RLIMIT_MEMLOCK` is too low, the platform has
//! no `mlock`, or the process lacks the privilege. That is never fatal, since a
//! daemon that refuses to hold its key serves nobody, but it is never silent
//! either: the first failure of the process logs a warning that names the
//! consequence and the remedy, and every failure is counted
//! ([`lock_failures`]). A buffer that could not be locked is still cleared on
//! drop and says so through [`LockedBytes::is_locked`].
//!
//! Covered: the derived store keys, passphrases the daemon holds, and the
//! plaintext of entries the store decrypts. Not covered, and recorded in
//! `docs/HEADLESS_SERVER.md` § Swap: the Argon2 workspace (tens of megabytes
//! that exist for the length of one derivation), the transient parse buffers a
//! passphrase passes through before it reaches a [`LockedBytes`], and the
//! `SecretString` a driver is handed to connect. Encrypted swap, or none, is
//! the remedy for those.

use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::fmt;
use std::io;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use zeroize::Zeroize;

static LOCK_FAILURES: AtomicU64 = AtomicU64::new(0);
static WARNED: AtomicBool = AtomicBool::new(false);

/// How many allocations of this process could not be locked, since it started.
pub fn lock_failures() -> u64 {
    LOCK_FAILURES.load(Ordering::Relaxed)
}

fn page_size() -> usize {
    static PAGE: OnceLock<usize> = OnceLock::new();
    *PAGE.get_or_init(|| {
        #[expect(
            unsafe_code,
            reason = "`sysconf` takes a constant name and only reads a system value"
        )]
        let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        usize::try_from(size)
            .ok()
            .filter(|size| *size > 0)
            .unwrap_or(4096)
    })
}

/// Records one failure to lock, and warns once per process.
fn note_lock_failure(error: &io::Error, bytes: usize) {
    LOCK_FAILURES.fetch_add(1, Ordering::Relaxed);
    if WARNED.swap(true, Ordering::Relaxed) {
        log::debug!("mlock of {bytes} bytes of key material failed again: {error}");
        return;
    }
    log::warn!(
        "cannot lock key material in memory (mlock of {bytes} bytes: {error}); the store's \
         key and passphrase can be written to swap. Raise LimitMEMLOCK= in the service unit, \
         and use encrypted swap or no swap (docs/HEADLESS_SERVER.md, \"Swap\")"
    );
}

#[cfg(unix)]
fn lock_pages(pointer: *mut u8, bytes: usize) -> io::Result<()> {
    #[expect(
        unsafe_code,
        reason = "`mlock` is a libc call with no safe wrapper; the range is the allocation \
                  this module just made"
    )]
    let result = unsafe { libc::mlock(pointer.cast_const().cast(), bytes) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(unix))]
fn lock_pages(_pointer: *mut u8, _bytes: usize) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "this platform has no mlock",
    ))
}

#[cfg(unix)]
fn unlock_pages(pointer: *mut u8, bytes: usize) {
    #[expect(
        unsafe_code,
        reason = "`munlock` is a libc call with no safe wrapper; the range is a lock this \
                  module took"
    )]
    unsafe {
        libc::munlock(pointer.cast_const().cast(), bytes);
    }
}

#[cfg(not(unix))]
fn unlock_pages(_pointer: *mut u8, _bytes: usize) {}

/// Keeps the pages out of core dumps; best-effort, since the lock is the
/// guarantee and this is the second line.
#[cfg(target_os = "linux")]
fn exclude_from_dumps(pointer: *mut u8, bytes: usize) {
    #[expect(
        unsafe_code,
        reason = "`madvise` is a libc call with no safe wrapper; the range is the \
                  allocation this module just made"
    )]
    unsafe {
        libc::madvise(pointer.cast(), bytes, libc::MADV_DONTDUMP);
    }
}

#[cfg(not(target_os = "linux"))]
fn exclude_from_dumps(_pointer: *mut u8, _bytes: usize) {}

/// Heap bytes in pages of their own, locked in memory when the system lets
/// them be, cleared on drop.
pub struct LockedBytes {
    pointer: NonNull<u8>,
    len: usize,
    layout: Layout,
    locked: bool,
}

// SAFETY: the allocation is owned by this value alone and is only reached
// through `&self` / `&mut self`, like a `Box<[u8]>`.
#[expect(unsafe_code, reason = "a uniquely owned allocation is Send")]
unsafe impl Send for LockedBytes {}
#[expect(unsafe_code, reason = "shared access is read-only, like `Box<[u8]>`")]
unsafe impl Sync for LockedBytes {}

impl LockedBytes {
    /// `len` zero bytes, locked.
    pub fn zeroed(len: usize) -> Self {
        Self::allocate(len, lock_pages)
    }

    /// A locked copy of `bytes`.
    pub fn copy_of(bytes: &[u8]) -> Self {
        let mut locked = Self::zeroed(bytes.len());
        locked.as_mut_slice().copy_from_slice(bytes);
        locked
    }

    /// Moves `bytes` into locked memory and clears the source.
    pub fn take(mut bytes: Vec<u8>) -> Self {
        let locked = Self::copy_of(&bytes);
        bytes.zeroize();
        locked
    }

    /// The allocation with `lock` as the way to lock it, so a test can fail it.
    fn allocate(len: usize, lock: impl FnOnce(*mut u8, usize) -> io::Result<()>) -> Self {
        let page = page_size();
        // At least one page, so an empty value still owns pages of its own.
        let bytes = len.max(1).div_ceil(page).saturating_mul(page);
        // A size that overflows the address space is an allocation failure like
        // any other: the allocator's own handler reports it and aborts.
        let Ok(layout) = Layout::from_size_align(bytes, page) else {
            handle_alloc_error(Layout::new::<u8>());
        };
        // SAFETY: the layout has a non-zero size.
        #[expect(unsafe_code, reason = "the global allocator has no safe entry point")]
        let raw = unsafe { alloc_zeroed(layout) };
        let Some(pointer) = NonNull::new(raw) else {
            handle_alloc_error(layout);
        };
        exclude_from_dumps(pointer.as_ptr(), bytes);
        let locked = match lock(pointer.as_ptr(), bytes) {
            Ok(()) => true,
            Err(error) => {
                note_lock_failure(&error, bytes);
                false
            }
        };
        Self {
            pointer,
            len,
            layout,
            locked,
        }
    }

    /// Whether the kernel holds these pages in memory.
    pub fn is_locked(&self) -> bool {
        self.locked
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: `len` bytes of the live allocation, initialized by
        // `alloc_zeroed`, borrowed for as long as `self`.
        #[expect(unsafe_code, reason = "a slice over this value's own allocation")]
        unsafe {
            std::slice::from_raw_parts(self.pointer.as_ptr(), self.len)
        }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: as `as_slice`, and `&mut self` makes the borrow unique.
        #[expect(unsafe_code, reason = "a slice over this value's own allocation")]
        unsafe {
            std::slice::from_raw_parts_mut(self.pointer.as_ptr(), self.len)
        }
    }

    /// Clears every byte of the allocation, not only the `len` the value
    /// exposes.
    pub fn wipe(&mut self) {
        // SAFETY: the whole allocation is live and owned by this value.
        #[expect(unsafe_code, reason = "a slice over this value's own allocation")]
        let everything =
            unsafe { std::slice::from_raw_parts_mut(self.pointer.as_ptr(), self.layout.size()) };
        everything.zeroize();
    }
}

impl Deref for LockedBytes {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl Clone for LockedBytes {
    fn clone(&self) -> Self {
        Self::copy_of(self.as_slice())
    }
}

impl Drop for LockedBytes {
    fn drop(&mut self) {
        self.wipe();
        if self.locked {
            unlock_pages(self.pointer.as_ptr(), self.layout.size());
        }
        // SAFETY: allocated in `allocate` with this layout, and dropped once.
        #[expect(unsafe_code, reason = "the global allocator has no safe entry point")]
        unsafe {
            dealloc(self.pointer.as_ptr(), self.layout);
        }
    }
}

impl zeroize::ZeroizeOnDrop for LockedBytes {}

impl fmt::Debug for LockedBytes {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "LockedBytes({} bytes, locked: {})",
            self.len, self.locked
        )
    }
}

/// A 32-byte key in locked memory.
pub struct LockedKey {
    bytes: LockedBytes,
}

impl LockedKey {
    /// Copies `key` into locked memory and clears the source.
    pub fn take(key: &mut [u8; 32]) -> Self {
        let bytes = LockedBytes::copy_of(key);
        key.zeroize();
        Self { bytes }
    }

    pub fn is_locked(&self) -> bool {
        self.bytes.is_locked()
    }
}

impl Deref for LockedKey {
    type Target = [u8; 32];

    fn deref(&self) -> &[u8; 32] {
        let Ok(array) = <&[u8; 32]>::try_from(self.bytes.as_slice()) else {
            unreachable!("a LockedKey always holds 32 bytes");
        };
        array
    }
}

impl zeroize::ZeroizeOnDrop for LockedKey {}

impl fmt::Debug for LockedKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LockedKey([REDACTED])")
    }
}

/// Locks one page and drops it, so the daemon learns at startup, and says so,
/// whether the key it will derive later can be kept out of swap. Returns
/// whether the lock held.
pub fn probe_memory_locking() -> bool {
    LockedBytes::zeroed(1).is_locked()
}

#[cfg(test)]
mod tests;
