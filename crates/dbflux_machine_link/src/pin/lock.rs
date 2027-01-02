//! The pin directory's locks, shared by every process that uses it.
//!
//! The desktop and `dbflux mcp` open the same pin directory at the same time.
//! Both locks are advisory locks on a file that stays in the directory; the
//! system releases them when their holder ends, also after a crash.

use std::fs::{self, File};
use std::io;
use std::path::Path;

use super::platform;

/// Held shared by every open [`super::VerifiedPin`], and exclusively while the
/// copies a crash left behind are removed.
const COPIES_LOCK: &str = "run.lock";

/// Held while a pin is committed and while a machine is unlinked.
const ENROLLMENT_LOCK: &str = "enrollment.lock";

pub(super) fn hold_copies(directory: &Path) -> io::Result<File> {
    let file = open(&directory.join(COPIES_LOCK))?;
    file.lock_shared()?;
    Ok(file)
}

/// `None` while an attempt of any process still uses its copy.
pub(super) fn claim_copies(directory: &Path) -> io::Result<Option<File>> {
    let file = open(&directory.join(COPIES_LOCK))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(error)) => Err(error),
    }
}

/// Waits for any other holder, in this process or another.
pub(super) fn hold_enrollment(directory: &Path) -> io::Result<File> {
    let file = open(&directory.join(ENROLLMENT_LOCK))?;
    file.lock()?;
    Ok(file)
}

fn open(path: &Path) -> io::Result<File> {
    if fs::symlink_metadata(path).is_ok_and(|metadata| !metadata.file_type().is_file()) {
        return Err(io::Error::other(format!(
            "{} is not a regular file",
            path.display()
        )));
    }
    platform::open_lock_file(path)
}
