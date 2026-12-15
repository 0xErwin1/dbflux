//! The pin store: the one place a machine's trusted host key lives (C10).
//!
//! A machine's pin is an OpenSSH `known_hosts` file holding exactly one line,
//! the key the user confirmed, which `ssh` reads through `UserKnownHostsFile`.
//! Three rules keep it a trust anchor rather than a cache:
//!
//! - **Only enrollment writes it.** [`PinStore::write`] is crate-private and
//!   its only caller is [`crate::PendingEnrollment::confirm`]; a connect never
//!   records a key, and a refusal never edits the file.
//! - **The file is private.** Mode `0600` inside a `0700` directory, owned by
//!   the user, a regular file and never a symlink. Anything else is refused
//!   before `ssh` reads it.
//! - **A second copy lives in the OS keyring.** The keyring holds the SHA-256
//!   of the file's bytes. A process that rewrites the file without also
//!   unlocking the keyring is caught by [`PinStore::verify`], which fails
//!   closed on a mismatch, a missing entry or an unavailable keyring. This
//!   does not stop an attacker who controls both, which C10 does not claim.
//!
//! A key rotation is a new enrollment: [`PinStore::write`] refuses to replace
//! an existing pin, so a changed server key is a hard stop (M2) until the user
//! unlinks the machine and enrolls it again after comparing the new fingerprint
//! out of band.

use std::fmt;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dbflux_core::SecretStore;
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};

use crate::host_key::{HOST_KEY_ALGORITHM, HostKey};
use crate::record::MachineRecord;

/// The largest pin file the store reads. A real one is one short line.
const MAX_PIN_FILE_BYTES: u64 = 4096;

/// Why a pin cannot be trusted. Every variant refuses the connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinProblem {
    /// The machine has no pin file: it was never enrolled, or it was removed.
    NotEnrolled,
    /// The OS keyring cannot be reached, so the pin cannot be checked.
    KeyringUnavailable,
    /// The keyring holds no integrity copy for a pin file that exists.
    KeyringEntryMissing,
    /// The pin file's digest differs from the keyring's copy: someone edited
    /// one of them.
    KeyringMismatch,
    /// The pin file is not private: wrong mode, owner or type.
    FileInsecure(String),
    /// The pin file or its directory could not be read.
    FileUnreadable(String),
    /// The pin file is not the single `ssh-ed25519` line the store writes.
    FileMalformed(String),
    /// The pin file holds a different key than the fingerprint recorded for
    /// the machine.
    RecordDisagrees,
    /// `ssh` refused the server's key against the pin: the server presented a
    /// different key than the one the user confirmed.
    HostKeyRejected,
}

impl fmt::Display for PinProblem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotEnrolled => write!(
                formatter,
                "this machine has no pinned host key; enroll it by comparing its fingerprint"
            ),
            Self::KeyringUnavailable => write!(
                formatter,
                "the OS keyring is unavailable, so the pinned host key cannot be verified"
            ),
            Self::KeyringEntryMissing => write!(
                formatter,
                "the keyring has no integrity copy of the pinned host key"
            ),
            Self::KeyringMismatch => write!(
                formatter,
                "the pinned host key file does not match its keyring copy; it was changed outside enrollment"
            ),
            Self::FileInsecure(reason) => {
                write!(formatter, "the pin file is not private: {reason}")
            }
            Self::FileUnreadable(reason) => {
                write!(formatter, "the pin file cannot be read: {reason}")
            }
            Self::FileMalformed(reason) => {
                write!(formatter, "the pin file is malformed: {reason}")
            }
            Self::RecordDisagrees => write!(
                formatter,
                "the pinned key does not match the fingerprint recorded for this machine"
            ),
            Self::HostKeyRejected => write!(
                formatter,
                "the server's host key is not the pinned one; possible man-in-the-middle"
            ),
        }
    }
}

impl std::error::Error for PinProblem {}

/// Why a pin could not be written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinWriteError {
    /// A pin already exists; rotating a key is a new enrollment.
    Exists,
    /// The keyring is unavailable, so no integrity copy could be kept.
    KeyringUnavailable,
    /// The keyring refused the integrity copy.
    Keyring(String),
    Io(String),
}

impl fmt::Display for PinWriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exists => write!(
                formatter,
                "a pin already exists for this machine; unlink it and enroll again to rotate the key"
            ),
            Self::KeyringUnavailable => write!(
                formatter,
                "the OS keyring is unavailable, so a pin cannot be written with an integrity copy"
            ),
            Self::Keyring(reason) => {
                write!(formatter, "the keyring refused the pin copy: {reason}")
            }
            Self::Io(reason) => write!(formatter, "the pin file could not be written: {reason}"),
        }
    }
}

impl std::error::Error for PinWriteError {}

/// The per-machine pin files and their keyring copies.
pub struct PinStore {
    directory: PathBuf,
    keyring: Arc<dyn SecretStore>,
}

impl PinStore {
    /// A store whose pin files live in `directory`, created `0700` on the
    /// first write.
    pub fn new(directory: PathBuf, keyring: Arc<dyn SecretStore>) -> Self {
        Self { directory, keyring }
    }

    /// Where a machine's pin file lives.
    pub fn pin_path(&self, machine_id: &str) -> PathBuf {
        self.directory.join(format!("{machine_id}.known_hosts"))
    }

    fn keyring_entry(machine_id: &str) -> String {
        format!("machine-link-pin:{machine_id}")
    }

    /// Checks everything that makes a pin trustworthy and returns the path
    /// `ssh` should read. Run before every connection attempt, so a pin edited
    /// while a link is retrying is caught on the next attempt.
    pub fn verify(&self, machine: &MachineRecord) -> Result<PathBuf, PinProblem> {
        if !self.keyring.is_available() {
            return Err(PinProblem::KeyringUnavailable);
        }

        let path = self.pin_path(machine.id());
        let contents = self.read_private_file(&path)?;

        let digest = digest_of(&contents);
        let stored = self
            .keyring
            .get(&Self::keyring_entry(machine.id()))
            .map_err(|_| PinProblem::KeyringUnavailable)?
            .ok_or(PinProblem::KeyringEntryMissing)?;
        if stored.expose_secret() != digest {
            return Err(PinProblem::KeyringMismatch);
        }

        let key = parse_pin_file(&contents, &machine.known_hosts_pattern())?;
        if machine.pinned_fingerprint() != Some(key.fingerprint().as_str()) {
            return Err(PinProblem::RecordDisagrees);
        }
        Ok(path)
    }

    fn read_private_file(&self, path: &Path) -> Result<Vec<u8>, PinProblem> {
        let metadata = match fs::symlink_metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Err(PinProblem::NotEnrolled);
            }
            Err(error) => return Err(PinProblem::FileUnreadable(error.to_string())),
        };
        if !metadata.file_type().is_file() {
            return Err(PinProblem::FileInsecure(
                "it is not a regular file".to_string(),
            ));
        }
        if metadata.len() > MAX_PIN_FILE_BYTES {
            return Err(PinProblem::FileMalformed("it is too large".to_string()));
        }
        platform::check_private(&metadata, "the pin file").map_err(PinProblem::FileInsecure)?;

        let directory_metadata = fs::symlink_metadata(&self.directory)
            .map_err(|error| PinProblem::FileUnreadable(error.to_string()))?;
        platform::check_private(&directory_metadata, "the pin directory")
            .map_err(PinProblem::FileInsecure)?;

        fs::read(path).map_err(|error| PinProblem::FileUnreadable(error.to_string()))
    }

    /// Writes the pin and its keyring copy. Never replaces an existing pin.
    ///
    /// Crate-private on purpose: the enrollment flow is the only writer (C10).
    /// The keyring copy is stored after the file; if it fails, the file is
    /// removed, so a pin without an integrity copy never survives a write.
    pub(crate) fn write(
        &self,
        machine: &MachineRecord,
        key: &HostKey,
    ) -> Result<(), PinWriteError> {
        if !self.keyring.is_available() {
            return Err(PinWriteError::KeyringUnavailable);
        }

        let path = self.pin_path(machine.id());
        if fs::symlink_metadata(&path).is_ok() {
            return Err(PinWriteError::Exists);
        }

        platform::ensure_private_directory(&self.directory).map_err(PinWriteError::Io)?;

        let line = pin_line(&machine.known_hosts_pattern(), key);
        write_private_file(&path, line.as_bytes()).map_err(PinWriteError::Io)?;

        let copy = SecretString::from(digest_of(line.as_bytes()));
        if let Err(error) = self.keyring.set(&Self::keyring_entry(machine.id()), &copy) {
            if let Err(remove_error) = fs::remove_file(&path) {
                log::error!(
                    "could not remove the pin file of machine {} after its keyring copy failed: {remove_error}",
                    machine.id()
                );
            }
            return Err(PinWriteError::Keyring(error.to_string()));
        }
        Ok(())
    }

    /// Removes a machine's pin file and keyring copy, as unlinking the
    /// machine or undoing a half-finished enrollment does.
    pub(crate) fn remove(&self, machine_id: &str) -> Result<(), PinWriteError> {
        match fs::remove_file(self.pin_path(machine_id)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(PinWriteError::Io(error.to_string())),
        }
        self.keyring
            .delete(&Self::keyring_entry(machine_id))
            .map_err(|error| PinWriteError::Keyring(error.to_string()))
    }
}

fn digest_of(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// The one line a pin file holds.
fn pin_line(pattern: &str, key: &HostKey) -> String {
    format!("{pattern} {HOST_KEY_ALGORITHM} {}\n", key.to_base64())
}

fn parse_pin_file(contents: &[u8], expected_pattern: &str) -> Result<HostKey, PinProblem> {
    let malformed = |reason: &str| PinProblem::FileMalformed(reason.to_string());
    let text = std::str::from_utf8(contents).map_err(|_| malformed("it is not text"))?;

    let mut lines = text.lines().filter(|line| !line.trim().is_empty());
    let line = lines.next().ok_or_else(|| malformed("it is empty"))?;
    if lines.next().is_some() {
        return Err(malformed("it holds more than one key"));
    }

    let mut fields = line.split_whitespace();
    let (Some(pattern), Some(algorithm), Some(encoded), None) =
        (fields.next(), fields.next(), fields.next(), fields.next())
    else {
        return Err(malformed("the line is not `host algorithm key`"));
    };
    if pattern != expected_pattern {
        return Err(malformed("the key is pinned for another host"));
    }
    if algorithm != HOST_KEY_ALGORITHM {
        return Err(malformed("the algorithm is not ssh-ed25519"));
    }
    HostKey::from_base64(encoded).map_err(|error| PinProblem::FileMalformed(error.to_string()))
}

/// Creates the file exclusively with mode `0600` from the first byte, so the
/// key is never readable by another user, not even briefly.
fn write_private_file(path: &Path, contents: &[u8]) -> Result<(), String> {
    let temporary = path.with_extension("known_hosts.tmp");
    match fs::remove_file(&temporary) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.to_string()),
    }

    let mut file = platform::create_private_file(&temporary).map_err(|error| error.to_string())?;
    file.write_all(contents)
        .map_err(|error| error.to_string())?;
    file.sync_all().map_err(|error| error.to_string())?;
    drop(file);

    fs::rename(&temporary, path).map_err(|error| error.to_string())
}

#[cfg(unix)]
mod platform {
    use std::fs::{self, File, Metadata, OpenOptions};
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
    use std::path::Path;

    use dbflux_ipc::daemon_socket::current_uid;

    pub(super) fn create_private_file(path: &Path) -> std::io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
    }

    pub(super) fn ensure_private_directory(path: &Path) -> Result<(), String> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)
            .map_err(|error| error.to_string())?;
        let metadata = fs::symlink_metadata(path).map_err(|error| error.to_string())?;
        check_private(&metadata, "the pin directory")
    }

    /// Refuses anything another user could read or replace.
    pub(super) fn check_private(metadata: &Metadata, what: &str) -> Result<(), String> {
        let mode = metadata.mode() & 0o7777;
        if mode & 0o077 != 0 {
            return Err(format!(
                "{what} has mode {mode:04o}; it must not be accessible to group or others"
            ));
        }
        if metadata.uid() != current_uid() {
            return Err(format!("{what} is owned by another user"));
        }
        Ok(())
    }
}

#[cfg(not(unix))]
mod platform {
    use std::fs::{self, File, Metadata, OpenOptions};
    use std::path::Path;

    pub(super) fn create_private_file(path: &Path) -> std::io::Result<File> {
        OpenOptions::new().write(true).create_new(true).open(path)
    }

    pub(super) fn ensure_private_directory(path: &Path) -> Result<(), String> {
        fs::create_dir_all(path).map_err(|error| error.to_string())
    }

    /// Windows keeps a user's profile private through its ACLs; the mode
    /// check has no equivalent here.
    pub(super) fn check_private(_metadata: &Metadata, _what: &str) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
