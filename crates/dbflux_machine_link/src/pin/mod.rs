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
//! - **`ssh` reads the verified bytes, not the path.** [`PinStore::verify`]
//!   writes exactly the bytes it checked to a fresh file in a private
//!   per-connection directory and returns it as a [`VerifiedPin`]. A process
//!   that can replace only the stored pin file between the check and the
//!   moment `ssh` opens it changes nothing `ssh` sees.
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

mod lock;

use std::fmt;
use std::fs::{self, File};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dbflux_core::SecretStore;
use secrecy::{ExposeSecret, SecretString};
use sha2::{Digest, Sha256};

use crate::argv::{UnsafeSshPath, check_ssh_path};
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
    /// The server offers no `ssh-ed25519` host key, the only type the bridge
    /// accepts, so it can never be verified against the pin.
    HostKeyTypeUnsupported,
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
            Self::HostKeyTypeUnsupported => write!(
                formatter,
                "the server offers no ssh-ed25519 host key, the only type DBFlux pins; enable an Ed25519 HostKey in the server's sshd and enroll the machine again"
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

/// The verified bytes of a pin, in a file only this process can write.
///
/// `ssh` is told to read [`VerifiedPin::path`]. The file and its per-connection
/// directory are removed on drop, so keep it alive for as long as `ssh` may
/// still read it: the whole connection attempt.
#[derive(Debug)]
pub struct VerifiedPin {
    directory: PathBuf,
    path: PathBuf,
    /// Keeps another process from removing the copy as a leftover.
    _in_use: File,
}

impl VerifiedPin {
    /// The file to give `ssh` as its `UserKnownHostsFile`.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for VerifiedPin {
    fn drop(&mut self) {
        for (what, result) in [
            ("file", fs::remove_file(&self.path)),
            ("directory", fs::remove_dir(&self.directory)),
        ] {
            if let Err(error) = result
                && error.kind() != std::io::ErrorKind::NotFound
            {
                log::warn!(
                    "could not remove the verified pin {what} {}: {error}",
                    self.directory.display()
                );
            }
        }
    }
}

/// The per-machine pin files and their keyring copies.
pub struct PinStore {
    directory: PathBuf,
    keyring: Arc<dyn SecretStore>,
}

/// Removes the `run-*` copies a crash or a kill left behind. They hold only
/// the public pin line, but nothing else would ever remove them. While any
/// process still uses a copy they are all left for a later start: `ssh` would
/// report a copy that vanished as a refused host key, which stops a link. Only
/// real directories are removed, never what a symlink points to, and a failure
/// is logged rather than refusing the store.
fn remove_stale_run_directories(directory: &Path) {
    if fs::symlink_metadata(directory).is_ok_and(|metadata| !metadata.file_type().is_dir()) {
        return;
    }
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
        Err(error) => {
            log::warn!(
                "could not list {} for stale pin copies: {error}",
                directory.display()
            );
            return;
        }
    };
    let copies: Vec<PathBuf> = entries
        .flatten()
        .filter(|entry| entry.file_name().to_string_lossy().starts_with("run-"))
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .map(|entry| entry.path())
        .collect();
    if copies.is_empty() {
        return;
    }

    let _unused = match lock::claim_copies(directory) {
        Ok(Some(claimed)) => claimed,
        Ok(None) => return,
        Err(error) => {
            log::warn!(
                "could not check whether the pin copies in {} are in use: {error}",
                directory.display()
            );
            return;
        }
    };
    for copy in copies {
        if let Err(error) = fs::remove_dir_all(&copy)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            log::warn!(
                "could not remove the stale pin copy {}: {error}",
                copy.display()
            );
        }
    }
}

impl PinStore {
    /// A store whose pin files live in `directory`, created `0700` on the
    /// first write.
    ///
    /// The directory must be absolute and free of the characters OpenSSH
    /// would interpret in the `UserKnownHostsFile` it is given (see
    /// [`ssh_argv`](crate::ssh_argv)); a space is fine. The error says which.
    pub fn new(directory: PathBuf, keyring: Arc<dyn SecretStore>) -> Result<Self, UnsafeSshPath> {
        if !directory.is_absolute() {
            return Err(UnsafeSshPath {
                what: "pin directory",
                reason: "must be an absolute path",
            });
        }
        check_ssh_path("pin directory", &directory)?;
        remove_stale_run_directories(&directory);
        Ok(Self { directory, keyring })
    }

    /// Serializes the enrollment commit with unlinking a machine, across every
    /// process that uses this directory, so an unlink cannot finish between a
    /// commit's checks and its pin file. Held until the file is dropped.
    pub(crate) fn exclusive(&self) -> Result<File, PinWriteError> {
        let held = match lock::hold_enrollment(&self.directory) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                platform::ensure_private_directory(&self.directory).map_err(PinWriteError::Io)?;
                lock::hold_enrollment(&self.directory)
            }
            held => held,
        };
        held.map_err(|error| {
            PinWriteError::Io(format!("could not lock the pin directory: {error}"))
        })
    }

    /// Where a machine's pin file lives.
    pub fn pin_path(&self, machine_id: &str) -> PathBuf {
        self.directory.join(format!("{machine_id}.known_hosts"))
    }

    fn keyring_entry(machine_id: &str) -> String {
        format!("machine-link-pin:{machine_id}")
    }

    /// Checks everything that makes a pin trustworthy and returns the verified
    /// bytes in a file `ssh` should read. Run before every connection attempt,
    /// so a pin edited while a link is retrying is caught on the next attempt.
    pub fn verify(&self, machine: &MachineRecord) -> Result<VerifiedPin, PinProblem> {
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
        self.hand_over(&contents)
    }

    /// Writes the bytes that passed every check to a fresh private file, so
    /// what `ssh` reads is what was verified and nothing a later writer of the
    /// stored pin can change.
    fn hand_over(&self, contents: &[u8]) -> Result<VerifiedPin, PinProblem> {
        let unreadable = |error: String| {
            PinProblem::FileUnreadable(format!("could not prepare the verified pin: {error}"))
        };
        let in_use =
            lock::hold_copies(&self.directory).map_err(|error| unreadable(error.to_string()))?;
        let directory = self.directory.join(format!("run-{}", uuid::Uuid::new_v4()));
        platform::create_private_directory(&directory).map_err(unreadable)?;
        let pin = VerifiedPin {
            path: directory.join("known_hosts"),
            directory,
            _in_use: in_use,
        };

        let mut file = platform::create_private_file(&pin.path)
            .map_err(|error| unreadable(error.to_string()))?;
        file.write_all(contents)
            .and_then(|()| file.sync_all())
            .map_err(|error| unreadable(error.to_string()))?;
        Ok(pin)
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
        platform::check_ancestors(&self.directory).map_err(PinProblem::FileInsecure)?;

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
        platform::check_ancestors(&self.directory).map_err(PinWriteError::Io)?;

        let line = pin_line(&machine.known_hosts_pattern(), key);
        write_private_file(&path, line.as_bytes())?;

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
        self.remove_file(machine_id)?;
        self.remove_keyring_copy(machine_id)
    }

    /// Removes only the pin file. A missing file is already removed.
    pub(crate) fn remove_file(&self, machine_id: &str) -> Result<(), PinWriteError> {
        match fs::remove_file(self.pin_path(machine_id)) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(PinWriteError::Io(error.to_string())),
        }
    }

    /// Moves a machine's pin file aside so an unlink that has to be undone can
    /// put it back. Nothing is read: a pin that is unreadable, oversized or
    /// not a regular file is still removable, and a FIFO cannot block. `None`
    /// when there is no file.
    pub(crate) fn set_aside(&self, machine_id: &str) -> Result<Option<PathBuf>, PinWriteError> {
        let aside = self.aside_path(machine_id);
        match fs::rename(self.pin_path(machine_id), &aside) {
            Ok(()) => Ok(Some(aside)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(PinWriteError::Io(error.to_string())),
        }
    }

    /// Puts back a pin file moved aside by [`Self::set_aside`]. The keyring
    /// copy is untouched until the unlink completes, so the pair stays whole.
    pub(crate) fn restore_aside(&self, machine_id: &str) -> Result<(), PinWriteError> {
        fs::rename(self.aside_path(machine_id), self.pin_path(machine_id))
            .map_err(|error| PinWriteError::Io(error.to_string()))
    }

    /// Drops the pin file moved aside, once the unlink cannot be undone.
    pub(crate) fn discard_aside(&self, machine_id: &str) -> Result<(), PinWriteError> {
        match fs::remove_file(self.aside_path(machine_id)) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(PinWriteError::Io(error.to_string())),
        }
    }

    fn aside_path(&self, machine_id: &str) -> PathBuf {
        self.directory
            .join(format!("{machine_id}.known_hosts.unlinking"))
    }

    /// Removes only the keyring copy.
    pub(crate) fn remove_keyring_copy(&self, machine_id: &str) -> Result<(), PinWriteError> {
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

/// Creates the file with mode `0600` from the first byte, so the key is never
/// readable by another user, not even briefly. It is written under a unique
/// name and published with a hard link, which fails when `path` exists: two
/// concurrent enrollments cannot replace each other's pin, and a reader never
/// sees a half-written one.
fn write_private_file(path: &Path, contents: &[u8]) -> Result<(), PinWriteError> {
    let io_error = |error: std::io::Error| PinWriteError::Io(error.to_string());
    let temporary = path.with_extension(format!("known_hosts.{}.tmp", uuid::Uuid::new_v4()));

    let mut file = platform::create_private_file(&temporary).map_err(io_error)?;
    let written = file
        .write_all(contents)
        .and_then(|()| file.sync_all())
        .map_err(io_error);
    drop(file);
    let published = written.and_then(|()| {
        fs::hard_link(&temporary, path).map_err(|error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                PinWriteError::Exists
            } else {
                io_error(error)
            }
        })
    });
    if let Err(error) = fs::remove_file(&temporary) {
        log::warn!(
            "could not remove the temporary pin file {}: {error}",
            temporary.display()
        );
    }
    published
}

#[cfg(unix)]
mod platform {
    use std::fs::{self, File, Metadata, OpenOptions};
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
    use std::path::{Path, PathBuf};

    use dbflux_ipc::daemon_socket::current_uid;

    pub(super) fn create_private_file(path: &Path) -> std::io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
    }

    /// Readable and writable: NFS takes a shared lock only on a readable file
    /// and an exclusive one only on a writable file.
    pub(super) fn open_lock_file(path: &Path) -> std::io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)
    }

    pub(super) fn create_private_directory(path: &Path) -> Result<(), String> {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .map_err(|error| error.to_string())
    }

    /// Refuses a pin directory whose parents another user could rewrite: a
    /// parent that group or others can write to (without the sticky bit) lets
    /// them rename the pin directory away and put their own in its place.
    /// Both walks are needed. The resolved path's ancestors are the real
    /// directories a platform's own symlinks (`/var`, a relocated home) lead
    /// through; the configured path's ancestors include the directory that
    /// holds a symlink, which whoever can write to it can retarget.
    pub(super) fn check_ancestors(path: &Path) -> Result<(), String> {
        let resolved =
            fs::canonicalize(path).map_err(|error| format!("{}: {error}", path.display()))?;
        check_chain(&resolved)?;
        check_chain(path)
    }

    /// Most symlinks one path may pass through, matching the kernel's own cap.
    const MAX_LINK_HOPS: usize = 40;

    /// Walks `path` one component at a time without following links blindly.
    /// Every real directory that lies on the way to the final component is
    /// checked, including the directory a symlink sits in and every directory
    /// a link target passes through, so a link chain cannot hide a directory
    /// others can rewrite.
    fn check_chain(path: &Path) -> Result<(), String> {
        let mut pending: Vec<std::ffi::OsString> = path
            .components()
            .rev()
            .map(|component| component.as_os_str().to_owned())
            .collect();
        let mut current = PathBuf::new();
        let mut hops = 0;
        while let Some(component) = pending.pop() {
            current.push(&component);
            let metadata = fs::symlink_metadata(&current)
                .map_err(|error| format!("{}: {error}", current.display()))?;
            if metadata.file_type().is_symlink() {
                check_link_owner(&current, metadata.uid(), current_uid())?;
                hops += 1;
                if hops > MAX_LINK_HOPS {
                    return Err(format!(
                        "{} passes through too many symbolic links",
                        path.display()
                    ));
                }
                let target = fs::read_link(&current)
                    .map_err(|error| format!("{}: {error}", current.display()))?;
                if target.is_absolute() {
                    current = PathBuf::new();
                } else {
                    current.pop();
                }
                pending.extend(
                    target
                        .components()
                        .rev()
                        .map(|part| part.as_os_str().to_owned()),
                );
                continue;
            }
            if pending.is_empty() {
                break;
            }
            check_directory(&current, &metadata)?;
        }
        Ok(())
    }

    /// A sticky directory stops others deleting an entry, not its owner
    /// retargeting it, so a link only its owner or root could have planted is
    /// the only kind worth following.
    pub(super) fn check_link_owner(
        link: &Path,
        owner: u32,
        current_user: u32,
    ) -> Result<(), String> {
        if owner != current_user && owner != 0 {
            return Err(format!(
                "{} is a symbolic link owned by another user",
                link.display()
            ));
        }
        Ok(())
    }

    fn check_directory(directory: &Path, metadata: &Metadata) -> Result<(), String> {
        let mode = metadata.mode() & 0o7777;
        let sticky = mode & 0o1000 != 0;
        if mode & 0o022 != 0 && !sticky {
            return Err(format!(
                "{} has mode {mode:04o}; the pin directory's parent must not be writable by group or others",
                directory.display()
            ));
        }
        if metadata.uid() != current_uid() && metadata.uid() != 0 {
            return Err(format!("{} is owned by another user", directory.display()));
        }
        Ok(())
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

    pub(super) fn open_lock_file(path: &Path) -> std::io::Result<File> {
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
    }

    pub(super) fn ensure_private_directory(path: &Path) -> Result<(), String> {
        fs::create_dir_all(path).map_err(|error| error.to_string())
    }

    pub(super) fn create_private_directory(path: &Path) -> Result<(), String> {
        fs::create_dir(path).map_err(|error| error.to_string())
    }

    pub(super) fn check_ancestors(_path: &Path) -> Result<(), String> {
        Ok(())
    }

    /// Windows keeps a user's profile private through its ACLs; the mode
    /// check has no equivalent here.
    pub(super) fn check_private(_metadata: &Metadata, _what: &str) -> Result<(), String> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
