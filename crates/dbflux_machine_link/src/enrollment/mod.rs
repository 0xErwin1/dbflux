//! Fingerprint enrollment: the only way a pin comes to exist (C10, C11).
//!
//! First contact has no trust anchor yet, so the flow never connects with
//! credentials and never decides anything itself:
//!
//! 1. [`MachineLinks::begin_enrollment`](crate::MachineLinks::begin_enrollment)
//!    asks the server for its `ssh-ed25519` host key with `ssh-keyscan`, which
//!    sends no credentials, and returns a [`PendingEnrollment`] that holds the
//!    key and shows its fingerprint. Nothing is written.
//! 2. The user compares that fingerprint out of band with the one the server's
//!    operator reads on the hoster console or another channel they trust (C11),
//!    never over an SSH session that is not pinned yet.
//! 3. Only [`PendingEnrollment::confirm`], given the fingerprint the user
//!    accepted, writes the pin. A fingerprint that differs from the one shown,
//!    a dropped `PendingEnrollment`, a failed scan and a machine edited in
//!    between all leave the disk, the keyring and the database as they were.
//!
//! There is no trust-on-first-use anywhere: no code path pins what it merely
//! saw.

use std::fmt;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dbflux_ssh::parse_host_key_pin;
use tokio::io::AsyncReadExt as _;
use tokio::process::Command;

use crate::host_key::{HOST_KEY_ALGORITHM, HostKey};
use crate::pin::{PinStore, PinWriteError};
use crate::record::{EnrollmentState, MachineRecord, MachineStore, StoreError};

const SCAN_TIMEOUT: Duration = Duration::from_secs(15);
/// A scan prints one short line per key; anything near this is not one.
const MAX_SCAN_OUTPUT: u64 = 64 * 1024;

/// Why a host key could not be fetched.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScanError {
    /// `ssh-keyscan` could not be started.
    Spawn(String),
    /// The server did not answer in time.
    TimedOut,
    /// Nothing answered: the connection was refused, the name did not
    /// resolve or the network is down, so `ssh-keyscan` printed nothing.
    Unreachable,
    /// The server offered no `ssh-ed25519` key.
    NoEd25519Key,
}

impl fmt::Display for ScanError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Spawn(reason) => write!(formatter, "could not run ssh-keyscan: {reason}"),
            Self::TimedOut => write!(formatter, "the server did not present a host key in time"),
            Self::Unreachable => write!(formatter, "no SSH server answered at that address"),
            Self::NoEd25519Key => write!(
                formatter,
                "the server presented no ssh-ed25519 host key, the only type the link accepts"
            ),
        }
    }
}

impl std::error::Error for ScanError {}

/// Fetches the host key a server presents. The key is unauthenticated: it is
/// shown to the user, never trusted.
#[async_trait]
pub trait HostKeyScanner: Send + Sync {
    async fn scan(&self, host: &str, port: u16) -> Result<HostKey, ScanError>;
}

/// The production scanner: `ssh-keyscan -t ed25519`.
pub struct KeyscanProcess {
    program: PathBuf,
}

impl KeyscanProcess {
    pub fn new() -> Self {
        Self {
            program: PathBuf::from("ssh-keyscan"),
        }
    }
}

impl Default for KeyscanProcess {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl HostKeyScanner for KeyscanProcess {
    async fn scan(&self, host: &str, port: u16) -> Result<HostKey, ScanError> {
        let mut command = Command::new(&self.program);
        command
            .args(["-T", "10", "-t", "ed25519", "-p"])
            .arg(port.to_string())
            .arg("--")
            .arg(host)
            .env_clear()
            .env("LC_ALL", "C")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(path) = std::env::var_os("PATH") {
            command.env("PATH", path);
        }

        let mut child = command
            .spawn()
            .map_err(|error| ScanError::Spawn(error.to_string()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ScanError::Spawn("no stdout".to_string()))?;

        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| ScanError::Spawn("no stderr".to_string()))?;

        let mut output = Vec::new();
        let mut diagnostics = Vec::new();
        let read = tokio::time::timeout(SCAN_TIMEOUT, async {
            let mut stdout = stdout.take(MAX_SCAN_OUTPUT);
            let mut stderr = stderr.take(MAX_SCAN_OUTPUT);
            tokio::try_join!(
                stdout.read_to_end(&mut output),
                stderr.read_to_end(&mut diagnostics),
            )
        })
        .await;
        match read {
            Err(_) => return Err(ScanError::TimedOut),
            Ok(Err(error)) => return Err(ScanError::Spawn(error.to_string())),
            Ok(Ok(_)) => {}
        }
        if let Err(error) = child.wait().await {
            log::debug!("ssh-keyscan did not report an exit status: {error}");
        }

        match parse_keyscan_output(&String::from_utf8_lossy(&output)) {
            Err(ScanError::Unreachable)
                if String::from_utf8_lossy(&diagnostics)
                    .lines()
                    .any(|line| line.starts_with('#')) =>
            {
                Err(ScanError::NoEd25519Key)
            }
            result => result,
        }
    }
}

/// Finds the `ssh-ed25519` key in `ssh-keyscan` output: lines of
/// `host algorithm key`, with `#` comment lines the tool prints.
pub(crate) fn parse_keyscan_output(output: &str) -> Result<HostKey, ScanError> {
    for line in output.lines() {
        if line.starts_with('#') {
            continue;
        }
        let mut fields = line.split_whitespace();
        let (Some(_host), Some(algorithm), Some(encoded)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if algorithm != HOST_KEY_ALGORITHM {
            continue;
        }
        if let Ok(key) = HostKey::from_base64(encoded) {
            return Ok(key);
        }
    }
    // A server that answers always makes `ssh-keyscan` print its banner as a
    // `#` comment, on stderr before OpenSSH 9.8 (the scanner checks it too)
    // and on stdout from then on, even when it offers no ed25519 key. Empty
    // output means nothing answered, whatever the exit status.
    if output.trim().is_empty() {
        Err(ScanError::Unreachable)
    } else {
        Err(ScanError::NoEd25519Key)
    }
}

/// The `SHA256:` token of what the user pasted. `ssh-keygen -l` prints the
/// bit count and the key's comment around it, and the user is told to paste
/// the line; the comparison itself stays exact on the token.
fn fingerprint_token(pasted: &str) -> &str {
    pasted
        .split_whitespace()
        .find(|token| {
            token
                .get(..FINGERPRINT_SCHEME.len())
                .is_some_and(|scheme| scheme.eq_ignore_ascii_case(FINGERPRINT_SCHEME))
        })
        .unwrap_or(pasted)
}

const FINGERPRINT_SCHEME: &str = "sha256:";

/// Why the fingerprint the user gave back was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfirmationProblem {
    /// It is not a `SHA256:` fingerprint at all.
    NotAFingerprint,
    /// It is a fingerprint, but not the one the server presented.
    Differs,
}

impl ConfirmationProblem {
    fn reason(self) -> &'static str {
        match self {
            Self::NotAFingerprint => "it is not a SHA256 fingerprint",
            Self::Differs => "it differs from the fingerprint the server presented",
        }
    }
}

/// Why an enrollment did not complete. Every variant leaves the pin, the
/// keyring and the database untouched, except [`Self::Store`] and
/// [`Self::Pin`] after a partial write, which are rolled back first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EnrollmentError {
    UnknownMachine,
    /// The machine already has a pin; rotating a key is unlink and enroll.
    AlreadyEnrolled,
    Scan(ScanError),
    /// The fingerprint the user confirmed is not the one that was presented.
    NotConfirmed(ConfirmationProblem),
    /// The machine changed between the scan and the confirmation, so the
    /// fingerprint shown may belong to another destination.
    Stale,
    Pin(PinWriteError),
    Store(StoreError),
}

impl fmt::Display for EnrollmentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownMachine => write!(formatter, "the machine does not exist"),
            Self::AlreadyEnrolled => write!(
                formatter,
                "the machine already has a pinned host key; unlink it and enroll again to rotate it"
            ),
            Self::Scan(error) => write!(formatter, "{error}"),
            Self::NotConfirmed(problem) => write!(
                formatter,
                "the fingerprint was not confirmed: {}",
                problem.reason()
            ),
            Self::Stale => write!(
                formatter,
                "the machine was edited after its fingerprint was fetched; start the enrollment again"
            ),
            Self::Pin(error) => write!(formatter, "{error}"),
            Self::Store(error) => write!(formatter, "{error}"),
        }
    }
}

impl std::error::Error for EnrollmentError {}

/// A host key fetched from a machine and waiting for the user's decision.
///
/// Dropping it writes nothing.
pub struct PendingEnrollment {
    machine: MachineRecord,
    key: HostKey,
    fingerprint: String,
    store: Arc<dyn MachineStore>,
    pins: Arc<PinStore>,
    /// Whether the record is already stored. A new machine's record is not:
    /// it is stored together with its pin, or not at all.
    stored: bool,
}

impl PendingEnrollment {
    pub(crate) async fn begin(
        machine: MachineRecord,
        scanner: &dyn HostKeyScanner,
        store: Arc<dyn MachineStore>,
        pins: Arc<PinStore>,
    ) -> Result<Self, EnrollmentError> {
        if machine.enrollment() == EnrollmentState::Pinned {
            return Err(EnrollmentError::AlreadyEnrolled);
        }
        let key = scanner
            .scan(machine.host(), machine.port())
            .await
            .map_err(EnrollmentError::Scan)?;
        let fingerprint = key.fingerprint();
        Ok(Self {
            machine,
            key,
            fingerprint,
            store,
            pins,
            stored: true,
        })
    }

    /// Fetches the host key of a machine that has not been stored. The record
    /// exists only in this value until [`Self::confirm`] succeeds, so
    /// dropping it, a failed scan and a wrong fingerprint leave nothing.
    pub(crate) async fn begin_new(
        machine: MachineRecord,
        scanner: &dyn HostKeyScanner,
        store: Arc<dyn MachineStore>,
        pins: Arc<PinStore>,
    ) -> Result<Self, EnrollmentError> {
        let key = scanner
            .scan(machine.host(), machine.port())
            .await
            .map_err(EnrollmentError::Scan)?;
        let fingerprint = key.fingerprint();
        Ok(Self {
            machine,
            key,
            fingerprint,
            store,
            pins,
            stored: false,
        })
    }

    /// The machine being enrolled.
    pub fn machine(&self) -> &MachineRecord {
        &self.machine
    }

    /// The `SHA256:` fingerprint the user must compare out of band.
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    /// Writes the pin, but only for the fingerprint the user confirmed.
    ///
    /// `confirmed` is what the user accepted, as typed or pasted from the
    /// out-of-band source: it must equal the presented fingerprint, so a
    /// confirmation that does not match, or is not a fingerprint at all,
    /// writes nothing.
    pub async fn confirm(self, confirmed: &str) -> Result<MachineRecord, EnrollmentError> {
        let confirmed =
            parse_host_key_pin("confirmed fingerprint", fingerprint_token(confirmed))
                .map_err(|_| EnrollmentError::NotConfirmed(ConfirmationProblem::NotAFingerprint))?;
        if confirmed != self.fingerprint {
            return Err(EnrollmentError::NotConfirmed(ConfirmationProblem::Differs));
        }

        // The pin file and the keyring are blocking calls, the latter bounded
        // by a multi-second timeout.
        tokio::task::spawn_blocking(move || self.commit())
            .await
            .map_err(|error| EnrollmentError::Store(StoreError(error.to_string())))?
    }

    fn commit(self) -> Result<MachineRecord, EnrollmentError> {
        let pins = self.pins.clone();
        let _exclusive = pins.exclusive().map_err(EnrollmentError::Pin)?;
        let current = self
            .store
            .get(self.machine.id())
            .map_err(EnrollmentError::Store)?;
        if self.stored {
            let current = current.ok_or(EnrollmentError::UnknownMachine)?;
            if current.enrollment() == EnrollmentState::Pinned {
                return Err(EnrollmentError::AlreadyEnrolled);
            }
            if current != self.machine {
                return Err(EnrollmentError::Stale);
            }
        } else if let Some(current) = current {
            // Ids are random, so a record under this one appeared after the
            // scan: whatever it is, it is not the machine that was shown.
            return Err(match current.enrollment() {
                EnrollmentState::Pinned => EnrollmentError::AlreadyEnrolled,
                EnrollmentState::Unenrolled => EnrollmentError::Stale,
            });
        }

        self.pins
            .write(&self.machine, &self.key)
            .map_err(|error| match error {
                PinWriteError::Exists => EnrollmentError::AlreadyEnrolled,
                other => EnrollmentError::Pin(other),
            })?;

        if self.stored {
            self.record_pin_of_stored()
        } else {
            self.insert_pinned()
        }
    }

    fn record_pin_of_stored(self) -> Result<MachineRecord, EnrollmentError> {
        match self.store.record_pin(self.machine.id(), &self.fingerprint) {
            Ok(true) => Ok(self.machine.with_pin(self.fingerprint)),
            Ok(false) => {
                if let Err(error) = self.pins.remove(self.machine.id()) {
                    log::error!(
                        "could not undo the pin of machine {} after its record vanished: {error}",
                        self.machine.id()
                    );
                }
                Err(EnrollmentError::UnknownMachine)
            }
            Err(error) => Err(EnrollmentError::Store(self.undo_pin(error))),
        }
    }

    /// Stores a new machine with its pin in one write, so there is never a
    /// record without a pin from this flow.
    fn insert_pinned(self) -> Result<MachineRecord, EnrollmentError> {
        let pinned = self.machine.clone().with_pin(self.fingerprint.clone());
        match self.store.upsert(&pinned) {
            Ok(()) => Ok(pinned),
            Err(error) => Err(EnrollmentError::Store(self.undo_pin(error))),
        }
    }

    /// Removes the pin written for a record that did not save. When the
    /// removal fails too, the returned error carries both failures, so the
    /// user learns that pin material may remain.
    fn undo_pin(&self, store_error: StoreError) -> StoreError {
        match self.pins.remove(self.machine.id()) {
            Ok(()) => store_error,
            Err(error) => {
                log::error!(
                    "could not undo the pin of machine {} after its record failed to save: {error}",
                    self.machine.id()
                );
                StoreError(format!(
                    "{}; the pin it had written could not be removed: {error}",
                    store_error.0
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests;
