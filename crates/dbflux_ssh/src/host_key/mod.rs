//! SSH host-key verification and enrollment (C1: never trust on first use).
//!
//! The policy for every connection:
//!
//! - a known host whose stored key matches the presented key connects;
//! - a mismatched key refuses with [`SshHostKeyError::Changed`];
//! - an unknown host refuses unless the caller supplies the expected key
//!   ([`SshHostKeyError::Unknown`]);
//! - a supplied expected key that does not match refuses with
//!   [`SshHostKeyError::Mismatch`].
//!
//! Enrollment — writing a key for a host — is a separate, explicit decision
//! ([`enroll_host_key_at`]); no connect path stores a key on first use.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use dbflux_core::DbError;
use sha2::{Digest, Sha256};
use ssh2::Session;

/// Why an SSH host key was refused. Carried as its own type so callers and
/// tests can match on the refusal kind; converted into [`DbError`] at the
/// connect boundary with the host, port and both fingerprints named.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SshHostKeyError {
    /// The host is known, but the server presented a different key.
    Changed {
        host: String,
        port: u16,
        /// The fingerprint recorded for this host.
        recorded: String,
        /// The fingerprint the server presented.
        presented: String,
    },
    /// The host is unknown and no expected key was supplied.
    Unknown {
        host: String,
        port: u16,
        /// The fingerprint the server presented.
        presented: String,
    },
    /// The host is unknown and the supplied expected key does not match the
    /// presented key.
    Mismatch {
        host: String,
        port: u16,
        /// The fingerprint the caller expected.
        expected: String,
        /// The fingerprint the server presented.
        presented: String,
    },
}

impl std::fmt::Display for SshHostKeyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SshHostKeyError::Changed {
                host,
                port,
                recorded,
                presented,
            } => write!(
                f,
                "SSH host key for {host}:{port} has changed (recorded {recorded}, presented \
                 {presented}); possible man-in-the-middle. Verify the new key out of band before \
                 trusting it again."
            ),
            SshHostKeyError::Unknown {
                host,
                port,
                presented,
            } => write!(
                f,
                "SSH host key for {host}:{port} is unknown, and host keys are never trusted on \
                 first use (presented {presented}). Enroll the key explicitly or supply the \
                 expected fingerprint."
            ),
            SshHostKeyError::Mismatch {
                host,
                port,
                expected,
                presented,
            } => write!(
                f,
                "SSH host key for {host}:{port} does not match the expected fingerprint \
                 (expected {expected}, presented {presented})."
            ),
        }
    }
}

impl std::error::Error for SshHostKeyError {}

impl From<SshHostKeyError> for DbError {
    fn from(error: SshHostKeyError) -> Self {
        DbError::connection_failed(error.to_string())
    }
}

/// A key enrollment: the fingerprint now pinned for a host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrolledHostKey {
    /// The resolved host the enrollment dialed.
    pub host: String,
    /// The port the enrollment dialed.
    pub port: u16,
    /// The `SHA256:<base64-nopad>` fingerprint now recorded for `host:port`.
    pub fingerprint: String,
}

/// A recorded host key, as the Settings list of recorded keys shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedHostKey {
    /// The host the key is recorded for.
    pub host: String,
    /// The port the key is recorded for.
    pub port: u16,
    /// The `SHA256:<base64-nopad>` fingerprint recorded for `host:port`.
    pub fingerprint: String,
}

/// Lists every recorded host key in `known_hosts`, sorted by host then
/// port, so the Settings list reads in a stable order. A missing store is
/// an empty list.
pub(crate) fn list_recorded_host_keys_at(
    known_hosts: &Path,
) -> Result<Vec<RecordedHostKey>, DbError> {
    let entries = load_tofu_known_hosts(known_hosts)?;
    let mut keys: Vec<RecordedHostKey> = entries
        .into_iter()
        .filter_map(|(entry, fingerprint)| {
            let mut parts = entry.splitn(2, '\t');
            let host = parts.next()?.to_string();
            let port = parts.next()?.parse::<u16>().ok()?;
            Some(RecordedHostKey {
                host,
                port,
                fingerprint,
            })
        })
        .collect();
    keys.sort_by(|a, b| (&a.host, a.port).cmp(&(&b.host, b.port)));
    Ok(keys)
}

/// Removes the recorded key of `host:port`. Returns whether an entry was
/// removed; the next connection to the host then refuses as unknown until
/// a new key is enrolled.
pub(crate) fn remove_recorded_host_key_at(
    known_hosts: &Path,
    host: &str,
    port: u16,
) -> Result<bool, DbError> {
    let mut entries = load_tofu_known_hosts(known_hosts)?;
    let entry_key = format!("{host}\t{port}");
    let removed = entries.remove(&entry_key).is_some();
    if removed {
        save_tofu_known_hosts(known_hosts, &entries)?;
    }
    Ok(removed)
}

/// Outcome of comparing a stored known-hosts entry against the server's current key.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HostKeyMatch {
    /// Stored entry is already in `SHA256:<base64-nopad>` format and matches.
    NewFormat,
    /// Stored entry is the legacy lowercase-hex encoding of the same key bytes.
    /// The caller should migrate the entry to `NewFormat` in place.
    LegacyHex,
    /// Neither format matches — the key has changed or is unknown.
    Mismatch,
}

/// Returns the `SHA256:<base64-nopad>` fingerprint of `key`, byte-identical to
/// `ssh-keygen -lf` output for the same raw key bytes.
pub(crate) fn sha256_base64_fingerprint(key: &[u8]) -> String {
    format!("SHA256:{}", STANDARD_NO_PAD.encode(Sha256::digest(key)))
}

/// Compares `stored` (a line from `ssh_known_hosts`) against the server's current
/// `key` bytes and classifies the relationship.
///
/// Migration invariant: `LegacyHex` is returned ONLY when re-deriving the legacy
/// hex from the SAME `key` bytes via `hex_encode` equals `stored`. This guarantees
/// migration never widens acceptance — a stored legacy-hex entry that would have been
/// rejected under the old comparison (because the key changed) still yields `Mismatch`.
pub(crate) fn host_key_matches_stored(stored: &str, key: &[u8]) -> HostKeyMatch {
    if stored == sha256_base64_fingerprint(key) {
        return HostKeyMatch::NewFormat;
    }

    if !stored.starts_with("SHA256:") && stored == hex_encode(key) {
        return HostKeyMatch::LegacyHex;
    }

    HostKeyMatch::Mismatch
}

/// Normalizes a caller-supplied fingerprint for comparison: surrounding
/// whitespace is trimmed and a lowercase `sha256:` prefix is restored to the
/// canonical `SHA256:` form. The base64 payload is case-sensitive and compared
/// exactly.
pub(crate) fn normalize_fingerprint(fingerprint: &str) -> String {
    let trimmed = fingerprint.trim();
    trimmed
        .strip_prefix("sha256:")
        .map(|rest| format!("SHA256:{rest}"))
        .unwrap_or_else(|| trimmed.to_string())
}

const KNOWN_HOSTS_FILE: &str = "ssh_known_hosts";

pub(crate) fn tofu_known_hosts_path() -> Result<PathBuf, DbError> {
    let dir = dbflux_storage::paths::data_dir().map_err(|e| {
        DbError::connection_failed(format!(
            "Failed to resolve data directory for SSH known hosts: {e}"
        ))
    })?;
    let new_path = dir.join(KNOWN_HOSTS_FILE);
    migrate_legacy_known_hosts(&new_path);
    Ok(new_path)
}

/// One-time best-effort move of the pre-0.7 SSH known-hosts file from the legacy
/// config directory (`~/.config/dbflux/ssh_known_hosts`) into the data directory.
///
/// Runs at most once per process via `Once`. Never blocks startup and never
/// errors out: any failure leaves the new path absent, which simply triggers a
/// fresh TOFU acceptance on the next SSH connect (the pre-existing clean-break
/// behavior). All best-effort failures are logged with `log::warn!`, never
/// silently dropped via `let _ =`.
fn migrate_legacy_known_hosts(new_path: &Path) {
    static MIGRATED: std::sync::Once = std::sync::Once::new();
    MIGRATED.call_once(|| {
        if new_path.exists() {
            return;
        }
        let Some(config_dir) = dirs::config_dir() else {
            return;
        };
        let old_path = config_dir.join("dbflux").join(KNOWN_HOSTS_FILE);
        if !old_path.exists() {
            return;
        }
        migrate_known_hosts_paths(&old_path, new_path);
    });
}

/// Pure, path-injected core of the known-hosts migration. Best-effort; returns
/// nothing. Caller supplies old and new paths so this is unit-testable without
/// mutating process environment variables.
///
/// Attempts an atomic `fs::rename` first; falls back to copy-then-remove on
/// cross-device or other rename failures. All best-effort failures are logged
/// with `log::warn!`, never silently discarded.
fn migrate_known_hosts_paths(old_path: &Path, new_path: &Path) {
    if new_path.exists() {
        return;
    }
    if !old_path.exists() {
        return;
    }

    match std::fs::rename(old_path, new_path) {
        Ok(()) => {
            if let Err(e) = dbflux_storage::paths::secure_file_permissions(new_path) {
                log::warn!("Migrated SSH known_hosts but failed to set 0o600: {e}");
            }
            log::info!("Migrated SSH known_hosts from {old_path:?} to {new_path:?}");
        }
        Err(rename_err) => match std::fs::copy(old_path, new_path) {
            Ok(_) => {
                if let Err(e) = dbflux_storage::paths::secure_file_permissions(new_path) {
                    log::warn!("Copied SSH known_hosts but failed to set 0o600: {e}");
                }
                if let Err(e) = std::fs::remove_file(old_path) {
                    log::warn!(
                        "Copied SSH known_hosts to new path but failed to remove old file {old_path:?}: {e}"
                    );
                } else {
                    log::info!("Migrated (copy) SSH known_hosts from {old_path:?} to {new_path:?}");
                }
            }
            Err(copy_err) => {
                log::warn!(
                    "Could not migrate SSH known_hosts (rename: {rename_err}; copy: {copy_err}); \
                         a fresh TOFU prompt will occur on next connect"
                );
            }
        },
    }
}

fn load_tofu_known_hosts(path: &Path) -> Result<BTreeMap<String, String>, DbError> {
    if !path.exists() {
        return Ok(BTreeMap::new());
    }

    let content = std::fs::read_to_string(path).map_err(|error| {
        DbError::connection_failed(format!("Failed to read SSH known hosts: {}", error))
    })?;

    let mut entries = BTreeMap::new();

    for line in content
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let mut parts = line.splitn(3, '\t');

        let Some(host) = parts.next() else {
            continue;
        };
        let Some(port) = parts.next() else {
            continue;
        };
        let Some(fingerprint) = parts.next() else {
            continue;
        };

        entries.insert(format!("{}\t{}", host, port), fingerprint.to_string());
    }

    Ok(entries)
}

fn save_tofu_known_hosts(path: &Path, entries: &BTreeMap<String, String>) -> Result<(), DbError> {
    let mut output = String::new();

    for (key, fingerprint) in entries {
        let mut parts = key.splitn(2, '\t');
        let Some(host) = parts.next() else {
            continue;
        };
        let Some(port) = parts.next() else {
            continue;
        };

        output.push_str(host);
        output.push('\t');
        output.push_str(port);
        output.push('\t');
        output.push_str(fingerprint);
        output.push('\n');
    }

    std::fs::write(path, output).map_err(|error| {
        DbError::connection_failed(format!("Failed to write SSH known hosts: {}", error))
    })
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);

    // `byte >> 4` and `byte & 0x0f` are always in 0..=15, so each index is
    // within the 16-byte HEX alphabet.
    #[expect(
        clippy::indexing_slicing,
        reason = "byte >> 4 and byte & 0x0f are always in 0..=15, within the 16-byte HEX alphabet"
    )]
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }

    output
}

/// The fingerprint of the host key `session`'s peer presented.
pub(crate) fn session_fingerprint(session: &Session) -> Result<String, DbError> {
    let (key, _) = session.host_key().ok_or_else(|| {
        DbError::connection_failed("SSH server did not present a host key".to_string())
    })?;
    Ok(sha256_base64_fingerprint(key))
}

/// What the C1 policy decided for one presented host key.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HostKeyDecision {
    /// Connect: the recorded key matches the presented key.
    Connect,
    /// Connect and record `fingerprint` for the host: a supplied pin verified
    /// the key, or a legacy-hex entry is migrating to the fingerprint format.
    /// Recording keeps later key changes detectable.
    Record { fingerprint: String },
    /// Refuse the connection.
    Refuse(SshHostKeyError),
}

/// The C1 host-key policy as a pure decision: no I/O, no store.
///
/// - a recorded key that matches the presented key connects;
/// - a matching supplied pin connects and records the verified key — the pin,
///   not an older store entry, is the trust anchor, so a rotated key replaces
///   a stale record;
/// - a recorded key that does not match refuses with
///   [`SshHostKeyError::Changed`];
/// - a supplied pin that does not match refuses with
///   [`SshHostKeyError::Mismatch`];
/// - an unknown host without a pin refuses with [`SshHostKeyError::Unknown`].
pub(crate) fn decide_host_key(
    recorded: Option<&str>,
    presented_key: &[u8],
    expected: Option<&str>,
    host: &str,
    port: u16,
) -> HostKeyDecision {
    let presented = sha256_base64_fingerprint(presented_key);
    let expected = expected.map(normalize_fingerprint);

    if let Some(recorded) = recorded {
        match host_key_matches_stored(recorded, presented_key) {
            HostKeyMatch::NewFormat => return HostKeyDecision::Connect,
            HostKeyMatch::LegacyHex => {
                return HostKeyDecision::Record {
                    fingerprint: presented,
                };
            }
            HostKeyMatch::Mismatch => {}
        }
    }

    if let Some(expected) = expected.as_deref()
        && expected == presented
    {
        return HostKeyDecision::Record {
            fingerprint: presented,
        };
    }

    if let Some(recorded) = recorded {
        return HostKeyDecision::Refuse(SshHostKeyError::Changed {
            host: host.to_string(),
            port,
            recorded: recorded.to_string(),
            presented,
        });
    }

    if let Some(expected) = expected {
        return HostKeyDecision::Refuse(SshHostKeyError::Mismatch {
            host: host.to_string(),
            port,
            expected,
            presented,
        });
    }

    HostKeyDecision::Refuse(SshHostKeyError::Unknown {
        host: host.to_string(),
        port,
        presented,
    })
}

/// Verifies like [`verify_host_key`], but keeps a policy refusal typed so
/// a caller can render its fingerprints without parsing the message.
pub(crate) fn verify_host_key_typed(
    session: &Session,
    host: &str,
    port: u16,
    expected: Option<&str>,
) -> Result<Result<(), SshHostKeyError>, DbError> {
    let (key, _) = session.host_key().ok_or_else(|| {
        DbError::connection_failed("SSH server did not present a host key".to_string())
    })?;
    let known_hosts = tofu_known_hosts_path()?;
    verify_host_key_at_typed(&known_hosts, host, port, key, expected)
}

/// Applies the C1 host-key policy against an explicit known-hosts file,
/// keeping a policy refusal typed so callers can render its fingerprints
/// without parsing the message. See [`decide_host_key`] for the policy;
/// this adds the store: a `Record` decision writes the fingerprint, a
/// refusal leaves the store untouched. Store I/O failures stay the outer
/// `Err`.
pub(crate) fn verify_host_key_at_typed(
    known_hosts: &Path,
    host: &str,
    port: u16,
    presented_key: &[u8],
    expected: Option<&str>,
) -> Result<Result<(), SshHostKeyError>, DbError> {
    let mut entries = load_tofu_known_hosts(known_hosts)?;
    let entry_key = format!("{}\t{}", host, port);
    let recorded = entries.get(&entry_key).map(String::as_str);

    match decide_host_key(recorded, presented_key, expected, host, port) {
        HostKeyDecision::Connect => Ok(Ok(())),
        HostKeyDecision::Record { fingerprint } => {
            entries.insert(entry_key, fingerprint);
            save_tofu_known_hosts(known_hosts, &entries).map(|_| Ok(()))
        }
        HostKeyDecision::Refuse(error) => Ok(Err(error)),
    }
}

/// Applies the C1 host-key policy against an explicit known-hosts file,
/// flattening a refusal into `DbError` — the shape the tests assert. The
/// production connect path uses [`verify_host_key_at_typed`] instead.
#[cfg(test)]
pub(crate) fn verify_host_key_at(
    known_hosts: &Path,
    host: &str,
    port: u16,
    presented_key: &[u8],
    expected: Option<&str>,
) -> Result<(), DbError> {
    verify_host_key_at_typed(known_hosts, host, port, presented_key, expected)
        .and_then(|typed| typed.map_err(Into::into))
}

/// Enrolls the presented key for `host:port` in an explicit known-hosts file:
/// the deliberate decision to pin, never a side effect of connecting.
///
/// `expected`, when supplied, must match the presented key — the caller read
/// the fingerprint out of band (or showed it and had it confirmed) and the
/// enrollment closes the race by refusing a key that changed in between. A
/// different key already recorded for the host is never silently replaced.
pub(crate) fn enroll_host_key_at(
    known_hosts: &Path,
    host: &str,
    port: u16,
    presented_key: &[u8],
    expected: Option<&str>,
) -> Result<EnrolledHostKey, DbError> {
    let mut entries = load_tofu_known_hosts(known_hosts)?;
    let entry_key = format!("{}\t{}", host, port);
    let recorded = entries.get(&entry_key).map(String::as_str);
    let fingerprint = sha256_base64_fingerprint(presented_key);

    if let Some(expected) = expected.map(normalize_fingerprint)
        && expected != fingerprint
    {
        return Err(SshHostKeyError::Mismatch {
            host: host.to_string(),
            port,
            expected,
            presented: fingerprint,
        }
        .into());
    }

    if let Some(recorded) = recorded
        && host_key_matches_stored(recorded, presented_key) == HostKeyMatch::Mismatch
    {
        return Err(SshHostKeyError::Changed {
            host: host.to_string(),
            port,
            recorded: recorded.to_string(),
            presented: fingerprint,
        }
        .into());
    }

    // Idempotent for the same key (either format); records the fingerprint
    // for a new host or migrates a legacy-hex entry.
    entries.insert(entry_key, fingerprint.clone());
    save_tofu_known_hosts(known_hosts, &entries)?;
    Ok(EnrolledHostKey {
        host: host.to_string(),
        port,
        fingerprint,
    })
}

#[cfg(test)]
mod tests;
