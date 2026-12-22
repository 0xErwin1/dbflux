//! SSH host-key verification and enrollment (C1: never trust on first use).
//!
//! The policy for every connection is [`decide_host_key`], a pure decision
//! over the recorded key (if any), the presented key and the pin the caller
//! supplied (if any). Evaluated in this order:
//!
//! 1. A pin that names a different key than the one presented refuses with
//!    [`SshHostKeyError::Mismatch`] when a recorded key matches the presented
//!    key: the pin, not the store, is the trust anchor, and a stored match
//!    never overrides it.
//! 2. A recorded key that matches the presented key connects. A legacy-hex
//!    record also migrates to the fingerprint format, which is recorded.
//! 3. A pin that matches the presented key connects and records the verified
//!    key. This covers an unknown host, and it also covers a host whose
//!    recorded key differs: a matching explicit pin **replaces** the changed
//!    record. That replacement is an explicit rotation decision, taken by
//!    whoever supplied the pin, never a side effect of connecting.
//! 4. A recorded key that does not match, and no pin that matches (a pin that
//!    names yet another key included), refuses with
//!    [`SshHostKeyError::Changed`].
//! 5. A pin that does not match, on a host with no recorded key, refuses with
//!    [`SshHostKeyError::Mismatch`].
//! 6. An unknown host without a pin refuses with [`SshHostKeyError::Unknown`].
//!
//! A refusal never writes the store. Without a pin, no connect path stores a
//! key: enrollment ([`enroll_host_key_at`]) is the separate, explicit
//! decision of the desktop's Trust this host action, and it never replaces a
//! different recorded key.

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
    /// The supplied expected key does not match the presented key, and no
    /// recorded key can excuse it.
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

/// Whether a connect error is a host-key refusal the user settles by
/// reviewing the key: an unknown or a changed key, by the wording
/// [`SshHostKeyError`] renders. A pin mismatch is not one: the pin the caller
/// supplied decides it, not a review.
pub fn is_reviewable_host_key_refusal(message: &str) -> bool {
    message.contains("SSH host key for ")
        && (message.contains(" is unknown") || message.contains(" has changed"))
}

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
    let entry_key = format!("{host}\t{port}");
    // With nothing recorded there is nothing to write, so the store's
    // directory need not be writable, or exist.
    if !load_tofu_known_hosts(known_hosts)?.contains_key(&entry_key) {
        return Ok(false);
    }

    let _store = lock_known_hosts(known_hosts)?;
    let mut entries = load_tofu_known_hosts(known_hosts)?;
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
/// errors out: any failure leaves the new path absent, so every previously
/// trusted host refuses until the known-hosts file is restored from where it
/// was, or each host's key is enrolled again (Settings > SSH tunnels: test,
/// then trust) — host keys are never trusted on first use. All best-effort
/// failures are logged with `log::warn!`, never silently dropped via
/// `let _ =`.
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
                         connections to every previously trusted host will refuse until the \
                         known-hosts file is restored or each host's key is enrolled again \
                         (Settings > SSH tunnels: test, then trust)"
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

/// Takes the exclusive lock of the store at `path`, held by every
/// read-modify-write caller from its read through its commit, so two
/// mutations cannot interleave: a removal that read `{A, B}` cannot overwrite
/// the enrollment or removal another thread, or another process sharing the
/// store (the desktop app and a headless server), committed in between.
///
/// The lock is on a sibling file because a commit replaces the store itself.
/// It belongs to the returned handle, so dropping that releases it, and it
/// excludes other handles of this process as well as other processes. Every
/// spelling of an existing store shares one lock file.
fn lock_known_hosts(path: &Path) -> Result<std::fs::File, DbError> {
    let store = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let mut name = std::ffi::OsString::from(store.file_name().unwrap_or_default());
    name.push(".lock");

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(false);
    apply_store_mode(&mut options, None);
    let file = options
        .open(store.with_file_name(name))
        .map_err(|error| store_lock_error(&error))?;

    loop {
        match file.lock() {
            Ok(()) => return Ok(file),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(store_lock_error(&error)),
        }
    }
}

fn store_lock_error(error: &std::io::Error) -> DbError {
    DbError::connection_failed(format!("Failed to lock SSH known hosts: {error}"))
}

/// Writes `entries` to the store at `path` as an atomic replacement: the
/// new content goes to a private temporary sibling first, and the live store
/// is replaced only after that write and its sync succeeded. A failure at
/// any point leaves the recorded keys untouched — an in-place `fs::write`
/// would truncate the store first and lose every recorded key to a full
/// disk, a full quota, or a failing directory.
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

    let temp_path = replacement_temp_path(path);

    // The temporary write and its sync must both succeed before the live
    // store is touched; any failure cleans the temporary up and leaves
    // the recorded keys exactly as they were.
    let file = match write_temp_store(&temp_path, path, &output) {
        Ok(file) => file,
        Err(error) => {
            discard_temp_store(&temp_path);
            return Err(store_write_error(&error));
        }
    };
    if let Err(error) = file.sync_all() {
        drop(file);
        discard_temp_store(&temp_path);
        return Err(store_write_error(&error));
    }
    // Release the handle before the rename: on Windows the replacement
    // cannot move over an open file.
    drop(file);

    if let Err(error) = std::fs::rename(&temp_path, path) {
        discard_temp_store(&temp_path);
        return Err(store_write_error(&error));
    }

    Ok(())
}

/// The name of the private temporary sibling a replacement is prepared in:
/// the complete store file name plus the process id and a per-write
/// sequence number, so no two writes — to two stores in one directory, or
/// two successive writes to one store — ever share a temporary. A write
/// that crashed before its rename leaves its temporary behind; the next
/// write takes a fresh name and succeeds, and no write ever removes a
/// temporary it did not create itself.
fn replacement_temp_path(path: &Path) -> PathBuf {
    static TEMP_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    let sequence = TEMP_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut name = std::ffi::OsString::from(path.file_name().unwrap_or_default());
    name.push(format!(".tmp-{}-{sequence}", std::process::id()));
    path.with_file_name(name)
}

/// The mode a replacement must preserve: the live store's own mode when it
/// exists. A first write has none, and [`apply_store_mode`] then creates the
/// store owner-only.
#[cfg(unix)]
fn preserved_mode_of(path: &Path) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;

    std::fs::metadata(path)
        .ok()
        .map(|metadata| metadata.permissions().mode())
}

#[cfg(not(unix))]
fn preserved_mode_of(_path: &Path) -> Option<u32> {
    None
}

/// The mode of a store created by a first write: owner read and write only,
/// because the store records which keys this installation trusts.
#[cfg(unix)]
const FIRST_WRITE_STORE_MODE: u32 = 0o600;

/// Creates the store with `mode`, or owner-only for a first write. The
/// platforms without Unix permissions have no mode to set.
#[cfg(unix)]
fn apply_store_mode(options: &mut std::fs::OpenOptions, mode: Option<u32>) {
    use std::os::unix::fs::OpenOptionsExt;

    options.mode(mode.unwrap_or(FIRST_WRITE_STORE_MODE));
}

#[cfg(not(unix))]
fn apply_store_mode(_options: &mut std::fs::OpenOptions, _mode: Option<u32>) {}

/// Creates the temporary store file, writing `contents` and syncing it.
/// The name is unique to this write, so a create that finds the name taken
/// is an error to report — never a leftover to delete, which is how one
/// write used to remove another write's temporary mid-flight.
fn write_temp_store(
    temp_path: &Path,
    live_path: &Path,
    contents: &str,
) -> std::io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    apply_store_mode(&mut options, preserved_mode_of(live_path));
    let mut file = options.open(temp_path)?;

    std::io::Write::write_all(&mut file, contents.as_bytes())?;
    Ok(file)
}

/// Best-effort removal of a leftover temporary store file; `NotFound` means
/// there was nothing to remove, and anything else is logged.
fn discard_temp_store(temp_path: &Path) {
    match std::fs::remove_file(temp_path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => log::warn!(
            "Failed to remove the temporary SSH known-hosts file {}: {}",
            temp_path.display(),
            error
        ),
    }
}

fn store_write_error(error: &std::io::Error) -> DbError {
    DbError::connection_failed(format!("Failed to write SSH known hosts: {}", error))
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
    /// the key (replacing a changed record is the explicit rotation decision
    /// of whoever supplied the pin), or a legacy-hex entry is migrating to
    /// the fingerprint format. Recording keeps later key changes detectable.
    Record { fingerprint: String },
    /// Refuse the connection.
    Refuse(SshHostKeyError),
}

/// The C1 host-key policy as a pure decision: no I/O, no store. The module
/// documentation lists the decision table in the order it is evaluated.
pub(crate) fn decide_host_key(
    recorded: Option<&str>,
    presented_key: &[u8],
    expected: Option<&str>,
    host: &str,
    port: u16,
) -> HostKeyDecision {
    let presented = sha256_base64_fingerprint(presented_key);
    let expected = expected.map(normalize_fingerprint);

    // A pin that names a different key than the peer presented refuses
    // even when a stored key matches the peer: the caller verified the
    // pinned fingerprint out of band, so the store must not override it —
    // and the legacy-hex record must not migrate its way around it either.
    // A stored key that does not match the peer keeps its own refusal
    // below (`Changed`), which names what the record held.
    if let Some(expected) = expected.as_deref()
        && expected != presented
        && recorded.is_some_and(|stored| {
            host_key_matches_stored(stored, presented_key) != HostKeyMatch::Mismatch
        })
    {
        return HostKeyDecision::Refuse(SshHostKeyError::Mismatch {
            host: host.to_string(),
            port,
            expected: expected.to_string(),
            presented,
        });
    }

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

/// Verifies like [`decide_host_key`] decides, but keeps a policy refusal
/// typed so a caller can render its fingerprints without parsing the
/// message.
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
    let entry_key = format!("{}\t{}", host, port);
    let decide = |entries: &BTreeMap<String, String>| {
        let recorded = entries.get(&entry_key).map(String::as_str);
        decide_host_key(recorded, presented_key, expected, host, port)
    };

    // Most connections record nothing, so they neither wait for the lock nor
    // need a writable directory. Only a decision to record is taken again
    // under the lock, against what the store holds by then.
    match decide(&load_tofu_known_hosts(known_hosts)?) {
        HostKeyDecision::Connect => return Ok(Ok(())),
        HostKeyDecision::Refuse(error) => return Ok(Err(error)),
        HostKeyDecision::Record { .. } => {}
    }

    let _store = lock_known_hosts(known_hosts)?;
    let mut entries = load_tofu_known_hosts(known_hosts)?;
    match decide(&entries) {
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
    let _store = lock_known_hosts(known_hosts)?;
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

mod pin;
pub use pin::{InvalidHostKeyPin, parse_host_key_pin};

#[cfg(test)]
mod tests;
