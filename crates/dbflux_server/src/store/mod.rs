//! The daemon's encrypted secret store (S4, C5, C9', C11).
//!
//! A KeePass-like file holds named secret entries, each bound to the profile id
//! it belongs to. The operator's passphrase never unlocks anything on its own:
//! Argon2id turns it into two subkeys, one that seals the header (and proves the
//! passphrase) and one that seals every entry.
//!
//! # Threat model
//!
//! The store protects a file at rest and a file someone edits; it does not
//! protect a process that is running.
//!
//! - **Confidentiality of the file.** Disk, backup and snapshot theft yield
//!   ciphertext. The derived keys exist only in daemon memory (C9', C11).
//! - **Edits of the file are refused.** Every record is sealed to its name, its
//!   profile id and this file's identity, and the sealed header pins the
//!   SHA-256 of the whole entries region, its length and a publication
//!   generation. A modified, added, removed or reordered record, and a record
//!   spliced in from an older file of the same store, changes the region and is
//!   refused as [`StoreError::Corrupted`] at unlock and at every reload.
//! - **Rollback under a live daemon is refused.** An older whole file is
//!   internally consistent, so the file alone cannot prove it is the newest.
//!   The daemon therefore remembers, in memory, the newest generation it has
//!   read (and published) for each store identity (its KDF salt) and refuses
//!   an older one, or a different file at the same generation, for the life of
//!   the process ([`StoreError::RolledBack`]; the handle reports locked).
//!   Locking and unlocking again does not lower a floor, and neither does
//!   another store sitting at the path in between: returning to an identity
//!   already seen is judged against that identity's newest generation. A
//!   re-initialized store has a new salt and starts its own floor. The map is
//!   bounded at 16 identities; a seventeenth is refused
//!   ([`StoreError::StoreIdentityLimit`]) instead of evicting one, because a
//!   forgotten floor is a rollback that goes unnoticed, and the operator
//!   restarts the daemon to use another store.
//! - **Out of scope: rollback across a restart.** A new process has no memory
//!   of what the previous one read, so an older consistent copy put in place
//!   while the daemon was down unlocks and resolves as it did at that time. The
//!   store cannot close that: it would need a counter outside the file's trust
//!   domain (a TPM NV counter, a remote witness), which this design does not
//!   assume. Backup restores are therefore the operator's deliberate act.
//! - **Out of scope: the running process.** Live memory capture, a debugger
//!   attached by the same user or by root, and a hoster reading RAM remain the
//!   accepted residual M10. Argon2 cost bounds how fast a stolen file's
//!   passphrase can be guessed; it does not replace a strong passphrase.
//! - **Out of scope: availability.** Anyone who can write the file can destroy
//!   or roll it back (the latter only caught while the daemon runs); the store
//!   never serves tampered content, it stops serving.
//!
//! # Format
//!
//! The 194-byte header records the format version (3), the suite (Argon2id +
//! ChaCha20-Poly1305 is suite 1), the Argon2id parameters, the KDF salt, the
//! verifier's nonce, its sealed copy of the header fields, its tag, the byte
//! length of the entries region, the publication generation and the SHA-256 of
//! the entries region, so a future suite change is possible without ambiguity.
//! The verifier is those header fields sealed under the passphrase-derived
//! verifier key: opening it proves the passphrase, and comparing it against the
//! cleartext header detects a modified header. Tampering with the KDF salt or
//! parameters changes the derived key, which is cryptographically
//! indistinguishable from a wrong passphrase; both are refused, and the store
//! stays locked.
//!
//! Versions 1 and 2 were never released: they are refused as
//! [`StoreError::UnsupportedVersion`], not migrated.
//!
//! The entries region is a sequence of records
//! (`name_len | profile_len | ciphertext_len | name | profile_id | nonce |
//! ciphertext`), each sealed with the entry key and bound, through the AEAD's
//! associated data, to the magic, version, suite, KDF salt, its name and its
//! profile id.
//!
//! # Unlock (C9')
//!
//! The daemon opens the store at startup. When the configuration declares
//! `auto_unlock`, the passphrase is read from
//! `$CREDENTIALS_DIRECTORY/dbflux-store.passphrase` and the store is unlocked
//! with it, and a credential that does not unlock refuses the whole startup.
//! `credential-file` without a credential refuses it too. `physical-tpm`
//! without one, and no declaration, leave the store locked: every resolution
//! answers `secrets_locked`, which the MCP layer surfaces; the operator
//! unlocks it later over the operator channel (T6) by calling
//! [`SecretStoreHandle::unlock`], the in-process seam. Nothing falls back to
//! environment variables, dotenv files or arbitrary files: daemon mode refuses
//! those sources, next to the store resolution
//! ([`enforce_daemon_value_sources`], C5).
//!
//! # Memory (C11)
//!
//! The passphrase, the derived keys and decrypted entries live in locked,
//! zeroizing buffers ([`crate::hardening::LockedBytes`]: `mlock`ed pages the
//! kernel does not swap out or dump, cleared on drop) or in
//! `secrecy::SecretString`, and no plaintext secret is ever written to disk or
//! a log. The process marks itself non-dumpable ([`crate::hardening`]) before
//! any key material is held. A failed `mlock` is logged and counted, never
//! fatal; the swap guidance is in `docs/HEADLESS_SERVER.md`.
//!
//! The plaintext copies below are known residuals, not covered by those types:
//!
//! - The Argon2 workspace is the KDF's working memory, zeroized when the
//!   derivation ends but not locked: it is tens of megabytes that exist for the
//!   length of one unlock, and locking them would need a `LimitMEMLOCK` that
//!   large. Encrypted swap, or none, covers it.
//! - A `SecretString` handed to a driver so that it can connect is the driver's
//!   to hold, so it is zeroized but not locked.
//! - `store set` reads the secret into a zeroizing buffer and copies it once
//!   into a string of exactly its length, so no reallocation frees an
//!   uncleared block; the reader's buffer is zeroized.
//! - A passphrase that reaches the daemon through the operator channel's JSON
//!   frame passes through `serde_json`'s scratch buffers while the frame is
//!   deserialized, and those are not zeroizing. Closing that needs a
//!   zeroizing deserializer for the passphrase field of the operator protocol
//!   type, which lives outside this module (recorded for the operator task).
//!   The passphrase is wrapped in [`Passphrase`] as soon as the frame is
//!   parsed.

mod cli;
mod crypto;
mod file;
mod format;
mod provider;
mod tty;
mod value_sources;

#[cfg(test)]
mod tests;

pub use cli::run as run_store_command;
pub use file::{Store, UnlockedStore};
pub use provider::{
    STORE_PROVIDER_ID, StoreProviderConflict, StoreSecretProvider, register_store_provider,
};
pub use value_sources::{ForbiddenValueSource, ValueSourceKind, enforce_daemon_value_sources};

/// The longest plaintext a secret entry may hold, so a copy can refuse an
/// oversized batch before anything is written.
pub use format::MAX_SECRET_BYTES;

use std::collections::HashMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use file::GenerationFloor;
use secrecy::SecretString;
use zeroize::Zeroizing;

/// Where the store lives when neither the configuration nor the CLI names it.
pub const DEFAULT_STORE_PATH: &str = "/var/lib/dbflux/store.db";

/// The name of the credential the unit provides the passphrase through
/// (`LoadCredential=dbflux-store.passphrase:...`).
pub const CREDENTIAL_NAME: &str = "dbflux-store.passphrase";

/// An operator passphrase, held in locked memory and zeroized on drop (C9').
#[derive(Clone)]
pub struct Passphrase(crate::hardening::LockedBytes);

// The drop that clears the bytes is the locked buffer's; the marker says so
// through the type.
impl zeroize::ZeroizeOnDrop for Passphrase {}

impl Passphrase {
    /// Moves `bytes` into locked memory; the vector it came in is cleared.
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(crate::hardening::LockedBytes::take(bytes))
    }

    /// Whether the kernel keeps this passphrase out of swap.
    pub fn is_locked(&self) -> bool {
        self.0.is_locked()
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl fmt::Debug for Passphrase {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Passphrase([REDACTED])")
    }
}

/// The Argon2id parameters a store was initialized with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Argon2Params {
    /// Memory cost in KiB.
    pub memory_kib: u32,
    /// Time cost (passes).
    pub time_cost: u32,
    /// Parallelism (lanes).
    pub parallelism: u32,
}

impl Argon2Params {
    /// The parameters `store init` uses unless told otherwise: 64 MiB, 3
    /// passes, 1 lane, above the OWASP minimum for server-side passphrase
    /// storage. They travel in the file header, so a store written with them
    /// opens with them.
    ///
    /// [`Argon2Params::new`] and [`Argon2Params::validate`] are the store-level
    /// API for other costs, with the bounds below; `store init` exposes them
    /// as `--kdf-memory-mib`, `--kdf-iterations` and `--kdf-parallelism`.
    pub const DEFAULT: Self = Self::new(64 * 1024, 3, 1);

    pub const fn new(memory_kib: u32, time_cost: u32, parallelism: u32) -> Self {
        Self {
            memory_kib,
            time_cost,
            parallelism,
        }
    }

    /// The largest memory cost (1 GiB, in KiB) a file may carry. An unlock
    /// allocates this much before the KDF runs, so the cap is what a tampered
    /// header can at most make the daemon allocate; it is checked before any
    /// allocation.
    pub const MAX_MEMORY_KIB: u32 = 1024 * 1024;
    pub const MAX_TIME_COST: u32 = 16;
    pub const MAX_PARALLELISM: u32 = 8;

    /// Refuses parameters the KDF would reject or that no honest writer of this
    /// format would have chosen, before any memory is allocated for them.
    pub fn validate(&self) -> Result<(), StoreError> {
        // Argon2id needs at least eight 1 KiB blocks per lane.
        if self.parallelism == 0 || self.parallelism > Self::MAX_PARALLELISM {
            return Err(StoreError::UnsupportedParameters {
                reason: format!(
                    "parallelism {} is outside 1..={}",
                    self.parallelism,
                    Self::MAX_PARALLELISM
                ),
            });
        }
        if self.memory_kib < 8 * self.parallelism || self.memory_kib > Self::MAX_MEMORY_KIB {
            return Err(StoreError::UnsupportedParameters {
                reason: format!(
                    "memory cost {} KiB is outside {}..={}",
                    self.memory_kib,
                    8 * self.parallelism,
                    Self::MAX_MEMORY_KIB
                ),
            });
        }
        if self.time_cost == 0 || self.time_cost > Self::MAX_TIME_COST {
            return Err(StoreError::UnsupportedParameters {
                reason: format!(
                    "time cost {} is outside 1..={}",
                    self.time_cost,
                    Self::MAX_TIME_COST
                ),
            });
        }
        Ok(())
    }
}

/// Whether a store handle can resolve right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreStatus {
    /// No store file exists; the operator has not run `store init`.
    MissingFile,
    /// The file exists but no key is held.
    Locked,
    /// A key is held and entries resolve.
    Unlocked,
}

/// What [`unlock_from_credentials_directory`] found and did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialUnlock {
    /// The credential unlocked the store.
    Unlocked,
    /// No credential was offered; the store stays locked until the operator
    /// unlocks it over the operator channel.
    NoCredential,
    /// A credential was offered but there is no store to unlock.
    NothingToUnlock,
}

/// The daemon's in-process handle to the store: the one place unlock state
/// lives, shared by the secret provider and the operator channel.
///
/// [`SecretStoreHandle::unlock`] is the in-process API the operator channel
/// (T6) calls to unlock a running daemon; until then every resolution through
/// this handle answers [`StoreError::Locked`].
#[derive(Clone)]
pub struct SecretStoreHandle {
    inner: Arc<HandleInner>,
}

struct HandleInner {
    path: PathBuf,
    unlocked: RwLock<Option<UnlockedStore>>,
    /// The newest generation this process read, kept across lock and unlock so
    /// an older copy put back under the daemon stays refused (threat model).
    floor: GenerationFloor,
    /// How many resolutions the agent socket's provider had refused because
    /// the store could not resolve, since the handle was opened.
    agent_refusals: std::sync::atomic::AtomicU64,
    /// What running connection tests connect with, by their one-off profile
    /// id. It is apart from the file: no write or listing of the file sees it.
    staged: std::sync::Mutex<HashMap<String, Staged>>,
}

/// The credentials and the unsaved proxy of one connection test.
struct Staged {
    entries: HashMap<String, SecretString>,
    proxy: Option<dbflux_core::ProxyProfile>,
}

/// One test's [`Staged`] values, removed when this is dropped.
pub(crate) struct StagedCredentials {
    store: SecretStoreHandle,
    profile_id: uuid::Uuid,
}

impl StagedCredentials {
    /// The random id the values are read under; no profile has it.
    pub(crate) fn profile_id(&self) -> uuid::Uuid {
        self.profile_id
    }
}

impl Drop for StagedCredentials {
    fn drop(&mut self) {
        self.store.staged().remove(&self.profile_id.to_string());
    }
}

impl SecretStoreHandle {
    /// Opens the handle; the file is only read when the store is used.
    pub fn open(path: impl Into<PathBuf>) -> Self {
        Self {
            inner: Arc::new(HandleInner {
                path: path.into(),
                unlocked: RwLock::new(None),
                floor: GenerationFloor::default(),
                agent_refusals: std::sync::atomic::AtomicU64::new(0),
                staged: std::sync::Mutex::default(),
            }),
        }
    }

    /// Keeps `entries` and `proxy` in memory under a new one-off profile id,
    /// where [`Self::get`] reads them whether or not the store is unlocked.
    pub(crate) fn stage(
        &self,
        entries: Vec<(String, SecretString)>,
        proxy: Option<dbflux_core::ProxyProfile>,
    ) -> StagedCredentials {
        let profile_id = uuid::Uuid::new_v4();
        let staged = Staged {
            entries: entries.into_iter().collect(),
            proxy,
        };
        self.staged().insert(profile_id.to_string(), staged);
        StagedCredentials {
            store: self.clone(),
            profile_id,
        }
    }

    /// The staged proxy with the id `id`, which no saved proxy has.
    pub(crate) fn staged_proxy(&self, id: uuid::Uuid) -> Option<dbflux_core::ProxyProfile> {
        self.staged()
            .values()
            .filter_map(|staged| staged.proxy.as_ref())
            .find(|proxy| proxy.id == id)
            .cloned()
    }

    fn staged(&self) -> std::sync::MutexGuard<'_, HashMap<String, Staged>> {
        self.inner
            .staged
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Counts one resolution the agent socket's provider was refused because
    /// the store was locked or missing.
    pub(crate) fn note_agent_refusal(&self) {
        self.inner
            .agent_refusals
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// How many resolutions the agent socket's provider was refused since the
    /// daemon started: a count, never a name.
    pub fn agent_refusals(&self) -> u64 {
        self.inner
            .agent_refusals
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// Whether the store can resolve right now. The keys are only an unlocked
    /// store while the file still carries the header they unlocked, so a
    /// re-created store is reported as locked, not as resolvable with stale
    /// keys.
    pub fn status(&self) -> StoreStatus {
        match file::path_exists(&self.inner.path) {
            Ok(true) => {}
            Ok(false) => return StoreStatus::MissingFile,
            // A store that cannot be reached is not a store that is not there:
            // it is locked until the operator fixes the access.
            Err(_) => return StoreStatus::Locked,
        }
        if self.inner.unlocked.read().is_ok_and(|slot| {
            slot.as_ref()
                .is_some_and(|unlocked| unlocked.still_current())
        }) {
            StoreStatus::Unlocked
        } else {
            StoreStatus::Locked
        }
    }

    /// Unlocks the store with `passphrase`, keeping the derived keys.
    ///
    /// A wrong passphrase is refused and the handle stays exactly as it was.
    pub fn unlock(&self, passphrase: &Passphrase) -> Result<(), StoreError> {
        let unlocked =
            Store::unlock_with_floor(&self.inner.path, passphrase, self.inner.floor.clone())?;
        let mut slot = self
            .inner
            .unlocked
            .write()
            .map_err(|_| StoreError::Poisoned)?;
        *slot = Some(unlocked);
        Ok(())
    }

    /// Resolves one entry; [`StoreError::Locked`] while no key is held.
    pub fn get(&self, profile_id: &str, name: &str) -> Result<SecretString, StoreError> {
        if let Some(staged) = self.staged().get(profile_id) {
            return staged
                .entries
                .get(name)
                .cloned()
                .ok_or_else(|| StoreError::NotFound {
                    name: name.to_string(),
                    profile_id: profile_id.to_string(),
                });
        }
        let slot = self
            .inner
            .unlocked
            .read()
            .map_err(|_| StoreError::Poisoned)?;
        let Some(unlocked) = slot.as_ref() else {
            return Err(self.locked_or_missing());
        };
        unlocked.get(profile_id, name)
    }

    /// Adds or replaces one entry; the daemon serializes writers with the
    /// handle's lock.
    pub fn set(
        &self,
        profile_id: &str,
        name: &str,
        secret: &SecretString,
    ) -> Result<(), StoreError> {
        let slot = self
            .inner
            .unlocked
            .write()
            .map_err(|_| StoreError::Poisoned)?;
        let Some(unlocked) = slot.as_ref() else {
            return Err(self.locked_or_missing());
        };
        unlocked.set(profile_id, name, secret)
    }

    /// Adds or replaces every entry of one batch in one publication: a batch
    /// that fails partway writes nothing.
    pub fn set_batch(
        &self,
        profile_id: &str,
        batch: &[(&str, &SecretString)],
    ) -> Result<(), StoreError> {
        let slot = self
            .inner
            .unlocked
            .write()
            .map_err(|_| StoreError::Poisoned)?;
        let Some(unlocked) = slot.as_ref() else {
            return Err(self.locked_or_missing());
        };
        unlocked.set_batch(profile_id, batch)
    }

    /// Removes every entry bound to `profile_id`, the rollback of a batch
    /// whose profile save failed after the batch was published.
    pub fn remove_profile(&self, profile_id: &str) -> Result<(), StoreError> {
        let slot = self
            .inner
            .unlocked
            .write()
            .map_err(|_| StoreError::Poisoned)?;
        let Some(unlocked) = slot.as_ref() else {
            return Err(self.locked_or_missing());
        };
        unlocked.remove_profile(profile_id)
    }

    /// [`UnlockedStore::set_batch_removing`] through the handle.
    pub fn set_batch_removing(
        &self,
        profile_id: &str,
        batch: &[(&str, &SecretString)],
        removals: &[&str],
    ) -> Result<(), StoreError> {
        let slot = self
            .inner
            .unlocked
            .write()
            .map_err(|_| StoreError::Poisoned)?;
        let Some(unlocked) = slot.as_ref() else {
            return Err(self.locked_or_missing());
        };
        unlocked.set_batch_removing(profile_id, batch, removals)
    }

    /// Whether one entry is stored for `profile_id`, without reading its
    /// value out of the handle.
    pub fn has_entry(&self, profile_id: &str, name: &str) -> Result<bool, StoreError> {
        match self.get(profile_id, name) {
            Ok(_) => Ok(true),
            Err(StoreError::NotFound { .. }) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn locked_or_missing(&self) -> StoreError {
        match file::path_exists(&self.inner.path) {
            Ok(true) => StoreError::Locked,
            Ok(false) => StoreError::LockedStoreMissing {
                path: self.inner.path.clone(),
            },
            Err(error) => error,
        }
    }
}

/// The `secrets_locked:` refusal for an error that means the store cannot
/// resolve right now: the lock itself, a store that is gone, and a store that
/// was replaced under an unlocked handle — all of which the operator resolves
/// the same way. `None` for every other error, which stays distinct.
pub(crate) fn secrets_locked_message(error: &StoreError) -> Option<String> {
    match error {
        StoreError::Locked
        | StoreError::LockedStoreMissing { .. }
        | StoreError::RolledBack { .. } => Some(error.to_string()),
        // A stale slot whose file is gone: the operator's step is the init
        // the missing-file refusal names.
        StoreError::NotInitialized { path } => {
            Some(StoreError::LockedStoreMissing { path: path.clone() }.to_string())
        }
        StoreError::StoreChanged => Some(format!("secrets_locked: {error}")),
        _ => None,
    }
}

/// The passphrase in the unit's credential, without its final line ending, or
/// `None` when the unit provides no such file.
fn read_credential(credential_path: &Path) -> Result<Option<Zeroizing<Vec<u8>>>, StoreError> {
    // Wrapped the moment the read succeeds, so every return clears the same
    // buffer.
    let mut passphrase = Zeroizing::new(match std::fs::read(credential_path) {
        Ok(bytes) => bytes,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(source) => {
            return Err(StoreError::Io {
                path: credential_path.to_path_buf(),
                source,
            });
        }
    });
    strip_one_line_ending(&mut passphrase);
    Ok(Some(passphrase))
}

/// The passphrase of a credential something relies on: a unit that provides
/// none, or an empty one, is refused.
pub(crate) fn required_credential(
    directory: Option<&Path>,
) -> Result<Zeroizing<Vec<u8>>, StoreError> {
    let Some(directory) = directory else {
        return Err(StoreError::NoCredentialsDirectory);
    };
    let path = directory.join(CREDENTIAL_NAME);
    match read_credential(&path)? {
        None => Err(StoreError::MissingCredential { path }),
        Some(passphrase) if passphrase.is_empty() => Err(StoreError::EmptyCredential { path }),
        Some(passphrase) => Ok(passphrase),
    }
}

/// The credential a new store is created from. There is no rotation, so a
/// passphrase nobody could type at a terminal or in the desktop is refused.
pub(crate) fn new_store_credential(
    directory: Option<&Path>,
) -> Result<Zeroizing<Vec<u8>>, StoreError> {
    let passphrase = required_credential(directory)?;
    let typable = passphrase.len() <= format::MAX_SECRET_BYTES
        && std::str::from_utf8(&passphrase).is_ok_and(|text| !text.chars().any(char::is_control));
    match directory {
        Some(directory) if !typable => Err(StoreError::UntypableCredential {
            path: directory.join(CREDENTIAL_NAME),
        }),
        _ => Ok(passphrase),
    }
}

/// Unlocks `store` with the passphrase the unit provided in
/// `$CREDENTIALS_DIRECTORY` (C9').
///
/// A credential that fails to unlock is an error the caller must refuse the
/// startup with; a missing credential is the default state, a locked store.
pub fn unlock_from_credentials_directory(
    store: &SecretStoreHandle,
    directory: Option<&Path>,
) -> Result<CredentialUnlock, StoreError> {
    let Some(directory) = directory else {
        return Ok(CredentialUnlock::NoCredential);
    };
    match read_credential(&directory.join(CREDENTIAL_NAME))? {
        Some(passphrase) => unlock_with_credential(store, &passphrase),
        None => Ok(CredentialUnlock::NoCredential),
    }
}

/// Unlocks `store` with a passphrase read from the unit's credential.
pub(crate) fn unlock_with_credential(
    store: &SecretStoreHandle,
    passphrase: &[u8],
) -> Result<CredentialUnlock, StoreError> {
    // The unlock itself decides what a missing store is: an inaccessible
    // parent directory fails the open with the traversal error it deserves,
    // and only a genuinely absent file is `NothingToUnlock`.
    match store.unlock(&Passphrase::new(passphrase.to_vec())) {
        Ok(()) => Ok(CredentialUnlock::Unlocked),
        Err(StoreError::NotInitialized { .. }) => Ok(CredentialUnlock::NothingToUnlock),
        Err(source) => Err(source),
    }
}

/// Removes one trailing newline, and one carriage return before it: the line
/// ending a credential file carries, not part of the passphrase. A standalone
/// carriage return is the passphrase's own byte.
fn strip_one_line_ending(bytes: &mut Zeroizing<Vec<u8>>) {
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
        if bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
}

/// Every way the store refuses, typed so a test can name it and an operator can
/// read it.
#[derive(Debug)]
#[non_exhaustive]
pub enum StoreError {
    /// No store file exists at the path.
    NotInitialized { path: PathBuf },
    /// `store init` found a file already there, which it must not reset.
    AlreadyInitialized { path: PathBuf },
    /// A command needs to read a passphrase from a terminal and stdin is not
    /// one.
    NotATerminal,
    /// `store init` was given an empty passphrase.
    EmptyPassphrase,
    /// `store init` was given two different passphrases.
    PassphraseMismatch,
    /// The credential was asked for outside a unit that has any.
    NoCredentialsDirectory,
    /// The unit's credentials directory holds no store passphrase.
    MissingCredential { path: PathBuf },
    /// The store credential holds no passphrase.
    EmptyCredential { path: PathBuf },
    /// The store credential holds a passphrase nobody could type later.
    UntypableCredential { path: PathBuf },
    /// The sealed header did not open: the passphrase is wrong, or the header's
    /// key-derivation fields were modified, which is indistinguishable from
    /// one. The store stays locked.
    WrongPassphrase,
    /// The file is structurally invalid or an entry failed its AEAD binding.
    Corrupted { reason: String },
    /// The file was written by a future format version.
    UnsupportedVersion { version: u16 },
    /// The file names a suite this build does not know.
    UnsupportedSuite { suite: u16 },
    /// The file's Argon2id parameters are outside what this format accepts.
    UnsupportedParameters { reason: String },
    /// The file changed identity (was reinitialized) after it was unlocked.
    StoreChanged,
    /// The process already tracks as many distinct store identities as it
    /// will; a further one is refused instead of evicting a floor.
    StoreIdentityLimit { limit: usize },
    /// The file carries an older generation than this process already read
    /// from the same store, or a different content at the same generation: an
    /// older copy was put back, or the file forked.
    RolledBack { seen: u64, found: u64 },
    /// The store is locked; the operator must unlock it.
    Locked,
    /// The store is locked and no file exists to unlock yet: resolutions
    /// answer with the `secrets_locked` marker and the init step, while the
    /// operator path keeps [`StoreError::NotInitialized`].
    LockedStoreMissing { path: PathBuf },
    /// No entry with that name is bound to that profile.
    NotFound { name: String, profile_id: String },
    /// A name or profile id cannot be stored.
    InvalidEntry { reason: String },
    /// A secret exceeds the size the store accepts.
    SecretTooLarge { limit: usize },
    /// The entries region an update would publish is larger than this format
    /// reads back, so the update is refused instead of writing a store no
    /// reader can open.
    EntriesTooLarge { limit: u64 },
    /// The KDF refused to run.
    Kdf { reason: String },
    /// The operating system refused to provide randomness.
    Entropy { reason: String },
    /// The process could not be marked non-dumpable, so key material would be
    /// readable from a core dump (C11).
    Hardening { source: std::io::Error },
    /// The lock protecting the unlock state was poisoned.
    Poisoned,
    /// The store file was replaced or created, but syncing its directory
    /// failed, so the new content is visible while its survival of a crash is
    /// unconfirmed.
    NotDurable {
        path: PathBuf,
        source: std::io::Error,
    },
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
}

impl fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_access(formatter)
            .or_else(|| self.fmt_credential(formatter))
            .or_else(|| self.fmt_format(formatter))
            .or_else(|| self.fmt_runtime(formatter))
            .unwrap_or(Err(fmt::Error))
    }
}

impl StoreError {
    /// The refusals about whether and how the store can be reached or unlocked.
    fn fmt_access(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
        Some(match self {
            Self::NotInitialized { path } => write!(
                formatter,
                "no secret store at {}; run dbflux-server store init first",
                path.display()
            ),
            Self::AlreadyInitialized { path } => write!(
                formatter,
                "a secret store already exists at {}; dbflux-server store init refuses to \
                 reset it",
                path.display()
            ),
            Self::NotATerminal => write!(
                formatter,
                "stdin is not a terminal: the passphrase must be typed, never piped or passed \
                 as an argument"
            ),
            Self::EmptyPassphrase => {
                write!(formatter, "the store passphrase must not be empty")
            }
            Self::PassphraseMismatch => {
                write!(formatter, "the two passphrases do not match")
            }
            Self::WrongPassphrase => write!(
                formatter,
                "the passphrase is wrong (or the store's key-derivation fields were modified); \
                 the store stays locked"
            ),
            Self::Locked => write!(
                formatter,
                "secrets_locked: the encrypted secret store is locked; the operator must \
                 unlock it before any secret can resolve"
            ),
            Self::LockedStoreMissing { path } => write!(
                formatter,
                "secrets_locked: no secret store exists at {}; the operator must run \
                 dbflux-server store init, then unlock it",
                path.display()
            ),
            Self::NotFound { name, profile_id } => write!(
                formatter,
                "no secret named '{name}' is bound to profile {profile_id}"
            ),
            _ => return None,
        })
    }

    /// The refusals about the unit's credential.
    fn fmt_credential(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
        Some(match self {
            Self::NoCredentialsDirectory => write!(
                formatter,
                "$CREDENTIALS_DIRECTORY is not set, so there is no {CREDENTIAL_NAME} \
                 credential; load it from a unit with LoadCredential={CREDENTIAL_NAME}:<file>"
            ),
            Self::MissingCredential { path } => write!(
                formatter,
                "the store credential {} does not exist; add \
                 LoadCredential={CREDENTIAL_NAME}:<file> to the unit",
                path.display()
            ),
            Self::EmptyCredential { path } => write!(
                formatter,
                "the store credential {} is empty; write the passphrase to the file it is \
                 loaded from",
                path.display()
            ),
            Self::UntypableCredential { path } => write!(
                formatter,
                "the store credential {} holds a passphrase nobody could type: it must be one \
                 line of UTF-8 text without control characters, of at most {} bytes",
                path.display(),
                format::MAX_SECRET_BYTES
            ),
            _ => return None,
        })
    }

    /// The refusals about the file's contents.
    fn fmt_format(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
        Some(match self {
            Self::Corrupted { reason } => {
                write!(formatter, "the secret store is corrupted: {reason}")
            }
            Self::UnsupportedVersion { version } => write!(
                formatter,
                "the secret store's format version {version} is not one this build understands \
                 (this build reads only version {}; versions 1 and 2 were never released, so \
                 a store in one of them is recreated with dbflux-server store init)",
                format::FORMAT_VERSION
            ),
            Self::StoreIdentityLimit { limit } => write!(
                formatter,
                "this process has already read {limit} different secret stores and tracks no \
                 more, so that nothing it tracks is forgotten; restart the daemon to use \
                 another store"
            ),
            Self::RolledBack { seen, found } => write!(
                formatter,
                "secrets_locked: the secret store is an older copy (generation {found}) than \
                 this process already read (generation {seen}), or a different file at the same \
                 generation; restart the daemon only if the older file is the one you meant to \
                 restore"
            ),
            Self::UnsupportedSuite { suite } => write!(
                formatter,
                "the secret store's suite {suite} is not one this build understands"
            ),
            Self::UnsupportedParameters { reason } => write!(
                formatter,
                "the secret store's Argon2id parameters are refused: {reason}"
            ),
            Self::StoreChanged => write!(
                formatter,
                "the secret store was replaced or reinitialized after it was unlocked; unlock \
                 it again"
            ),
            _ => return None,
        })
    }

    /// The refusals about an entry, the KDF, the system and the file system.
    fn fmt_runtime(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
        Some(match self {
            Self::InvalidEntry { reason } => {
                write!(formatter, "the secret entry is refused: {reason}")
            }
            Self::SecretTooLarge { limit } => write!(
                formatter,
                "the secret is larger than the {limit} bytes the store accepts"
            ),
            Self::EntriesTooLarge { limit } => write!(
                formatter,
                "the updated entries region is larger than the {limit} bytes this format \
                 reads; the store is unchanged"
            ),
            Self::Kdf { reason } => {
                write!(formatter, "the key derivation failed: {reason}")
            }
            Self::Entropy { reason } => write!(
                formatter,
                "the operating system refused randomness for the store: {reason}"
            ),
            Self::Hardening { source } => write!(
                formatter,
                "cannot mark the process non-dumpable, so its memory could be read from a \
                 core dump: {source}"
            ),
            Self::Poisoned => write!(
                formatter,
                "the secret store's lock was poisoned by a panicked writer"
            ),
            Self::NotDurable { path, source } => write!(
                formatter,
                "the secret store at {} was updated and the new content is in place, but \
                 syncing its directory failed, so it may not survive a crash: {source}",
                path.display()
            ),
            Self::Io { path, source } => {
                write!(
                    formatter,
                    "the secret store at {} failed: {source}",
                    path.display()
                )
            }
            _ => return None,
        })
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io { source, .. }
            | Self::NotDurable { source, .. }
            | Self::Hardening { source } => Some(source),
            _ => None,
        }
    }
}
