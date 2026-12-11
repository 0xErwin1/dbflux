//! The daemon's encrypted secret store (S4, C5, C9', C11).
//!
//! A KeePass-like file holds named secret entries, each bound to the profile id
//! it belongs to. The operator's passphrase never unlocks anything on its own:
//! Argon2id turns it into two subkeys, one that seals the header (and proves the
//! passphrase) and one that seals every entry, so a store file is
//! confidential and tamper-evident per entry. An entry moved to another name or
//! another profile fails its AEAD binding and refuses to open.
//!
//! # Format
//!
//! The 114-byte header records the format version, the suite (Argon2id +
//! ChaCha20-Poly1305 is suite 1), the Argon2id parameters, the KDF salt, the
//! verifier's nonce, its sealed copy of the header parameters, its tag, and the
//! byte length of the entries region — so a
//! future suite change is possible without ambiguity. The verifier is the
//! header's own parameters sealed under the passphrase-derived verifier key:
//! opening it proves the passphrase, and comparing it against the cleartext
//! header detects a modified header. Tampering with the KDF salt or parameters
//! changes the derived key, which is cryptographically indistinguishable from a
//! wrong passphrase; both are refused, and the store stays locked.
//!
//! The entries region is a sequence of records
//! (`name_len | profile_len | ct_len | name | profile_id | nonce | ciphertext`),
//! each sealed with the entry key and bound, through the AEAD's associated
//! data, to the magic, version, suite, KDF salt, its name and its profile id.
//!
//! # Unlock (C9')
//!
//! The daemon opens the store at startup. When systemd passed the unit's
//! credentials directory, the passphrase is read from
//! `$CREDENTIALS_DIRECTORY/dbflux-store.passphrase` and the store is unlocked
//! with it — that is the path a physical-TPM unit provides, and a credential
//! that does not unlock refuses the whole startup. Without a credential the
//! store starts locked and every resolution answers `secrets_locked`, which the
//! MCP layer surfaces; the operator unlocks it later over the operator channel
//! (T6) by calling [`SecretStoreHandle::unlock`], the in-process seam. Nothing
//! falls back to environment variables, dotenv files or arbitrary files: daemon
//! mode refuses those sources, next to the store resolution
//! ([`enforce_daemon_value_sources`], C5).
//!
//! # Memory (C11)
//!
//! The passphrase, the derived keys and decrypted entries live in `Zeroizing`
//! buffers or `secrecy::SecretString`, cleared on drop, and no plaintext secret
//! is ever written to disk or a log. The process marks itself non-dumpable
//! ([`crate::hardening`]) before any key material is held.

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

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use secrecy::SecretString;
use zeroize::Zeroizing;

/// Where the store lives when neither the configuration nor the CLI names it.
pub const DEFAULT_STORE_PATH: &str = "/var/lib/dbflux/store.db";

/// The name of the credential the unit provides the passphrase through
/// (`LoadCredential=dbflux-store.passphrase:...`).
pub const CREDENTIAL_NAME: &str = "dbflux-store.passphrase";

/// An operator passphrase, held zeroized.
#[derive(Clone)]
pub struct Passphrase(Zeroizing<Vec<u8>>);

// The drop that clears the bytes is the inner `Zeroizing`'s; the marker says
// so through the type.
impl zeroize::ZeroizeOnDrop for Passphrase {}

impl Passphrase {
    pub fn new(bytes: Vec<u8>) -> Self {
        Self(Zeroizing::new(bytes))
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
    /// The parameters `store init` uses: 64 MiB, 3 passes, 1 lane, above the
    /// OWASP minimum for server-side passphrase storage. They travel in the
    /// file header, so a store written with them opens with them.
    ///
    /// [`Argon2Params::new`] and [`Argon2Params::validate`] are the store-level
    /// API for other costs, with the bounds below. The `--kdf-*` flags that
    /// expose them on `store init` are a follow-up wired after the daemon
    /// argument changes land; until then `store init` always writes these
    /// defaults.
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
    /// The most passes a file may carry.
    pub const MAX_TIME_COST: u32 = 16;
    /// The most lanes a file may carry.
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
}

impl SecretStoreHandle {
    /// Opens the handle; the file is only read when the store is used.
    pub fn open(path: impl Into<PathBuf>) -> Self {
        Self {
            inner: Arc::new(HandleInner {
                path: path.into(),
                unlocked: RwLock::new(None),
            }),
        }
    }

    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    /// Whether the store can resolve right now. The keys are only an unlocked
    /// store while the file still carries the header they unlocked, so a
    /// re-created store is reported as locked, not as resolvable with stale
    /// keys.
    pub fn status(&self) -> StoreStatus {
        if !self.inner.path.exists() {
            return StoreStatus::MissingFile;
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
        let unlocked = Store::unlock(&self.inner.path, passphrase)?;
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

    fn locked_or_missing(&self) -> StoreError {
        if self.inner.path.exists() {
            StoreError::Locked
        } else {
            StoreError::LockedStoreMissing {
                path: self.inner.path.clone(),
            }
        }
    }
}

/// The `secrets_locked:` refusal for an error that means the store cannot
/// resolve right now: the lock itself, a store that is gone, and a store that
/// was replaced under an unlocked handle — all of which the operator resolves
/// the same way. `None` for every other error, which stays distinct.
pub(crate) fn secrets_locked_message(error: &StoreError) -> Option<String> {
    match error {
        StoreError::Locked | StoreError::LockedStoreMissing { .. } => Some(error.to_string()),
        // A stale slot whose file is gone: the operator's step is the init
        // the missing-file refusal names.
        StoreError::NotInitialized { path } => {
            Some(StoreError::LockedStoreMissing { path: path.clone() }.to_string())
        }
        StoreError::StoreChanged => Some(format!("secrets_locked: {error}")),
        _ => None,
    }
}

/// Unlocks `store` with the passphrase the unit provided in
/// `$CREDENTIALS_DIRECTORY` (C9'): the path a physical-TPM unit takes.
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
    let credential_path = directory.join(CREDENTIAL_NAME);
    // Wrapped the moment the read succeeds, so every return below clears the
    // same buffer the unlock path clears.
    let mut passphrase = Zeroizing::new(match std::fs::read(&credential_path) {
        Ok(bytes) => bytes,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Ok(CredentialUnlock::NoCredential);
        }
        Err(source) => {
            return Err(StoreError::Io {
                path: credential_path,
                source,
            });
        }
    });

    strip_one_line_ending(&mut passphrase);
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
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
}

impl fmt::Display for StoreError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_access(formatter)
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

    /// The refusals about the file's contents.
    fn fmt_format(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
        Some(match self {
            Self::Corrupted { reason } => {
                write!(formatter, "the secret store is corrupted: {reason}")
            }
            Self::UnsupportedVersion { version } => write!(
                formatter,
                "the secret store's format version {version} is not one this build understands"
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
            Self::Io { source, .. } | Self::Hardening { source } => Some(source),
            _ => None,
        }
    }
}
