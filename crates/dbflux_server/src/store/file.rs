//! The store's file operations: create, unlock, resolve and add entries.

use std::collections::HashMap;
use std::io::Write;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use secrecy::{ExposeSecret, SecretString};

use super::crypto;
use super::format::{
    self, HEADER_LEN, Header, MAX_ENTRIES_BYTES, MAX_NAME_BYTES, MAX_SECRET_BYTES, RawEntry,
    TAG_LEN,
};
use super::{Argon2Params, Passphrase, StoreError};

/// The file-level operations: one call, one process. The daemon's shared state
/// lives in [`super::SecretStoreHandle`].
pub struct Store;

impl Store {
    /// Creates an empty store at `path`, refusing a file that is already there:
    /// a second init must never silently reset a store an operator depends on.
    pub fn init(
        path: &Path,
        passphrase: &Passphrase,
        params: &Argon2Params,
    ) -> Result<(), StoreError> {
        // The lock serializes this init with any concurrent writer (a `store
        // set` the operator left running), so the existence check and the
        // publication below see the same world.
        let _lock = lock_store(path)?;
        // An earlier init may have created directories and failed before
        // syncing their entries; their existence now proves nothing, so the
        // whole chain is synced on every init.
        sync_ancestor_chain(parent_of(path))?;
        if path_exists(path)? {
            return Err(StoreError::AlreadyInitialized {
                path: path.to_path_buf(),
            });
        }

        let mut header = Header::new(*params)?;
        let keys = crypto::derive_keys(passphrase, &header.kdf_salt, params)?;
        seal_header(&keys, &mut header)?;

        // Published through a link, which never replaces: a file that appeared
        // between the check and the publication is the other writer's store,
        // not this init's.
        write_file_new(path, &header.to_bytes())
    }

    /// Syncs the directories that name an existing store, for a caller that
    /// relies on it: the init that published it may have failed at that step.
    pub(super) fn sync_existing(path: &Path) -> Result<(), StoreError> {
        sync_ancestor_chain(parent_of(path))?;
        sync_published_entry(path)
    }

    /// Verifies `passphrase` against the file at `path` and returns the handle
    /// that resolves and adds entries with the derived keys.
    ///
    /// A wrong passphrase, a tampered file and a truncated file are each
    /// refused; nothing is cached on failure, so the store stays locked. A
    /// final-component symlink in `path` is resolved once here, so the handle
    /// reads, locks and publishes through the file the link names instead of
    /// replacing the link itself.
    pub fn unlock(path: &Path, passphrase: &Passphrase) -> Result<UnlockedStore, StoreError> {
        Self::unlock_with_floor(path, passphrase, GenerationFloor::default())
    }

    /// [`Store::unlock`] against a generation floor that outlives the handle:
    /// the daemon's handle passes the same floor to every unlock, so locking
    /// and unlocking again never lowers what the process has already read.
    pub(super) fn unlock_with_floor(
        path: &Path,
        passphrase: &Passphrase,
        floor: GenerationFloor,
    ) -> Result<UnlockedStore, StoreError> {
        let bytes = read_file(path)?;

        let header = Header::parse(&bytes)?;
        let keys = crypto::derive_keys(passphrase, &header.kdf_salt, &header.params)?;

        let sealed_plaintext = crypto::open(
            &keys.verifier_key,
            &header.verifier_nonce,
            &header.verifier_aad(),
            &header.verifier_sealed,
            &header.verifier_tag,
        )
        .map_err(|_| StoreError::WrongPassphrase)?;

        if sealed_plaintext.as_slice() != header.sealed_plaintext() {
            return Err(header_modified());
        }

        // The unlock walks the records, so a structurally corrupt region is
        // refused here instead of on the first resolution.
        verified_entries(&bytes, &header, &floor)?;

        Ok(UnlockedStore {
            path: resolve_final_component(path),
            keys,
            identity: HeaderIdentity::of(&header),
            floor,
        })
    }
}

/// The most distinct store identities one process tracks a floor for. A daemon
/// serves one store; the room is for a re-initialization or two during its
/// life. At the bound a further identity is refused
/// ([`StoreError::StoreIdentityLimit`]) rather than evicting one, because
/// forgetting an identity's floor is exactly what would let that store be
/// rolled back.
pub(super) const MAX_TRACKED_STORE_IDENTITIES: usize = 16;

/// What a process has read of each store it has seen: the highest generation,
/// and the entries digest read at it, keyed by the KDF salt that identifies
/// the store.
///
/// The file alone cannot prove it is the newest one: an older, internally
/// consistent copy verifies like the current one. What the daemon can do is
/// remember, in memory, the newest it has read of every store identity and
/// refuse anything older (or a different file at the same generation) for as
/// long as the process lives, including after another store sat at the path in
/// between. A rollback between two daemon starts is out of scope; see the
/// module's threat model.
#[derive(Clone, Default)]
pub(super) struct GenerationFloor {
    seen: Arc<Mutex<HashMap<[u8; format::SALT_LEN], SeenGeneration>>>,
}

#[derive(Clone, Copy)]
struct SeenGeneration {
    generation: u64,
    entries_digest: [u8; format::DIGEST_LEN],
}

impl GenerationFloor {
    /// Records `header` as read, or refuses it when the process has already
    /// read a newer generation of the same store identity. An identity this
    /// process has not seen starts its own floor, up to
    /// [`MAX_TRACKED_STORE_IDENTITIES`].
    fn observe(&self, header: &Header) -> Result<(), StoreError> {
        let mut seen = self.seen.lock().map_err(|_| StoreError::Poisoned)?;
        match seen.get(&header.kdf_salt) {
            Some(previous) => {
                let older = header.generation < previous.generation;
                let forked = header.generation == previous.generation
                    && header.entries_digest != previous.entries_digest;
                if older || forked {
                    return Err(StoreError::RolledBack {
                        seen: previous.generation,
                        found: header.generation,
                    });
                }
            }
            None if seen.len() >= MAX_TRACKED_STORE_IDENTITIES => {
                return Err(StoreError::StoreIdentityLimit {
                    limit: MAX_TRACKED_STORE_IDENTITIES,
                });
            }
            None => {}
        }
        seen.insert(
            header.kdf_salt,
            SeenGeneration {
                generation: header.generation,
                entries_digest: header.entries_digest,
            },
        );
        Ok(())
    }
}

/// The checks every read of the entries region goes through, at unlock and at
/// every reload: the length the sealed header declares, the digest it pins,
/// the structure of the records, and the generation floor. A record spliced in
/// from an older file changes the digest and is refused here.
fn verified_entries(
    bytes: &[u8],
    header: &Header,
    floor: &GenerationFloor,
) -> Result<Vec<RawEntry>, StoreError> {
    let entries_end = HEADER_LEN + usize::try_from(header.entries_len).unwrap_or(usize::MAX);
    let actual_len = bytes.len();
    if actual_len != entries_end {
        return Err(StoreError::Corrupted {
            reason: if actual_len < entries_end {
                format!(
                    "the file ends at {actual_len} bytes, {entries_len} short of the \
                     entries region it declares",
                    entries_len = entries_end - actual_len
                )
            } else {
                format!(
                    "the file carries {} bytes past the entries region it declares",
                    actual_len - entries_end
                )
            },
        });
    }

    let region = bytes
        .get(HEADER_LEN..entries_end)
        .ok_or_else(|| StoreError::Corrupted {
            reason: "the file is shorter than the entries region it declares".to_string(),
        })?;
    if format::digest_region(region) != header.entries_digest {
        return Err(StoreError::Corrupted {
            reason: "the entries region does not match the digest the sealed header pins; a \
                     record was replaced, added or removed outside the store"
                .to_string(),
        });
    }

    let entries = format::parse_entries(region)?;
    floor.observe(header)?;
    Ok(entries)
}

fn header_modified() -> StoreError {
    StoreError::Corrupted {
        reason: "the header fields do not match their sealed copy; the file was modified"
            .to_string(),
    }
}

/// Seals the header's current fields under a fresh verifier nonce: the sealed
/// plaintext changes with every publication, and ChaCha20-Poly1305 requires
/// nonce uniqueness under a key. An entropy failure refuses the update before
/// anything is published.
fn seal_header(keys: &crypto::DerivedKeys, header: &mut Header) -> Result<(), StoreError> {
    header.verifier_nonce = crypto::random_bytes()?;
    let (verifier_ciphertext, verifier_tag) = crypto::seal(
        &keys.verifier_key,
        &header.verifier_nonce,
        &header.verifier_aad(),
        &header.sealed_plaintext(),
    )?;
    header.verifier_sealed.copy_from_slice(&verifier_ciphertext);
    header.verifier_tag = verifier_tag;
    Ok(())
}

/// The path a store write goes through: `path` with any final-component
/// symlinks followed, so a daemon configured with either the link or its
/// target locks, reads and publishes the same file. The chain is bounded; a
/// path that is still a link after it is left alone, for the reader to
/// refuse as a non-regular file.
fn resolve_final_component(path: &Path) -> PathBuf {
    let mut resolved = path.to_path_buf();
    for _ in 0..8 {
        let Ok(link) = std::fs::read_link(&resolved) else {
            break;
        };
        resolved = if link.is_absolute() {
            link
        } else {
            resolved
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_default()
                .join(link)
        };
    }
    resolved
}

/// What an unlocked store pins about the file it unlocked: every entry's
/// associated data is bound to this, so a replaced file is caught before any
/// entry is asked to open under stale keys.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HeaderIdentity {
    version: u16,
    suite: u16,
    params: Argon2Params,
    kdf_salt: [u8; format::SALT_LEN],
}

impl HeaderIdentity {
    fn of(header: &Header) -> Self {
        Self {
            version: header.version,
            suite: header.suite,
            params: header.params,
            kdf_salt: header.kdf_salt,
        }
    }
}

/// A store unlocked with one passphrase: the derived keys plus the file they
/// belong to. Re-reads the file on every use, so entries the CLI added after
/// the unlock resolve without restarting anything.
pub struct UnlockedStore {
    path: std::path::PathBuf,
    keys: crypto::DerivedKeys,
    identity: HeaderIdentity,
    floor: GenerationFloor,
}

impl std::fmt::Debug for UnlockedStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The keys are secret material; they never appear in a Debug render.
        formatter
            .debug_struct("UnlockedStore")
            .field("path", &self.path)
            .field("keys", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

impl UnlockedStore {
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Whether the kernel keeps both derived keys out of swap (C9').
    pub fn keys_locked(&self) -> bool {
        self.keys.verifier_key.is_locked() && self.keys.entry_key.is_locked()
    }

    /// Whether the file at this store's path is still the store these keys
    /// unlocked: the same header, sealed copy, region digest and structure
    /// `load` demands, at a generation no older than this process has read. A
    /// damaged, spliced or rolled-back file is not a usable store, and must not
    /// be reported as one.
    pub fn still_current(&self) -> bool {
        self.load().is_ok()
    }

    /// Reads and parses the file, refusing one whose identity no longer matches
    /// the header these keys came from, one whose cleartext header no longer
    /// matches the sealed copy the passphrase verified, one whose records are
    /// not the region that header pins, and one older than this process has
    /// already read.
    fn load(&self) -> Result<(Header, Vec<RawEntry>), StoreError> {
        let bytes = read_file(&self.path)?;
        let header = Header::parse(&bytes)?;

        if HeaderIdentity::of(&header) != self.identity {
            return Err(StoreError::StoreChanged);
        }

        // The sealed copy proves the cleartext header is the one the
        // passphrase verified, so a moved entry-region boundary cannot hide
        // records or publish a truncated snapshot.
        if !sealed_header_matches(&self.keys, &header) {
            return Err(header_modified());
        }

        let entries = verified_entries(&bytes, &header, &self.floor)?;
        Ok((header, entries))
    }

    /// Resolves one entry by name and profile binding.
    pub fn get(&self, profile_id: &str, name: &str) -> Result<SecretString, StoreError> {
        let (header, entries) = self.load()?;

        let entry = entries
            .iter()
            .find(|entry| {
                entry.name == name.as_bytes() && entry.profile_id == profile_id.as_bytes()
            })
            .ok_or_else(|| StoreError::NotFound {
                name: name.to_string(),
                profile_id: profile_id.to_string(),
            })?;

        let (ciphertext, tag_bytes) = split_tag(&entry.ciphertext)?;
        let aad = header.entry_aad(&entry.name, &entry.profile_id);
        let plaintext = crypto::open(
            &self.keys.entry_key,
            &entry.nonce,
            &aad,
            ciphertext,
            tag_bytes,
        )?;

        let text = String::from_utf8(plaintext.as_slice().to_vec()).map_err(|_| {
            StoreError::Corrupted {
                reason: "an entry does not hold valid UTF-8".to_string(),
            }
        })?;
        Ok(SecretString::from(text))
    }

    /// Adds or replaces one entry, rewriting the file with every existing
    /// record untouched and only the new entry sealed.
    pub fn set(
        &self,
        profile_id: &str,
        name: &str,
        secret: &SecretString,
    ) -> Result<(), StoreError> {
        self.set_batch(profile_id, &[(name, secret)])
    }

    /// Adds or replaces every entry of one batch in a single lock, reload and
    /// publication: a batch that fails partway publishes nothing, so a caller
    /// never receives an id whose secrets are half-written.
    pub fn set_batch(
        &self,
        profile_id: &str,
        batch: &[(&str, &SecretString)],
    ) -> Result<(), StoreError> {
        validate_batch(profile_id, batch)?;
        if batch.is_empty() {
            return Ok(());
        }

        // The lock spans the read that observes the current entries and the
        // publication of the next file, so two writers — the daemon and a
        // `store set` the operator left running — cannot lose an update.
        let _lock = lock_store(&self.path)?;
        let (header, mut entries) = self.load()?;

        for (name, secret) in batch {
            let sealed = self.seal_entry(&header, profile_id, name, secret)?;
            entries.retain(|entry| {
                !(entry.name == sealed.name && entry.profile_id == sealed.profile_id)
            });
            entries.push(sealed);
        }
        self.publish(header, entries)
    }

    /// Removes every entry bound to `profile_id` — the rollback of a batch
    /// whose profile save failed after the batch was published. A profile copy
    /// always writes under a fresh id, so the entries it added are the only
    /// ones the id carries.
    pub fn remove_profile(&self, profile_id: &str) -> Result<(), StoreError> {
        let _lock = lock_store(&self.path)?;
        let (header, mut entries) = self.load()?;
        let before = entries.len();
        entries.retain(|entry| entry.profile_id != profile_id.as_bytes());
        if entries.len() == before {
            return Ok(());
        }
        self.publish(header, entries)
    }

    /// Replaces the entries of `batch` and removes the entries named in
    /// `removals`, in one publication: an operator who replaces a key with one
    /// that has no passphrase must not leave the old passphrase behind, and
    /// must not be left with the key replaced and the passphrase not. A name
    /// in `removals` that is not stored is not an error.
    pub fn set_batch_removing(
        &self,
        profile_id: &str,
        batch: &[(&str, &SecretString)],
        removals: &[&str],
    ) -> Result<(), StoreError> {
        validate_batch(profile_id, batch)?;
        if batch.is_empty() && removals.is_empty() {
            return Ok(());
        }

        let _lock = lock_store(&self.path)?;
        let (header, mut entries) = self.load()?;
        entries.retain(|entry| {
            !(entry.profile_id == profile_id.as_bytes()
                && removals.iter().any(|name| entry.name == name.as_bytes()))
        });
        for (name, secret) in batch {
            let sealed = self.seal_entry(&header, profile_id, name, secret)?;
            entries.retain(|entry| {
                !(entry.name == sealed.name && entry.profile_id == sealed.profile_id)
            });
            entries.push(sealed);
        }
        self.publish(header, entries)
    }

    /// Removes one entry bound to `profile_id`; [`StoreError::NotFound`] when
    /// it is not stored.
    pub fn remove_entry(&self, profile_id: &str, name: &str) -> Result<(), StoreError> {
        let _lock = lock_store(&self.path)?;
        let (header, mut entries) = self.load()?;
        let before = entries.len();
        entries.retain(|entry| {
            !(entry.profile_id == profile_id.as_bytes() && entry.name == name.as_bytes())
        });
        if entries.len() == before {
            return Err(StoreError::NotFound {
                name: name.to_string(),
                profile_id: profile_id.to_string(),
            });
        }
        self.publish(header, entries)
    }

    /// The `(profile id, name)` of every entry, never a value.
    pub fn entry_names(&self) -> Result<Vec<(String, String)>, StoreError> {
        let (_header, entries) = self.load()?;
        Ok(entries
            .iter()
            .map(|entry| {
                (
                    String::from_utf8_lossy(&entry.profile_id).into_owned(),
                    String::from_utf8_lossy(&entry.name).into_owned(),
                )
            })
            .collect())
    }

    /// Publishes `entries` after `mutate` changed the records without sealing
    /// them again, the way a holder of the file (not of the keys) could not:
    /// it lets a test reach the AEAD bindings underneath the region digest.
    #[cfg(test)]
    pub(super) fn rewrite_records(
        &self,
        mutate: impl FnOnce(&mut Vec<RawEntry>),
    ) -> Result<(), StoreError> {
        let _lock = lock_store(&self.path)?;
        let (header, mut entries) = self.load()?;
        mutate(&mut entries);
        self.publish(header, entries)
    }

    /// Seals one secret as a record bound to its name, profile and this file.
    fn seal_entry(
        &self,
        header: &Header,
        profile_id: &str,
        name: &str,
        secret: &SecretString,
    ) -> Result<RawEntry, StoreError> {
        let nonce = crypto::random_bytes()?;
        let aad = header.entry_aad(name.as_bytes(), profile_id.as_bytes());
        let (ciphertext, tag) = crypto::seal(
            &self.keys.entry_key,
            &nonce,
            &aad,
            secret.expose_secret().as_bytes(),
        )?;
        let mut sealed = ciphertext.to_vec();
        sealed.extend_from_slice(&tag);
        Ok(RawEntry {
            name: name.as_bytes().to_vec(),
            profile_id: profile_id.as_bytes().to_vec(),
            nonce,
            ciphertext: sealed,
        })
    }

    /// Writes `entries` as the next generation of the file `header` was read
    /// from: the region length, digest and generation move together under one
    /// fresh seal, so the sealed header always pins exactly the records
    /// written after it.
    fn publish(&self, mut header: Header, mut entries: Vec<RawEntry>) -> Result<(), StoreError> {
        // Deterministic order, so the same set of entries always writes the
        // same file.
        entries.sort_by(|left, right| {
            (&left.profile_id, &left.name).cmp(&(&right.profile_id, &right.name))
        });

        let mut region = Vec::new();
        for entry in &entries {
            region.extend_from_slice(&entry.to_bytes()?);
        }
        let entries_len = region.len() as u64;
        if entries_len > MAX_ENTRIES_BYTES {
            // Writing a region this format cannot read back would lock every
            // reader out of the store; refuse and leave it as it is.
            return Err(StoreError::EntriesTooLarge {
                limit: MAX_ENTRIES_BYTES,
            });
        }

        header.entries_len = entries_len;
        header.entries_digest = format::digest_region(&region);
        header.generation =
            header
                .generation
                .checked_add(1)
                .ok_or_else(|| StoreError::Corrupted {
                    reason: "the publication generation overflowed".to_string(),
                })?;
        seal_header(&self.keys, &mut header)?;

        let mut file = Vec::with_capacity(HEADER_LEN + region.len());
        file.extend_from_slice(&header.to_bytes());
        file.extend_from_slice(&region);
        let replaced = write_file(&self.path, &file)?;
        // What this process just wrote is the newest it knows of, so an older
        // or forked file is refused from the very next read. The floor rises
        // as soon as the file is replaced, before the durability result is
        // reported: a failed directory sync leaves the new generation visible.
        self.floor.observe(&header)?;
        replaced.durability
    }
}

/// Refuses a batch the store cannot hold before anything is read or written.
fn validate_batch(profile_id: &str, batch: &[(&str, &SecretString)]) -> Result<(), StoreError> {
    validate_binding(profile_id, "profile id")?;
    // A locator is `<profile-id>/<entry-name>`, so a profile id carrying a
    // slash could never be addressed again once written.
    if profile_id.contains('/') {
        return Err(StoreError::InvalidEntry {
            reason: "the profile id must not contain '/': a store locator is \
                     '<profile-id>/<entry-name>'"
                .to_string(),
        });
    }
    for (name, secret) in batch {
        validate_binding(name, "name")?;
        if secret.expose_secret().len() > MAX_SECRET_BYTES {
            return Err(StoreError::SecretTooLarge {
                limit: MAX_SECRET_BYTES,
            });
        }
    }
    Ok(())
}

/// Whether the header's sealed copy still opens and matches the cleartext
/// header it seals.
pub(super) fn sealed_header_matches(keys: &crypto::DerivedKeys, header: &Header) -> bool {
    crypto::open(
        &keys.verifier_key,
        &header.verifier_nonce,
        &header.verifier_aad(),
        &header.verifier_sealed,
        &header.verifier_tag,
    )
    .is_ok_and(|sealed| sealed.as_slice() == header.sealed_plaintext())
}

/// Splits a stored ciphertext into the ciphertext proper and its detached tag.
fn split_tag(ciphertext_and_tag: &[u8]) -> Result<(&[u8], &[u8; TAG_LEN]), StoreError> {
    let ciphertext_len = ciphertext_and_tag
        .len()
        .checked_sub(TAG_LEN)
        .ok_or_else(|| StoreError::Corrupted {
            reason: "a record's ciphertext is shorter than its tag".to_string(),
        })?;
    let ciphertext =
        ciphertext_and_tag
            .get(..ciphertext_len)
            .ok_or_else(|| StoreError::Corrupted {
                reason: "a record's ciphertext is malformed".to_string(),
            })?;
    let tag = ciphertext_and_tag
        .get(ciphertext_len..)
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| StoreError::Corrupted {
            reason: "a record's tag is malformed".to_string(),
        })?;
    Ok((ciphertext, tag))
}

/// Refuses a name or profile id that cannot be stored: empty, too long, or not
/// valid UTF-8 in a way that would make the binding ambiguous.
fn validate_binding(value: &str, what: &str) -> Result<(), StoreError> {
    if value.is_empty() {
        return Err(StoreError::InvalidEntry {
            reason: format!("the {what} must not be empty"),
        });
    }
    if value.len() > MAX_NAME_BYTES {
        return Err(StoreError::InvalidEntry {
            reason: format!(
                "the {what} is {} bytes long, more than {MAX_NAME_BYTES}",
                value.len()
            ),
        });
    }
    Ok(())
}

/// Opens the store file for reading, mapping a missing one to the operator
/// step and refusing a path that is not a regular file: `O_NONBLOCK` so a
/// named pipe opens instead of hanging (it has no effect on a regular file),
/// and the file type is read from the opened handle, not the path.
fn open_store_file(path: &Path) -> Result<std::fs::File, StoreError> {
    use std::os::unix::fs::OpenOptionsExt;

    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .map_err(|source| {
            if source.kind() == std::io::ErrorKind::NotFound {
                StoreError::NotInitialized {
                    path: path.to_path_buf(),
                }
            } else {
                StoreError::Io {
                    path: path.to_path_buf(),
                    source,
                }
            }
        })?;
    let metadata = file.metadata().map_err(|source| StoreError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    if !metadata.is_file() {
        return Err(StoreError::Corrupted {
            reason: "the store path does not hold a regular file".to_string(),
        });
    }
    Ok(file)
}

/// Reads the store file, at most one header and entries region plus one
/// byte, so a path that grew into something larger than this format reads is
/// refused before it is buffered.
fn read_file(path: &Path) -> Result<Vec<u8>, StoreError> {
    use std::io::Read;

    let file = open_store_file(path)?;
    let bound = HEADER_LEN + usize::try_from(MAX_ENTRIES_BYTES).unwrap_or(usize::MAX) + 1;
    let mut bytes = Vec::new();
    file.take(bound as u64)
        .read_to_end(&mut bytes)
        .map_err(|source| StoreError::Io {
            path: path.to_path_buf(),
            source,
        })?;
    if bytes.len() == bound {
        // The extra byte arrived: the file is larger than this format reads.
        return Err(StoreError::Corrupted {
            reason: format!(
                "the store file is larger than the {} bytes this format reads",
                bound - 1
            ),
        });
    }
    Ok(bytes)
}

/// The sibling path the store's cross-process lock lives at.
fn lock_path_of(path: &Path) -> PathBuf {
    let mut lock = std::ffi::OsString::from(path.as_os_str());
    lock.push(".lock");
    PathBuf::from(lock)
}

/// An exclusive lock on the store's sibling lock file. Two writers — the
/// daemon and a `dbflux-server store set` the operator left running — hold it
/// from the read that observes the current entries through the publication of
/// the next file, so they serialize instead of losing an update. `flock`
/// belongs to the open file description, so dropping the guard closes the
/// descriptor and releases the lock.
struct StoreLock {
    _file: std::fs::File,
}

fn lock_store(path: &Path) -> Result<StoreLock, StoreError> {
    use std::os::unix::fs::OpenOptionsExt;

    let lock_path = lock_path_of(path);
    if let Some(parent) = lock_path.parent() {
        create_directories_durably(parent)?;
    }
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        // The lock file's contents are irrelevant; only the descriptor is
        // flocked, so an existing one is opened as it is.
        .truncate(false)
        .mode(0o600)
        .open(&lock_path)
        .map_err(|source| StoreError::Io {
            path: lock_path.clone(),
            source,
        })?;
    let descriptor = file.as_raw_fd();
    loop {
        #[expect(
            unsafe_code,
            reason = "libc FFI: `flock` takes the descriptor this function opened and a lock \
                      mode; `EINTR` is retried, every other failure is returned"
        )]
        let status = unsafe { libc::flock(descriptor, libc::LOCK_EX) };
        if status == 0 {
            return Ok(StoreLock { _file: file });
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(StoreError::Io {
                path: lock_path,
                source: error,
            });
        }
    }
}

/// Writes `bytes` to a randomly named temporary sibling, owner-only from its
/// first byte, and synced. The temporary is created exclusively with mode
/// `0600`, so a file or link planted at the name is refused instead of
/// followed or truncated; the name carries fresh randomness, so a leftover
/// from a crashed writer neither blocks a later write nor contributes to
/// it, and a name this invocation did not create is never removed.
fn write_temporary(path: &Path, bytes: &[u8]) -> Result<PathBuf, StoreError> {
    use std::os::unix::fs::OpenOptionsExt;

    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|source| StoreError::Io {
        path: parent.to_path_buf(),
        source,
    })?;

    // A handful of attempts, not a loop: the randomness makes a collision
    // with a leftover a non-event, and a directory that refuses every fresh
    // name is an error worth reporting rather than retrying forever.
    let mut temporary = None;
    let mut refusal = None;
    for _ in 0..8 {
        let random: [u8; 8] = crypto::random_bytes()?;
        let suffix: String = random.iter().map(|byte| format!("{byte:02x}")).collect();
        let mut name = std::ffi::OsString::from(path.as_os_str());
        name.push(format!(".new.{suffix}"));
        let name = PathBuf::from(name);

        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&name)
        {
            Ok(file) => {
                temporary = Some((name, file));
                break;
            }
            Err(source) if source.kind() == std::io::ErrorKind::AlreadyExists => {
                refusal = Some(source);
                continue;
            }
            Err(source) => {
                return Err(StoreError::Io { path: name, source });
            }
        }
    }
    let Some((temporary, mut file)) = temporary else {
        return Err(StoreError::Io {
            path: path.to_path_buf(),
            source: refusal.unwrap_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::AlreadyExists, "no fresh temporary name")
            }),
        });
    };

    let write = file
        .write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|source| StoreError::Io {
            path: temporary.clone(),
            source,
        });
    if write.is_err() {
        // This function created the temporary; a failed write must not leave
        // it behind.
        remove_temporary(&temporary);
    }
    write.map(|()| temporary)
}

/// A store file that now holds the new content at its path. Whether that
/// survives a crash is `durability`: the directory sync that follows the
/// rename can fail after the replacement is already visible.
struct Replaced {
    durability: Result<(), StoreError>,
}

/// Writes the store file atomically: a sibling temporary file, owner-only
/// from its first byte, synced, then renamed over the store. An `Err` means
/// nothing was replaced; a failed directory sync comes back inside
/// [`Replaced`], because the new file is by then what readers see.
fn write_file(path: &Path, bytes: &[u8]) -> Result<Replaced, StoreError> {
    let temporary = write_temporary(path, bytes)?;
    let publication = std::fs::rename(&temporary, path).map_err(|source| StoreError::Io {
        path: path.to_path_buf(),
        source,
    });
    if publication.is_err() {
        remove_temporary(&temporary);
    }
    publication?;
    Ok(Replaced {
        durability: sync_published_entry(path),
    })
}

/// Publishes a *new* store file, refusing a file that appeared at the path
/// after the caller's existence check: the temporary is linked into place,
/// and a link never replaces what is already there.
fn write_file_new(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    let temporary = write_temporary(path, bytes)?;
    let publication = std::fs::hard_link(&temporary, path).map_err(|source| {
        if source.kind() == std::io::ErrorKind::AlreadyExists {
            StoreError::AlreadyInitialized {
                path: path.to_path_buf(),
            }
        } else {
            StoreError::Io {
                path: path.to_path_buf(),
                source,
            }
        }
    });
    // A successful link gave the store its content; the temporary name is
    // this function's leftover either way.
    remove_temporary(&temporary);
    publication?;
    sync_published_entry(path)
}

/// Syncs the directory holding a store file that is already in place. A
/// failure is [`StoreError::NotDurable`], not an I/O error: the file is there,
/// and only its survival of a crash is unconfirmed.
fn sync_published_entry(path: &Path) -> Result<(), StoreError> {
    sync_directory(parent_of(path)).map_err(|error| match error {
        StoreError::Io { source, .. } => StoreError::NotDurable {
            path: path.to_path_buf(),
            source,
        },
        other => other,
    })
}

/// Creates `directory` and any missing ancestors, then syncs the directory
/// each new one was added to: syncing a file or the new leaf does not persist
/// the entries that name the directories above it.
fn create_directories_durably(directory: &Path) -> Result<(), StoreError> {
    let mut missing = Vec::new();
    for ancestor in directory.ancestors() {
        if ancestor.as_os_str().is_empty() || path_exists(ancestor)? {
            break;
        }
        missing.push(ancestor);
    }
    std::fs::create_dir_all(directory).map_err(|source| StoreError::Io {
        path: directory.to_path_buf(),
        source,
    })?;
    // Outermost first: each sync covers the entry that created the next one.
    for created in missing.iter().rev() {
        sync_directory(parent_of(created))?;
    }
    Ok(())
}

/// Syncs the directory holding each of `directory`'s ancestors, outermost
/// first, existing ones included: together they cover every entry from the
/// outermost directory an init may have created down to `directory` itself.
///
/// Every directory that can be opened is synced, whatever its current mode,
/// so a retry still covers an entry an earlier attempt made in a directory
/// that has since lost write access. Only a directory that cannot be opened
/// for lack of permission and that the caller cannot write to is skipped (for
/// example a search-only `0111` ancestor above a private child): no process
/// can sync it, and the caller could not have created an entry in it. A
/// writable directory that cannot be synced still fails the init, so a retry
/// covers what a failed attempt left unsynced.
fn sync_ancestor_chain(directory: &Path) -> Result<(), StoreError> {
    let chain: Vec<&Path> = directory
        .ancestors()
        .filter(|ancestor| !ancestor.as_os_str().is_empty() && ancestor.parent().is_some())
        .collect();
    for ancestor in chain.iter().rev() {
        let holder = parent_of(ancestor);
        match sync_directory(holder) {
            Ok(()) => {}
            Err(StoreError::Io { source, .. })
                if source.kind() == std::io::ErrorKind::PermissionDenied
                    && !is_writable(holder) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Whether the calling process may write to `path` (`access(2)` with `W_OK`).
/// Any failure to tell, a path that cannot be encoded included, reads as not
/// writable.
fn is_writable(path: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(c_path) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    #[expect(
        unsafe_code,
        reason = "libc FFI: `access` reads the NUL-terminated path `c_path` owns for the \
                  duration of the call and returns a status; nothing is retained"
    )]
    let status = unsafe { libc::access(c_path.as_ptr(), libc::W_OK) };
    status == 0
}

/// The directory a store file lives in, `.` for a bare file name.
fn parent_of(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// Syncs a directory so the rename or link that published the store survives
/// a crash: the file's own `fsync` does not cover its directory entry.
pub(super) fn sync_directory(directory: &Path) -> Result<(), StoreError> {
    #[cfg(test)]
    SYNCED_DIRECTORIES.with(|synced| synced.borrow_mut().push(directory.to_path_buf()));
    std::fs::File::open(directory)
        .and_then(|handle| handle.sync_all())
        .map_err(|source| StoreError::Io {
            path: directory.to_path_buf(),
            source,
        })
}

/// Whether anything, a dangling link included, is at `path`. Only a path that
/// is not there is absent: a permission or other I/O failure is reported, not
/// read as a missing store.
pub(super) fn path_exists(path: &Path) -> Result<bool, StoreError> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(source) => Err(StoreError::Io {
            path: path.to_path_buf(),
            source,
        }),
    }
}

/// Removes a temporary file this module created, reporting rather than
/// discarding a failure to.
fn remove_temporary(temporary: &Path) {
    match std::fs::remove_file(temporary) {
        Ok(()) => {}
        // Already gone: nothing this function owes.
        Err(cleanup) if cleanup.kind() == std::io::ErrorKind::NotFound => {}
        Err(cleanup) => log::warn!(
            "cannot remove the secret store's temporary file at {}: {cleanup}",
            temporary.display()
        ),
    }
}

#[cfg(test)]
thread_local! {
    /// Every directory this thread synced, so a test can see that a publication
    /// reached its directory sync.
    pub(super) static SYNCED_DIRECTORIES: std::cell::RefCell<Vec<PathBuf>> =
        const { std::cell::RefCell::new(Vec::new()) };
}
