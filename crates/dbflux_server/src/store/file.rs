//! The store's file operations: create, unlock, resolve and add entries.

use std::io::Write;
use std::path::Path;

use secrecy::{ExposeSecret, SecretString};

use super::crypto;
use super::format::{
    self, HEADER_LEN, Header, MAX_NAME_BYTES, MAX_SECRET_BYTES, RawEntry, TAG_LEN,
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
        if path.exists() {
            return Err(StoreError::AlreadyInitialized {
                path: path.to_path_buf(),
            });
        }

        let mut header = Header::new(*params)?;
        let keys = crypto::derive_keys(passphrase, &header.kdf_salt, params)?;

        let (verifier_ciphertext, verifier_tag) = crypto::seal(
            &keys.verifier_key,
            &header.verifier_nonce,
            &header.verifier_aad(),
            &header.sealed_plaintext(),
        )?;
        header.verifier_sealed.copy_from_slice(&verifier_ciphertext);
        header.verifier_tag = verifier_tag;

        write_file(path, &header.to_bytes())
    }

    /// Verifies `passphrase` against the file at `path` and returns the handle
    /// that resolves and adds entries with the derived keys.
    ///
    /// A wrong passphrase, a tampered file and a truncated file are each
    /// refused; nothing is cached on failure, so the store stays locked.
    pub fn unlock(path: &Path, passphrase: &Passphrase) -> Result<UnlockedStore, StoreError> {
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
            return Err(StoreError::Corrupted {
                reason: "the header fields do not match their sealed copy; the file was \
                         modified"
                    .to_string(),
            });
        }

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

        Ok(UnlockedStore {
            path: path.to_path_buf(),
            keys,
            identity: HeaderIdentity {
                version: header.version,
                suite: header.suite,
                params: header.params,
                kdf_salt: header.kdf_salt,
            },
        })
    }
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

/// A store unlocked with one passphrase: the derived keys plus the file they
/// belong to. Re-reads the file on every use, so entries the CLI added after
/// the unlock resolve without restarting anything.
pub struct UnlockedStore {
    path: std::path::PathBuf,
    keys: crypto::DerivedKeys,
    identity: HeaderIdentity,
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
    /// The store file this handle unlocks.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Reads and parses the file, refusing one whose identity no longer matches
    /// the header these keys came from.
    fn load(&self) -> Result<(Header, Vec<RawEntry>), StoreError> {
        let bytes = read_file(&self.path)?;
        let header = Header::parse(&bytes)?;

        let identity = HeaderIdentity {
            version: header.version,
            suite: header.suite,
            params: header.params,
            kdf_salt: header.kdf_salt,
        };
        if identity != self.identity {
            return Err(StoreError::StoreChanged);
        }

        let start = HEADER_LEN;
        let end = HEADER_LEN + usize::try_from(header.entries_len).unwrap_or(usize::MAX);
        let region = bytes.get(start..end).ok_or_else(|| StoreError::Corrupted {
            reason: "the file is shorter than the entries region it declares".to_string(),
        })?;
        let entries = format::parse_entries(region)?;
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

        let text = String::from_utf8(plaintext.to_vec()).map_err(|_| StoreError::Corrupted {
            reason: "an entry does not hold valid UTF-8".to_string(),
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
        validate_binding(profile_id, "profile id")?;
        validate_binding(name, "name")?;

        let exposed = secret.expose_secret().as_bytes();
        if exposed.len() > MAX_SECRET_BYTES {
            return Err(StoreError::SecretTooLarge {
                limit: MAX_SECRET_BYTES,
            });
        }

        let (mut header, mut entries) = self.load()?;

        entries.retain(|entry| {
            !(entry.name == name.as_bytes() && entry.profile_id == profile_id.as_bytes())
        });
        let nonce = crypto::random_bytes()?;
        let aad = header.entry_aad(name.as_bytes(), profile_id.as_bytes());
        let (ciphertext, tag) = crypto::seal(&self.keys.entry_key, &nonce, &aad, exposed)?;
        let mut sealed = ciphertext.to_vec();
        sealed.extend_from_slice(&tag);
        entries.push(RawEntry {
            name: name.as_bytes().to_vec(),
            profile_id: profile_id.as_bytes().to_vec(),
            nonce,
            ciphertext: sealed,
        });

        // Deterministic order, so the same set of entries always writes the
        // same file.
        entries.sort_by(|left, right| {
            (&left.profile_id, &left.name).cmp(&(&right.profile_id, &right.name))
        });

        let records: Vec<Vec<u8>> = entries
            .iter()
            .map(|entry| entry.to_bytes())
            .collect::<Result<_, _>>()?;

        // The header changes only in its region length, so the verifier is
        // re-sealed against the same identity.
        header.entries_len = records.iter().map(|record| record.len()).sum::<usize>() as u64;
        let (verifier_ciphertext, verifier_tag) = crypto::seal(
            &self.keys.verifier_key,
            &header.verifier_nonce,
            &header.verifier_aad(),
            &header.sealed_plaintext(),
        )?;
        header.verifier_sealed.copy_from_slice(&verifier_ciphertext);
        header.verifier_tag = verifier_tag;

        let mut file = Vec::with_capacity(HEADER_LEN);
        file.extend_from_slice(&header.to_bytes());
        for record in records {
            file.extend_from_slice(&record);
        }

        write_file(&self.path, &file)
    }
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

/// Reads the store file, mapping a missing one to the operator step.
fn read_file(path: &Path) -> Result<Vec<u8>, StoreError> {
    std::fs::read(path).map_err(|source| {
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
    })
}

/// Writes the store file atomically: a sibling temporary file, owner-only from
/// its first byte, synced, then renamed over the store.
fn write_file(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    use std::os::unix::fs::PermissionsExt;

    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|source| StoreError::Io {
        path: parent.to_path_buf(),
        source,
    })?;

    let mut temporary = std::ffi::OsString::from(path.as_os_str());
    temporary.push(format!(".new.{}", std::process::id()));
    let temporary = std::path::PathBuf::from(temporary);

    let write = (|| -> Result<(), StoreError> {
        let mut file = std::fs::File::create(&temporary).map_err(|source| StoreError::Io {
            path: temporary.clone(),
            source,
        })?;
        std::fs::set_permissions(&temporary, std::fs::Permissions::from_mode(0o600)).map_err(
            |source| StoreError::Io {
                path: temporary.clone(),
                source,
            },
        )?;
        file.write_all(bytes).map_err(|source| StoreError::Io {
            path: temporary.clone(),
            source,
        })?;
        file.sync_all().map_err(|source| StoreError::Io {
            path: temporary.clone(),
            source,
        })?;
        std::fs::rename(&temporary, path).map_err(|source| StoreError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        Ok(())
    })();

    if write.is_err() {
        // The temporary file is this function's own artifact; leaving it behind
        // on a failed write would litter the store's directory.
        let _ = std::fs::remove_file(&temporary);
    }
    write
}
