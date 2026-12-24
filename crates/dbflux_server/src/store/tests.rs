//! Every rule of the encrypted store, observed through the public API and the
//! on-disk file it writes.
//!
//! The KDF runs at a fixed, minimal cost here (`m = 8` KiB, `t = 1`, `p = 1`):
//! the point of these tests is the format and the refusals, not the calibration,
//! and the parameters travel in the file header anyway, so a store written with
//! test parameters opens with test parameters.

use std::collections::HashMap;
use std::ffi::OsString;
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::mpsc;
use std::time::Duration;

use dbflux_core::DbError;
use dbflux_core::ValueRef;
use dbflux_core::{ConnectionProfile, DbConfig, DynSecretProvider};
use secrecy::ExposeSecret;
use zeroize::ZeroizeOnDrop;
use zeroize::Zeroizing;

use super::{
    Argon2Params, CredentialUnlock, Passphrase, STORE_PROVIDER_ID, SecretStoreHandle, Store,
    StoreError, StoreSecretProvider, StoreStatus, ValueSourceKind, enforce_daemon_value_sources,
    unlock_from_credentials_directory,
};

/// The passphrase every store in these tests is initialized with.
const PASSPHRASE: &[u8] = b"correct horse battery staple";

/// Argon2id at the smallest cost the KDF accepts, so each test spends
/// microseconds instead of the calibrated default's memory.
fn test_params() -> Argon2Params {
    Argon2Params::new(8, 1, 1)
}

/// A fresh directory plus the path of a store file inside it.
fn fixture() -> (tempfile::TempDir, PathBuf) {
    let directory = tempfile::tempdir().expect("create the fixture directory");
    let path = directory.path().join("store.db");
    (directory, path)
}

/// Initializes a store with the test passphrase and parameters.
fn init_store(path: &Path) {
    Store::init(path, &Passphrase::new(PASSPHRASE.to_vec()), &test_params())
        .expect("initialize the store");
}

/// Initializes a store and sets one entry, returning the path.
fn store_with_entry() -> (tempfile::TempDir, PathBuf) {
    let fixture = fixture();
    init_store(&fixture.1);
    let unlocked = Store::unlock(&fixture.1, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock the fresh store");
    unlocked
        .set(
            "p-1",
            "alpha",
            &secrecy::SecretString::from("the-entry-secret"),
        )
        .expect("set the entry");
    (fixture.0, fixture.1)
}

/// Overwrites `bytes.len()` bytes of the store file starting at `offset`.
fn patch(path: &Path, offset: usize, bytes: &[u8]) {
    let mut content = std::fs::read(path).expect("read the store file");
    content[offset..offset + bytes.len()].copy_from_slice(bytes);
    std::fs::write(path, content).expect("write the store back");
}

/// Reads one little-endian `u64` from the store file.
fn read_u64(path: &Path, offset: usize) -> u64 {
    let content = std::fs::read(path).expect("read the store file");
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&content[offset..offset + 8]);
    u64::from_le_bytes(bytes)
}

/// Flips one byte of the store file, so a tampering test can never be a
/// no-op: the written byte differs from the read one whatever it was.
fn flip_byte(path: &Path, offset: usize) {
    let mut content = std::fs::read(path).expect("read the store file");
    content[offset] ^= 0xff;
    std::fs::write(path, content).expect("write the store file back");
}

/// A file descriptor holding `bytes`, positioned at its start, the way a
/// `--fd` caller hands one over.
fn descriptor_with(bytes: &[u8]) -> std::fs::File {
    use std::io::{Seek, SeekFrom, Write as _};
    let mut file = tempfile::tempfile().expect("create the scratch file");
    file.write_all(bytes).expect("write the secret bytes");
    file.seek(SeekFrom::Start(0))
        .expect("rewind the descriptor");
    file
}

/// The sibling path the store's cross-process lock lives at.
fn lock_path_of(path: &Path) -> PathBuf {
    let mut lock = OsString::from(path.as_os_str());
    lock.push(".lock");
    PathBuf::from(lock)
}

// ---------------------------------------------------------------------------
// Round trip and refusals
// ---------------------------------------------------------------------------

#[test]
fn set_lock_and_unlock_with_the_same_passphrase_round_trips() {
    let (directory, path) = store_with_entry();

    // The handle the daemon holds starts locked, like every fresh open.
    let handle = SecretStoreHandle::open(path.clone());
    assert_eq!(handle.status(), StoreStatus::Locked);
    let Err(StoreError::Locked) = handle.get("p-1", "alpha") else {
        panic!("a locked store must refuse to resolve");
    };

    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the same passphrase unlocks");
    assert_eq!(handle.status(), StoreStatus::Unlocked);

    let secret = handle.get("p-1", "alpha").expect("the entry resolves");
    assert_eq!(secret.expose_secret(), "the-entry-secret");

    drop(directory);
}

#[test]
fn a_wrong_passphrase_is_refused_and_the_store_stays_locked() {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path.clone());

    let error = handle
        .unlock(&Passphrase::new(b"a wrong passphrase".to_vec()))
        .expect_err("a wrong passphrase must not unlock");
    assert!(matches!(error, StoreError::WrongPassphrase), "{error:?}");

    // The refusal left the store locked: resolution still refuses, and the
    // right passphrase still works afterwards.
    assert_eq!(handle.status(), StoreStatus::Locked);
    let Err(StoreError::Locked) = handle.get("p-1", "alpha") else {
        panic!("a refused unlock must not leave keys behind");
    };
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the right passphrase still unlocks after a refusal");
    drop(directory);
}

#[test]
fn tampered_ciphertext_is_refused() {
    let (directory, path) = store_with_entry();

    // The last byte of the file is the entry's Poly1305 tag, flipped so the
    // mutation cannot be a no-op whatever the tag byte was.
    let length = std::fs::read(&path).expect("read the store").len();
    flip_byte(&path, length - 1);

    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .and_then(|unlocked| unlocked.get("p-1", "alpha"))
        .expect_err("a tampered entry must not open");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    drop(directory);
}

/// A store with one entry whose file was tampered with at `offset`.
fn tampered_store(offset: usize, bytes: &[u8]) -> (tempfile::TempDir, PathBuf) {
    let (directory, path) = store_with_entry();
    patch(&path, offset, bytes);
    (directory, path)
}

#[test]
fn tampered_header_fields_are_refused() {
    // The suite byte: an unknown suite is its own refusal, before any KDF work.
    let (directory, path) = tampered_store(10, &2u16.to_le_bytes());
    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("an unknown suite must be refused");
    assert!(
        matches!(error, StoreError::UnsupportedSuite { suite: 2 }),
        "{error:?}"
    );

    drop(directory);

    // The format version: same, its own refusal.
    let (directory, path) = tampered_store(8, &4u16.to_le_bytes());
    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("an unknown version must be refused");
    assert!(
        matches!(error, StoreError::UnsupportedVersion { version: 4 }),
        "{error:?}"
    );

    drop(directory);

    // The entry-region length: the header carries a sealed copy of it, so a
    // mismatch is corruption, not a wrong passphrase.
    let (directory, path) = store_with_entry();
    let entries_len = read_u64(&path, super::format::ENTRIES_LEN_OFFSET);
    patch(
        &path,
        super::format::ENTRIES_LEN_OFFSET,
        &(entries_len + 1).to_le_bytes(),
    );
    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a moved entry-region boundary must be refused");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");

    drop(directory);

    // The KDF salt: modifying it changes the derived key, which is
    // cryptographically indistinguishable from a wrong passphrase; the store
    // must still refuse rather than serve anything. The byte is flipped, not
    // set, so the mutation cannot be a no-op whatever the salt byte was.
    let (directory, path) = store_with_entry();
    flip_byte(&path, 24);
    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a modified salt must be refused");
    assert!(matches!(error, StoreError::WrongPassphrase), "{error:?}");
    drop(directory);
}

#[test]
fn a_truncated_file_is_refused() {
    let (directory, path) = store_with_entry();

    let mut content = std::fs::read(&path).expect("read the store");
    content.truncate(40);
    std::fs::write(&path, content).expect("write the truncated store");

    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a truncated store must be refused");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    drop(directory);
}

#[test]
fn a_structurally_corrupt_entries_region_is_refused_at_unlock() {
    let (directory, path) = store_with_entry();
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the passphrase is right");

    // A record with an impossible (empty) name, republished under an honest
    // digest and a fresh sealed header: only the record parser is left to
    // refuse it, and the unlock itself must, not the first resolution.
    unlocked
        .rewrite_records(|entries| entries[0].name = Vec::new())
        .expect("republish the record with an empty name");

    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a corrupt entries region must not unlock");
    let StoreError::Corrupted { reason } = &error else {
        panic!("expected a corrupted store, got {error:?}");
    };
    assert!(reason.contains("impossible name length"), "{reason}");
    drop(directory);
}

#[test]
fn an_entry_moved_to_another_name_does_not_open() {
    let (directory, path) = store_with_entry();
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the passphrase is right");

    // The file's digest is honest here (the records are republished), so the
    // only thing left to refuse the relabelled record is its AEAD binding.
    unlocked
        .rewrite_records(|entries| entries[0].name = b"omega".to_vec())
        .expect("republish the relabelled record");

    let error = unlocked
        .get("p-1", "omega")
        .expect_err("a blob moved to another name must fail its AEAD binding");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    let Err(StoreError::NotFound { .. }) = unlocked.get("p-1", "alpha") else {
        panic!("the entry no longer exists under its old name");
    };
    drop(directory);
}

#[test]
fn an_entry_moved_to_another_profile_does_not_open() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");
    unlocked
        .set("aaaa", "alpha", &secrecy::SecretString::from("v"))
        .expect("set the entry");

    unlocked
        .rewrite_records(|entries| entries[0].profile_id = b"bbbb".to_vec())
        .expect("republish the relabelled record");

    let error = unlocked
        .get("bbbb", "alpha")
        .expect_err("a blob moved to another profile must fail its AEAD binding");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    drop(directory);
}

#[test]
fn the_store_refuses_kdf_parameters_it_would_never_have_written() {
    let (directory, path) = store_with_entry();

    // A tampered header could claim an absurd memory cost and turn the unlock
    // into a huge allocation; the parse refuses such parameters first.
    patch(&path, 12, &u32::MAX.to_le_bytes());
    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("an absurd memory cost must be refused before any allocation");
    assert!(
        matches!(error, StoreError::UnsupportedParameters { .. }),
        "{error:?}"
    );
    drop(directory);
}

#[test]
fn the_default_kdf_parameters_are_64_mib_three_passes_one_lane() {
    assert_eq!(Argon2Params::DEFAULT, Argon2Params::new(64 * 1024, 3, 1));
    Argon2Params::DEFAULT
        .validate()
        .expect("the defaults are inside the accepted bounds");
}

#[test]
fn the_memory_cap_admits_one_gibibyte_and_refuses_anything_above_it() {
    let gibibyte_in_kib = 1024 * 1024;
    Argon2Params::new(gibibyte_in_kib, 1, 1)
        .validate()
        .expect("a cost an operator may choose at init is a cost an unlock accepts");

    let error = Argon2Params::new(gibibyte_in_kib + 1, 1, 1)
        .validate()
        .expect_err("a cost above the cap is refused before any allocation");
    assert!(
        matches!(error, StoreError::UnsupportedParameters { .. }),
        "{error:?}"
    );
}

#[test]
fn a_tampered_header_cannot_ask_for_more_than_the_cap_at_unlock() {
    let (directory, path) = store_with_entry();
    patch(&path, 12, &(1024u32 * 1024 + 1).to_le_bytes());
    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a memory cost past the cap is refused");
    assert!(
        matches!(error, StoreError::UnsupportedParameters { .. }),
        "{error:?}"
    );
    drop(directory);
}

#[test]
fn every_store_error_renders_a_message() {
    let path = PathBuf::from("/srv/store.db");
    let errors = [
        StoreError::NotInitialized { path: path.clone() },
        StoreError::AlreadyInitialized { path: path.clone() },
        StoreError::NotATerminal,
        StoreError::EmptyPassphrase,
        StoreError::PassphraseMismatch,
        StoreError::WrongPassphrase,
        StoreError::Corrupted {
            reason: "r".to_string(),
        },
        StoreError::UnsupportedVersion { version: 1 },
        StoreError::UnsupportedSuite { suite: 9 },
        StoreError::UnsupportedParameters {
            reason: "r".to_string(),
        },
        StoreError::StoreChanged,
        StoreError::RolledBack { seen: 2, found: 1 },
        StoreError::StoreIdentityLimit { limit: 16 },
        StoreError::Locked,
        StoreError::LockedStoreMissing { path: path.clone() },
        StoreError::NotFound {
            name: "n".to_string(),
            profile_id: "p".to_string(),
        },
        StoreError::InvalidEntry {
            reason: "r".to_string(),
        },
        StoreError::SecretTooLarge { limit: 1 },
        StoreError::EntriesTooLarge { limit: 1 },
        StoreError::Kdf {
            reason: "r".to_string(),
        },
        StoreError::Entropy {
            reason: "r".to_string(),
        },
        StoreError::Hardening {
            source: std::io::Error::other("e"),
        },
        StoreError::Poisoned,
        StoreError::NotDurable {
            path: path.clone(),
            source: std::io::Error::other("e"),
        },
        StoreError::Io {
            path,
            source: std::io::Error::other("e"),
        },
    ];
    for error in errors {
        let mut rendered = String::new();
        std::fmt::write(&mut rendered, format_args!("{error}"))
            .unwrap_or_else(|_| panic!("{error:?} must render"));
        assert!(!rendered.is_empty(), "{error:?}");
    }
}

// ---------------------------------------------------------------------------
// Zeroization (C11)
// ---------------------------------------------------------------------------

#[test]
fn every_buffer_that_holds_plaintext_or_key_material_is_zeroizing_by_type() {
    use super::format::{NONCE_LEN, TAG_LEN};

    // Function-pointer coercions: these stop compiling the moment `open` or
    // `seal` hands back a plain `Vec` (or `open` anything but locked memory),
    // which is what would let a decrypted secret outlive its use or reach swap.
    type Open = fn(
        &[u8; 32],
        &[u8; NONCE_LEN],
        &[u8],
        &[u8],
        &[u8; TAG_LEN],
    ) -> Result<crate::hardening::LockedBytes, StoreError>;
    type Seal = fn(
        &[u8; 32],
        &[u8; NONCE_LEN],
        &[u8],
        &[u8],
    ) -> Result<(Zeroizing<Vec<u8>>, [u8; TAG_LEN]), StoreError>;
    fn derives_zeroizing_keys(keys: &super::crypto::DerivedKeys) {
        let _: &crate::hardening::LockedKey = &keys.verifier_key;
        let _: &crate::hardening::LockedKey = &keys.entry_key;
    }
    fn cleared_on_drop<T: ZeroizeOnDrop>() {}

    let _open: Open = super::crypto::open;
    let _seal: Seal = super::crypto::seal;
    let _keys_check: fn(&super::crypto::DerivedKeys) = derives_zeroizing_keys;
    cleared_on_drop::<Passphrase>();
    cleared_on_drop::<crate::hardening::LockedBytes>();
    cleared_on_drop::<crate::hardening::LockedKey>();
    cleared_on_drop::<secrecy::SecretString>();
}

// ---------------------------------------------------------------------------
// Init, set and their refusals
// ---------------------------------------------------------------------------

#[test]
fn init_refuses_to_overwrite_an_existing_store() {
    let (directory, path) = store_with_entry();
    let before = std::fs::read(&path).expect("read the store");

    let error = Store::init(&path, &Passphrase::new(PASSPHRASE.to_vec()), &test_params())
        .expect_err("a second init must not silently reset the store");
    assert!(
        matches!(error, StoreError::AlreadyInitialized { .. }),
        "{error:?}"
    );

    assert_eq!(
        std::fs::read(&path).expect("read the store again"),
        before,
        "a refused init must leave the file untouched"
    );
    drop(directory);
}

#[test]
fn unlocking_a_missing_store_names_the_operator_step() {
    let (directory, path) = fixture();

    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a missing store cannot be unlocked");
    assert!(
        matches!(error, StoreError::NotInitialized { .. }),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("store init"),
        "the error must tell the operator what to run: {error}"
    );
    drop(directory);
}

#[test]
fn a_missing_entry_is_not_found() {
    let (directory, path) = store_with_entry();
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");

    let Err(StoreError::NotFound { name, profile_id }) = unlocked.get("p-1", "beta") else {
        panic!("a missing entry is its own refusal, never an empty value");
    };
    assert_eq!(name, "beta");
    assert_eq!(profile_id, "p-1");
    drop(directory);
}

#[test]
fn setting_the_same_name_twice_replaces_the_entry() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");

    unlocked
        .set("p-1", "alpha", &secrecy::SecretString::from("first"))
        .expect("first set");
    unlocked
        .set("p-1", "alpha", &secrecy::SecretString::from("second"))
        .expect("second set");

    let secret = unlocked.get("p-1", "alpha").expect("the entry resolves");
    assert_eq!(secret.expose_secret(), "second");
    drop(directory);
}

#[test]
fn an_oversized_secret_is_refused() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");

    let oversized = "x".repeat(64 * 1024 + 1);
    let error = unlocked
        .set("p-1", "alpha", &secrecy::SecretString::from(oversized))
        .expect_err("the store holds credentials, not blobs");
    assert!(
        matches!(error, StoreError::SecretTooLarge { .. }),
        "{error:?}"
    );
    drop(directory);
}

#[test]
fn an_entry_name_or_profile_id_that_cannot_be_stored_is_refused() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");

    let long_name = "n".repeat(257);
    let error = unlocked
        .set("p-1", &long_name, &secrecy::SecretString::from("v"))
        .expect_err("names are bounded");
    assert!(
        matches!(error, StoreError::InvalidEntry { .. }),
        "{error:?}"
    );

    let error = unlocked
        .set("", "alpha", &secrecy::SecretString::from("v"))
        .expect_err("an empty profile id cannot be bound");
    assert!(
        matches!(error, StoreError::InvalidEntry { .. }),
        "{error:?}"
    );
    drop(directory);
}

#[test]
fn the_store_file_is_written_owner_read_only() {
    let (directory, path) = store_with_entry();

    let metadata = std::fs::metadata(&path).expect("read the store's metadata");
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        metadata.permissions().mode() & 0o777,
        0o600,
        "the store file must be readable by its owner alone"
    );
    drop(directory);
}

#[test]
fn the_header_records_the_suite_the_kdf_parameters_and_the_salts() {
    let (directory, path) = fixture();
    Store::init(
        &path,
        &Passphrase::new(PASSPHRASE.to_vec()),
        &Argon2Params::new(19456, 2, 1),
    )
    .expect("initialize with calibrated parameters");

    let content = std::fs::read(&path).expect("read the store");
    assert_eq!(&content[0..8], b"DBFLXSTR", "the magic");
    assert_eq!(
        u16::from_le_bytes([content[8], content[9]]),
        3,
        "the format version"
    );
    assert_eq!(
        u16::from_le_bytes([content[10], content[11]]),
        1,
        "the suite: Argon2id + ChaCha20-Poly1305"
    );
    assert_eq!(
        u32::from_le_bytes([content[12], content[13], content[14], content[15]]),
        19456,
        "the memory cost in KiB"
    );
    assert_eq!(
        u32::from_le_bytes([content[16], content[17], content[18], content[19]]),
        2,
        "the iteration count"
    );
    assert_eq!(
        u32::from_le_bytes([content[20], content[21], content[22], content[23]]),
        1,
        "the parallelism"
    );
    assert!(
        content[24..40].iter().any(|byte| *byte != 0),
        "the KDF salt"
    );
    assert!(
        content[40..52].iter().any(|byte| *byte != 0),
        "the verifier nonce"
    );
    assert_eq!(
        read_u64(&path, super::format::ENTRIES_LEN_OFFSET),
        0,
        "an empty store has an empty entries region"
    );
    drop(directory);
}

#[test]
fn a_store_reinitialized_after_unlock_is_refused_not_decrypted_with_stale_keys() {
    let (directory, path) = store_with_entry();

    let stale = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock the original store");

    // An operator re-creates the store from scratch: same path, new salt.
    std::fs::remove_file(&path).expect("remove the old store file");
    init_store(&path);

    let error = stale
        .get("p-1", "alpha")
        .expect_err("keys of a replaced store must not open the new one");
    assert!(matches!(error, StoreError::StoreChanged), "{error:?}");
    drop(directory);
}

// ---------------------------------------------------------------------------
// The provider seam the MCP layer resolves through
// ---------------------------------------------------------------------------

fn handle_with_entry() -> (tempfile::TempDir, SecretStoreHandle) {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path);
    (directory, handle)
}

#[tokio::test]
async fn a_locked_store_answers_secrets_locked_through_the_provider() {
    let (directory, handle) = handle_with_entry();
    let provider = StoreSecretProvider::new(handle.clone());
    assert_eq!(provider.provider_id(), STORE_PROVIDER_ID);

    let Err(DbError::ValueResolutionFailed(message)) =
        DynSecretProvider::get_secret(&provider, "p-1/alpha", None).await
    else {
        panic!("a locked store must refuse through the provider");
    };
    assert!(
        message.starts_with("secrets_locked:"),
        "the MCP layer must be able to match on the refusal: {message}"
    );
    assert_eq!(handle.status(), StoreStatus::Locked, "it stays locked");
    drop(directory);
}

#[tokio::test]
async fn the_provider_resolves_a_bound_entry_once_unlocked() {
    let (directory, handle) = handle_with_entry();
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");
    let provider = StoreSecretProvider::new(handle);

    let secret = DynSecretProvider::get_secret(&provider, "p-1/alpha", None)
        .await
        .expect("the entry resolves through the provider");
    assert_eq!(secret.expose_secret(), "the-entry-secret");
    drop(directory);
}

#[tokio::test]
async fn the_provider_refuses_a_locator_that_is_not_profile_slash_name() {
    let (directory, handle) = handle_with_entry();
    let provider = StoreSecretProvider::new(handle);

    let Err(DbError::ValueResolutionFailed(message)) =
        DynSecretProvider::get_secret(&provider, "just-a-name", None).await
    else {
        panic!("a malformed locator must be refused");
    };
    assert!(
        message.contains("profile-id"),
        "the error must name the locator format: {message}"
    );
    drop(directory);
}

#[tokio::test]
async fn the_provider_names_a_missing_entry() {
    let (directory, handle) = handle_with_entry();
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");
    let provider = StoreSecretProvider::new(handle);

    let Err(DbError::ValueResolutionFailed(message)) =
        DynSecretProvider::get_secret(&provider, "p-1/missing", None).await
    else {
        panic!("a missing entry must be refused");
    };
    assert!(
        message.contains("p-1/missing"),
        "the error names the entry it could not find: {message}"
    );
    drop(directory);
}

#[tokio::test]
async fn a_json_selector_on_a_store_locator_is_refused() {
    let (directory, handle) = handle_with_entry();
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");
    let provider = StoreSecretProvider::new(handle);

    let Err(DbError::ValueResolutionFailed(message)) =
        DynSecretProvider::get_secret(&provider, "p-1/alpha", Some("password")).await
    else {
        panic!("the store cannot hand a whole entry out as one JSON field");
    };
    assert!(
        message.contains("does not select JSON fields"),
        "the refusal names what the store cannot do: {message}"
    );
    assert!(
        message.contains("p-1/alpha"),
        "the refusal names the locator: {message}"
    );
    drop(directory);
}

#[test]
fn the_store_provider_refuses_to_replace_a_configured_rpc_provider() {
    struct RpcProviderClaimingTheStoreId;

    #[async_trait::async_trait]
    impl DynSecretProvider for RpcProviderClaimingTheStoreId {
        fn provider_id(&self) -> &str {
            STORE_PROVIDER_ID
        }

        fn display_name(&self) -> &str {
            "an RPC provider that claimed the store's id"
        }

        async fn get_secret(
            &self,
            _locator: &str,
            _json_key: Option<&str>,
        ) -> Result<secrecy::SecretString, DbError> {
            Err(DbError::value_resolution_failed(
                "this provider is never asked in this test".to_string(),
            ))
        }
    }

    let (directory, path) = fixture();
    let original: Arc<dyn DynSecretProvider> = Arc::new(RpcProviderClaimingTheStoreId);
    let mut claimed: HashMap<String, Arc<dyn DynSecretProvider>> = HashMap::new();
    claimed.insert(STORE_PROVIDER_ID.to_string(), original.clone());

    let conflict =
        super::provider::insert_store_provider(&mut claimed, SecretStoreHandle::open(path.clone()))
            .expect_err("a configured provider is never silently replaced");
    assert!(
        conflict.to_string().contains(STORE_PROVIDER_ID),
        "the refusal names the conflicting id: {conflict}"
    );
    assert!(
        Arc::ptr_eq(&claimed[STORE_PROVIDER_ID], &original),
        "the registry keeps the provider it already had"
    );

    let mut empty: HashMap<String, Arc<dyn DynSecretProvider>> = HashMap::new();
    super::provider::insert_store_provider(&mut empty, SecretStoreHandle::open(path))
        .expect("the store registers when its id is free");
    assert!(empty.contains_key(STORE_PROVIDER_ID));
    drop(directory);
}

#[tokio::test]
async fn the_provider_answers_secrets_locked_on_a_missing_store() {
    let (directory, path) = fixture();
    let handle = SecretStoreHandle::open(path);
    let provider = StoreSecretProvider::new(handle);

    let Err(DbError::ValueResolutionFailed(message)) =
        DynSecretProvider::get_secret(&provider, "p-1/alpha", None).await
    else {
        panic!("a missing store must refuse through the provider");
    };
    assert!(
        message.starts_with("secrets_locked:"),
        "a fresh host answers with the same marker as a locked one: {message}"
    );
    drop(directory);
}

// ---------------------------------------------------------------------------
// Unlock from the unit's credentials directory (C9')
// ---------------------------------------------------------------------------

fn credential_directory(passphrase: &[u8]) -> tempfile::TempDir {
    let directory = tempfile::tempdir().expect("create the credentials directory");
    std::fs::write(directory.path().join("dbflux-store.passphrase"), passphrase)
        .expect("write the credential");
    directory
}

#[test]
fn a_credential_directory_unlocks_the_store() {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path);
    // systemd credential files carry one trailing newline.
    let credentials = credential_directory(b"correct horse battery staple\n");

    let outcome = unlock_from_credentials_directory(&handle, Some(credentials.path()))
        .expect("the credential unlocks");
    assert_eq!(outcome, CredentialUnlock::Unlocked);
    assert_eq!(handle.status(), StoreStatus::Unlocked);
    drop(credentials);
    drop(directory);
}

#[test]
fn a_wrong_credential_is_refused() {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path);
    let credentials = credential_directory(b"a wrong passphrase");

    let error = unlock_from_credentials_directory(&handle, Some(credentials.path()))
        .expect_err("a wrong credential must not unlock");
    assert!(matches!(error, StoreError::WrongPassphrase), "{error:?}");
    assert_eq!(handle.status(), StoreStatus::Locked);
    drop(credentials);
    drop(directory);
}

#[test]
fn a_missing_credential_leaves_the_store_locked() {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path);
    let credentials = tempfile::tempdir().expect("an empty credentials directory");

    let outcome = unlock_from_credentials_directory(&handle, Some(credentials.path()))
        .expect("nothing to do is not an error");
    assert_eq!(outcome, CredentialUnlock::NoCredential);
    assert_eq!(handle.status(), StoreStatus::Locked);
    drop(credentials);
    drop(directory);
}

#[test]
fn a_credential_without_a_store_reports_nothing_to_unlock() {
    let (directory, path) = fixture();
    let handle = SecretStoreHandle::open(path);
    assert_eq!(handle.status(), StoreStatus::MissingFile);
    let credentials = credential_directory(PASSPHRASE);

    let outcome = unlock_from_credentials_directory(&handle, Some(credentials.path()))
        .expect("a missing store is reported, not fatal");
    assert_eq!(outcome, CredentialUnlock::NothingToUnlock);
    drop(credentials);
    drop(directory);
}

#[test]
fn no_credentials_directory_leaves_the_store_locked() {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path);

    let outcome = unlock_from_credentials_directory(&handle, None)
        .expect("a daemon without the unit's credentials starts locked");
    assert_eq!(outcome, CredentialUnlock::NoCredential);
    assert_eq!(handle.status(), StoreStatus::Locked);
    drop(directory);
}

// ---------------------------------------------------------------------------
// Value sources in daemon mode (C5)
// ---------------------------------------------------------------------------

fn profile_with(field: &str, value_ref: ValueRef) -> ConnectionProfile {
    let mut profile = ConnectionProfile::new(
        "the-profile",
        DbConfig::Turso {
            url: "libsql://example.test".to_string(),
        },
    );
    profile.value_refs.insert(field.to_string(), value_ref);
    profile
}

#[test]
fn env_dotenv_and_file_value_sources_are_refused_with_the_source_named() {
    let cases = [
        (
            ValueRef::env("DB_PASSWORD"),
            ValueSourceKind::Env,
            "DB_PASSWORD",
        ),
        (
            ValueRef::dotenv("/srv/app.env", "DB_PASSWORD"),
            ValueSourceKind::Dotenv,
            "/srv/app.env",
        ),
        (
            ValueRef::file("/srv/db-password", None),
            ValueSourceKind::File,
            "/srv/db-password",
        ),
    ];

    for (value_ref, source, detail) in cases {
        let profiles = vec![profile_with("password", value_ref)];
        let error = enforce_daemon_value_sources(&profiles, None)
            .expect_err("daemon mode refuses desktop value sources");
        assert_eq!(error.source, source, "{error:?}");
        assert_eq!(error.profile_name, "the-profile");
        assert_eq!(error.field, "password");
        assert!(
            error.detail.contains(detail),
            "the refusal names where the value would have come from: {error}"
        );
        assert!(
            error.to_string().contains("the-profile"),
            "the refusal names the profile: {error}"
        );
    }
}

#[test]
fn a_file_under_the_credentials_directory_is_allowed() {
    let credentials = tempfile::tempdir().expect("create the credentials directory");
    let secret = credentials.path().join("db-password");
    std::fs::write(&secret, "value").expect("write the credentials file");

    let profiles = vec![profile_with(
        "password",
        ValueRef::file(secret.to_string_lossy(), None),
    )];
    enforce_daemon_value_sources(&profiles, Some(credentials.path()))
        .expect("the unit's own credentials directory is one of the two allowed sources");
}

#[test]
fn a_file_outside_the_credentials_directory_is_refused_even_when_one_exists() {
    let credentials = tempfile::tempdir().expect("create the credentials directory");
    let outside = tempfile::tempdir().expect("create another directory");
    let secret = outside.path().join("db-password");
    std::fs::write(&secret, "value").expect("write a file outside the credentials");

    let profiles = vec![profile_with(
        "password",
        ValueRef::file(secret.to_string_lossy(), None),
    )];
    let error = enforce_daemon_value_sources(&profiles, Some(credentials.path()))
        .expect_err("only files under the credentials directory are allowed");
    assert_eq!(error.source, ValueSourceKind::File);
    drop(outside);
    drop(credentials);
}

#[test]
fn a_missing_credentials_file_is_refused_rather_than_assumed_allowed() {
    let credentials = tempfile::tempdir().expect("an empty credentials directory");
    let profiles = vec![profile_with(
        "password",
        ValueRef::file(
            credentials.path().join("db-password").to_string_lossy(),
            None,
        ),
    )];
    let error = enforce_daemon_value_sources(&profiles, Some(credentials.path()))
        .expect_err("a file that does not exist cannot be proven to be a credential");
    assert_eq!(error.source, ValueSourceKind::File);
    drop(credentials);
}

#[test]
fn literals_and_the_profiles_own_store_entries_are_allowed_in_daemon_mode() {
    let mut profile = profile_with("host", ValueRef::literal("db.example.test"));
    let own_locator = format!("{}/alpha", profile.id);
    profile.value_refs.insert(
        "password".to_string(),
        ValueRef::secret(STORE_PROVIDER_ID, own_locator, None),
    );
    enforce_daemon_value_sources(&[profile], None)
        .expect("literals and the profile's own store entries are the allowed sources");
}

#[test]
fn a_secret_ref_to_any_other_provider_is_refused_with_field_and_source_named() {
    for provider in [
        "aws-secrets-manager",
        "vault",
        "rpc:custom",
        "Store",
        "store ",
    ] {
        let profiles = vec![profile_with(
            "password",
            ValueRef::secret(provider, "prod/db", None),
        )];
        let error = enforce_daemon_value_sources(&profiles, None)
            .expect_err("only the encrypted store may serve a secret in daemon mode");
        assert_eq!(error.source, ValueSourceKind::Secret, "{provider}: {error}");
        assert_eq!(error.field, "password");
        assert!(error.detail.contains(provider), "{error}");
        assert!(error.to_string().contains("password"), "{error}");
    }
}

#[test]
fn a_store_locator_naming_another_profile_is_refused() {
    let profile = profile_with(
        "password",
        ValueRef::secret(STORE_PROVIDER_ID, "someone-elses-id/password", None),
    );
    let error = enforce_daemon_value_sources(&[profile], None)
        .expect_err("a profile may only resolve its own entries");
    assert_eq!(error.source, ValueSourceKind::StoreLocator);
    assert_eq!(error.field, "password");
    assert!(error.detail.contains("someone-elses-id"), "{error}");
}

#[test]
fn a_malformed_store_locator_is_refused() {
    for locator in ["no-slash", "/entry", ""] {
        let profile = profile_with(
            "password",
            ValueRef::secret(STORE_PROVIDER_ID, locator, None),
        );
        let error = enforce_daemon_value_sources(&[profile], None)
            .expect_err("a locator must be '<profile-id>/<entry-name>' with this profile's id");
        assert_eq!(error.source, ValueSourceKind::StoreLocator, "{locator}");
    }
}

#[test]
fn parameter_and_auth_refs_are_refused_with_field_and_source_named() {
    let cases = [
        (
            ValueRef::parameter("aws-ssm", "/prod/db/password"),
            ValueSourceKind::Parameter,
            "/prod/db/password",
        ),
        (
            ValueRef::auth("password"),
            ValueSourceKind::Auth,
            "password",
        ),
    ];
    for (value_ref, source, detail) in cases {
        let profile = profile_with("password", value_ref);
        let error = enforce_daemon_value_sources(&[profile], None)
            .expect_err("daemon mode resolves no parameter or auth-profile value");
        assert_eq!(error.source, source, "{error}");
        assert_eq!(error.field, "password");
        assert!(error.detail.contains(detail), "{error}");
    }
}

#[test]
fn a_padded_credential_path_is_accepted_as_the_reader_reads_it() {
    let credentials = tempfile::tempdir().expect("create the credentials directory");
    let secret = credentials.path().join("db-password");
    std::fs::write(&secret, "value").expect("write the credentials file");

    // The reader trims the path and expands `~/` before opening it; startup
    // must accept exactly the paths resolution accepts.
    let padded = format!("  {}  ", secret.to_string_lossy());
    let profiles = vec![profile_with("password", ValueRef::file(padded, None))];
    enforce_daemon_value_sources(&profiles, Some(credentials.path()))
        .expect("a padded path to a valid credential is not a refusal");
}

#[test]
fn a_relative_credential_path_is_refused_at_startup_as_the_reader_refuses_it() {
    let credentials = tempfile::tempdir().expect("create the credentials directory");

    let profiles = vec![profile_with(
        "password",
        ValueRef::file("credentials/db-password", None),
    )];
    let error = enforce_daemon_value_sources(&profiles, Some(credentials.path()))
        .expect_err("a relative path cannot resolve in daemon mode");
    assert_eq!(error.source, ValueSourceKind::File);
}

#[test]
fn a_credential_path_that_traverses_out_of_the_directory_is_refused() {
    let root = tempfile::tempdir().expect("create a scratch root");
    let credentials = root.path().join("credentials");
    std::fs::create_dir(&credentials).expect("create the credentials directory");
    std::fs::write(credentials.join("password"), "value").expect("write the credential");
    let outside = root.path().join("outside");
    std::fs::create_dir(&outside).expect("create the outside directory");
    // Resolves inside the credentials directory today; whoever controls
    // `outside` can retarget it later.
    std::os::unix::fs::symlink(credentials.join("password"), outside.join("link"))
        .expect("link outside to the credential");

    let traversing = format!("{}/../outside/link", credentials.display());
    let profiles = vec![profile_with("password", ValueRef::file(traversing, None))];
    let error = enforce_daemon_value_sources(&profiles, Some(&credentials))
        .expect_err("a path that leaves the credentials directory is refused by its spelling");
    assert_eq!(error.source, ValueSourceKind::File);

    let alias = credentials.join("alias");
    std::os::unix::fs::symlink(credentials.join("password"), &alias)
        .expect("link inside the credentials directory");
    let profiles = vec![profile_with(
        "password",
        ValueRef::file(alias.to_string_lossy(), None),
    )];
    enforce_daemon_value_sources(&profiles, Some(&credentials))
        .expect("an alias inside the credentials directory stays accepted");
    drop(root);
}

// ---------------------------------------------------------------------------
// A reload must prove the file is still the one these keys unlocked
// ---------------------------------------------------------------------------

/// Shrinks the store's declared entries region to its first record and
/// truncates the file to match, so the file length alone cannot catch the
/// change: the sealed header copy still records the honest length.
fn shrink_to_first_record(path: &Path) {
    let mut content = std::fs::read(path).expect("read the store");
    let region = &content[super::format::HEADER_LEN..];
    let name_len = u16::from_le_bytes([region[0], region[1]]) as usize;
    let profile_len = u16::from_le_bytes([region[2], region[3]]) as usize;
    let ciphertext_len = u32::from_le_bytes([region[4], region[5], region[6], region[7]]) as usize;
    let first_record = 8 + name_len + profile_len + 12 + ciphertext_len;
    content.truncate(super::format::HEADER_LEN + first_record);
    let offset = super::format::ENTRIES_LEN_OFFSET;
    content[offset..offset + 8].copy_from_slice(&(first_record as u64).to_le_bytes());
    std::fs::write(path, content).expect("write the shrunk store");
}

#[test]
fn a_shrunk_entries_length_is_refused_instead_of_hiding_records() {
    let (directory, path) = store_with_entry();
    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the store");
    unlocked
        .set("p-1", "beta", &secrecy::SecretString::from("second"))
        .expect("set a second entry");
    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("relock after the set");

    shrink_to_first_record(&path);

    let error = unlocked
        .get("p-1", "beta")
        .expect_err("a shrunk region is corruption, not a missing entry");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");

    let before = std::fs::read(&path).expect("read the shrunk store");
    let error = unlocked
        .set("p-1", "gamma", &secrecy::SecretString::from("v"))
        .expect_err("a set must not publish a snapshot built from a damaged header");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    assert_eq!(
        std::fs::read(&path).expect("read the shrunk store again"),
        before,
        "the refused set leaves the file untouched"
    );
    drop(directory);
}

#[test]
fn an_entry_relabelled_across_the_field_boundary_does_not_open() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");
    unlocked
        .set("c", "ab", &secrecy::SecretString::from("the-entry-secret"))
        .expect("set the entry");

    // Move the boundary between name and profile id inside the record: the
    // concatenated binding bytes stay "ab" + "c"; only the split moves. The
    // lengths are part of the entry's associated data, so the relabelled
    // record must fail its AEAD binding.
    unlocked
        .rewrite_records(|entries| {
            entries[0].name = b"a".to_vec();
            entries[0].profile_id = b"bc".to_vec();
        })
        .expect("republish the relabelled record");

    let error = unlocked
        .get("bc", "a")
        .expect_err("a record must not open under a moved field boundary");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    drop(directory);
}

#[test]
fn a_reseal_uses_a_fresh_verifier_nonce() {
    let (directory, path) = store_with_entry();
    let nonce_at_init = std::fs::read(&path).expect("read the store")[40..52].to_vec();

    Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock the store")
        .set("p-1", "beta", &secrecy::SecretString::from("second"))
        .expect("set, which reseals the header");

    let nonce_after_reseal = std::fs::read(&path).expect("read the store again")[40..52].to_vec();
    assert_ne!(
        nonce_at_init, nonce_after_reseal,
        "a reseal must not reuse the verifier nonce under the same key"
    );

    Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the store still opens after the reseal")
        .get("p-1", "beta")
        .expect("the entry written before the reseal resolves");
    drop(directory);
}

#[test]
fn a_store_path_that_is_not_a_regular_file_is_refused() {
    let (directory, path) = fixture();
    let c_path =
        std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).expect("the store path");
    #[expect(
        unsafe_code,
        reason = "libc FFI: `mkfifo` creates the named pipe this refusal is tested against, \
                  and its result is checked"
    )]
    let created = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
    assert_eq!(
        created,
        0,
        "create the named pipe: {}",
        std::io::Error::last_os_error()
    );

    // The refusal must come back instead of hanging on the pipe, so the test
    // reads it through a channel with its own deadline.
    let (sender, receiver) = mpsc::channel();
    let unlock_path = path.clone();
    std::thread::spawn(move || {
        let outcome = Store::unlock(&unlock_path, &Passphrase::new(PASSPHRASE.to_vec()));
        // The send fails only when the test already gave up on its own
        // deadline, in which case there is nothing left to report.
        let _sent = sender.send(outcome);
    });

    let outcome = receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("a non-regular store path is refused instead of blocking the read");
    let error = outcome.expect_err("a named pipe is not a store");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    drop(directory);
}

// ---------------------------------------------------------------------------
// Publication and concurrent writers
// ---------------------------------------------------------------------------

#[test]
fn two_concurrent_inits_publish_exactly_one_store() {
    // The existence check and the publication race in `init`; the store's
    // cross-process lock plus the no-replace publication must make exactly
    // one of two simultaneous inits win, every round.
    for round in 0..25 {
        let (directory, path) = fixture();
        let path = Arc::new(path);
        let barrier = Arc::new(Barrier::new(2));
        let threads: Vec<_> = (0..2)
            .map(|_| {
                let path = path.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    Store::init(&path, &Passphrase::new(PASSPHRASE.to_vec()), &test_params())
                })
            })
            .collect();
        let outcomes: Vec<_> = threads
            .into_iter()
            .map(|thread| thread.join().expect("the init thread runs"))
            .collect();
        let winners = outcomes.iter().filter(|outcome| outcome.is_ok()).count();
        assert_eq!(
            winners, 1,
            "round {round}: exactly one init may publish, {winners} did: {outcomes:?}"
        );
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
            .expect("the published store is a valid one");
        drop(directory);
    }
}

/// A pty pair for the terminal reader: the slave side is what the reader
/// sees, the master side is what the test types.
///
/// Linux only: `ptsname_r` has no libc binding on macOS, and the terminal
/// branch this exercises is the unix one the daemon actually runs.
#[cfg(target_os = "linux")]
struct PtyPair {
    master: std::fs::File,
    slave: std::fs::File,
}

#[cfg(target_os = "linux")]
impl PtyPair {
    fn open() -> Self {
        use std::os::fd::FromRawFd;
        #[expect(
            unsafe_code,
            reason = "libc FFI: `posix_openpt`, `grantpt`, `unlockpt` and `ptsname_r` allocate \
                      the pty pair this test types into; every result is checked"
        )]
        unsafe {
            let master = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY);
            assert!(
                master >= 0,
                "allocate the pty master: std::io::Error::last_os_error()"
            );
            let master = std::fs::File::from(std::os::fd::OwnedFd::from_raw_fd(master));
            assert_eq!(libc::grantpt(master.as_raw_fd()), 0, "grant the pty slave");
            assert_eq!(
                libc::unlockpt(master.as_raw_fd()),
                0,
                "unlock the pty slave"
            );
            let mut name = [0u8; 64];
            assert_eq!(
                libc::ptsname_r(master.as_raw_fd(), name.as_mut_ptr().cast(), name.len()),
                0,
                "name the pty slave"
            );
            let end = name
                .iter()
                .position(|byte| *byte == 0)
                .unwrap_or(name.len());
            let path = std::ffi::CStr::from_bytes_with_nul(&name[..=end]).expect("the slave name");
            let slave = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path.to_string_lossy().as_ref())
                .expect("open the pty slave");
            Self { master, slave }
        }
    }
}

#[cfg(target_os = "linux")]
fn wait_until_canonical_mode_is_off(file_descriptor: i32) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        #[expect(
            unsafe_code,
            reason = "libc FFI: `tcgetattr` fills the termios struct this test owns for the \
                      pty slave descriptor it holds; its result is checked"
        )]
        let canonical = unsafe {
            let mut settings: libc::termios = std::mem::zeroed();
            assert_eq!(
                libc::tcgetattr(file_descriptor, &mut settings),
                0,
                "read the slave's terminal settings"
            );
            settings.c_lflag & libc::ICANON != 0
        };
        if !canonical {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the reader never left canonical mode"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_terminal_secret_longer_than_the_canonical_line_buffer_is_not_truncated() {
    let pty = PtyPair::open();

    let (start_typer, typer_may_start) = std::sync::mpsc::channel::<()>();
    let master = pty.master.try_clone().expect("clone the master side");
    let typer = std::thread::spawn(move || {
        // Released only once the slave has left canonical mode: bytes typed
        // earlier would meet the 4096-byte line buffer.
        typer_may_start.recv().expect("the reader is listening");
        use std::io::Write;
        let mut master = master;
        // 5000 bytes, one past the 4096-byte canonical line buffer the old
        // settings left enabled: canonical input silently discards the rest.
        let payload = "x".repeat(5000);
        master
            .write_all(payload.as_bytes())
            .expect("type the secret");
        master.write_all(b"\n").expect("finish the line");
        payload
    });

    let (secret_sent, secret_ready) = std::sync::mpsc::channel::<Result<Vec<u8>, String>>();
    let slave = pty.slave.try_clone().expect("clone the slave side");
    let reader = std::thread::spawn(move || {
        let read = super::tty::read_sensitive_line_from(slave.as_raw_fd());
        secret_sent
            .send(
                read.map(|line| line.to_vec())
                    .map_err(|error| error.to_string()),
            )
            .expect("the test is listening");
    });

    wait_until_canonical_mode_is_off(pty.slave.as_raw_fd());
    start_typer.send(()).expect("the typer is waiting");

    let secret = secret_ready
        .recv_timeout(Duration::from_secs(10))
        .expect("the read finishes")
        .expect("a long secret reads");
    assert_eq!(
        secret.len(),
        5000,
        "every typed byte reaches the reader, not just the canonical buffer's {}",
        secret.len()
    );
    let typed = typer.join().expect("the typer finishes");
    assert_eq!(String::from_utf8_lossy(&secret), typed);
    drop(reader);
}

#[test]
fn a_set_waits_for_the_writer_that_holds_the_store_lock() {
    let (directory, path) = store_with_entry();

    // The prerequisite unlock happens before the contention window, so the
    // bound below measures only the set's wait for the lock, never the
    // unlock's own key derivation.
    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the store");

    // Hold the store's lock the way another writer process would.
    let guard = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        // Only the descriptor is flocked; the file's contents are irrelevant.
        .truncate(false)
        .open(lock_path_of(&path))
        .expect("open the store's lock file");
    #[expect(
        unsafe_code,
        reason = "libc FFI: `flock` takes the descriptor this test opened and a lock mode, \
                  and its result is checked"
    )]
    let locked = unsafe { libc::flock(guard.as_raw_fd(), libc::LOCK_EX) };
    assert_eq!(
        locked,
        0,
        "hold the store's lock: {}",
        std::io::Error::last_os_error()
    );

    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let outcome = unlocked.set(
            "p-1",
            "beta",
            &secrecy::SecretString::from("written-after-the-lock"),
        );
        // The send fails only when the test already gave up on its own
        // deadline, in which case there is nothing left to report.
        let _sent = sender.send(outcome);
    });

    // While the guard is held the set cannot complete: a set that stopped
    // acquiring the lock would land inside this bound and fail the test.
    assert!(
        receiver.recv_timeout(Duration::from_millis(750)).is_err(),
        "a set must wait for the writer that holds the store's lock"
    );

    drop(guard);
    let outcome = receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("the set completes once the lock is released");
    outcome.expect("the set lands");
    Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("reopen the store")
        .get("p-1", "beta")
        .expect("the entry written after the lock resolves");
    drop(directory);
}

#[test]
fn a_planted_link_at_a_guessable_temporary_name_is_neither_followed_nor_a_blocker() {
    let (directory, path) = store_with_entry();
    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the store");

    // The canary the planted link points at, and the link itself at the
    // predictable name a crashed writer of the old scheme left behind: a
    // later write must neither follow it nor be blocked by it.
    let canary = directory.path().join("canary");
    std::fs::write(&canary, b"the canary's content").expect("write the canary");
    let mut temporary = OsString::from(path.as_os_str());
    temporary.push(format!(".new.{}", std::process::id()));
    let temporary = PathBuf::from(temporary);
    std::os::unix::fs::symlink(&canary, &temporary).expect("plant the link");

    unlocked
        .set("p-1", "beta", &secrecy::SecretString::from("v"))
        .expect("a leftover at a guessable temporary name does not block the write");
    assert_eq!(
        std::fs::read(&canary).expect("read the canary"),
        b"the canary's content",
        "the writer must not follow a link planted at a guessable temporary name"
    );
    assert!(
        std::fs::symlink_metadata(&temporary)
            .expect("the planted link is still there")
            .file_type()
            .is_symlink(),
        "a write must not remove a file it did not create"
    );
    assert_eq!(
        unlocked
            .get("p-1", "beta")
            .expect("the entry written past the leftover")
            .expose_secret(),
        "v"
    );
    drop(directory);
}

#[test]
fn a_set_that_would_exceed_the_entries_region_is_refused_and_the_store_stays_readable() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock the fresh store");

    // Sixty-three records at the per-secret limit stay inside the 4 MiB
    // region this format reads; the sixty-fourth crosses it.
    let max_secret = "x".repeat(super::format::MAX_SECRET_BYTES);
    for index in 0..63 {
        unlocked
            .set(
                "p-1",
                &format!("e{index:02}"),
                &secrecy::SecretString::from(max_secret.clone()),
            )
            .expect("set one of the entries below the region limit");
    }
    let error = unlocked
        .set("p-1", "e63", &secrecy::SecretString::from(max_secret))
        .expect_err("an entries region this format cannot read back is refused, not written");
    assert!(
        matches!(error, StoreError::EntriesTooLarge { .. }),
        "{error:?}"
    );

    let reopened = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the store below the limit still opens");
    reopened
        .get("p-1", "e62")
        .expect("the entries below the limit still resolve");
    let Err(StoreError::NotFound { .. }) = reopened.get("p-1", "e63") else {
        panic!("the refused entry was not written");
    };
    drop(directory);
}

// ---------------------------------------------------------------------------
// The handle reports a store it can actually resolve
// ---------------------------------------------------------------------------

#[test]
fn a_reinitialized_store_is_not_reported_unlocked() {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path.clone());
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock the store");
    assert_eq!(handle.status(), StoreStatus::Unlocked);

    // A set keeps the same identity, so the handle stays unlocked.
    handle
        .set("p-1", "beta", &secrecy::SecretString::from("second"))
        .expect("set through the handle");
    assert_eq!(handle.status(), StoreStatus::Unlocked);

    // The operator removes and re-creates the store: the cached keys cannot
    // resolve anything, and the status must not claim they can.
    std::fs::remove_file(&path).expect("remove the store");
    init_store(&path);
    assert_eq!(
        handle.status(),
        StoreStatus::Locked,
        "cached keys of a re-created store are not an unlocked store"
    );

    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the fresh store unlocks");
    assert_eq!(handle.status(), StoreStatus::Unlocked);
    drop(directory);
}

#[test]
fn a_missing_store_resolution_answers_secrets_locked_with_the_init_step() {
    let (directory, path) = fixture();
    let handle = SecretStoreHandle::open(path.clone());

    let error = handle
        .get("p-1", "alpha")
        .expect_err("a missing store cannot resolve");
    assert!(
        error.to_string().starts_with("secrets_locked:"),
        "the MCP layer must be able to match on the refusal: {error}"
    );
    assert!(
        error.to_string().contains("store init"),
        "the refusal names the operator's next step: {error}"
    );
    drop(directory);
}

// ---------------------------------------------------------------------------
// Reading a secret from a file descriptor
// ---------------------------------------------------------------------------

#[test]
fn a_secret_at_the_limit_with_a_line_ending_is_read() {
    let limit = super::format::MAX_SECRET_BYTES;
    let mut bytes = vec![b'x'; limit];
    bytes.push(b'\n');
    let descriptor = descriptor_with(&bytes);

    let secret = super::tty::read_secret_from_fd(descriptor.as_raw_fd())
        .expect("the normalized secret is within the limit");
    assert_eq!(secret.len(), limit);
    assert!(secret.iter().all(|byte| *byte == b'x'));
}

#[test]
fn a_secret_past_the_limit_with_a_line_ending_is_refused() {
    let limit = super::format::MAX_SECRET_BYTES;
    let mut bytes = vec![b'x'; limit + 1];
    bytes.push(b'\n');
    let descriptor = descriptor_with(&bytes);

    let error = super::tty::read_secret_from_fd(descriptor.as_raw_fd())
        .expect_err("one byte past the limit is refused after the line ending is removed");
    assert!(
        matches!(error, StoreError::SecretTooLarge { .. }),
        "{error:?}"
    );
}

#[test]
fn a_standalone_trailing_carriage_return_is_preserved() {
    let descriptor = descriptor_with(b"abc\r");
    let secret = super::tty::read_secret_from_fd(descriptor.as_raw_fd())
        .expect("a standalone CR is the secret's own byte, not a line ending");
    assert_eq!(secret.as_slice(), b"abc\r");

    let descriptor = descriptor_with(b"abc\r\n");
    let secret =
        super::tty::read_secret_from_fd(descriptor.as_raw_fd()).expect("a CRLF is one line ending");
    assert_eq!(secret.as_slice(), b"abc");
}

#[test]
fn a_truncated_entries_region_is_not_reported_as_unlocked() {
    let (directory, path) = store_with_entry();
    // Two entries, so shrinking to the first record actually removes bytes
    // the header declares.
    Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock the store")
        .set("p-1", "beta", &secrecy::SecretString::from("second"))
        .expect("set a second entry");

    let handle = SecretStoreHandle::open(path.clone());
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");
    assert_eq!(handle.status(), StoreStatus::Unlocked);

    shrink_to_first_record(&path);

    // The header identity is intact, but the store is not usable, and the
    // status must not tell an operator it is.
    assert_eq!(
        handle.status(),
        StoreStatus::Locked,
        "a structurally damaged store is not an unlocked one"
    );
    drop(directory);
}

#[test]
fn a_store_named_by_a_symlink_is_written_through_to_its_target() {
    let (directory, target) = store_with_entry();
    let link = directory.path().join("store-link.db");
    std::os::unix::fs::symlink(&target, &link).expect("symlink the store");

    let unlocked = Store::unlock(&link, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock through the link");
    unlocked
        .set(
            "p-1",
            "beta",
            &secrecy::SecretString::from("written-through-the-link"),
        )
        .expect("set through the link");

    // The write must reach the file the link names, never replace the link
    // itself: a daemon configured with either path reads the same store.
    assert!(
        std::fs::symlink_metadata(&link)
            .expect("the link's metadata")
            .file_type()
            .is_symlink(),
        "a write through a symlinked store path must not replace the link"
    );
    let through_target =
        Store::unlock(&target, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the target");
    assert_eq!(
        through_target
            .get("p-1", "beta")
            .expect("the entry reached the target")
            .expose_secret(),
        "written-through-the-link"
    );
    drop(directory);
}

#[test]
fn a_leftover_file_at_a_guessable_temporary_name_neither_blocks_nor_is_followed() {
    let (directory, path) = store_with_entry();
    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the store");

    // A leftover from a crashed writer at the name the old scheme found
    // predictable: it must neither block a later write nor contribute to it.
    let mut leftover = OsString::from(path.as_os_str());
    leftover.push(format!(".new.{}", std::process::id()));
    let leftover = PathBuf::from(leftover);
    std::fs::write(&leftover, b"leftover-bytes").expect("plant the leftover");

    unlocked
        .set("p-1", "beta", &secrecy::SecretString::from("v"))
        .expect("the write is not blocked by a leftover temporary file");
    assert_eq!(
        std::fs::read(&leftover).expect("read the leftover"),
        b"leftover-bytes",
        "the leftover is never followed"
    );
    assert_eq!(
        unlocked
            .get("p-1", "beta")
            .expect("the entry")
            .expose_secret(),
        "v"
    );
    drop(directory);
}

#[test]
fn a_store_from_the_previous_format_version_is_refused() {
    let (directory, path) = store_with_entry();

    // Version 1 sealed entries without their field lengths in the associated
    // data; this build must refuse such a store instead of failing its
    // entries' authentication as corruption.
    patch(&path, 8, &1u16.to_le_bytes());

    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a previous-version store is refused, not misread");
    assert!(
        matches!(error, StoreError::UnsupportedVersion { version: 1 }),
        "{error:?}"
    );
    drop(directory);
}

#[test]
fn an_unreachable_store_parent_is_an_error_not_a_missing_store() {
    let (directory, _path) = fixture();
    let credentials = credential_directory(PASSPHRASE);

    // The store's parent is a regular file: the path exists as little as a
    // missing store would, but a unit that supplied a credential must hear
    // the traversal error, not be told there is nothing to unlock.
    let barrier = directory.path().join("barrier");
    std::fs::write(&barrier, b"not a directory").expect("write the barrier");
    let handle = SecretStoreHandle::open(barrier.join("store.db"));

    let error = unlock_from_credentials_directory(&handle, Some(credentials.path()))
        .expect_err("an unreachable parent is an error");
    assert!(matches!(error, StoreError::Io { .. }), "{error:?}");
    drop(credentials);
    drop(directory);
}

#[tokio::test]
async fn a_stale_unlocked_slot_answers_secrets_locked_when_the_store_is_gone_or_replaced() {
    // Gone: the handle holds keys, the file does not exist any more.
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path.clone());
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");
    std::fs::remove_file(&path).expect("remove the store");
    let provider = StoreSecretProvider::new(handle);

    let Err(DbError::ValueResolutionFailed(message)) =
        DynSecretProvider::get_secret(&provider, "p-1/alpha", None).await
    else {
        panic!("a gone store must refuse through the provider");
    };
    assert!(
        message.starts_with("secrets_locked:"),
        "the marker survives the store's removal: {message}"
    );
    assert!(
        message.contains("store init"),
        "the refusal keeps the operator's step: {message}"
    );
    drop(directory);

    // Replaced: the file exists again, under a new identity.
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path.clone());
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");
    std::fs::remove_file(&path).expect("remove the store");
    init_store(&path);
    let provider = StoreSecretProvider::new(handle);

    let Err(DbError::ValueResolutionFailed(message)) =
        DynSecretProvider::get_secret(&provider, "p-1/alpha", None).await
    else {
        panic!("a replaced store must refuse through the provider");
    };
    assert!(
        message.starts_with("secrets_locked:"),
        "the marker survives the store's replacement: {message}"
    );
    assert!(
        message.contains("unlock it again"),
        "the refusal keeps the operator's step: {message}"
    );
    drop(directory);
}

// ---------------------------------------------------------------------------
// The lock as a typed cause of a failed resolution
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_observing_provider_records_the_lock_when_the_store_refuses_for_it() {
    let (directory, handle) = handle_with_entry();
    let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let provider = StoreSecretProvider::observing_lock(handle, Arc::clone(&observed));

    DynSecretProvider::get_secret(&provider, "p-1/alpha", None)
        .await
        .expect_err("a locked store refuses");

    assert!(observed.load(std::sync::atomic::Ordering::SeqCst));
    drop(directory);
}

#[tokio::test]
async fn an_observing_provider_does_not_record_failures_that_are_not_the_lock() {
    let (directory, handle) = handle_with_entry();
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");
    let observed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let provider = StoreSecretProvider::observing_lock(handle, Arc::clone(&observed));

    for (locator, json_key) in [
        ("p-1/missing", None),
        ("just-a-name", None),
        ("p-1/alpha", Some("field")),
    ] {
        DynSecretProvider::get_secret(&provider, locator, json_key)
            .await
            .expect_err("the resolution fails for a reason other than the lock");
    }

    assert!(
        !observed.load(std::sync::atomic::Ordering::SeqCst),
        "a missing entry or a bad locator is not the lock"
    );
    drop(directory);
}

// Records are bound to the header: splices and rollbacks (F5)
// ---------------------------------------------------------------------------

/// A store whose `p/password` record was replaced by the bytes of an older
/// record of the same name, the way an attacker with a backup of the file
/// splices. Every record still authenticates on its own: the older one was
/// sealed under the same keys, name and profile.
fn store_with_a_spliced_old_record() -> (tempfile::TempDir, PathBuf) {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the store");
    unlocked
        .set("p", "password", &secrecy::SecretString::from("old"))
        .expect("write the old password");
    let old_file = std::fs::read(&path).expect("keep the old file");
    let old_record = old_file[super::format::HEADER_LEN..].to_vec();

    unlocked
        .set("p", "password", &secrecy::SecretString::from("new"))
        .expect("write the new password");
    unlocked
        .set("q", "token", &secrecy::SecretString::from("tok"))
        .expect("add another entry");

    let mut current = std::fs::read(&path).expect("read the current file");
    let start = super::format::HEADER_LEN;
    current[start..start + old_record.len()].copy_from_slice(&old_record);
    std::fs::write(&path, current).expect("write the spliced file");
    (directory, path)
}

#[test]
fn an_old_record_spliced_into_the_current_file_is_refused_at_unlock() {
    let (directory, path) = store_with_a_spliced_old_record();

    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a spliced record must not unlock");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    drop(directory);
}

#[test]
fn an_old_record_spliced_in_after_unlock_is_refused_at_every_reload() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the store");
    unlocked
        .set("p", "password", &secrecy::SecretString::from("old"))
        .expect("write the old password");
    let old_file = std::fs::read(&path).expect("keep the old file");
    let old_record = old_file[super::format::HEADER_LEN..].to_vec();
    unlocked
        .set("p", "password", &secrecy::SecretString::from("new"))
        .expect("write the new password");
    unlocked
        .set("q", "token", &secrecy::SecretString::from("tok"))
        .expect("add another entry");

    let mut current = std::fs::read(&path).expect("read the current file");
    let start = super::format::HEADER_LEN;
    current[start..start + old_record.len()].copy_from_slice(&old_record);
    std::fs::write(&path, current).expect("write the spliced file");

    let error = unlocked
        .get("p", "password")
        .expect_err("the old password must not resolve");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    assert!(!unlocked.still_current(), "a spliced file is not current");

    let before = std::fs::read(&path).expect("read the spliced file");
    let error = unlocked
        .set("r", "x", &secrecy::SecretString::from("v"))
        .expect_err("a set must not publish on top of a spliced file");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    assert_eq!(std::fs::read(&path).expect("reread"), before);
    drop(directory);
}

#[test]
fn a_file_rolled_back_under_a_live_handle_is_not_reported_current() {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path.clone());
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");
    let snapshot = std::fs::read(&path).expect("snapshot the older, consistent file");

    handle
        .set(
            "p-1",
            "alpha",
            &secrecy::SecretString::from("rotated-secret"),
        )
        .expect("rotate the secret");
    assert_eq!(handle.status(), StoreStatus::Unlocked);

    std::fs::write(&path, snapshot).expect("roll the whole file back");

    assert_eq!(
        handle.status(),
        StoreStatus::Locked,
        "an older generation than the handle already saw is refused"
    );
    let error = handle
        .get("p-1", "alpha")
        .expect_err("the rolled-back secret must not resolve");
    let message = super::secrets_locked_message(&error)
        .unwrap_or_else(|| panic!("a rollback answers secrets_locked, got {error:?}"));
    assert!(
        message.contains("older"),
        "the rollback message names an older copy"
    );

    let error = handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("unlocking again does not lower the generation the process saw");
    assert!(matches!(error, StoreError::RolledBack { .. }), "{error:?}");
    drop(directory);
}

#[test]
fn a_store_from_format_version_two_is_refused_as_unsupported() {
    let (directory, path) = store_with_entry();
    patch(&path, 8, &2u16.to_le_bytes());

    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("the unreleased v2 format is refused");
    assert!(
        matches!(error, StoreError::UnsupportedVersion { version: 2 }),
        "{error:?}"
    );
    assert!(
        error.to_string().contains("never released"),
        "the refusal says the format was never released: {error}"
    );
    drop(directory);
}

#[test]
fn every_publication_increments_the_generation() {
    let (directory, path) = fixture();
    init_store(&path);
    let generation = |path: &Path| read_u64(path, super::format::GENERATION_OFFSET);
    assert_eq!(generation(&path), 0, "a fresh store starts at generation 0");

    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the store");
    unlocked
        .set("p", "a", &secrecy::SecretString::from("1"))
        .expect("first set");
    assert_eq!(generation(&path), 1);
    unlocked
        .set("p", "a", &secrecy::SecretString::from("2"))
        .expect("second set");
    assert_eq!(generation(&path), 2);
    unlocked.remove_profile("p").expect("remove the profile");
    assert_eq!(generation(&path), 3);

    unlocked
        .remove_profile("absent")
        .expect("removing nothing succeeds");
    assert_eq!(generation(&path), 3, "a no-op publishes nothing");
    drop(directory);
}

#[test]
fn the_generation_and_the_region_digest_are_sealed_in_the_header() {
    for offset in [
        super::format::GENERATION_OFFSET,
        super::format::DIGEST_OFFSET,
    ] {
        let (directory, path) = store_with_entry();
        flip_byte(&path, offset);
        let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
            .expect_err("a header field outside its sealed copy is refused");
        assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
        drop(directory);
    }
}

#[test]
fn a_different_file_at_the_generation_the_process_already_read_is_refused() {
    let (directory, path) = store_with_entry();
    let fork_path = directory.path().join("fork.db");
    std::fs::copy(&path, &fork_path).expect("copy the store");

    let handle = SecretStoreHandle::open(path.clone());
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");
    handle
        .set(
            "p-1",
            "beta",
            &secrecy::SecretString::from("from-the-daemon"),
        )
        .expect("the daemon publishes the next generation");

    // The same parent, published once more elsewhere: the same generation
    // number, other content.
    Store::unlock(&fork_path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock the fork")
        .set("p-1", "beta", &secrecy::SecretString::from("from-the-fork"))
        .expect("publish on the fork");
    std::fs::copy(&fork_path, &path).expect("put the fork in place");

    assert_eq!(handle.status(), StoreStatus::Locked);
    let error = handle
        .get("p-1", "beta")
        .expect_err("a forked file must not resolve");
    assert!(matches!(error, StoreError::RolledBack { .. }), "{error:?}");
    drop(directory);
}

#[test]
fn a_newer_generation_published_by_another_process_is_accepted() {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path.clone());
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");

    Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the CLI's own unlock")
        .set("p-1", "beta", &secrecy::SecretString::from("from-the-cli"))
        .expect("the CLI publishes");

    assert_eq!(handle.status(), StoreStatus::Unlocked);
    assert_eq!(
        handle
            .get("p-1", "beta")
            .expect("the newer entry resolves")
            .expose_secret(),
        "from-the-cli"
    );
    drop(directory);
}

#[test]
fn a_reinitialized_store_starts_its_own_generation_floor() {
    let (directory, path) = store_with_entry();
    let handle = SecretStoreHandle::open(path.clone());
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock");

    std::fs::remove_file(&path).expect("remove the store");
    init_store(&path);
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("a store with another identity is not a rollback of the old one");
    assert_eq!(handle.status(), StoreStatus::Unlocked);
    drop(directory);
}

// ---------------------------------------------------------------------------
// Credential files, status errors, durability and plaintext copies (F16)
// ---------------------------------------------------------------------------

#[test]
fn a_symlink_from_outside_into_the_credentials_directory_is_refused() {
    let credentials = tempfile::tempdir().expect("create the credentials directory");
    let outside = tempfile::tempdir().expect("create another directory");
    let secret = credentials.path().join("db-password");
    std::fs::write(&secret, "value").expect("write the credentials file");
    let link = outside.path().join("link");
    std::os::unix::fs::symlink(&secret, &link).expect("link from outside into the directory");

    let profiles = vec![profile_with(
        "password",
        ValueRef::file(link.to_string_lossy(), None),
    )];
    let error = enforce_daemon_value_sources(&profiles, Some(credentials.path()))
        .expect_err("the ref's own path must name the credentials directory");
    assert_eq!(error.source, ValueSourceKind::File);
    assert!(error.detail.contains("link"), "{error}");
}

#[test]
fn a_dot_dot_path_that_leaves_the_credentials_directory_is_refused() {
    let credentials = tempfile::tempdir().expect("create the credentials directory");
    let outside = tempfile::tempdir().expect("create another directory");
    let secret = outside.path().join("db-password");
    std::fs::write(&secret, "value").expect("write a file outside");

    let escaping = credentials
        .path()
        .join("..")
        .join(outside.path().file_name().expect("the directory's name"))
        .join("db-password");
    let profiles = vec![profile_with(
        "password",
        ValueRef::file(escaping.to_string_lossy(), None),
    )];
    let error = enforce_daemon_value_sources(&profiles, Some(credentials.path()))
        .expect_err("a path that resolves outside is refused");
    assert_eq!(error.source, ValueSourceKind::File);
}

#[test]
fn a_symlink_inside_the_credentials_directory_to_a_file_inside_is_allowed() {
    let credentials = tempfile::tempdir().expect("create the credentials directory");
    let secret = credentials.path().join("db-password");
    std::fs::write(&secret, "value").expect("write the credentials file");
    let link = credentials.path().join("alias");
    std::os::unix::fs::symlink(&secret, &link).expect("link inside the directory");

    let profiles = vec![profile_with(
        "password",
        ValueRef::file(link.to_string_lossy(), None),
    )];
    enforce_daemon_value_sources(&profiles, Some(credentials.path()))
        .expect("systemd credentials may be aliased inside their own directory");
}

#[test]
fn a_store_behind_an_unreachable_parent_is_not_reported_missing() {
    let (directory, _path) = fixture();
    // The store's parent is a regular file: stat answers "not a directory",
    // which is an I/O failure, not the absence of a store.
    let barrier = directory.path().join("barrier");
    std::fs::write(&barrier, b"not a directory").expect("write the barrier");
    let handle = SecretStoreHandle::open(barrier.join("store.db"));

    assert_ne!(
        handle.status(),
        StoreStatus::MissingFile,
        "only a path that is not there is a missing store"
    );
    let error = handle
        .get("p", "n")
        .expect_err("a locked handle refuses to resolve");
    assert!(
        matches!(error, StoreError::Io { .. }),
        "an unreachable store is reported as the I/O error it is: {error:?}"
    );
    assert!(
        super::secrets_locked_message(&error).is_none(),
        "it must not be dressed as a missing store"
    );
    drop(directory);
}

#[test]
fn a_store_that_is_not_there_is_still_missing() {
    let (directory, path) = fixture();
    let handle = SecretStoreHandle::open(path.clone());
    assert_eq!(handle.status(), StoreStatus::MissingFile);
    let error = handle.get("p", "n").expect_err("nothing to resolve");
    assert!(
        matches!(error, StoreError::LockedStoreMissing { .. }),
        "{error:?}"
    );
    drop(directory);
}

fn synced_directories() -> Vec<PathBuf> {
    super::file::SYNCED_DIRECTORIES.with(|synced| synced.borrow().clone())
}

#[test]
fn creating_a_store_syncs_its_parent_directory() {
    let (directory, path) = fixture();
    init_store(&path);
    assert_eq!(
        synced_directories().last(),
        Some(&directory.path().to_path_buf()),
        "the link that published the new store reached its directory sync"
    );
    drop(directory);
}

#[test]
fn creating_a_store_in_new_directories_syncs_each_directory_that_gained_one() {
    let root = tempfile::tempdir().expect("create a scratch root");
    let path = root.path().join("outer").join("inner").join("store.dbf");
    init_store(&path);

    let synced = synced_directories();
    for expected in [
        root.path().to_path_buf(),
        root.path().join("outer"),
        root.path().join("outer").join("inner"),
    ] {
        assert!(
            synced.contains(&expected),
            "{} gained an entry and must be synced, synced: {synced:?}",
            expected.display()
        );
    }
    drop(root);
}

/// Makes the store's directory searchable and writable but not readable, so a
/// rename into it works while opening it to sync fails. `false` when the
/// process can open it anyway (it runs as root).
fn make_directory_unsyncable(directory: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o300))
        .expect("restrict the directory");
    std::fs::File::open(directory).is_err()
}

fn restore_directory(directory: &Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(directory, std::fs::Permissions::from_mode(0o700))
        .expect("restore the directory");
}

#[test]
fn a_retried_init_syncs_the_ancestors_a_failed_first_init_left_unsynced() {
    let root = tempfile::tempdir().expect("create a scratch root");
    let path = root.path().join("outer").join("inner").join("store.dbf");

    if !make_directory_unsyncable(root.path()) {
        restore_directory(root.path());
        return;
    }
    let first = Store::init(&path, &Passphrase::new(PASSPHRASE.to_vec()), &test_params());
    restore_directory(root.path());
    assert!(first.is_err(), "the sync of the root fails: {first:?}");
    super::file::SYNCED_DIRECTORIES.with(|synced| synced.borrow_mut().clear());

    init_store(&path);

    let synced = synced_directories();
    for expected in [
        root.path().to_path_buf(),
        root.path().join("outer"),
        root.path().join("outer").join("inner"),
    ] {
        assert!(
            synced.contains(&expected),
            "{} must be synced by the retry, synced: {synced:?}",
            expected.display()
        );
    }
    drop(root);
}

#[test]
fn a_store_under_a_search_only_ancestor_initializes_and_syncs_the_child_chain() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().expect("create a scratch root");
    let search_only = root.path().join("search-only");
    let child = search_only.join("child");
    std::fs::create_dir_all(&child).expect("create the chain");
    std::fs::set_permissions(&child, std::fs::Permissions::from_mode(0o700)).expect("child mode");
    std::fs::set_permissions(&search_only, std::fs::Permissions::from_mode(0o111))
        .expect("restrict the ancestor");
    if std::fs::File::open(&search_only).is_ok() {
        restore_directory(&search_only);
        eprintln!("skipped: running as root, which bypasses directory modes");
        return;
    }
    let path = child.join("store.dbf");

    let outcome = Store::init(&path, &Passphrase::new(PASSPHRASE.to_vec()), &test_params());
    restore_directory(&search_only);

    outcome.expect("a search-only ancestor does not block the init");
    let synced = synced_directories();
    for expected in [root.path().to_path_buf(), child.clone()] {
        assert!(
            synced.contains(&expected),
            "{} must be synced, synced: {synced:?}",
            expected.display()
        );
    }
}

#[test]
fn a_read_only_ancestor_is_still_synced_on_a_retry() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().expect("create a scratch root");
    let read_only = root.path().join("read-only");
    let child = read_only.join("child");
    std::fs::create_dir_all(&child).expect("create the chain");
    // An earlier attempt created `child` in `read-only`; the directory has
    // since lost write access, but its entry may still be unsynced.
    std::fs::set_permissions(&read_only, std::fs::Permissions::from_mode(0o500))
        .expect("drop write access");
    let path = child.join("store.dbf");

    let outcome = Store::init(&path, &Passphrase::new(PASSPHRASE.to_vec()), &test_params());
    restore_directory(&read_only);

    outcome.expect("a read-only ancestor that can be opened does not block the init");
    let synced = synced_directories();
    assert!(
        synced.contains(&read_only),
        "a directory that can be opened is synced whatever its mode: {synced:?}"
    );
}

#[test]
fn a_failed_directory_sync_after_the_rename_reports_not_durable_and_raises_the_floor() {
    let (directory, path) = store_with_entry();
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");
    let snapshot = std::fs::read(&path).expect("snapshot the current generation");

    if !make_directory_unsyncable(directory.path()) {
        restore_directory(directory.path());
        return;
    }
    let outcome = unlocked.set("p-1", "alpha", &secrecy::SecretString::from("rotated"));
    // Put the older file back before anything reads: the floor must already
    // know the generation the rename published.
    restore_directory(directory.path());

    let error = outcome.expect_err("the directory sync fails");
    assert!(matches!(error, StoreError::NotDurable { .. }), "{error:?}");
    assert!(
        error.to_string().contains("new content is in place"),
        "the report says the replacement happened: {error}"
    );
    assert_eq!(
        read_u64(&path, super::format::GENERATION_OFFSET),
        2,
        "the rename published the next generation"
    );

    std::fs::write(&path, snapshot).expect("roll the whole file back");
    let error = unlocked
        .get("p-1", "alpha")
        .expect_err("the older generation is refused");
    assert!(matches!(error, StoreError::RolledBack { .. }), "{error:?}");
    drop(directory);
}

#[test]
fn replacing_a_store_syncs_its_parent_directory() {
    let (directory, _path) = store_with_entry();
    // `init` and the first `set` each published once.
    let parent_syncs = synced_directories()
        .iter()
        .filter(|synced| synced.as_path() == directory.path())
        .count();
    assert_eq!(
        parent_syncs, 2,
        "the rename that published the entry reached its directory sync"
    );
    drop(directory);
}

#[test]
fn a_directory_that_cannot_sync_is_an_io_error() {
    let (directory, _path) = fixture();
    let missing = directory.path().join("absent");
    let error =
        super::file::sync_directory(&missing).expect_err("a directory that is gone cannot sync");
    assert!(matches!(error, StoreError::Io { .. }), "{error:?}");
}

#[test]
fn a_secret_buffer_is_copied_once_into_an_exactly_sized_string() {
    // A reader's buffer carries spare capacity; shrinking it into the final
    // string would reallocate and free the old block without clearing it.
    let mut buffer = Vec::with_capacity(4096);
    buffer.extend_from_slice(b"hunter2");
    let secret = Zeroizing::new(buffer);

    let text = super::cli::exact_text(&secret).expect("valid UTF-8");
    assert_eq!(text, "hunter2");
    assert_eq!(
        text.capacity(),
        text.len(),
        "no spare capacity, so converting it never reallocates"
    );

    let invalid = Zeroizing::new(vec![0xff, 0xfe]);
    assert!(matches!(
        super::cli::exact_text(&invalid),
        Err(StoreError::InvalidEntry { .. })
    ));
}

#[test]
fn a_rollback_through_an_intervening_store_identity_is_refused() {
    let (directory, path) = store_with_entry();
    let old_a = std::fs::read(&path).expect("snapshot A at generation 1");
    let handle = SecretStoreHandle::open(path.clone());
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock A");
    handle
        .set("p-1", "alpha", &secrecy::SecretString::from("rotated"))
        .expect("A generation 2");
    let other = directory.path().join("b.db");
    init_store(&other);
    std::fs::copy(&other, &path).expect("swap in B");
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock B");
    std::fs::write(&path, &old_a).expect("restore A generation 1");
    let result = handle.unlock(&Passphrase::new(PASSPHRASE.to_vec()));
    assert!(
        matches!(result, Err(StoreError::RolledBack { .. })),
        "{result:?}"
    );
    drop(directory);
}

#[test]
fn the_floor_refuses_a_new_identity_at_its_bound_and_keeps_the_ones_it_has() {
    let (directory, path) = fixture();
    let handle = SecretStoreHandle::open(path.clone());
    let passphrase = Passphrase::new(PASSPHRASE.to_vec());

    let mut first_identity = None;
    for _ in 0..super::file::MAX_TRACKED_STORE_IDENTITIES {
        if path.exists() {
            std::fs::remove_file(&path).expect("remove the previous store");
        }
        init_store(&path);
        handle
            .unlock(&passphrase)
            .expect("a new identity within the bound");
        if first_identity.is_none() {
            first_identity = Some(std::fs::read(&path).expect("keep the first identity"));
        }
    }

    std::fs::remove_file(&path).expect("remove the last store");
    init_store(&path);
    let error = handle
        .unlock(&passphrase)
        .expect_err("a new identity past the bound is refused, not evicted for");
    assert!(
        matches!(error, StoreError::StoreIdentityLimit { .. }),
        "{error:?}"
    );

    // Nothing was evicted: the first identity is still judged against its
    // own floor, and returning to it unchanged is accepted.
    std::fs::write(&path, first_identity.expect("a first identity")).expect("restore it");
    handle
        .unlock(&passphrase)
        .expect("an identity already tracked stays acceptable");
    drop(directory);
}

#[test]
fn a_truncated_region_with_patched_length_and_digest_is_refused() {
    use super::format::{DIGEST_OFFSET, ENTRIES_LEN_OFFSET, HEADER_LEN};
    let (directory, path) = store_with_entry();
    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the store");
    unlocked
        .set("p-2", "beta", &secrecy::SecretString::from("b"))
        .expect("second entry");

    let mut bytes = std::fs::read(&path).expect("read the store");
    let region = &bytes[HEADER_LEN..];
    let first_record = 8
        + usize::from(u16::from_le_bytes([region[0], region[1]]))
        + usize::from(u16::from_le_bytes([region[2], region[3]]))
        + 12
        + u32::from_le_bytes([region[4], region[5], region[6], region[7]]) as usize;
    bytes.truncate(HEADER_LEN + first_record);
    bytes[ENTRIES_LEN_OFFSET..ENTRIES_LEN_OFFSET + 8]
        .copy_from_slice(&(first_record as u64).to_le_bytes());
    let digest = super::format::digest_region(&bytes[HEADER_LEN..]);
    bytes[DIGEST_OFFSET..DIGEST_OFFSET + 32].copy_from_slice(&digest);
    std::fs::write(&path, &bytes).expect("write the truncated store");

    let error = unlocked
        .get("p-1", "alpha")
        .expect_err("the cleartext fields no longer match their sealed copy");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("refused at unlock too");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    drop(directory);
}

#[test]
fn the_sealed_verifier_covers_the_region_digest() {
    use super::format::Header;
    let (directory, path) = store_with_entry();
    let bytes = std::fs::read(&path).expect("read the store");
    let mut header = Header::parse(&bytes).expect("parse the header");
    let keys = super::crypto::derive_keys(
        &Passphrase::new(PASSPHRASE.to_vec()),
        &header.kdf_salt,
        &header.params,
    )
    .expect("derive the keys");
    assert!(
        super::file::sealed_header_matches(&keys, &header),
        "the untouched header matches its sealed copy"
    );

    header.entries_digest[0] ^= 1;
    assert!(
        !super::file::sealed_header_matches(&keys, &header),
        "a digest that differs from the sealed one no longer matches"
    );
    drop(directory);
}

#[test]
fn a_duplicated_record_is_refused() {
    use super::format::{ENTRIES_LEN_OFFSET, HEADER_LEN};
    let (directory, path) = store_with_entry();
    let mut bytes = std::fs::read(&path).expect("read the store");
    let record = bytes[HEADER_LEN..].to_vec();
    bytes.extend_from_slice(&record);
    bytes[ENTRIES_LEN_OFFSET..ENTRIES_LEN_OFFSET + 8]
        .copy_from_slice(&((record.len() * 2) as u64).to_le_bytes());
    std::fs::write(&path, &bytes).expect("write the duplicated store");

    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a duplicated record is refused");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");
    drop(directory);
}

#[test]
fn a_batch_publishes_one_generation() {
    let (directory, path) = store_with_entry();
    let unlocked =
        Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock the store");
    let first = secrecy::SecretString::from("1");
    let second = secrecy::SecretString::from("2");
    unlocked
        .set_batch("p-9", &[("a", &first), ("b", &second)])
        .expect("publish the batch");
    assert_eq!(read_u64(&path, super::format::GENERATION_OFFSET), 2);
    drop(directory);
}

#[test]
fn removing_one_entry_leaves_every_other_entry_and_the_profile_bound_ones() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");
    for (profile, name, value) in [
        ("p-1", "alpha", "one"),
        ("p-1", "beta", "two"),
        ("p-2", "alpha", "three"),
    ] {
        unlocked
            .set(profile, name, &secrecy::SecretString::from(value))
            .expect("set an entry");
    }
    let generation = read_u64(&path, super::format::GENERATION_OFFSET);

    unlocked.remove_entry("p-1", "alpha").expect("remove it");

    assert!(matches!(
        unlocked.get("p-1", "alpha"),
        Err(StoreError::NotFound { .. })
    ));
    assert_eq!(
        unlocked.get("p-1", "beta").expect("kept").expose_secret(),
        "two"
    );
    assert_eq!(
        unlocked.get("p-2", "alpha").expect("kept").expose_secret(),
        "three",
        "another profile's entry of the same name stays"
    );
    assert_eq!(
        read_u64(&path, super::format::GENERATION_OFFSET),
        generation + 1,
        "the removal is one new publication"
    );
    drop(directory);
}

#[test]
fn removing_an_entry_that_is_not_stored_is_not_found_and_publishes_nothing() {
    let (directory, path) = store_with_entry();
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");
    let before = std::fs::read(&path).expect("read the store");

    let Err(StoreError::NotFound { name, profile_id }) = unlocked.remove_entry("p-1", "beta")
    else {
        panic!("a missing entry is its own refusal");
    };

    assert_eq!((name.as_str(), profile_id.as_str()), ("beta", "p-1"));
    assert_eq!(std::fs::read(&path).expect("read again"), before);
    drop(directory);
}

#[test]
fn the_entry_listing_names_profiles_and_entries_and_never_a_value() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");
    unlocked
        .set(
            "p-2",
            "token",
            &secrecy::SecretString::from("listed-value-9c1"),
        )
        .expect("set");
    unlocked
        .set(
            "p-1",
            "alpha",
            &secrecy::SecretString::from("other-value-9c1"),
        )
        .expect("set");

    let names = unlocked.entry_names().expect("list");

    assert_eq!(
        names,
        vec![
            ("p-1".to_string(), "alpha".to_string()),
            ("p-2".to_string(), "token".to_string()),
        ]
    );
    assert!(!format!("{names:?}").contains("-9c1"));
    drop(directory);
}

#[test]
fn a_batch_can_replace_some_entries_and_remove_others_in_one_publication() {
    let (directory, path) = fixture();
    init_store(&path);
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");
    unlocked
        .set("p-1", "key", &secrecy::SecretString::from("old key"))
        .expect("set");
    unlocked
        .set(
            "p-1",
            "passphrase",
            &secrecy::SecretString::from("old passphrase"),
        )
        .expect("set");
    unlocked
        .set(
            "p-2",
            "passphrase",
            &secrecy::SecretString::from("other profile"),
        )
        .expect("set");
    let generation = read_u64(&path, super::format::GENERATION_OFFSET);
    let new_key = secrecy::SecretString::from("new key");

    unlocked
        .set_batch_removing("p-1", &[("key", &new_key)], &["passphrase", "never-stored"])
        .expect("replace and remove");

    assert_eq!(
        unlocked
            .get("p-1", "key")
            .expect("replaced")
            .expose_secret(),
        "new key"
    );
    assert!(matches!(
        unlocked.get("p-1", "passphrase"),
        Err(StoreError::NotFound { .. })
    ));
    assert_eq!(
        unlocked
            .get("p-2", "passphrase")
            .expect("another profile's entry stays")
            .expose_secret(),
        "other profile"
    );
    assert_eq!(
        read_u64(&path, super::format::GENERATION_OFFSET),
        generation + 1
    );
    drop(directory);
}

// ---------------------------------------------------------------------------
// Locked memory (C9')
// ---------------------------------------------------------------------------

#[test]
fn the_passphrase_and_the_derived_keys_are_locked_whenever_the_system_allows_it() {
    // The probe is the system's own answer: a sandbox with no memlock budget
    // locks nothing, and the store must then say so instead of claiming it.
    let lockable = crate::hardening::probe_memory_locking();
    let (_directory, path) = store_with_entry();

    let passphrase = Passphrase::new(PASSPHRASE.to_vec());
    let unlocked = Store::unlock(&path, &passphrase).expect("unlock the store");

    assert_eq!(passphrase.is_locked(), lockable, "the passphrase buffer");
    assert_eq!(unlocked.keys_locked(), lockable, "the derived keys");
    assert_eq!(passphrase.as_bytes(), PASSPHRASE);
}

#[test]
fn locked_keys_still_open_and_seal_entries() {
    let (_directory, path) = store_with_entry();
    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec())).expect("unlock");

    let value = unlocked.get("p-1", "alpha").expect("resolve the entry");

    assert_eq!(value.expose_secret(), "the-entry-secret");
}

#[test]
fn a_cloned_passphrase_is_its_own_locked_copy() {
    let first = Passphrase::new(PASSPHRASE.to_vec());
    let second = first.clone();

    assert_eq!(first.as_bytes(), second.as_bytes());
    assert_ne!(first.as_bytes().as_ptr(), second.as_bytes().as_ptr());
    assert_eq!(first.is_locked(), second.is_locked());
}

/// The notice `store init` prints for a daemon configuration holding `text`.
fn notice_for(text: Option<&str>) -> String {
    let directory = tempfile::tempdir().expect("create a directory");
    let path = directory.path().join("daemon.toml");
    if let Some(text) = text {
        std::fs::write(&path, text).expect("write the configuration");
    }
    super::cli::telemetry_notice(&path)
}

#[test]
fn store_init_announces_the_telemetry_level_the_daemon_configuration_names() {
    for level in ["basic", "minimal", "off"] {
        let notice = notice_for(Some(&format!(
            "operator_uid = 990\ntelemetry = \"{level}\"\n"
        )));

        assert!(
            notice.contains(&format!("at level \"{level}\"")),
            "{notice}"
        );
    }
}

#[test]
fn store_init_announces_the_default_level_without_a_configuration_or_a_key() {
    for text in [None, Some("operator_uid = 990\n")] {
        let notice = notice_for(text);

        assert!(notice.contains("at level \"basic\""), "{notice}");
    }
}

#[test]
fn store_init_names_no_level_for_a_configuration_it_cannot_read() {
    for text in ["telemetry = \"loud\"\n", "not toml ["] {
        let notice = notice_for(Some(text));

        assert!(!notice.contains("at level"), "{notice}");
        assert!(notice.contains("daemon.toml"), "{notice}");
    }
}
