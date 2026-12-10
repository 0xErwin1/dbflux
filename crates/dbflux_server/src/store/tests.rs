//! Every rule of the encrypted store, observed through the public API and the
//! on-disk file it writes.
//!
//! The KDF runs at a fixed, minimal cost here (`m = 8` KiB, `t = 1`, `p = 1`):
//! the point of these tests is the format and the refusals, not the calibration,
//! and the parameters travel in the file header anyway, so a store written with
//! test parameters opens with test parameters.

use std::path::{Path, PathBuf};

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

    // The last byte of the file is the entry's Poly1305 tag.
    let length = std::fs::read(&path).expect("read the store").len();
    patch(&path, length - 1, &[0x5a]);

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
    let (directory, path) = tampered_store(8, &2u16.to_le_bytes());
    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("an unknown version must be refused");
    assert!(
        matches!(error, StoreError::UnsupportedVersion { version: 2 }),
        "{error:?}"
    );

    drop(directory);

    // The entry-region length: the header carries a sealed copy of it, so a
    // mismatch is corruption, not a wrong passphrase.
    let (directory, path) = store_with_entry();
    let entries_len = read_u64(&path, 106);
    patch(&path, 106, &(entries_len + 1).to_le_bytes());
    let error = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect_err("a moved entry-region boundary must be refused");
    assert!(matches!(error, StoreError::Corrupted { .. }), "{error:?}");

    drop(directory);

    // The KDF salt: modifying it changes the derived key, which is
    // cryptographically indistinguishable from a wrong passphrase; the store
    // must still refuse rather than serve anything.
    let (directory, path) = tampered_store(24, &[0x01]);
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
fn an_entry_moved_to_another_name_does_not_open() {
    let (directory, path) = store_with_entry();

    // Record layout after the 114-byte header: name_len (2) + profile_len (2)
    // + ct_len (4), then the 5-byte name "alpha" of the single entry.
    patch(&path, 122, b"omega");

    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the passphrase is still right");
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
    Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock")
        .set("aaaa", "alpha", &secrecy::SecretString::from("v"))
        .expect("set the entry");

    // Header (114) + lengths (8) + name "alpha" (5): the profile id starts here.
    patch(&path, 127, b"bbbb");

    let unlocked = Store::unlock(&path, &Passphrase::new(PASSPHRASE.to_vec()))
        .expect("the passphrase is still right");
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

// ---------------------------------------------------------------------------
// Zeroization (C11)
// ---------------------------------------------------------------------------

#[test]
fn dropped_plaintext_buffers_are_cleared() {
    // `Zeroizing`'s drop clears whatever it wraps. Wrapping an iterator over a
    // backing array the test still owns makes the clearing observable through
    // the same path, instead of reading freed heap memory.
    let mut backing = [0x41u8; 32];
    {
        // The buffer the store would hold: a live view of secret bytes,
        // dropped without being consumed.
        let _buffer = Zeroizing::new(backing.iter_mut());
    }
    assert!(
        backing.iter().all(|byte| *byte == 0),
        "dropping the buffer must clear it"
    );

    // And the types the store carries secret material in are the zeroizing
    // ones, asserted through the type.
    fn cleared_on_drop<T: ZeroizeOnDrop>() {}
    cleared_on_drop::<Passphrase>();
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
        1,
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
        read_u64(&path, 106),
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
fn literal_and_store_refs_are_allowed_in_daemon_mode() {
    let profiles = vec![
        profile_with("host", ValueRef::literal("db.example.test")),
        profile_with(
            "password",
            ValueRef::secret(STORE_PROVIDER_ID, "p-1/alpha", None),
        ),
    ];
    enforce_daemon_value_sources(&profiles, None)
        .expect("literals and the encrypted store are the allowed sources");
}
