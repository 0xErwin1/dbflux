//! The store batch a copy publishes before its profile is saved (F17): it is
//! taken back unless the save succeeds.

use secrecy::SecretString;

use crate::operator::profile_copy::PublishedBatch;
use crate::store::{Argon2Params, Passphrase, SecretStoreHandle, Store, StoreError};

const PASSPHRASE: &[u8] = b"a passphrase for the copy tests";

fn unlocked_store(directory: &std::path::Path) -> SecretStoreHandle {
    let path = directory.join("store.db");
    Store::init(
        &path,
        &Passphrase::new(PASSPHRASE.to_vec()),
        &Argon2Params::new(8, 1, 1),
    )
    .expect("initialize the store");
    let handle = SecretStoreHandle::open(&path);
    handle
        .unlock(&Passphrase::new(PASSPHRASE.to_vec()))
        .expect("unlock the store");
    handle
}

fn publish(handle: &SecretStoreHandle, profile_id: &str) {
    let value = SecretString::from("a-value");
    handle
        .set_batch(profile_id, &[("password", &value)])
        .expect("publish the batch");
}

#[test]
fn a_batch_dropped_before_the_profile_was_saved_is_removed() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let handle = unlocked_store(scratch.path());
    publish(&handle, "copy-1");

    // Any exit that does not keep the batch — an error return, a panic that
    // unwinds, the task ending between the batch and the save — drops it.
    drop(PublishedBatch::new(&handle, "copy-1".to_string()));

    assert!(
        matches!(
            handle.get("copy-1", "password"),
            Err(StoreError::NotFound { .. })
        ),
        "the entries left with the batch"
    );
}

#[test]
fn a_batch_whose_profile_was_saved_stays() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let handle = unlocked_store(scratch.path());
    publish(&handle, "copy-2");

    PublishedBatch::new(&handle, "copy-2".to_string()).keep();

    assert!(handle.get("copy-2", "password").is_ok());
}
