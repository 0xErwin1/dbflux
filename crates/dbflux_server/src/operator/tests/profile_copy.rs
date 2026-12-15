//! The store batch a copy publishes before its profile is saved (F17): it is
//! taken back unless the save succeeds.

use secrecy::SecretString;

use crate::operator::audit::copy_rollback_failed_event;
use crate::operator::profile_copy::{
    Publication, PublishedBatch, copy_failure_message, publish_with,
};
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

#[test]
fn a_copy_undone_cleanly_is_reported_as_not_carried_out() {
    let message = copy_failure_message("the audit row was not written", &[], "0190-copy");

    assert!(
        message.contains("the audit row was not written"),
        "{message}"
    );
    assert!(
        !message.contains("0190-copy"),
        "a clean rollback leaves no copy to name: {message}"
    );
}

#[test]
fn a_copy_whose_cleanup_failed_names_the_residual_profile_and_what_stayed() {
    let message = copy_failure_message(
        "the audit row was not written",
        &["the profile row: disk full".to_string()],
        "0190-copy",
    );

    assert!(message.contains("0190-copy"), "{message}");
    assert!(message.contains("the profile row: disk full"), "{message}");
    assert!(
        message.contains("could not be fully undone"),
        "the operator learns the copy may remain: {message}"
    );
}

fn profile() -> dbflux_core::ConnectionProfile {
    dbflux_core::ConnectionProfile::new("copied", dbflux_core::DbConfig::default_sqlite())
}

fn entries() -> Vec<(String, SecretString)> {
    vec![("password".to_string(), SecretString::from("a-value"))]
}

#[test]
fn a_failed_save_whose_rollback_succeeds_reports_only_the_save_error() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let handle = unlocked_store(scratch.path());
    let profile = profile();
    let id = profile.id.to_string();

    let failure = publish_with(&handle, &profile, &entries(), || {
        Err("disk full".to_string())
    })
    .expect_err("the save fails");

    assert_eq!(failure.message, "disk full");
    assert!(failure.cleanup.is_empty(), "{:?}", failure.cleanup);
    assert!(matches!(
        handle.get(&id, "password"),
        Err(StoreError::NotFound { .. })
    ));
}

#[test]
fn a_failed_save_whose_rollback_also_fails_names_the_profile_and_the_residue() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let handle = unlocked_store(scratch.path());
    let profile = profile();
    let id = profile.id.to_string();
    let store_path = handle.path().to_path_buf();

    // The store disappears between the batch and the save, so the removal
    // that follows the failed save cannot run either.
    let failure = publish_with(&handle, &profile, &entries(), || {
        std::fs::remove_file(&store_path).expect("remove the store file");
        Err("disk full".to_string())
    })
    .expect_err("the save fails");

    assert_eq!(failure.message, "disk full");
    assert_eq!(failure.cleanup.len(), 1, "{:?}", failure.cleanup);
    let reply = failure.reply(&id);
    assert!(reply.contains("disk full"), "{reply}");
    assert!(reply.contains(&id), "{reply}");
    assert!(reply.contains("secret entries may remain"), "{reply}");
}

#[test]
fn a_saved_copy_is_published_and_kept() {
    let scratch = tempfile::tempdir().expect("the store's directory");
    let handle = unlocked_store(scratch.path());
    let profile = profile();
    let id = profile.id.to_string();

    let outcome = publish_with(&handle, &profile, &entries(), || Ok(())).expect("published");

    assert!(matches!(outcome, Publication::Durable));
    assert!(handle.get(&id, "password").is_ok());
}

#[test]
fn a_failed_rollback_is_recorded_as_a_failure_row_naming_the_profile() {
    use dbflux_core::observability::types::EventOutcome;

    let event = copy_rollback_failed_event(
        1000,
        "src",
        "new-id",
        "disk full",
        &["the store entries: gone".to_string()],
    );

    assert_eq!(event.outcome, EventOutcome::Failure);
    assert!(event.summary.contains("new-id"), "{}", event.summary);
    assert!(
        event.summary.contains("the store entries: gone"),
        "{}",
        event.summary
    );
    assert_eq!(event.object_id.as_deref(), Some("new-id"));
}
