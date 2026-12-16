use dbflux_machine_link::{
    EnrollmentError, InvalidRecord, LinksError, PinWriteError, ScanError, StoreError,
};

use super::{Failure, FormField, enrollment_failure, field_of, links_failure};

fn failure(error: EnrollmentError) -> Failure {
    enrollment_failure(&error)
}

#[test]
fn a_scan_that_times_out_keeps_the_cores_message_and_says_nothing_was_saved() {
    let failure = failure(EnrollmentError::Scan(ScanError::TimedOut));

    assert_eq!(failure.title_key, "machines.failure.scan_failed.title");
    assert_eq!(
        failure.detail,
        "the server did not present a host key in time"
    );
    assert_eq!(
        failure.guidance_key,
        Some("machines.failure.scan_failed.guidance")
    );
}

#[test]
fn a_server_without_an_ed25519_key_points_at_its_sshd() {
    let failure = failure(EnrollmentError::Scan(ScanError::NoEd25519Key));

    assert_eq!(failure.title_key, "machines.failure.no_ed25519.title");
    assert!(failure.detail.contains("ssh-ed25519"));
}

#[test]
fn a_missing_keyscan_asks_for_the_openssh_client() {
    let failure = failure(EnrollmentError::Scan(ScanError::Spawn(
        "No such file or directory (os error 2)".to_string(),
    )));

    assert_eq!(failure.title_key, "machines.failure.keyscan_missing.title");
    assert_eq!(
        failure.detail,
        "could not run ssh-keyscan: No such file or directory (os error 2)"
    );
}

#[test]
fn a_different_fingerprint_and_a_malformed_one_have_their_own_guidance() {
    let differs = failure(EnrollmentError::NotConfirmed(
        "it differs from the fingerprint the server presented",
    ));
    let malformed = failure(EnrollmentError::NotConfirmed(
        "it is not a SHA256 fingerprint",
    ));

    assert_eq!(
        differs.guidance_key,
        Some("machines.failure.not_confirmed.differs")
    );
    assert_eq!(
        malformed.guidance_key,
        Some("machines.failure.not_confirmed.format")
    );
    assert_eq!(
        differs.detail,
        "the fingerprint was not confirmed: it differs from the fingerprint the server presented"
    );
}

#[test]
fn a_pin_that_cannot_be_written_says_so_and_a_locked_keyring_says_how_to_fix_it() {
    let keyring = failure(EnrollmentError::Pin(PinWriteError::KeyringUnavailable));
    let io = failure(EnrollmentError::Pin(PinWriteError::Io(
        "Permission denied (os error 13)".to_string(),
    )));

    assert_eq!(keyring.title_key, "machines.failure.pin_not_saved.title");
    assert_eq!(
        keyring.guidance_key,
        Some("machines.failure.pin_not_saved.keyring")
    );
    assert_eq!(
        io.guidance_key,
        Some("machines.failure.pin_not_saved.other")
    );
}

#[test]
fn the_remaining_enrollment_errors_keep_their_messages() {
    let stale = failure(EnrollmentError::Stale);
    let enrolled = failure(EnrollmentError::AlreadyEnrolled);
    let store = failure(EnrollmentError::Store(StoreError("disk full".to_string())));
    let unknown = failure(EnrollmentError::UnknownMachine);

    assert_eq!(stale.title_key, "machines.failure.stale.title");
    assert_eq!(
        enrolled.title_key,
        "machines.failure.already_enrolled.title"
    );
    assert_eq!(store.detail, "machine store: disk full");
    assert_eq!(unknown.title_key, "machines.failure.unknown_machine.title");
}

#[test]
fn a_refused_field_is_shown_under_that_field_with_the_records_own_message() {
    let error = LinksError::Invalid(InvalidRecord {
        field: "identity file",
        reason: "must be an absolute path",
    });

    let failure = links_failure(&error);

    assert_eq!(
        failure.detail,
        "the machine's identity file: must be an absolute path"
    );
    assert_eq!(field_of(&error), Some(FormField::IdentityFile));
}

#[test]
fn every_record_field_maps_to_a_form_field() {
    let fields = [
        ("display name", FormField::Name),
        ("host", FormField::Host),
        ("port", FormField::Port),
        ("user", FormField::User),
        ("identity file", FormField::IdentityFile),
        ("remote socket path", FormField::Socket),
    ];

    for (field, expected) in fields {
        let error = LinksError::Invalid(InvalidRecord { field, reason: "x" });

        assert_eq!(field_of(&error), Some(expected), "{field}");
    }
    assert_eq!(field_of(&LinksError::UnknownMachine), None);
}

#[test]
fn an_unlink_failure_keeps_the_stores_message() {
    let failure = links_failure(&LinksError::Store(StoreError(
        "database is locked".to_string(),
    )));

    assert_eq!(failure.detail, "machine store: database is locked");
}
