use dbflux_machine_link::{
    ConfirmationProblem, EnrollmentError, InvalidRecord, LinksError, PinWriteError, ScanError,
    StoreError,
};

use super::{
    Failure, FailureIcon, FailureTone, FormField, enrollment_failure, field_of, links_failure,
};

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
    let differs = failure(EnrollmentError::NotConfirmed(ConfirmationProblem::Differs));
    let malformed = failure(EnrollmentError::NotConfirmed(
        ConfirmationProblem::NotAFingerprint,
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
    let io_failure = failure(EnrollmentError::Pin(PinWriteError::Io(
        "Permission denied (os error 13)".to_string(),
    )));

    assert_eq!(keyring.title_key, "machines.failure.pin_not_saved.title");
    assert_eq!(
        keyring.guidance_key,
        Some("machines.failure.pin_not_saved.keyring")
    );
    assert_eq!(
        io_failure.guidance_key,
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

#[test]
fn a_scan_that_finds_nothing_listening_reads_as_a_failed_scan_not_as_a_missing_key() {
    let unreachable = failure(EnrollmentError::Scan(ScanError::Unreachable));

    assert_eq!(unreachable.title_key, "machines.failure.scan_failed.title");
    assert_eq!(
        unreachable.guidance_key,
        Some("machines.failure.scan_failed.guidance")
    );
    assert_eq!(
        unreachable.body().as_deref(),
        Some(
            "No SSH server answered at that address. Check the host and the port, then try again. Nothing was saved."
        )
    );
    assert_eq!(
        (unreachable.tone, unreachable.icon),
        (FailureTone::Danger, FailureIcon::Alert)
    );
}

#[test]
fn a_banner_body_is_the_cores_message_as_a_sentence_then_the_guidance() {
    let timed_out = failure(EnrollmentError::Scan(ScanError::TimedOut));
    let missing = failure(EnrollmentError::Scan(ScanError::Spawn(
        "No such file or directory (os error 2)".to_string(),
    )));
    let no_key = failure(EnrollmentError::Scan(ScanError::NoEd25519Key));

    assert_eq!(
        timed_out.body().as_deref(),
        Some(
            "The server did not present a host key in time. Check the host and the port, then try again. Nothing was saved."
        )
    );
    assert_eq!(
        missing.body().as_deref(),
        Some(
            "Could not run ssh-keyscan: No such file or directory (os error 2). Install the OpenSSH client and try again."
        )
    );
    assert_eq!(
        no_key.body().as_deref(),
        Some(
            "The server presented no ssh-ed25519 host key, the only type the link accepts. Enable an Ed25519 HostKey in the server's sshd and try again."
        )
    );
    assert_eq!(no_key.icon, FailureIcon::Key);
}

#[test]
fn a_different_fingerprint_says_nothing_was_written_and_keeps_the_cores_message_under_the_input() {
    let differs = failure(EnrollmentError::NotConfirmed(ConfirmationProblem::Differs));

    assert_eq!(differs.title_key, "machines.host_key.nothing_written_title");
    assert_eq!(
        differs.body().as_deref(),
        Some(
            "No pin, no keyring copy and no machine record changed. Read the fingerprint on the console again; if it still differs from the one above, something other than the server is answering."
        )
    );
    assert_eq!(
        differs.field_error.as_deref(),
        Some(
            "The fingerprint was not confirmed: it differs from the fingerprint the server presented."
        )
    );
    assert_eq!(
        (differs.tone, differs.icon),
        (FailureTone::Danger, FailureIcon::Rejected)
    );
}

#[test]
fn a_malformed_fingerprint_is_explained_in_the_banner_alone() {
    let malformed = failure(EnrollmentError::NotConfirmed(
        ConfirmationProblem::NotAFingerprint,
    ));

    assert_eq!(malformed.title_key, "machines.failure.not_confirmed.title");
    assert_eq!(
        malformed.body().as_deref(),
        Some(
            "It is not a SHA256 fingerprint. Paste the whole SHA256: line that ssh-keygen printed."
        )
    );
    assert_eq!(malformed.field_error, None);
    assert_eq!(malformed.icon, FailureIcon::Rejected);
}

#[test]
fn what_the_user_can_fix_reads_amber_and_what_broke_reads_red() {
    let keyring = failure(EnrollmentError::Pin(PinWriteError::KeyringUnavailable));
    let io_failure = failure(EnrollmentError::Pin(PinWriteError::Io(
        "denied".to_string(),
    )));
    let stale = failure(EnrollmentError::Stale);
    let enrolled = failure(EnrollmentError::AlreadyEnrolled);
    let store = failure(EnrollmentError::Store(StoreError("disk full".to_string())));

    assert_eq!(
        (keyring.tone, keyring.icon),
        (FailureTone::Warning, FailureIcon::Lock)
    );
    assert_eq!(
        keyring.body().as_deref(),
        Some(
            "The OS keyring is unavailable, so a pin cannot be written with an integrity copy. Nothing was written: unlock the keyring and try again."
        )
    );
    assert_eq!(io_failure.tone, FailureTone::Danger);
    assert_eq!(
        (stale.tone, stale.icon),
        (FailureTone::Warning, FailureIcon::Alert)
    );
    assert_eq!(
        (enrolled.tone, enrolled.icon),
        (FailureTone::Warning, FailureIcon::Lock)
    );
    assert_eq!(
        enrolled.body().as_deref(),
        Some("The machine already has a pinned host key; unlink it and enroll again to rotate it.")
    );
    assert_eq!(store.tone, FailureTone::Danger);
}
