//! The failure texts of the link wizard and of unlinking (07, 08).
//!
//! The detail of every failure is the machine-link core's own message; the
//! title and the guidance are translated copy that says what to do next. The
//! mapping is pure so each failure is tested without a window.

use dbflux_machine_link::{
    ConfirmationProblem, EnrollmentError, LinksError, PinWriteError, ScanError,
};

#[cfg(test)]
mod tests;

/// A failure as a dialog shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Failure {
    pub(crate) title_key: &'static str,
    /// What to do next, when there is something to do.
    pub(crate) guidance_key: Option<&'static str>,
    /// The core's own message, verbatim.
    pub(crate) detail: String,
}

impl Failure {
    fn new(title_key: &'static str, guidance_key: Option<&'static str>, detail: String) -> Self {
        Self {
            title_key,
            guidance_key,
            detail,
        }
    }
}

/// The fields of the machine form.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum FormField {
    Name,
    Host,
    Port,
    User,
    IdentityFile,
    Socket,
}

/// The machine form field a refused record names.
pub(crate) fn field_of(error: &LinksError) -> Option<FormField> {
    let LinksError::Invalid(invalid) = error else {
        return None;
    };
    match invalid.field {
        "display name" => Some(FormField::Name),
        "host" => Some(FormField::Host),
        "port" => Some(FormField::Port),
        "user" => Some(FormField::User),
        "identity file" => Some(FormField::IdentityFile),
        "remote socket path" => Some(FormField::Socket),
        _ => None,
    }
}

pub(crate) fn links_failure(error: &LinksError) -> Failure {
    let detail = error.to_string();
    match error {
        LinksError::Enrollment(error) => enrollment_failure(error),
        LinksError::Invalid(_) => Failure::new("machines.failure.invalid.title", None, detail),
        LinksError::Store(_) => Failure::new(
            "machines.failure.store.title",
            Some("machines.failure.store.guidance"),
            detail,
        ),
        LinksError::UnknownMachine => {
            Failure::new("machines.failure.unknown_machine.title", None, detail)
        }
        LinksError::NotEnrolled => {
            Failure::new("machines.failure.not_enrolled.title", None, detail)
        }
        LinksError::AlreadyConnected => {
            Failure::new("machines.failure.already_connected.title", None, detail)
        }
        LinksError::Pin(error) => pin_write_failure(error, detail),
    }
}

pub(crate) fn enrollment_failure(error: &EnrollmentError) -> Failure {
    let detail = error.to_string();
    match error {
        EnrollmentError::Scan(ScanError::TimedOut) => Failure::new(
            "machines.failure.scan_failed.title",
            Some("machines.failure.scan_failed.guidance"),
            detail,
        ),
        EnrollmentError::Scan(ScanError::NoEd25519Key) => Failure::new(
            "machines.failure.no_ed25519.title",
            Some("machines.failure.no_ed25519.guidance"),
            detail,
        ),
        EnrollmentError::Scan(ScanError::Spawn(_)) => Failure::new(
            "machines.failure.keyscan_missing.title",
            Some("machines.failure.keyscan_missing.guidance"),
            detail,
        ),
        // A differing fingerprint carries advice about a possible impostor;
        // text that is not a fingerprint is a typo.
        EnrollmentError::NotConfirmed(ConfirmationProblem::Differs) => Failure::new(
            "machines.failure.not_confirmed.title",
            Some("machines.failure.not_confirmed.differs"),
            detail,
        ),
        EnrollmentError::NotConfirmed(ConfirmationProblem::NotAFingerprint) => Failure::new(
            "machines.failure.not_confirmed.title",
            Some("machines.failure.not_confirmed.format"),
            detail,
        ),
        EnrollmentError::Stale => Failure::new(
            "machines.failure.stale.title",
            Some("machines.failure.stale.guidance"),
            detail,
        ),
        EnrollmentError::AlreadyEnrolled => {
            Failure::new("machines.failure.already_enrolled.title", None, detail)
        }
        EnrollmentError::UnknownMachine => {
            Failure::new("machines.failure.unknown_machine.title", None, detail)
        }
        EnrollmentError::Pin(error) => pin_write_failure(error, detail),
        EnrollmentError::Store(_) => Failure::new(
            "machines.failure.store.title",
            Some("machines.failure.store.guidance"),
            detail,
        ),
    }
}

fn pin_write_failure(error: &PinWriteError, detail: String) -> Failure {
    let guidance = match error {
        PinWriteError::KeyringUnavailable | PinWriteError::Keyring(_) => {
            "machines.failure.pin_not_saved.keyring"
        }
        PinWriteError::Exists | PinWriteError::Io(_) => "machines.failure.pin_not_saved.other",
    };
    Failure::new(
        "machines.failure.pin_not_saved.title",
        Some(guidance),
        detail,
    )
}
