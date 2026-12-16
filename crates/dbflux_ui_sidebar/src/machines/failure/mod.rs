//! The failure texts of the link wizard and of unlinking (07, 08).
//!
//! The detail of every failure is the machine-link core's own message; the
//! title and the guidance are translated copy that says what to do next. The
//! mapping is pure so each failure is tested without a window.

use dbflux_machine_link::{
    ConfirmationProblem, EnrollmentError, LinksError, PinWriteError, ScanError,
};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, record_error};

#[cfg(test)]
mod tests;

/// Records an operational failure in the audit trail, the notification
/// center and the error badge. The dialog already draws it as a banner, so no
/// toast is queued on top of its controls.
pub(crate) fn record_failure(failure: &Failure, kind: ErrorKind, cx: &mut gpui::App) {
    record_error(
        UserFacingError::new(kind, dbflux_i18n::t!(failure.title_key))
            .with_cause(failure.detail.clone()),
        cx,
    );
}

/// How a failure reads: red when something was refused or broke, amber when
/// the user can fix the cause and try again (07).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureTone {
    Danger,
    Warning,
}

/// The glyph a failure's banner leads with (07).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailureIcon {
    Alert,
    Rejected,
    Lock,
    Key,
}

/// A failure as a dialog shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Failure {
    pub(crate) title_key: &'static str,
    /// What to do next, when there is something to do.
    pub(crate) guidance_key: Option<&'static str>,
    /// The core's own message, verbatim.
    pub(crate) detail: String,
    pub(crate) tone: FailureTone,
    pub(crate) icon: FailureIcon,
    /// The sentence the banner body opens with: the core's message as a
    /// sentence, unless the banner says something else (07).
    pub(crate) lead: Option<String>,
    /// The message drawn under the input the failure is about, when the
    /// banner carries other words.
    pub(crate) field_error: Option<String>,
}

impl Failure {
    pub(crate) fn new(
        title_key: &'static str,
        guidance_key: Option<&'static str>,
        detail: String,
    ) -> Self {
        Self {
            title_key,
            guidance_key,
            lead: Some(sentence(&detail)),
            detail,
            tone: FailureTone::Danger,
            icon: FailureIcon::Alert,
            field_error: None,
        }
    }

    fn warning(mut self, icon: FailureIcon) -> Self {
        self.tone = FailureTone::Warning;
        self.icon = icon;
        self
    }

    fn icon(mut self, icon: FailureIcon) -> Self {
        self.icon = icon;
        self
    }

    /// The banner body: the lead sentence, then what to do next.
    pub(crate) fn body(&self) -> Option<String> {
        let guidance = self.guidance_key.map(|key| dbflux_i18n::t!(key));
        match (&self.lead, guidance) {
            (Some(lead), Some(guidance)) => Some(format!("{lead} {guidance}")),
            (Some(lead), None) => Some(lead.clone()),
            (None, guidance) => guidance,
        }
    }
}

/// A message as a sentence: capitalised, closed with a full stop.
fn sentence(message: &str) -> String {
    let mut characters = message.trim().chars();
    let Some(first) = characters.next() else {
        return String::new();
    };
    let mut text: String = first.to_uppercase().chain(characters).collect();
    if !text.ends_with(['.', '!', '?']) {
        text.push('.');
    }
    text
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

/// What the core's message opens with when the fingerprint was refused.
const NOT_CONFIRMED_PREFIX: &str = "the fingerprint was not confirmed: ";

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
        EnrollmentError::Scan(ScanError::TimedOut | ScanError::Unreachable) => Failure::new(
            "machines.failure.scan_failed.title",
            Some("machines.failure.scan_failed.guidance"),
            detail,
        ),
        EnrollmentError::Scan(ScanError::NoEd25519Key) => Failure::new(
            "machines.failure.no_ed25519.title",
            Some("machines.failure.no_ed25519.guidance"),
            detail,
        )
        .icon(FailureIcon::Key),
        EnrollmentError::Scan(ScanError::Spawn(_)) => Failure::new(
            "machines.failure.keyscan_missing.title",
            Some("machines.failure.keyscan_missing.guidance"),
            detail,
        ),
        // A differing fingerprint carries advice about a possible impostor;
        // text that is not a fingerprint is a typo.
        EnrollmentError::NotConfirmed(ConfirmationProblem::Differs) => {
            let mut failure = Failure::new(
                "machines.host_key.nothing_written_title",
                Some("machines.failure.not_confirmed.differs"),
                detail.clone(),
            )
            .icon(FailureIcon::Rejected);
            failure.lead = None;
            failure.field_error = Some(sentence(&detail));
            failure
        }
        EnrollmentError::NotConfirmed(ConfirmationProblem::NotAFingerprint) => {
            let mut failure = Failure::new(
                "machines.failure.not_confirmed.title",
                Some("machines.failure.not_confirmed.format"),
                detail.clone(),
            )
            .icon(FailureIcon::Rejected);
            failure.lead = Some(sentence(
                detail.strip_prefix(NOT_CONFIRMED_PREFIX).unwrap_or(&detail),
            ));
            failure
        }
        EnrollmentError::Stale => Failure::new(
            "machines.failure.stale.title",
            Some("machines.failure.stale.guidance"),
            detail,
        )
        .warning(FailureIcon::Alert),
        EnrollmentError::AlreadyEnrolled => {
            Failure::new("machines.failure.already_enrolled.title", None, detail)
                .warning(FailureIcon::Lock)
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
    let (guidance, keyring) = match error {
        PinWriteError::KeyringUnavailable | PinWriteError::Keyring(_) => {
            ("machines.failure.pin_not_saved.keyring", true)
        }
        PinWriteError::Exists | PinWriteError::Io(_) => {
            ("machines.failure.pin_not_saved.other", false)
        }
    };
    let failure = Failure::new(
        "machines.failure.pin_not_saved.title",
        Some(guidance),
        detail,
    );
    if keyring {
        failure.warning(FailureIcon::Lock)
    } else {
        failure
    }
}
