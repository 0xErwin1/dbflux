//! What the machine's error codes mean to the person at this computer.

use dbflux_core::{DbError, FormattedError};
use dbflux_ipc::daemon_socket::error_code;

use crate::transport::TransportError;

const MAX_MESSAGE_CHARS: usize = 400;

/// Server text goes into toasts and dialogs. The machine may be compromised,
/// so controls and bidirectional overrides cannot reach the screen.
pub fn sanitize(text: &str) -> String {
    text.chars()
        .map(|character| {
            let bidi = matches!(character, '\u{200E}' | '\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}');
            if character.is_control() || bidi {
                ' '
            } else {
                character
            }
        })
        .take(MAX_MESSAGE_CHARS)
        .collect::<String>()
        .trim()
        .to_string()
}

pub(crate) fn transport_error(machine: &str, error: TransportError) -> DbError {
    match error {
        TransportError::NotConnected(reason) => DbError::ConnectionFailed(
            FormattedError::new(format!("{machine} is not connected: {}", sanitize(&reason)))
                .with_hint("Wait for the link to reconnect, or use Connect on the machine.")
                .with_retriable(true),
        ),
        TransportError::CapabilityUnavailable(reason) => {
            DbError::NotSupported(format!("{machine} cannot do this: {}", sanitize(&reason)))
        }
        TransportError::Timeout(reason) => DbError::QueryFailed(
            FormattedError::new(format!(
                "{machine} did not answer in time: {}",
                sanitize(&reason)
            ))
            .with_hint("The statement may still be running there; cancel it or check again.")
            .with_retriable(true),
        ),
        TransportError::Failed(reason) => DbError::ConnectionFailed(
            FormattedError::new(format!(
                "The link to {machine} failed: {}",
                sanitize(&reason)
            ))
            .with_retriable(true),
        ),
    }
}

/// The error a `login_required` reply becomes.
pub(crate) fn login_required(auth_profile: &str) -> DbError {
    DbError::LoginRequired {
        profile_name: sanitize(auth_profile),
    }
}

/// The error a server error reply becomes. `message` is the server's own text.
pub(crate) fn server_error(machine: &str, code: &str, message: &str) -> DbError {
    let message = sanitize(message);
    let detail = |text: String| FormattedError::new(text).with_code(sanitize(code));

    match code {
        error_code::SECRETS_LOCKED => DbError::AuthFailed(
            detail(format!("The secret store on {machine} is locked."))
                .with_hint("Unlock it on that machine, then connect again."),
        ),
        error_code::STORE_NOT_INITIALIZED => DbError::AuthFailed(
            detail(format!(
                "The secret store on {machine} has not been set up."
            ))
            .with_hint("Initialize it on that machine first."),
        ),
        error_code::WRONG_PASSPHRASE | error_code::UNLOCK_THROTTLED => {
            DbError::AuthFailed(detail(message))
        }
        error_code::READ_ONLY => DbError::PermissionDenied(
            detail(format!(
                "{machine} refused the statement: the profile is read-only."
            ))
            .with_detail(message),
        ),
        error_code::ENVIRONMENT_REFUSED => DbError::PermissionDenied(
            detail(format!(
                "{machine} refused the statement: the profile's environment does not allow it."
            ))
            .with_detail(message),
        ),
        error_code::CONFIRMATION_REQUIRED => DbError::PermissionDenied(
            detail(format!(
                "{machine} needs a confirmation or an approval before it runs this statement."
            ))
            .with_detail(message),
        ),
        error_code::CONFIRMATION_REFUSED => DbError::PermissionDenied(
            detail(format!(
                "{machine} refused the confirmation and did not run the statement."
            ))
            .with_detail(message),
        ),
        error_code::READ_ONLY_UNENFORCEABLE => DbError::NotSupported(format!(
            "{machine} cannot run this read where the database refuses writes: {message}"
        )),
        error_code::RATE_LIMITED => DbError::QueryFailed(
            detail(format!("{machine} is receiving requests too fast."))
                .with_hint("Wait a moment and try again.")
                .with_retriable(true),
        ),
        error_code::TOO_MANY_STATEMENTS | error_code::TOO_MANY_SESSIONS => DbError::QueryFailed(
            detail(format!("{machine} is at its limit of open work: {message}"))
                .with_hint("Close a session or wait for a statement to finish.")
                .with_retriable(true),
        ),
        error_code::RESPONSE_TOO_LARGE => DbError::QueryFailed(
            detail(format!("The answer from {machine} was too large to send."))
                .with_hint("Ask for something narrower: one database, one table or fewer columns."),
        ),
        error_code::CURSOR_NOT_FOUND => DbError::QueryFailed(
            detail(format!(
                "The rest of this result is no longer available on {machine}."
            ))
            .with_hint("A newer statement replaced it or it expired. Run the statement again."),
        ),
        error_code::SESSION_NOT_FOUND => DbError::ConnectionFailed(
            detail(format!("The session on {machine} ended."))
                .with_hint("Disconnect and connect again.")
                .with_retriable(true),
        ),
        error_code::UNKNOWN_PROFILE => DbError::InvalidProfile(format!(
            "{machine} no longer has this profile; refresh the machine's connections."
        )),
        error_code::DRIVER_UNAVAILABLE => DbError::NotSupported(format!(
            "{machine} cannot run this profile's driver: {message}"
        )),
        error_code::CONNECT_FAILED => {
            DbError::ConnectionFailed(detail(format!("{machine} could not connect: {message}")))
        }
        error_code::OBJECT_NOT_FOUND => DbError::ObjectNotFound(detail(message)),
        error_code::NOT_SUPPORTED => DbError::NotSupported(message),
        error_code::INVALID_REQUEST => DbError::QueryFailed(detail(message)),
        _ => DbError::QueryFailed(detail(format!("{machine}: {message}"))),
    }
}

#[cfg(test)]
mod tests;
