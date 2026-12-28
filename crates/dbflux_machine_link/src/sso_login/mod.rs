//! What signing a machine in to AWS SSO sends and reads back.
//!
//! [`SsoLoginStart::SignedIn`] is the whole result. After
//! [`SsoLoginStart::Waiting`] the result arrives as
//! `OperatorEvent::SsoLoginFinished`, so subscribe to the events before
//! sending [`start_sso_login_op`]. The URL was checked by the machine; a
//! caller that opens a browser checks it again with
//! `dbflux_ipc::daemon_socket::is_aws_verification_url`.
//!
//! A login the machine could not audit still ends as it did. The event's
//! `audit_unavailable` says so, and for [`SsoLoginStart::SignedIn`] the notice
//! of the reply does, so send the start with
//! [`MachineLink::request_noticed`](crate::MachineLink::request_noticed).

#[cfg(test)]
mod tests;

use std::time::Duration;

use dbflux_ipc::daemon_socket::{OperatorOp, OperatorReply, SecretValue, error_code};

/// What the person opens and checks. `Debug` shows neither.
#[derive(Debug, Clone)]
pub struct SsoLoginPrompt {
    pub login_id: String,
    pub verification_url: SecretValue,
    pub user_code: SecretValue,
    /// How long the machine still waits for the approval.
    pub expires_in: Duration,
}

/// How the machine answered a start.
#[derive(Debug, Clone)]
pub enum SsoLoginStart {
    /// The person has to approve this.
    Waiting(SsoLoginPrompt),
    /// The machine is signed in already; no event follows.
    SignedIn,
}

/// Why no login is waiting for the person.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SsoLoginRefusal {
    /// The machine has no `aws` command line tool.
    AwsCliMissing,
    Other {
        code: String,
        message: String,
    },
}

pub fn start_sso_login_op(auth_profile: impl Into<String>) -> OperatorOp {
    OperatorOp::StartSsoLogin {
        auth_profile: auth_profile.into(),
    }
}

/// Cancels the login started with that auth profile; it may be sent before
/// the start is answered.
pub fn cancel_sso_login_op(auth_profile: impl Into<String>) -> OperatorOp {
    OperatorOp::CancelSsoLogin {
        auth_profile: auth_profile.into(),
    }
}

/// Reads the reply to [`start_sso_login_op`].
pub fn read_sso_login_start(reply: OperatorReply) -> Result<SsoLoginStart, SsoLoginRefusal> {
    match reply {
        OperatorReply::SsoLoginSignedIn => Ok(SsoLoginStart::SignedIn),
        OperatorReply::SsoLoginStarted {
            login_id,
            verification_url,
            user_code,
            expires_in_seconds,
        } => Ok(SsoLoginStart::Waiting(SsoLoginPrompt {
            login_id,
            verification_url,
            user_code,
            expires_in: Duration::from_secs(expires_in_seconds),
        })),
        OperatorReply::Error { code, .. } if code == error_code::AWS_CLI_MISSING => {
            Err(SsoLoginRefusal::AwsCliMissing)
        }
        OperatorReply::Error { code, message, .. } => Err(SsoLoginRefusal::Other { code, message }),
        _ => Err(SsoLoginRefusal::Other {
            code: error_code::INTERNAL.to_string(),
            message: "the machine answered with another reply".to_string(),
        }),
    }
}
