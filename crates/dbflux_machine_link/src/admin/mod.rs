//! Administering a connection that lives on a machine (11, 12): the requests
//! that remove it, replace one of its stored credentials, read its settings,
//! update them or test them, the drivers it serves, the reading of the machine's answer into the states the dialogs show, and the checks that
//! keep a value of the wrong shape from ever leaving this computer.
//!
//! The machine decides. Nothing here reads a rule about the connection from
//! anywhere but the machine's own `profile_impact` answer, and a refusal is
//! shown as the machine gave it.

use dbflux_core::CarriedFileKind;
use dbflux_ipc::daemon_socket::{
    ConfirmationChallenge, OperatorOp, OperatorReply, PendingApprovalSummary, ProfileImpact,
    ProfileSettings, ProfileUpdate, SecretKind, SecretValue, ServedDriver, StatementConfirmation,
    error_code,
};

use crate::copy::CopiedAuthProfile;

/// The request that asks what removing or replacing would touch.
pub fn impact_op(profile_id: &str) -> OperatorOp {
    OperatorOp::ProfileImpact {
        profile_id: profile_id.to_string(),
    }
}

/// The request that removes the connection. A production connection carries
/// the challenge's token and what the operator typed.
pub fn remove_op(profile_id: &str, confirmation: Option<StatementConfirmation>) -> OperatorOp {
    OperatorOp::RemoveProfile {
        profile_id: profile_id.to_string(),
        confirmation,
    }
}

/// The request that replaces one credential. The values move into zeroizing
/// strings here and are not kept anywhere else.
pub fn replace_op(
    profile_id: &str,
    kind: SecretKind,
    value: &str,
    second_value: Option<&str>,
) -> OperatorOp {
    OperatorOp::ReplaceSecret {
        profile_id: profile_id.to_string(),
        kind,
        value: SecretValue::new(value),
        second_value: second_value.map(SecretValue::new),
    }
}

/// The request that reads the settings of the connection, without any value
/// of its credentials.
pub fn read_profile_op(profile_id: &str) -> OperatorOp {
    OperatorOp::ReadProfile {
        profile_id: profile_id.to_string(),
    }
}

/// The request that replaces the settings of the connection `update.profile`
/// names.
pub fn update_op(update: ProfileUpdate) -> OperatorOp {
    OperatorOp::UpdateProfile {
        update: Box::new(update),
    }
}

/// The request that tests `settings`: of the stored connection
/// `settings.profile.id` names when `stored`, of a new one otherwise. `test_id`
/// is the caller's own name for it, for [`cancel_test_op`].
pub fn test_op(test_id: &str, stored: bool, settings: ProfileUpdate) -> OperatorOp {
    OperatorOp::TestProfile {
        test_id: test_id.to_string(),
        stored,
        settings: Box::new(settings),
    }
}

/// The request that ends a running test.
pub fn cancel_test_op(test_id: &str) -> OperatorOp {
    OperatorOp::CancelProfileTest {
        test_id: test_id.to_string(),
    }
}

/// The request that asks which drivers the machine serves.
pub fn list_drivers_op() -> OperatorOp {
    OperatorOp::ListDrivers
}

/// Why the machine did not do what was asked, or could not be asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminRefusal {
    /// Executions are waiting for a person on the connection.
    ApprovalsPending {
        pending: Vec<PendingApprovalSummary>,
    },
    /// The machine's store is locked.
    StoreLocked,
    /// The machine has no store.
    StoreNotInitialized,
    /// The machine could not write the audit row, so nothing was applied.
    AuditUnavailable { message: String },
    /// A production removal needs its name typed; the machine's challenge is
    /// there when it can be answered.
    ConfirmationRequired {
        challenge: Option<ConfirmationChallenge>,
    },
    /// The typed confirmation was turned away and its token is spent; the
    /// machine's fresh challenge is there when it can be answered.
    ConfirmationRefused {
        challenge: Option<ConfirmationChallenge>,
    },
    /// The connection does not carry the credential.
    NotCarried,
    /// The machine refused the shape of the value.
    InvalidValue { message: String },
    /// The machine has no such connection (any more).
    UnknownProfile,
    /// The machine does not serve the operation.
    NotSupported,
    /// The request never got an answer: the link is down or timed out.
    Unreachable { detail: String },
    /// Anything else the machine said.
    Other { code: String, message: String },
}

impl AdminRefusal {
    /// A failure that never reached the machine, or whose answer never came
    /// back.
    pub fn unreachable(detail: impl Into<String>) -> Self {
        Self::Unreachable {
            detail: detail.into(),
        }
    }

    fn from_error(code: &str, message: &str, challenge: Option<&ConfirmationChallenge>) -> Self {
        match code {
            error_code::SECRETS_LOCKED => Self::StoreLocked,
            error_code::STORE_NOT_INITIALIZED => Self::StoreNotInitialized,
            error_code::AUDIT_UNAVAILABLE => Self::AuditUnavailable {
                message: message.to_string(),
            },
            error_code::CONFIRMATION_REQUIRED => Self::ConfirmationRequired {
                challenge: challenge.cloned(),
            },
            error_code::CONFIRMATION_REFUSED => Self::ConfirmationRefused {
                challenge: challenge.cloned(),
            },
            error_code::SECRET_NOT_CARRIED => Self::NotCarried,
            error_code::INVALID_REQUEST => Self::InvalidValue {
                message: message.to_string(),
            },
            error_code::UNKNOWN_PROFILE => Self::UnknownProfile,
            error_code::NOT_SUPPORTED => Self::NotSupported,
            other => Self::Other {
                code: other.to_string(),
                message: message.to_string(),
            },
        }
    }

    fn from_reply(reply: &OperatorReply) -> Self {
        match reply {
            OperatorReply::Error {
                code,
                message,
                confirmation,
                ..
            } => Self::from_error(code, message, confirmation.as_ref()),
            OperatorReply::RemovalRefused { code, pending, .. }
                if code == error_code::APPROVALS_PENDING =>
            {
                Self::ApprovalsPending {
                    pending: pending.clone(),
                }
            }
            OperatorReply::RemovalRefused { code, message, .. } => Self::Other {
                code: code.clone(),
                message: message.clone(),
            },
            _ => Self::Other {
                code: "unexpected_reply".to_string(),
                message: "the machine answered with something that is not an answer to this \
                          request"
                    .to_string(),
            },
        }
    }
}

/// What the machine said to `profile_impact`.
pub fn read_impact(reply: &OperatorReply) -> Result<ProfileImpact, AdminRefusal> {
    match reply {
        OperatorReply::ProfileImpact { impact } => Ok((**impact).clone()),
        other => Err(AdminRefusal::from_reply(other)),
    }
}

/// How a removal ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RemovalResult {
    Removed {
        /// How many agents a policy still binds to the removed connection.
        agents_bound: u32,
        /// Set when the removal may not survive a crash, or left stored
        /// values behind.
        warning: Option<String>,
    },
    Refused(AdminRefusal),
}

pub fn read_removal(reply: &OperatorReply) -> RemovalResult {
    match reply {
        OperatorReply::ProfileRemoved {
            agents_bound,
            warning,
            ..
        } => RemovalResult::Removed {
            agents_bound: *agents_bound,
            warning: warning.clone(),
        },
        other => RemovalResult::Refused(AdminRefusal::from_reply(other)),
    }
}

/// How a replacement ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplacementResult {
    Replaced {
        kind: SecretKind,
        /// How many open sessions of the connection the machine closed.
        sessions_closed: u32,
        warning: Option<String>,
    },
    Refused(AdminRefusal),
}

pub fn read_replacement(reply: &OperatorReply) -> ReplacementResult {
    match reply {
        OperatorReply::SecretReplaced {
            kind,
            sessions_closed,
            warning,
            ..
        } => ReplacementResult::Replaced {
            kind: *kind,
            sessions_closed: *sessions_closed,
            warning: warning.clone(),
        },
        other => ReplacementResult::Refused(AdminRefusal::from_reply(other)),
    }
}

/// What the machine said to `read_profile`.
pub fn read_profile_settings(reply: &OperatorReply) -> Result<ProfileSettings, AdminRefusal> {
    match reply {
        OperatorReply::ProfileSettings { settings } => Ok((**settings).clone()),
        other => Err(AdminRefusal::from_reply(other)),
    }
}

/// How an update ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateResult {
    Updated {
        /// How many open sessions of the connection the machine closed.
        sessions_closed: u32,
        warning: Option<String>,
        /// What happened to the auth profile, when one was sent.
        auth_profile: Option<CopiedAuthProfile>,
    },
    Refused {
        refusal: AdminRefusal,
        /// The server file the refusal is about, when it is about one.
        file_kind: Option<CarriedFileKind>,
    },
}

pub fn read_update(reply: &OperatorReply) -> UpdateResult {
    match reply {
        OperatorReply::ProfileUpdated {
            sessions_closed,
            warning,
            auth_profile_name,
            auth_profile_added,
            ..
        } => UpdateResult::Updated {
            sessions_closed: *sessions_closed,
            warning: warning.clone(),
            auth_profile: auth_profile_name.as_ref().map(|name| CopiedAuthProfile {
                name: name.clone(),
                added: auth_profile_added.unwrap_or(false),
            }),
        },
        other => UpdateResult::Refused {
            refusal: AdminRefusal::from_reply(other),
            file_kind: match other {
                OperatorReply::Error { file_kind, .. } => *file_kind,
                _ => None,
            },
        },
    }
}

/// How a test ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TestResult {
    Succeeded {
        rtt_ms: Option<u64>,
    },
    /// The auth profile `start_sso_login` takes needs a login first.
    LoginRequired {
        auth_profile: String,
        message: String,
    },
    Failed {
        refusal: AdminRefusal,
        /// The server file the refusal is about, when it is about one.
        file_kind: Option<CarriedFileKind>,
    },
}

pub fn read_test(reply: &OperatorReply) -> TestResult {
    match reply {
        OperatorReply::ProfileTested { rtt_ms, .. } => TestResult::Succeeded { rtt_ms: *rtt_ms },
        OperatorReply::LoginRequired {
            auth_profile,
            message,
            ..
        } => TestResult::LoginRequired {
            auth_profile: auth_profile.clone(),
            message: message.clone(),
        },
        other => TestResult::Failed {
            refusal: AdminRefusal::from_reply(other),
            file_kind: match other {
                OperatorReply::Error { file_kind, .. } => *file_kind,
                _ => None,
            },
        },
    }
}

/// What the machine said to `list_drivers`.
pub fn read_drivers(reply: &OperatorReply) -> Result<Vec<ServedDriver>, AdminRefusal> {
    match reply {
        OperatorReply::Drivers { drivers } => Ok(drivers.clone()),
        other => Err(AdminRefusal::from_reply(other)),
    }
}

/// Whether what the operator typed answers the challenge: the connection's
/// name, byte for byte. The machine checks it again.
pub fn typed_name_matches(phrase: &str, typed: &str) -> bool {
    !phrase.is_empty() && phrase == typed
}

/// Why a value is not sent: its shape is one the machine would refuse. Each
/// names the field and never quotes the value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShapeProblem {
    /// Nothing was typed.
    Empty,
    /// The certificate is not PEM text.
    NotACertificate,
    /// The key is not a PEM key a TLS client can use.
    NotATlsKey,
    /// The key is not a PEM private key.
    NotAPrivateKey,
    /// A certificate is replaced together with its key.
    MissingKey,
    /// A passphrase was typed and left empty.
    EmptyPassphrase,
}

fn is_pem_block(text: &str, labels: &[&str]) -> bool {
    let trimmed = text.trim();
    labels.iter().any(|label| {
        trimmed.starts_with(&format!("-----BEGIN {label}-----"))
            && trimmed.ends_with(&format!("-----END {label}-----"))
    })
}

const TLS_KEY_LABELS: [&str; 3] = ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"];
const SSH_KEY_LABELS: [&str; 4] = [
    "OPENSSH PRIVATE KEY",
    "PRIVATE KEY",
    "RSA PRIVATE KEY",
    "EC PRIVATE KEY",
];

/// Checks a replacement on this computer, before anything is sent, with the
/// same rules the machine applies. `second` is the key of a certificate or
/// the passphrase of a private key.
pub fn check_replacement_shape(
    kind: SecretKind,
    value: &str,
    second: Option<&str>,
) -> Result<(), ShapeProblem> {
    if value.is_empty() {
        return Err(ShapeProblem::Empty);
    }
    match kind {
        SecretKind::DatabasePassword | SecretKind::TunnelPassword | SecretKind::ProxyPassword => {
            Ok(())
        }
        SecretKind::TunnelPrivateKey => {
            if !is_pem_block(value, &SSH_KEY_LABELS) {
                return Err(ShapeProblem::NotAPrivateKey);
            }
            if second.is_some_and(str::is_empty) {
                return Err(ShapeProblem::EmptyPassphrase);
            }
            Ok(())
        }
        SecretKind::TlsClientCertificate => {
            if !is_pem_block(value, &["CERTIFICATE"]) {
                return Err(ShapeProblem::NotACertificate);
            }
            match second {
                None | Some("") => Err(ShapeProblem::MissingKey),
                Some(key) if !is_pem_block(key, &TLS_KEY_LABELS) => Err(ShapeProblem::NotATlsKey),
                Some(_) => Ok(()),
            }
        }
    }
}

#[cfg(test)]
mod tests;
