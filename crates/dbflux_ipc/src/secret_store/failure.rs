//! A store's error with its kind, so the window on the other side reacts to it
//! as it would to a local store: a denied decrypt, a taken name, and whether a
//! write may have landed all depend on it.

use dbflux_core::{DbError, FormattedError};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FailureKind {
    ConnectionFailed,
    QueryFailed,
    AuthFailed,
    LoginRequired,
    ConstraintViolation,
    PermissionDenied,
    ObjectNotFound,
    Timeout,
    NotSupported,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecretFailure {
    pub kind: FailureKind,
    pub message: String,
    pub detail: Option<String>,
    pub hint: Option<String>,
    pub code: Option<String>,
    pub retriable: bool,
}

impl SecretFailure {
    fn plain(kind: FailureKind, message: String) -> Self {
        Self {
            kind,
            message,
            detail: None,
            hint: None,
            code: None,
            retriable: false,
        }
    }

    fn formatted(kind: FailureKind, error: &FormattedError) -> Self {
        Self {
            kind,
            message: error.message.clone(),
            detail: error.detail.clone(),
            hint: error.hint.clone(),
            code: error.code.clone(),
            retriable: error.retriable,
        }
    }
}

impl From<&DbError> for SecretFailure {
    fn from(error: &DbError) -> Self {
        use FailureKind as Kind;

        match error {
            DbError::ConnectionFailed(inner) => Self::formatted(Kind::ConnectionFailed, inner),
            DbError::QueryFailed(inner) | DbError::SyntaxError(inner) => {
                Self::formatted(Kind::QueryFailed, inner)
            }
            DbError::AuthFailed(inner) => Self::formatted(Kind::AuthFailed, inner),
            DbError::ConstraintViolation(inner) => {
                Self::formatted(Kind::ConstraintViolation, inner)
            }
            DbError::PermissionDenied(inner) => Self::formatted(Kind::PermissionDenied, inner),
            DbError::ObjectNotFound(inner) => Self::formatted(Kind::ObjectNotFound, inner),
            DbError::LoginRequired { profile_name } => {
                Self::plain(Kind::LoginRequired, profile_name.clone())
            }
            DbError::Timeout => Self::plain(Kind::Timeout, error.to_string()),
            DbError::IoError(inner) => Self::plain(Kind::ConnectionFailed, inner.to_string()),
            DbError::NotSupported(message) => Self::plain(Kind::NotSupported, message.clone()),
            other => Self::plain(Kind::QueryFailed, other.to_string()),
        }
    }
}

impl From<SecretFailure> for DbError {
    fn from(failure: SecretFailure) -> Self {
        let SecretFailure {
            kind,
            message,
            detail,
            hint,
            code,
            retriable,
        } = failure;

        match kind {
            FailureKind::LoginRequired => DbError::LoginRequired {
                profile_name: message,
            },
            FailureKind::Timeout => DbError::Timeout,
            FailureKind::NotSupported => DbError::NotSupported(message),
            other => {
                let mut error = FormattedError::new(message).with_retriable(retriable);
                error.detail = detail;
                error.hint = hint;
                error.code = code;
                match other {
                    FailureKind::ConnectionFailed => DbError::ConnectionFailed(error),
                    FailureKind::AuthFailed => DbError::AuthFailed(error),
                    FailureKind::ConstraintViolation => DbError::ConstraintViolation(error),
                    FailureKind::PermissionDenied => DbError::PermissionDenied(error),
                    FailureKind::ObjectNotFound => DbError::ObjectNotFound(error),
                    _ => DbError::QueryFailed(error),
                }
            }
        }
    }
}
