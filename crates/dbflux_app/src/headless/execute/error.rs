use dbflux_core::DbError;
use uuid::Uuid;

use super::StatementResult;

/// Why a statement was refused before it ran.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyRefusal {
    /// The profile is read-only and the statement is not a read.
    ReadOnly,
    /// The profile requires approval for writes, which a headless run cannot obtain.
    ApprovalRequired,
    /// The connection's environment rule refuses the statement.
    Environment(dbflux_core::EnvironmentRefusal),
    /// The environment rule requires a typed confirmation, which a headless
    /// run cannot give.
    EnvironmentConfirmationRequired,
    /// The environment rule requires approval, which a headless run cannot obtain.
    EnvironmentApprovalRequired,
    /// The statement needs a confirmation that was not given.
    DangerousNotConfirmed { reason: String },
    /// The statement is never allowed under the connection's settings.
    Blocked { reason: String },
}

impl std::fmt::Display for PolicyRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ReadOnly => write!(f, "the profile is read-only; only reads are allowed"),
            Self::ApprovalRequired => write!(
                f,
                "the profile requires approval for writes, which a headless run cannot obtain"
            ),
            Self::Environment(dbflux_core::EnvironmentRefusal::ReadOnly) => write!(
                f,
                "the connection's environment rule is read-only; only reads are allowed"
            ),
            Self::Environment(dbflux_core::EnvironmentRefusal::DestructiveBlocked) => write!(
                f,
                "the connection's environment rule blocks destructive operations"
            ),
            Self::EnvironmentConfirmationRequired => write!(
                f,
                "the connection's environment rule requires a typed confirmation, which a headless run cannot give"
            ),
            Self::EnvironmentApprovalRequired => write!(
                f,
                "the connection's environment rule requires approval, which a headless run cannot obtain"
            ),
            Self::DangerousNotConfirmed { reason } => {
                write!(f, "{reason}; pass --confirm-dangerous to run it")
            }
            Self::Blocked { reason } => write!(f, "{reason}"),
        }
    }
}

/// Why `execute` did not complete. The variants separate the three failure
/// families a caller maps to different exit codes: policy refusals, query
/// failures and configuration problems. `Display` carries no result data;
/// `Query::completed` holds the result rows and statement text of the
/// statements that ran, which `Debug` prints, so callers must not log `Debug`
/// output unredacted.
#[derive(Debug)]
pub enum ExecuteError {
    /// The profile has no live connection in `AppState`.
    NotConnected { profile_id: Uuid },
    /// The request holds no statement to run.
    EmptyRequest,
    /// A statement did not pass the language service's validation.
    Validation {
        statement_index: usize,
        message: String,
    },
    /// A statement was refused by policy; nothing ran.
    Policy {
        statement_index: usize,
        refusal: PolicyRefusal,
    },
    /// The script as a whole was refused by policy, as the editor refuses a
    /// multi-statement buffer; nothing ran.
    ScriptPolicy { refusal: PolicyRefusal },
    /// A statement failed in the driver. Statements before it already ran and
    /// their results are in `completed`.
    Query {
        statement_index: usize,
        source: Box<DbError>,
        completed: Vec<StatementResult>,
    },
}

impl ExecuteError {
    pub fn is_policy_refusal(&self) -> bool {
        matches!(self, Self::Policy { .. } | Self::ScriptPolicy { .. })
    }

    pub fn is_query_failure(&self) -> bool {
        matches!(self, Self::Query { .. })
    }

    pub fn is_configuration_error(&self) -> bool {
        matches!(
            self,
            Self::NotConnected { .. } | Self::EmptyRequest | Self::Validation { .. }
        )
    }

    /// Index of the statement the error concerns, when it concerns one.
    pub fn statement_index(&self) -> Option<usize> {
        match self {
            Self::Validation {
                statement_index, ..
            }
            | Self::Policy {
                statement_index, ..
            }
            | Self::Query {
                statement_index, ..
            } => Some(*statement_index),
            Self::NotConnected { .. } | Self::EmptyRequest | Self::ScriptPolicy { .. } => None,
        }
    }
}

impl std::fmt::Display for ExecuteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotConnected { profile_id } => {
                write!(f, "profile {profile_id} is not connected")
            }
            Self::EmptyRequest => write!(f, "there is no statement to run"),
            Self::Validation {
                statement_index,
                message,
            } => write!(f, "statement {}: {message}", statement_index + 1),
            Self::Policy {
                statement_index,
                refusal,
            } => write!(f, "statement {} refused: {refusal}", statement_index + 1),
            Self::ScriptPolicy { refusal } => write!(f, "script refused: {refusal}"),
            Self::Query {
                statement_index,
                source,
                ..
            } => write!(f, "statement {} failed: {source}", statement_index + 1),
        }
    }
}

impl std::error::Error for ExecuteError {}
