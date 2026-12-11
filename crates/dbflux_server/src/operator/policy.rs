//! The profile's rules for one statement (S5): its read-only flag and its
//! environment rules, never the MCP approval queue.

use dbflux_core::{
    ConnectionProfile, DangerousQueryKind, EnvironmentDecision, EnvironmentRefusal,
    ExecutionClassification,
};
use dbflux_ipc::daemon_socket::error_code;

use super::{ChannelError, OperatorServer};

impl OperatorServer {
    /// The profile's rules for one statement, in the order the headless gate
    /// applies them: read-only, then the environment's decision, then the
    /// dangerous-query dispatcher. `Err` carries the code and a message naming
    /// the rule.
    pub(super) async fn check_profile_rules(
        &self,
        profile: &ConnectionProfile,
        classification: ExecutionClassification,
        environment: &EnvironmentDecision,
        dangerous: Option<DangerousQueryKind>,
    ) -> Result<(), ChannelError> {
        let is_mutation = classification_rank(classification)
            > classification_rank(ExecutionClassification::Read);
        let read_only = is_mutation
            && self
                .state
                .is_read_only_connection(&profile.id.to_string())
                .await;
        statement_refusal(
            &profile.name,
            classification,
            read_only,
            environment,
            dangerous,
        )
    }
}

/// The rules for one statement as a pure decision.
///
/// The operator has no way to type a confirmation or to approve a statement
/// (the protocol has no confirmation field yet; carrying one is future work),
/// so every outcome that asks a human for one refuses, exactly as the
/// headless gate refuses them for a caller with nobody to ask. The settings
/// that let the desktop skip a dangerous-query confirmation do not apply
/// here: they relax a prompt this channel cannot show.
pub(super) fn statement_refusal(
    profile_name: &str,
    classification: ExecutionClassification,
    read_only_profile: bool,
    environment: &EnvironmentDecision,
    dangerous: Option<DangerousQueryKind>,
) -> Result<(), ChannelError> {
    let is_mutation =
        classification_rank(classification) > classification_rank(ExecutionClassification::Read);
    if is_mutation && read_only_profile {
        return Err(ChannelError::new(
            error_code::READ_ONLY,
            format!("profile '{profile_name}' is read-only; the channel refuses its mutations"),
        ));
    }

    match environment {
        EnvironmentDecision::Allow => {}
        EnvironmentDecision::Warn => {
            log::warn!("Environment safety rule: running a statement that changes data");
        }
        EnvironmentDecision::ConfirmTyped => {
            return Err(ChannelError::new(
                error_code::CONFIRMATION_REQUIRED,
                "the profile's environment rules require a typed confirmation for this \
                 statement, and the operator channel has no confirmation field yet; the \
                 statement was refused",
            ));
        }
        EnvironmentDecision::RequireApproval => {
            return Err(ChannelError::new(
                error_code::CONFIRMATION_REQUIRED,
                "the profile's environment rules require approval for this statement, and the \
                 operator channel has no confirmation field yet; the statement was refused",
            ));
        }
        EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly) => {
            return Err(ChannelError::new(
                error_code::ENVIRONMENT_REFUSED,
                "the profile's environment rules refuse mutations (a read-only environment)",
            ));
        }
        EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked) => {
            return Err(ChannelError::new(
                error_code::ENVIRONMENT_REFUSED,
                "the profile's environment rules block destructive statements",
            ));
        }
    }

    if let Some(kind) = dangerous {
        return Err(ChannelError::new(
            error_code::CONFIRMATION_REQUIRED,
            format!(
                "the statement is dangerous ({}) and needs a confirmation, and the operator \
                 channel has no confirmation field yet; the statement was refused",
                kind.message()
            ),
        ));
    }
    Ok(())
}

/// A read runs under `ReadOnlyEnforcement::Required`: the database itself
/// refuses writes while it runs, because the text classifier cannot see a
/// write hidden in a function call. A driver that cannot enforce that is
/// refused for reads on this channel, naming the driver, instead of running
/// the read unguarded — the safe reading of the headless gate, which also
/// declines to pretend a restriction it cannot enforce.
pub(super) fn refuse_unenforceable_read(
    driver_id: &str,
    classification: ExecutionClassification,
    driver_enforces_read_only: bool,
) -> Result<(), ChannelError> {
    let is_read =
        classification_rank(classification) <= classification_rank(ExecutionClassification::Read);
    if is_read && !driver_enforces_read_only {
        return Err(ChannelError::new(
            error_code::READ_ONLY_UNENFORCEABLE,
            format!(
                "the driver '{driver_id}' cannot enforce read-only execution, so the operator \
                 channel does not run reads on it"
            ),
        ));
    }
    Ok(())
}

pub(super) fn environment_decision_text(decision: &EnvironmentDecision) -> &'static str {
    match decision {
        EnvironmentDecision::Allow => "allow",
        EnvironmentDecision::Warn => "warn",
        EnvironmentDecision::ConfirmTyped => "confirm_typed",
        EnvironmentDecision::RequireApproval => "require_approval",
        EnvironmentDecision::Refuse(_) => "refuse",
    }
}

/// The ranking of a classification: metadata and reads are not mutations,
/// everything above is.
pub(super) fn classification_rank(classification: ExecutionClassification) -> u8 {
    use ExecutionClassification::*;
    match classification {
        Metadata => 0,
        Read => 1,
        Write => 2,
        Destructive => 3,
        AdminSafe => 4,
        Admin => 5,
        AdminDestructive => 6,
    }
}
