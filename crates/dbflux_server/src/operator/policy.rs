//! The profile's rules for one statement (S5): its read-only flag and its
//! environment rules, never the MCP approval queue.

use dbflux_core::{
    ConnectionProfile, EnvironmentDecision, EnvironmentRefusal, ExecutionClassification,
};
use dbflux_ipc::daemon_socket::error_code;

use super::{ChannelError, OperatorServer};

impl OperatorServer {
    /// The profile's rules for one classification: read-only and environment
    /// (S5). `Err` carries the code and a message naming the rule.
    pub(super) async fn check_profile_rules(
        &self,
        profile: &ConnectionProfile,
        classification: ExecutionClassification,
        environment: &EnvironmentDecision,
    ) -> Result<(), ChannelError> {
        let is_mutation = classification_rank(classification)
            > classification_rank(ExecutionClassification::Read);
        if !is_mutation {
            return Ok(());
        }

        if self
            .state
            .is_read_only_connection(&profile.id.to_string())
            .await
        {
            return Err(ChannelError::new(
                error_code::READ_ONLY,
                format!(
                    "profile '{}' is read-only; the channel refuses its mutations",
                    profile.name
                ),
            ));
        }

        match environment {
            EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly) => Err(ChannelError::new(
                error_code::ENVIRONMENT_REFUSED,
                "the profile's environment rules refuse mutations (a read-only environment)",
            )),
            EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked) => {
                Err(ChannelError::new(
                    error_code::ENVIRONMENT_REFUSED,
                    "the profile's environment rules block destructive statements",
                ))
            }
            _ => Ok(()),
        }
    }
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
