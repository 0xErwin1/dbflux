//! The profile's rules for one statement (S5): its read-only flag and its
//! environment rules, never the MCP approval queue.

use dbflux_core::{
    ConnectionProfile, DangerousQueryKind, EnvironmentDecision, EnvironmentRefusal,
    ExecutionClassification, ReadOnlyEnforcement,
};
use dbflux_ipc::daemon_socket::error_code;

use super::{ChannelError, OperatorServer};

impl OperatorServer {
    /// What a read of this channel asks of the database while it runs.
    ///
    /// The desktop runs the user's reads without enforcement, so a function
    /// that writes works there; only a read-only connection is asked to refuse
    /// writes, and only where its driver can. On the others the rating of the
    /// text decides, as on the desktop.
    pub(super) async fn read_enforcement(
        &self,
        profile: &ConnectionProfile,
        classification: ExecutionClassification,
    ) -> ReadOnlyEnforcement {
        let reads = classification_rank(classification)
            <= classification_rank(ExecutionClassification::Read);
        let enforceable = self
            .state
            .driver_registry
            .get(&profile.driver_id())
            .is_some_and(|driver| driver.metadata().enforces_read_only());

        if reads && enforceable && self.is_read_only(profile).await {
            ReadOnlyEnforcement::Required
        } else {
            ReadOnlyEnforcement::None
        }
    }

    /// Whether the profile refuses every change: its read-only flag, or a
    /// read-only environment.
    async fn is_read_only(&self, profile: &ConnectionProfile) -> bool {
        let profile_id = profile.id.to_string();
        if self.state.is_read_only_connection(&profile_id).await {
            return true;
        }

        matches!(
            self.state
                .environment_decision(&profile_id, ExecutionClassification::Write)
                .await,
            EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly)
        )
    }

    /// What the profile's rules ask of one statement before it may run, in the
    /// order the headless gate applies them: read-only, then the environment's
    /// decision, then the dangerous-query dispatcher.
    ///
    /// `Err` is a refusal no confirmation changes. `Ok` lists what the
    /// operator must confirm (empty when nothing).
    pub(super) async fn profile_requirement(
        &self,
        profile: &ConnectionProfile,
        classification: ExecutionClassification,
        environment: &EnvironmentDecision,
        dangerous: Option<DangerousQueryKind>,
    ) -> Result<Vec<String>, ChannelError> {
        let is_mutation = classification_rank(classification)
            > classification_rank(ExecutionClassification::Read);
        let read_only = is_mutation
            && self
                .state
                .is_read_only_connection(&profile.id.to_string())
                .await;
        statement_requirement(
            &profile.name,
            classification,
            read_only,
            environment,
            dangerous,
        )
    }
}

/// The reason a dangerous statement lists, `dangerous:delete_no_where`.
fn dangerous_reason(kind: DangerousQueryKind) -> String {
    let mut reason = String::from("dangerous:");
    for (index, character) in format!("{kind:?}").chars().enumerate() {
        if character.is_ascii_uppercase() && index > 0 {
            reason.push('_');
        }
        reason.push(character.to_ascii_lowercase());
    }
    reason
}

/// The rules for one statement as a pure decision.
///
/// Refusals that no confirmation can change are errors: a read-only profile, an
/// environment that refuses mutations or destructive statements, and an
/// environment that requires an approval, which a typed confirmation never
/// replaces and the operator channel cannot grant. What is left is a list of
/// reasons the operator can confirm by typing — an environment rule of typed
/// confirmation, a dangerous statement — sorted so the same statement always
/// lists the same reasons. An empty list means the statement may run as it is.
///
/// The settings that let the desktop skip a dangerous-query confirmation do not
/// apply here: they relax a prompt this channel does not own.
pub(super) fn statement_requirement(
    profile_name: &str,
    classification: ExecutionClassification,
    read_only_profile: bool,
    environment: &EnvironmentDecision,
    dangerous: Option<DangerousQueryKind>,
) -> Result<Vec<String>, ChannelError> {
    let is_mutation =
        classification_rank(classification) > classification_rank(ExecutionClassification::Read);
    if is_mutation && read_only_profile {
        return Err(ChannelError::new(
            error_code::READ_ONLY,
            format!("profile '{profile_name}' is read-only; the channel refuses its mutations"),
        ));
    }

    let mut reasons = Vec::new();
    match environment {
        EnvironmentDecision::Allow => {}
        EnvironmentDecision::Warn => {
            log::warn!("Environment safety rule: running a statement that changes data");
        }
        EnvironmentDecision::ConfirmTyped => reasons.push("environment_confirm_typed".to_string()),
        EnvironmentDecision::RequireApproval => {
            return Err(ChannelError::new(
                error_code::CONFIRMATION_REQUIRED,
                "the profile's environment rules require approval for this statement; the \
                 operator channel does not grant approvals and a typed confirmation does not \
                 replace one, so the statement was refused",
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
        reasons.push(dangerous_reason(kind));
    }
    reasons.sort();
    reasons.dedup();
    Ok(reasons)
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
