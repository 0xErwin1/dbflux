//! The pre-run decision for one statement: the same one the code editor makes
//! (read-only profile, dangerous-query settings, language validation).

use dbflux_core::{
    ConnectedProfile, DangerousAction, DangerousQueryKind, EnvironmentDecision,
    ExecutionClassification, MutationPolicy, ReadOnlyEnforcement, ReadOnlyReason, ValidationResult,
    classify_query_for_language_with_service,
};
use uuid::Uuid;

use super::PolicyRefusal;
use crate::AppState;

const REDIS_FLUSH_DISABLED: &str =
    "FLUSHALL and FLUSHDB are disabled for this connection (allow_flush is off)";

/// Why a statement cannot run.
pub(super) enum GateFailure {
    Policy(PolicyRefusal),
    Validation(String),
}

/// A statement that may run.
pub(super) struct Cleared {
    /// What the driver must enforce while the statement runs.
    pub(super) read_only: ReadOnlyEnforcement,
    /// The dangerous kind detected in the statement, whether settings allowed
    /// it or `--confirm-dangerous` did.
    pub(super) dangerous: Option<DangerousQueryKind>,
    /// True when only the explicit confirmation let it run.
    pub(super) confirmed: bool,
}

/// Decides whether `query` may run.
pub(super) fn gate_statement(
    state: &AppState,
    profile_id: Uuid,
    connected: &ConnectedProfile,
    query: &str,
    confirm_dangerous: bool,
) -> Result<Cleared, GateFailure> {
    let read_only = check_mutation_policy(connected, query).map_err(GateFailure::Policy)?;
    check_environment_rule(state, profile_id, connected, query).map_err(GateFailure::Policy)?;
    let mut cleared = check_dangerous(state, profile_id, connected, query, confirm_dangerous)
        .map_err(GateFailure::Policy)?;
    cleared.read_only = read_only;
    validate(connected, query).map_err(GateFailure::Validation)?;
    Ok(cleared)
}

/// Only a profile the user set read-only is enforced here; a server that
/// rejects writes reports them itself, exactly as in the editor.
///
/// A read admitted under a restricting policy is classified from its text,
/// which cannot see a write hidden in a function call, so the driver is asked
/// to refuse writes while it runs. A driver that cannot (see
/// `DriverMetadata::enforces_read_only`) would refuse every such read, so it
/// runs the read as the editor does, without enforcement.
fn check_mutation_policy(
    connected: &ConnectedProfile,
    query: &str,
) -> Result<ReadOnlyEnforcement, PolicyRefusal> {
    let refusal = match connected.mutation_policy {
        MutationPolicy::Allowed => return Ok(ReadOnlyEnforcement::None),
        MutationPolicy::ReadOnly
            if connected.read_only_reason == Some(ReadOnlyReason::ProfileSetting) =>
        {
            PolicyRefusal::ReadOnly
        }
        MutationPolicy::ReadOnly => return Ok(ReadOnlyEnforcement::None),
        MutationPolicy::ApprovalRequired => PolicyRefusal::ApprovalRequired,
    };

    let classification = classify_query_for_language_with_service(
        &connected.connection.metadata().query_language,
        query,
        Some(connected.connection.language_service()),
    );

    match classification {
        ExecutionClassification::Metadata | ExecutionClassification::Read
            if connected.connection.metadata().enforces_read_only() =>
        {
            Ok(ReadOnlyEnforcement::Required)
        }
        ExecutionClassification::Metadata | ExecutionClassification::Read => {
            Ok(ReadOnlyEnforcement::None)
        }
        _ => Err(refusal),
    }
}

/// Applies the environment's safety rule. There is no human to type a
/// confirmation or to approve, so those outcomes refuse; a warning only logs,
/// because nobody is watching a toast.
fn check_environment_rule(
    state: &AppState,
    profile_id: Uuid,
    connected: &ConnectedProfile,
    query: &str,
) -> Result<(), PolicyRefusal> {
    let classification = classify_query_for_language_with_service(
        &connected.connection.metadata().query_language,
        query,
        Some(connected.connection.language_service()),
    );

    match state.environment_decision(profile_id, classification) {
        EnvironmentDecision::Allow => Ok(()),
        EnvironmentDecision::Warn => {
            log::warn!("Environment safety rule: running a statement that changes data");
            Ok(())
        }
        EnvironmentDecision::ConfirmTyped => Err(PolicyRefusal::EnvironmentConfirmationRequired),
        EnvironmentDecision::RequireApproval => Err(PolicyRefusal::EnvironmentApprovalRequired),
        EnvironmentDecision::Refuse(refusal) => Err(PolicyRefusal::Environment(refusal)),
    }
}

pub(super) fn check_dangerous(
    state: &AppState,
    profile_id: Uuid,
    connected: &ConnectedProfile,
    query: &str,
    confirm_dangerous: bool,
) -> Result<Cleared, PolicyRefusal> {
    let Some(kind) = connected
        .connection
        .language_service()
        .detect_dangerous(query)
    else {
        return Ok(Cleared {
            read_only: ReadOnlyEnforcement::None,
            dangerous: None,
            confirmed: false,
        });
    };

    let effective = state.effective_settings_for_connection(Some(profile_id));
    let allow_redis_flush = effective
        .driver_values
        .get("allow_flush")
        .is_some_and(|value| value == "true");

    match DangerousAction::evaluate(
        kind,
        state.dangerous_query_suppressions().is_suppressed(kind),
        &effective,
        allow_redis_flush,
        REDIS_FLUSH_DISABLED.to_string(),
    ) {
        DangerousAction::Allow => Ok(Cleared {
            read_only: ReadOnlyEnforcement::None,
            dangerous: Some(kind),
            confirmed: false,
        }),
        DangerousAction::Confirm(kind) if confirm_dangerous => Ok(Cleared {
            read_only: ReadOnlyEnforcement::None,
            dangerous: Some(kind),
            confirmed: true,
        }),
        DangerousAction::Confirm(kind) => Err(PolicyRefusal::DangerousNotConfirmed {
            reason: kind.message().to_string(),
        }),
        DangerousAction::Block(reason) => Err(PolicyRefusal::Blocked { reason }),
    }
}

fn validate(connected: &ConnectedProfile, query: &str) -> Result<(), String> {
    match connected.connection.language_service().validate(query) {
        ValidationResult::Valid => Ok(()),
        ValidationResult::SyntaxError(diagnostic) => Err(match diagnostic.hint {
            Some(hint) => format!("{} ({hint})", diagnostic.message),
            None => diagnostic.message,
        }),
        ValidationResult::WrongLanguage { message, .. } => Err(message),
    }
}
