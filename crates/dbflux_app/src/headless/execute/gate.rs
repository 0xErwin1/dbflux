//! The pre-run decision for one statement: the same one the code editor makes
//! (read-only profile, dangerous-query settings, language validation).

use dbflux_core::{
    ConnectedProfile, DangerousAction, DangerousQueryKind, ExecutionClassification, MutationPolicy,
    ReadOnlyReason, ValidationResult, classify_query_for_language_with_service,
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
    check_mutation_policy(connected, query).map_err(GateFailure::Policy)?;
    let cleared = check_dangerous(state, profile_id, connected, query, confirm_dangerous)
        .map_err(GateFailure::Policy)?;
    validate(connected, query).map_err(GateFailure::Validation)?;
    Ok(cleared)
}

/// Only a profile the user set read-only is enforced here; a server that
/// rejects writes reports them itself, exactly as in the editor.
fn check_mutation_policy(connected: &ConnectedProfile, query: &str) -> Result<(), PolicyRefusal> {
    let refusal = match connected.mutation_policy {
        MutationPolicy::Allowed => return Ok(()),
        MutationPolicy::ReadOnly
            if connected.read_only_reason == Some(ReadOnlyReason::ProfileSetting) =>
        {
            PolicyRefusal::ReadOnly
        }
        MutationPolicy::ReadOnly => return Ok(()),
        MutationPolicy::ApprovalRequired => PolicyRefusal::ApprovalRequired,
    };

    let classification = classify_query_for_language_with_service(
        &connected.connection.metadata().query_language,
        query,
        Some(connected.connection.language_service()),
    );

    match classification {
        ExecutionClassification::Metadata | ExecutionClassification::Read => Ok(()),
        _ => Err(refusal),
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
            dangerous: Some(kind),
            confirmed: false,
        }),
        DangerousAction::Confirm(kind) if confirm_dangerous => Ok(Cleared {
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
