//! The user-facing side of the environment safety rules.
//!
//! The GUI gates (the SQL editor, the data grid and the query builder) decide
//! with `AppState::environment_decision` and hand the outcome to
//! [`enforce_environment_rule`], so a refusal, a warning and a queued approval
//! read the same wherever the statement comes from.

use dbflux_core::{EnvironmentDecision, EnvironmentRefusal, ExecutionClassification};
use gpui::{App, Entity};
use uuid::Uuid;

use crate::app_state_entity::AppStateEntity;
use crate::toast::Toast;
use crate::user_error::{ErrorKind, UserFacingError, report_error};

/// What the gate needs to queue the operation when the rule asks for approval.
pub struct EnvironmentGateRequest<'a> {
    pub profile_id: Uuid,
    pub classification: ExecutionClassification,
    /// Tool the queued approval is filed under.
    pub tool_id: &'a str,
    /// What the approval carries; only read when the operation is queued.
    pub payload: serde_json::Value,
}

/// Applies the environment safety rule to one operation and returns whether it
/// may run now.
///
/// `warn` is false for a gate that runs after an earlier one for the same
/// operation, so a warning is shown once.
pub fn enforce_environment_rule(
    app_state: &Entity<AppStateEntity>,
    request: EnvironmentGateRequest<'_>,
    warn: bool,
    cx: &mut App,
) -> bool {
    let decision = app_state
        .read(cx)
        .environment_decision(request.profile_id, request.classification);

    match decision {
        EnvironmentDecision::Allow => true,
        EnvironmentDecision::Warn => {
            if warn {
                Toast::warning(dbflux_i18n::t!("environment_safety.warning")).push(cx);
            }
            true
        }
        EnvironmentDecision::ConfirmTyped => {
            refuse(
                dbflux_i18n::t!("environment_safety.confirmation_unavailable"),
                cx,
            );
            false
        }
        EnvironmentDecision::RequireApproval => {
            queue_for_approval(app_state, request, cx);
            false
        }
        EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly) => {
            refuse(dbflux_i18n::t!("environment_safety.refused_read_only"), cx);
            false
        }
        EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked) => {
            refuse(
                dbflux_i18n::t!("environment_safety.refused_destructive"),
                cx,
            );
            false
        }
    }
}

fn refuse(message: impl Into<String>, cx: &mut App) {
    report_error(UserFacingError::new(ErrorKind::User, message), cx);
}

#[cfg(feature = "mcp")]
fn queue_for_approval(
    app_state: &Entity<AppStateEntity>,
    request: EnvironmentGateRequest<'_>,
    cx: &mut App,
) {
    let queued = app_state.update(cx, |app, _| {
        app.request_mcp_execution(
            "user".to_string(),
            request.profile_id.to_string(),
            request.tool_id.to_string(),
            request.classification,
            request.payload,
        )
    });

    match queued {
        Ok(_) => Toast::info(dbflux_i18n::t!("environment_safety.queued")).push(cx),
        Err(error) => report_error(
            UserFacingError::new(
                ErrorKind::Driver,
                dbflux_i18n::t!(
                    "document.data.mutation.error.approval_queue_failed",
                    error = error
                ),
            ),
            cx,
        ),
    }
}

#[cfg(not(feature = "mcp"))]
fn queue_for_approval(
    _app_state: &Entity<AppStateEntity>,
    _request: EnvironmentGateRequest<'_>,
    cx: &mut App,
) {
    refuse(
        dbflux_i18n::t!("environment_safety.approval_requires_mcp"),
        cx,
    );
}
