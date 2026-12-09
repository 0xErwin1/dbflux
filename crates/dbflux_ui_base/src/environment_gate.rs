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

/// What a gate does when the rule requires approval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalStage {
    /// Use an approved item for this exact operation, or queue it.
    Request,
    /// Proceed when an approved item exists for this exact operation, without
    /// using it; queue otherwise. A later gate uses the approval.
    Peek,
    /// Let it through: a later gate for the same operation requests approval.
    Deferred,
    /// An earlier gate already used the approval.
    Granted,
}

/// What the caller does with the operation after the gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvironmentGate {
    /// Refused or queued: the operation must not run.
    Stop,
    /// It may run.
    Proceed,
    /// It may run, using an approval consumed by this gate.
    ProceedApproved,
}

impl EnvironmentGate {
    pub fn proceeds(self) -> bool {
        !matches!(self, Self::Stop)
    }
}

/// Applies the environment safety rule to one operation.
///
/// `warn` is false for a gate that runs after an earlier one for the same
/// operation, so a warning is shown once. Refusals are decided before any
/// approval is looked at, so a rule tightened after an approval wins.
pub fn enforce_environment_rule(
    app_state: &Entity<AppStateEntity>,
    request: EnvironmentGateRequest<'_>,
    warn: bool,
    stage: ApprovalStage,
    cx: &mut App,
) -> EnvironmentGate {
    let decision = app_state
        .read(cx)
        .environment_decision(request.profile_id, request.classification);

    match decision {
        EnvironmentDecision::Allow => EnvironmentGate::Proceed,
        EnvironmentDecision::Warn => {
            if warn {
                Toast::warning(dbflux_i18n::t!("environment_safety.warning")).push(cx);
            }
            EnvironmentGate::Proceed
        }
        EnvironmentDecision::ConfirmTyped => {
            refuse(
                dbflux_i18n::t!("environment_safety.confirmation_unavailable"),
                cx,
            );
            EnvironmentGate::Stop
        }
        EnvironmentDecision::RequireApproval => match stage {
            ApprovalStage::Deferred | ApprovalStage::Granted => EnvironmentGate::Proceed,
            ApprovalStage::Request => use_or_queue_approval(app_state, request, false, cx),
            ApprovalStage::Peek => use_or_queue_approval(app_state, request, true, cx),
        },
        EnvironmentDecision::Refuse(EnvironmentRefusal::ReadOnly) => {
            refuse(dbflux_i18n::t!("environment_safety.refused_read_only"), cx);
            EnvironmentGate::Stop
        }
        EnvironmentDecision::Refuse(EnvironmentRefusal::DestructiveBlocked) => {
            refuse(
                dbflux_i18n::t!("environment_safety.refused_destructive"),
                cx,
            );
            EnvironmentGate::Stop
        }
    }
}

fn refuse(message: impl Into<String>, cx: &mut App) {
    report_error(UserFacingError::new(ErrorKind::User, message), cx);
}

#[cfg(feature = "mcp")]
fn use_or_queue_approval(
    app_state: &Entity<AppStateEntity>,
    request: EnvironmentGateRequest<'_>,
    peek: bool,
    cx: &mut App,
) -> EnvironmentGate {
    let connection_id = request.profile_id.to_string();
    let found = app_state.update(cx, |app, _| {
        if peek {
            app.has_approved_mcp_execution(&connection_id, request.tool_id, &request.payload)
        } else {
            app.consume_approved_mcp_execution(
                "user".to_string(),
                connection_id.clone(),
                request.tool_id.to_string(),
                request.classification,
                request.payload.clone(),
            )
        }
    });

    match found {
        Ok(true) => return EnvironmentGate::ProceedApproved,
        Ok(false) => {}
        Err(error) => {
            report_error(
                UserFacingError::new(
                    ErrorKind::Driver,
                    dbflux_i18n::t!(
                        "document.data.mutation.error.approval_queue_failed",
                        error = error
                    ),
                ),
                cx,
            );
            return EnvironmentGate::Stop;
        }
    }

    let queued = app_state.update(cx, |app, _| {
        app.queue_environment_approval(
            connection_id,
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
    EnvironmentGate::Stop
}

#[cfg(not(feature = "mcp"))]
fn use_or_queue_approval(
    _app_state: &Entity<AppStateEntity>,
    _request: EnvironmentGateRequest<'_>,
    _peek: bool,
    cx: &mut App,
) -> EnvironmentGate {
    refuse(
        dbflux_i18n::t!("environment_safety.approval_requires_mcp"),
        cx,
    );
    EnvironmentGate::Stop
}
