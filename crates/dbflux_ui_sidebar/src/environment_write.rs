//! The environment safety rule for sidebar actions that change the server
//! (drops and root-section item actions), applied at the last step before the
//! driver call.

use dbflux_core::{EnvironmentDecision, EnvironmentRule, ExecutionClassification};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::environment_gate::{
    ApprovalStage, EnvironmentGate, EnvironmentGateRequest, enforce_environment_rule,
    report_unconfirmed, rule_label,
};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::{App, Entity};
use uuid::Uuid;

/// Whether the connection's environment rule lets an operation of
/// `classification` run. A refused operation has already been reported.
///
/// These actions have no typed dialog and no approval queue, so a
/// `ConfirmTyped` or `RequireApproval` rule refuses (fail closed).
pub(crate) fn environment_allows(
    app_state: &Entity<AppStateEntity>,
    profile_id: Uuid,
    classification: ExecutionClassification,
    subject: &str,
    cx: &mut App,
) -> bool {
    if matches!(
        app_state
            .read(cx)
            .environment_decision(profile_id, classification),
        EnvironmentDecision::RequireApproval
    ) {
        let environment = app_state
            .read(cx)
            .environment_audit(profile_id, Some(classification));
        report_error(
            UserFacingError::new(
                ErrorKind::User,
                dbflux_i18n::t!("environment_safety.not_run_title"),
            )
            .with_suggested_action(dbflux_i18n::t!("environment_safety.approval_unavailable"))
            .with_cause(dbflux_i18n::t!(
                "environment_safety.rule_line",
                rule = rule_label(EnvironmentRule::RequireApproval)
            ))
            .with_environment(environment),
            cx,
        );
        return false;
    }

    match enforce_environment_rule(
        app_state,
        EnvironmentGateRequest {
            profile_id,
            classification,
            tool_id: "sidebar.action",
            payload: Default::default(),
            subject,
            confirmation: None,
        },
        true,
        ApprovalStage::Request,
        cx,
    ) {
        EnvironmentGate::Proceed | EnvironmentGate::ProceedApproved => true,
        EnvironmentGate::Stop => false,
        EnvironmentGate::NeedsTypedConfirmation => {
            report_unconfirmed(app_state, profile_id, Some(classification), cx);
            false
        }
    }
}
