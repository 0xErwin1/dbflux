//! The environment safety rules for single writes that have no confirmation
//! step of their own: grid inline edits, inserts and deletes, key-value
//! writes and object storage writes.
//!
//! Each site asks [`environment_allows_write`] at the last step before the
//! driver call, so the rule is enforced where the write executes and not only
//! by the control that started it.

use dbflux_core::{EnvironmentDecision, EnvironmentRule, ExecutionClassification};
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::environment_gate::{
    ApprovalStage, EnvironmentGate, EnvironmentGateRequest, enforce_environment_rule,
    report_unconfirmed, rule_label,
};
use dbflux_ui_base::user_error::{ErrorKind, UserFacingError, report_error};
use gpui::{App, Entity};
use uuid::Uuid;

/// Tool the grid's queued approvals are filed under, as for visual mutations.
const GRID_APPROVAL_TOOL: &str = "mutation.run";

/// What a site does when the rule requires approval.
pub(crate) enum ApprovalPath {
    /// Queue the write (or use the approval a person already granted for this
    /// exact payload); the payload identifies the write.
    Queue(serde_json::Value),
    /// The site has no approval path: the write is refused.
    Unavailable,
}

/// The approval payload of one grid write: which operation, on what, and the
/// exact change, so an approval covers that write alone.
pub(crate) fn write_payload(
    operation: &str,
    target: &str,
    detail: &impl std::fmt::Debug,
) -> serde_json::Value {
    serde_json::json!({
        "operation": operation,
        "target": target,
        "detail": format!("{detail:?}"),
    })
}

/// Applies the connection's environment safety rule to one write of
/// `classification` and returns whether it may run. A refused, unconfirmed or
/// queued write has already been reported to the user.
///
/// `subject` names the write for the typed-confirmation check. These sites
/// show no typed dialog, so a `ConfirmTyped` rule refuses (fail closed).
pub(crate) fn environment_allows_write(
    app_state: &Entity<AppStateEntity>,
    profile_id: Uuid,
    classification: ExecutionClassification,
    subject: &str,
    approval: ApprovalPath,
    cx: &mut App,
) -> bool {
    let payload = match approval {
        ApprovalPath::Queue(payload) => payload,
        ApprovalPath::Unavailable => {
            let decision = app_state
                .read(cx)
                .environment_decision(profile_id, classification);
            if matches!(decision, EnvironmentDecision::RequireApproval) {
                let environment = app_state
                    .read(cx)
                    .environment_audit(profile_id, Some(classification));
                report_error(
                    UserFacingError::new(
                        ErrorKind::User,
                        dbflux_i18n::t!("environment_safety.not_run_title"),
                    )
                    .with_suggested_action(dbflux_i18n::t!(
                        "environment_safety.approval_unavailable"
                    ))
                    .with_cause(dbflux_i18n::t!(
                        "environment_safety.rule_line",
                        rule = rule_label(EnvironmentRule::RequireApproval)
                    ))
                    .with_environment(environment),
                    cx,
                );
                return false;
            }
            serde_json::Value::Null
        }
    };

    match enforce_environment_rule(
        app_state,
        EnvironmentGateRequest {
            profile_id,
            classification,
            tool_id: GRID_APPROVAL_TOOL,
            payload,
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

/// [`environment_allows_write`] for a run that holds statements of several
/// classes (a script, a migration), which has no approval path.
///
/// The classes are not ordered by how strictly a rule treats them, so each is
/// decided on its own: the run is gated by the first class a rule stops, or
/// else by the first it warns about, so a warning shows once.
pub(crate) fn environment_allows_classes(
    app_state: &Entity<AppStateEntity>,
    profile_id: Uuid,
    classes: &[ExecutionClassification],
    subject: &str,
    cx: &mut App,
) -> bool {
    let decisions: Vec<_> = classes
        .iter()
        .map(|class| {
            (
                *class,
                app_state.read(cx).environment_decision(profile_id, *class),
            )
        })
        .collect();

    let gating = decisions
        .iter()
        .find(|(_, decision)| {
            !matches!(
                decision,
                EnvironmentDecision::Allow | EnvironmentDecision::Warn
            )
        })
        .or_else(|| {
            decisions
                .iter()
                .find(|(_, decision)| matches!(decision, EnvironmentDecision::Warn))
        });

    match gating {
        Some((class, _)) => environment_allows_write(
            app_state,
            profile_id,
            *class,
            subject,
            ApprovalPath::Unavailable,
            cx,
        ),
        None => true,
    }
}

impl super::DataGridPanel {
    /// [`environment_allows_write`] for one grid write, with an approval that
    /// covers that exact write on its exact target: `operation` on `target`
    /// (with its schema or container) in the source's database, with the
    /// change `detail`.
    pub(super) fn environment_allows_grid_write(
        &self,
        profile_id: Uuid,
        classification: ExecutionClassification,
        operation: &str,
        target: &str,
        detail: &impl std::fmt::Debug,
        cx: &mut App,
    ) -> bool {
        let mut payload = write_payload(operation, target, detail);
        if let Some(object) = payload.as_object_mut() {
            object.insert("context".to_string(), self.source.approval_context());
        }
        let subject = payload.to_string();

        environment_allows_write(
            &self.app_state,
            profile_id,
            classification,
            &subject,
            ApprovalPath::Queue(payload),
            cx,
        )
    }
}
