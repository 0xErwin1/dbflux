//! Deferral of an apply to the approval flow when the policy requires it.

use dbflux_core::ExecutionClassification;
use dbflux_ui_base::AppStateEntity;
use dbflux_ui_base::toast::PendingToast;
use gpui::{App, Entity};
use uuid::Uuid;

/// A DDL apply to queue for approval.
pub struct ApprovalRequest<'a> {
    pub profile_id: Uuid,
    pub database: Option<&'a str>,
    pub change_count: usize,
    /// The highest risk among the changes.
    pub classification: ExecutionClassification,
}

/// The classification an approval is queued under: the highest risk of the
/// changes, never lower than `AdminSafe`.
pub fn highest_classification(
    risks: impl IntoIterator<Item = ExecutionClassification>,
) -> ExecutionClassification {
    risks
        .into_iter()
        .fold(ExecutionClassification::AdminSafe, |acc, risk| {
            acc.max(risk)
        })
}

#[cfg(feature = "mcp")]
pub fn route_to_approval(
    app_state: &Entity<AppStateEntity>,
    request: &ApprovalRequest<'_>,
    cx: &mut App,
) -> PendingToast {
    let payload = serde_json::json!({
        "profile_id": request.profile_id.to_string(),
        "database": request.database,
        "change_count": request.change_count,
    });
    let connection_id = request.profile_id.to_string();
    let classification = request.classification;

    let enqueue = app_state.update(cx, |app, _| {
        app.request_mcp_execution(
            "user".to_string(),
            connection_id,
            "schema_diff.apply".to_string(),
            classification,
            payload,
        )
    });

    match enqueue {
        Ok(_) => PendingToast {
            message: dbflux_i18n::t!("document.schema_diff.toast.approval_queued"),
            is_error: false,
        },
        Err(error) => PendingToast {
            message: dbflux_i18n::t!(
                "document.schema_diff.toast.approval_queue_failed",
                error = error.to_string()
            ),
            is_error: true,
        },
    }
}

#[cfg(not(feature = "mcp"))]
pub fn route_to_approval(
    _app_state: &Entity<AppStateEntity>,
    _request: &ApprovalRequest<'_>,
    _cx: &mut App,
) -> PendingToast {
    super::policy::approval_unavailable_toast()
}
