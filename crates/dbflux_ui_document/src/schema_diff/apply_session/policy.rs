//! Policy re-check at apply time and what the confirmation modal needs.

use dbflux_components::modals::MutationConfirmHardRequest;
use dbflux_core::{MutationPolicy, ReadOnlyReason};
use dbflux_ui_base::toast::PendingToast;

/// Text for the refusal toast when the connection is read-only, differentiated
/// by why it is read-only. Mirrors `apply::read_only_message`'s reason
/// branching under the `toast.*` key family so the two refusal surfaces never
/// drift.
///
/// `None` falls back to the generic message: `ConnectedProfile` only sets
/// `read_only_reason` when `mutation_policy` is `ReadOnly`, but a `None`
/// reason on a `ReadOnly` policy is still handled instead of panicking.
pub fn read_only_toast_message(reason: Option<ReadOnlyReason>) -> String {
    match reason {
        Some(ReadOnlyReason::ProfileSetting) => {
            dbflux_i18n::t!("document.schema_diff.toast.read_only_profile")
        }
        Some(ReadOnlyReason::ServerEnforced) => {
            dbflux_i18n::t!("document.schema_diff.toast.read_only_server")
        }
        None => dbflux_i18n::t!("document.schema_diff.toast.read_only"),
    }
}

/// What the connection's mutation policy allows right now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyGate {
    Proceed,
    /// Refused; carries the toast text.
    ReadOnly(String),
    /// Must go through approval instead of running.
    ApprovalRequired,
}

pub fn policy_gate(policy: MutationPolicy, read_only_reason: Option<ReadOnlyReason>) -> PolicyGate {
    match policy {
        MutationPolicy::Allowed => PolicyGate::Proceed,
        MutationPolicy::ReadOnly => PolicyGate::ReadOnly(read_only_toast_message(read_only_reason)),
        MutationPolicy::ApprovalRequired => PolicyGate::ApprovalRequired,
    }
}

pub fn error_toast(message: String) -> PendingToast {
    PendingToast {
        message,
        is_error: true,
    }
}

/// The toast for a flow that cannot be deferred to approval.
pub fn approval_unavailable_toast() -> PendingToast {
    error_toast(dbflux_i18n::t!(
        "document.schema_diff.toast.approval_unavailable"
    ))
}

/// What a confirmation needs to know about the work it asks the user to
/// approve. The modal itself stays owned by each document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplyScope {
    pub change_count: usize,
    pub target_label: String,
    /// Whether the user must opt in to a destructive change.
    pub destructive: bool,
}

impl ApplyScope {
    pub fn new(change_count: usize, database: Option<&str>, destructive: bool) -> Self {
        let target_label = database
            .map(str::to_string)
            .unwrap_or_else(|| dbflux_i18n::t!("document.schema_diff.summary.this_connection"));
        Self {
            change_count,
            target_label,
            destructive,
        }
    }

    pub fn summary(&self) -> String {
        dbflux_i18n::t!(
            "document.schema_diff.summary.apply",
            count = self.change_count,
            target = self.target_label.as_str()
        )
    }

    pub fn confirm_request(&self, sql_preview: String) -> MutationConfirmHardRequest {
        MutationConfirmHardRequest {
            summary: self.summary(),
            type_to_confirm: "APPLY".to_string(),
            sql_preview,
            sample_rows: None,
            sample_columns: Vec::new(),
            require_opt_in: self.destructive,
        }
    }
}
