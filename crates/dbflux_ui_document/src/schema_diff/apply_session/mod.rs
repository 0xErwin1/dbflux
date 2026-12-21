//! The document-independent half of applying DDL: everything between a
//! reviewed selection and the toast that reports the result.
//!
//! A document owns its selection, its confirmation modal and its refresh. This
//! module owns the staleness guard (`binding`), the policy re-check and the
//! confirmation scope (`policy`), approval deferral (`approval`), freezing a
//! multi-table changeset into units (`prepare`) and running them (`run`), so
//! the schema diff and the schema designer apply the same way.

mod approval;
mod binding;
mod policy;
mod prepare;
mod run;

pub use approval::{ApprovalRequest, highest_classification, route_to_approval};
pub use binding::{
    ApplyCompletionDisposition, PreparationBinding, apply_completion_disposition,
    binding_is_current, confirmation_binding_for_outcome,
};
pub use policy::{
    ApplyScope, PolicyGate, approval_unavailable_toast, environment_allows_apply, error_toast,
    policy_gate, read_only_toast_message,
};
pub use prepare::{
    ChangesetSelection, ManagedPreview, PreparedApply, prepare_changeset, split_refusal,
    with_driver_plan_notes,
};
pub use run::{
    ApplyRunFailure, ApplyRunOutcome, applied_toast, apply_failure_message, execute_prepared,
    report_apply_audit_gaps, report_apply_failure,
};

#[cfg(test)]
mod tests;
