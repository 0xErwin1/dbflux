//! Staleness guard shared by every document that previews and applies DDL.
//!
//! A preparation (frozen statements, preview text, confirmation) is bound to a
//! ticket and to the context it was prepared for. Anything that outlives a
//! change of either must be dropped instead of applied.

use dbflux_components::modals::MutationConfirmOutcome;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparationBinding<Context> {
    pub ticket: u64,
    pub context: Context,
}

pub fn binding_is_current<Context: PartialEq>(
    active_ticket: u64,
    completed_ticket: u64,
    completed_context: &Context,
    current_context: Option<&Context>,
) -> bool {
    active_ticket == completed_ticket && current_context == Some(completed_context)
}

pub fn confirmation_binding_for_outcome<Context: PartialEq>(
    open_binding: Option<PreparationBinding<Context>>,
    outcome: &MutationConfirmOutcome,
    current_context: Option<&Context>,
) -> Option<PreparationBinding<Context>> {
    open_binding.filter(|binding| {
        !matches!(outcome, MutationConfirmOutcome::Cancelled)
            && current_context == Some(&binding.context)
    })
}

#[derive(Debug, PartialEq, Eq)]
pub struct ApplyCompletionDisposition {
    pub releases_active_binding: bool,
    pub publishes_document: bool,
    pub releases_loading_state: bool,
    pub reports_error_globally: bool,
}

pub fn apply_completion_disposition<Context: PartialEq>(
    active_apply: Option<&PreparationBinding<Context>>,
    completed: &PreparationBinding<Context>,
    current_context: Option<&Context>,
    is_failure: bool,
) -> ApplyCompletionDisposition {
    let releases_active_binding = active_apply == Some(completed);
    let publishes_document = releases_active_binding && current_context == Some(&completed.context);
    ApplyCompletionDisposition {
        releases_active_binding,
        publishes_document,
        releases_loading_state: releases_active_binding && !publishes_document,
        reports_error_globally: is_failure,
    }
}
