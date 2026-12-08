use dbflux_core::{
    CancelToken, ConnectionHook, HookContext, HookPhase, HookPhaseOutcome, HookRunner,
};

use crate::CompositeExecutor;
use crate::headless::{HeadlessError, SecretRegistry};

/// Runs one hook phase to completion. A hook that cannot run headless, such as
/// a detached one, fails through its own failure policy like any other hook.
pub(super) fn run_hook_phase(
    phase: HookPhase,
    hooks: &[ConnectionHook],
    context: &HookContext,
    cancel: &CancelToken,
    secrets: &SecretRegistry,
) -> Result<(), HeadlessError> {
    let mut context = context.clone();
    context.phase = Some(phase);

    let outcome = HookRunner::run_phase(
        phase,
        hooks,
        &context,
        cancel,
        Some(cancel),
        &CompositeExecutor::new(),
    );

    match outcome {
        HookPhaseOutcome::Success { .. } => Ok(()),
        HookPhaseOutcome::CompletedWithWarnings { warnings, .. } => {
            for warning in warnings {
                log::warn!("{}", secrets.scrub(&warning));
            }
            Ok(())
        }
        HookPhaseOutcome::Aborted { error, .. } => Err(HeadlessError::HookAborted(error)),
    }
}
