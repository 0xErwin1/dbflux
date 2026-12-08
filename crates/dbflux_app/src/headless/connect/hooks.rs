use dbflux_core::{
    CancelToken, ConnectionHook, HookContext, HookPhase, HookPhaseOutcome, HookRunner,
};

use dbflux_core::secrecy::SecretString;

use super::scrub_text;
use crate::CompositeExecutor;
use crate::headless::HeadlessError;

/// Runs one hook phase to completion. A hook that cannot run headless, such as
/// a detached one, fails through its own failure policy like any other hook.
pub(super) fn run_hook_phase(
    phase: HookPhase,
    hooks: &[ConnectionHook],
    context: &HookContext,
    cancel: &CancelToken,
    password: Option<&SecretString>,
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
                log::warn!("{}", scrub_text(warning, password));
            }
            Ok(())
        }
        HookPhaseOutcome::Aborted { error, .. } => Err(HeadlessError::HookAborted(error)),
    }
}
