use dbflux_core::secrecy::SecretString;
use dbflux_core::{CancelToken, HookPhase};
use uuid::Uuid;

use super::Connected;
use super::hooks::run_hook_phase;
use crate::AppState;
use crate::headless::{HeadlessError, PromptKind, SecretRegistry};

/// Connects a profile that needs no pipeline in one blocking driver call.
pub(super) fn connect_directly(
    state: &AppState,
    profile_id: Uuid,
    password: Option<SecretString>,
    secrets: &SecretRegistry,
) -> Result<Connected, HeadlessError> {
    let params = state
        .prepare_connect_profile_with_secrets(profile_id, None, password.clone())
        .map_err(|error| HeadlessError::Prepare(error.to_string()))?;
    let hook_execution = params.prepare_hooks(state.resolve_profile_hooks(&params.profile));
    let cancel = CancelToken::new();

    run_hook_phase(
        HookPhase::PreConnect,
        &hook_execution.hooks.pre_connect,
        &hook_execution.context,
        &cancel,
        secrets,
    )?;

    let result = params
        .execute(Some(crate::proxy::create_proxy_tunnel))
        .map_err(|error| {
            if dbflux_ssh::is_passphrase_required_error_str(&error) {
                HeadlessError::PromptRequired(PromptKind::SshPassphrase)
            } else {
                HeadlessError::Connect(error)
            }
        })?;

    run_hook_phase(
        HookPhase::PostConnect,
        &hook_execution.hooks.post_connect,
        &hook_execution.context,
        &cancel,
        secrets,
    )?;

    Ok(Connected {
        profile: result.profile,
        connection: result.connection,
        schema: result.schema,
        tunnel: result.proxy_tunnel,
        probe: result.probe,
    })
}
